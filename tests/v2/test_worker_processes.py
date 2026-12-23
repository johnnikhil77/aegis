"""Phase 2: real worker processes (`aegis worker`) crashing, being killed and pausing past their
leases (docs/v2/failure-recovery-design.md §6.2: F1, F4, F5, F6)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from aegis.distributed.faults import CRASH_EXIT_CODE
from aegis.store import ApprovalStatus, RunStatus
import pgtest
from harness_v2 import V2Harness, finish, note_scripts, rescue_scripts

HERE = Path(__file__).resolve().parent
NOTE_CALLS = ["transfer_to_agent", "add_note", "transfer_to_agent"]
ZOMBIE_PAUSE = 25.0  # longer than: noticing the freeze + second worker's start-up + its whole run


def wait_until(cond: Callable[[], bool], timeout: float = 60, what: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


def wait_until_frozen(h: V2Harness, run_id: str, worker: str) -> None:
    """Wait until ``worker`` holds the run but no longer renews its lease (it renews every 0.5 s).
    A slow worker still renews: starting its rival's idle clock before the freeze makes the rival
    give up, correctly, on a run that is in good hands."""
    seen: list = [None, time.monotonic()]

    def frozen() -> bool:
        info = h.store.lease_info(run_id)
        if info.lease_owner != worker or info.lease_expires_at != seen[0]:
            seen[:] = [info.lease_expires_at, time.monotonic()]
            return False
        return time.monotonic() - seen[1] >= 2.0

    wait_until(frozen, what=f"{worker} to freeze")


def hang(point: str, tool: str | None = None, **kw) -> dict:
    rule = {"point": point, "action": "hang", "seconds": ZOMBIE_PAUSE, **kw}
    if tool:
        rule["tool"] = tool
    return {"faults": [rule]}


def actors_after(h: V2Harness, run_id: str, seq: int) -> list[tuple[str, str]]:
    return [(e.actor, e.event_type) for e in h.store.list_audit(run_id=run_id, limit=10_000) if e.seq > seq]


def claim_seq(h: V2Harness, run_id: str, worker: str) -> int:
    return next(e.seq for e in h.store.list_audit(run_id=run_id, limit=10_000)
                if e.event_type == "run.claimed" and e.detail["worker"] == worker)


@pytest.mark.parametrize("how", ["crash_after_claim", "kill_process"])
def test_kill9_mid_run_is_resumed_by_another_worker(tmp_path: Path, how: str) -> None:
    """F1: worker A dies holding the lease (os._exit at a fault point, or killed by the OS).
    B reclaims after lease expiry plus skew and completes the run."""
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id
    if how == "crash_after_claim":
        a = h.spawn_worker("A", fault_plan={"faults": [{"point": "after_claim", "action": "crash"}]})
        code, summary, _ = finish(a)
        assert code == CRASH_EXIT_CODE and summary is None
    else:
        a = h.spawn_worker("A", fault_plan=hang("before_effect_commit", "add_note", seconds=120))
        wait_until(lambda: h.store.lease_info(run_id).lease_owner == "A", what="A's claim")
        time.sleep(1.0)
        a.kill()  # SIGKILL / TerminateProcess: no cleanup at all
        a.communicate(timeout=30)
    assert h.store.lease_info(run_id).lease_owner == "A"  # nobody released it
    code, summary, err = finish(h.spawn_worker("B", idle_exit=12))
    assert code == 0, err
    assert summary["outcomes"] == {"SUCCEEDED": 1} and summary["reclaimed"] == 1
    info = h.store.lease_info(run_id)
    assert (info.status, info.failures) == (RunStatus.SUCCEEDED, 1)
    assert h.claims(run_id) == [("A", 1), ("B", 2)]
    assert len(h.notes(run_id)) == 1 and h.session_function_calls(run_id) == NOTE_CALLS
    assert h.store.verify_audit_chain() == (True, None)


def test_zombie_cannot_commit_effect_after_losing_lease(tmp_path: Path) -> None:
    """F4: A freezes just before its effect's transaction, past its lease. B takes over and
    finishes. A wakes up, tries to commit: LeaseLost. No second effect, no write from A."""
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id
    a = h.spawn_worker("A", fault_plan=hang("before_effect_commit", "add_note"), idle_exit=1)
    wait_until_frozen(h, run_id, "A")
    code_b, summary_b, err_b = finish(h.spawn_worker("B", idle_exit=9))
    assert code_b == 0, err_b
    assert summary_b["outcomes"] == {"SUCCEEDED": 1}
    code_a, summary_a, err_a = finish(a)
    assert code_a == 0, err_a
    assert summary_a["outcomes"] == {"LEASE_LOST": 1}
    assert len(h.notes(run_id)) == 1
    assert [e.detail["fence"] for e in h.store.list_audit(run_id=run_id) if e.event_type == "tool.fenced"] == [2]
    assert not [a_ for a_, _ in actors_after(h, run_id, claim_seq(h, run_id, "B")) if a_ == "A"]
    assert h.store.get_run(run_id).status is RunStatus.SUCCEEDED


def test_zombie_cannot_consume_approval(tmp_path: Path) -> None:
    """F4, SENSITIVE: the approved call is executed (and the approval consumed) only by the
    current owner; the zombie's attempt is refused inside the same transaction."""
    h = V2Harness(tmp_path, rescue_scripts())
    run = h.store.create_run("rescue")
    h.drain("parker")
    [approval] = h.store.list_approvals(status=ApprovalStatus.PENDING, run_id=run.run_id)
    h.rt.decide(approval.approval_id, approve=True, decided_by="op")
    a = h.spawn_worker("A", fault_plan=hang("before_effect_commit", "reroute_cart"), idle_exit=1)
    wait_until_frozen(h, run.run_id, "A")
    code_b, summary_b, err_b = finish(h.spawn_worker("B", idle_exit=9))
    assert code_b == 0 and summary_b["outcomes"] == {"SUCCEEDED": 1}, err_b
    _, summary_a, _ = finish(a)
    assert summary_a["outcomes"] == {"LEASE_LOST": 1}
    assert len(h.interventions()) == 1
    assert h.store.get_approval(approval.approval_id).status is ApprovalStatus.CONSUMED
    fenced = [e.detail["fence"] for e in h.store.list_audit(run_id=run.run_id) if e.event_type == "tool.fenced"]
    assert fenced == [3]  # parker 1, A 2, B 3: consumed under B's fence


def test_zombie_cannot_park_the_run(tmp_path: Path) -> None:
    """F4 at before_park: A freezes just before parking; B re-parks; A's late park is refused."""
    h = V2Harness(tmp_path, rescue_scripts())
    run_id = h.store.create_run("rescue").run_id
    a = h.spawn_worker("A", fault_plan=hang("before_park"), idle_exit=1)
    wait_until_frozen(h, run_id, "A")
    code_b, summary_b, err_b = finish(h.spawn_worker("B", idle_exit=9))
    assert code_b == 0 and summary_b["outcomes"] == {"AWAITING_APPROVAL": 1}, err_b
    _, summary_a, _ = finish(a)
    assert summary_a["outcomes"] == {"LEASE_LOST": 1}
    assert h.store.get_run(run_id).status is RunStatus.AWAITING_APPROVAL
    assert len(h.store.list_approvals(status=ApprovalStatus.PENDING, run_id=run_id)) == 1
    parks = [e.actor for e in h.store.list_audit(run_id=run_id)
             if e.event_type == "run.transition" and e.decision == "AWAITING_APPROVAL"]
    assert parks == ["B"]


def test_zombie_session_append_is_rejected(tmp_path: Path) -> None:
    """F5: A freezes just before an ADK session append; after B's takeover the append is refused,
    so the session holds one consistent history."""
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id
    a = h.spawn_worker("A", fault_plan=hang("before_session_append", skip=2), idle_exit=1)
    wait_until_frozen(h, run_id, "A")
    code_b, summary_b, err_b = finish(h.spawn_worker("B", idle_exit=9))
    assert code_b == 0 and summary_b["outcomes"] == {"SUCCEEDED": 1}, err_b
    _, summary_a, _ = finish(a)
    assert summary_a["outcomes"] == {"LEASE_LOST": 1}
    assert h.session_function_calls(run_id) == NOTE_CALLS
    assert len(h.notes(run_id)) == 1 and h.store.get_run(run_id).status is RunStatus.SUCCEEDED


def test_duplicate_wakeups_claim_once(tmp_path: Path) -> None:
    """F6: 4 processes each act on 50 copies of the wake-ups for 10 runs; each run is claimed once."""
    h = V2Harness(tmp_path, note_scripts(), seed=False)
    run_ids = [h.store.create_run(f"t{i}").run_id for i in range(10)]
    ids_file, go = tmp_path / "ids.json", tmp_path / "go"
    ids_file.write_text(json.dumps(run_ids), encoding="utf-8")
    procs = [subprocess.Popen([sys.executable, str(HERE / "claim_same_child.py"), str(h.store.path), f"w{i}",
                               str(go), str(ids_file), "50"],
                              env={**os.environ, **pgtest.child_env(h.store.path)}, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True) for i in range(4)]
    go.write_text("go")
    claimed: list[str] = []
    for p in procs:
        out, err = p.communicate(timeout=120)
        assert p.returncode == 0, err
        claimed += json.loads(out)
    assert sorted(claimed) == sorted(run_ids)
    for run_id in run_ids:
        assert [f for _, f in h.claims(run_id)] == [1]
