"""Hour 7:00: run manager (S8 bounded concurrency, timeouts, slot release, recovery)."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from aegis.models import Call, Say, ScriptedLlm
from aegis.runner import RunManager, RunnerLimits
from aegis.store import ApprovalStatus, RunStatus
from aegis.tools.demo_ops import OPEN, RESCUED
from harness import CART, Harness, rescue_scripts

HERE = Path(__file__).resolve().parent


class SlowLlm(ScriptedLlm):
    """ScriptedLlm that takes ``delay`` seconds per call and tracks concurrent calls in ``gauge``."""

    delay: float = 0.1
    gauge: Any = None

    async def generate_content_async(self, llm_request, stream: bool = False):
        g = self.gauge
        g["now"] += 1
        g["max"] = max(g["max"], g["now"])
        try:
            await asyncio.sleep(self.delay)
        finally:
            g["now"] -= 1
        async for r in super().generate_content_async(llm_request, stream):
            yield r


def slow_harness(tmp_path: Path, delay: float, scripts: dict[str, list] | None = None) -> tuple[Harness, dict]:
    gauge = {"now": 0, "max": 0}
    scripts = scripts or {"coordinator": [Call("get_kpis", {}), Say("Coordinator: KPIs fetched.")]}
    h = Harness(tmp_path, scripts,
                model=lambda name: SlowLlm(steps=scripts.get(name, []), delay=delay, gauge=gauge,
                                           final_text=f"{name}: done"))
    return h, gauge


def limits(n: int = 2, timeout: float = 30.0, grace: float = 2.0) -> RunnerLimits:
    return RunnerLimits(max_concurrent=n, run_timeout_seconds=timeout, abort_grace_seconds=grace)


# ---------------------------------------------------------------- S8
@pytest.mark.parametrize("n", [1, 2, 3])
async def test_s8_never_more_than_n_active(tmp_path: Path, n: int) -> None:
    h, gauge = slow_harness(tmp_path, delay=0.15)
    ids = [h.rt.submit(f"status #{i}").run_id for i in range(n + 2)]
    mgr = RunManager(h.rt, limits(n))
    await mgr.drain()

    assert all(h.store.get_run(i).status is RunStatus.SUCCEEDED for i in ids)
    assert mgr.max_active_seen == n  # the cap was reached...
    assert gauge["max"] == n  # ...and never exceeded, measured inside the model as well
    assert mgr.active == 0 and not mgr._tasks


async def test_runs_start_oldest_first(tmp_path: Path) -> None:
    h, _ = slow_harness(tmp_path, delay=0.05)
    ids = [h.rt.submit(f"t{i}").run_id for i in range(4)]
    await RunManager(h.rt, limits(1)).drain()
    started = sorted(ids, key=lambda i: h.store.get_run(i).started_at)
    assert started == ids


async def test_waiting_for_approval_frees_the_slot(tmp_path: Path) -> None:
    h = Harness(tmp_path, rescue_scripts())
    first = h.rt.submit(f"Rescue {CART}")
    second = h.rt.submit(f"Rescue {CART} again")
    mgr = RunManager(h.rt, limits(1))  # one slot only
    await mgr.drain()

    # Both reached the approval gate: the second could only run because the first gave its slot back.
    assert h.store.get_run(first.run_id).status is RunStatus.AWAITING_APPROVAL
    assert h.store.get_run(second.run_id).status is RunStatus.AWAITING_APPROVAL
    assert mgr.active == 0

    for run, ok in ((first, True), (second, True)):
        [apr] = h.store.list_approvals(run_id=run.run_id, status=ApprovalStatus.PENDING)
        h.rt.decide(apr.approval_id, approve=ok, decided_by="alice")
    await mgr.drain()
    assert h.store.get_run(first.run_id).status is RunStatus.SUCCEEDED
    assert h.store.get_run(second.run_id).status is RunStatus.SUCCEEDED
    assert len(h.interventions()) == 1  # second approval refused: cart already rescued (D5)
    assert h.cart_status() == RESCUED


# ---------------------------------------------------------------- timeouts
async def test_timeout_aborts_through_adk(tmp_path: Path) -> None:
    h, _ = slow_harness(tmp_path, delay=30)
    run = h.rt.submit("hang")
    t0 = time.monotonic()
    await RunManager(h.rt, limits(timeout=0.3, grace=5)).drain()

    done = h.store.get_run(run.run_id)
    assert done.status is RunStatus.TIMED_OUT
    assert done.error == "aborted (TIMED_OUT)"  # ADK honoured the abort signal (no forced cancel)
    assert time.monotonic() - t0 < 5


async def test_timeout_force_cancels_a_run_that_ignores_abort(tmp_path: Path, monkeypatch) -> None:
    h, _ = slow_harness(tmp_path, delay=0.01)
    run = h.rt.submit("stubborn")
    cancelled = asyncio.Event()

    async def stubborn(run_id, **kw):
        h.store.transition_run(run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)
        try:
            await asyncio.sleep(60)  # ignores abort_signal
        except asyncio.CancelledError:
            cancelled.set()
            raise

    monkeypatch.setattr(h.rt, "advance", stubborn)
    await RunManager(h.rt, limits(timeout=0.2, grace=0.2)).drain()

    done = h.store.get_run(run.run_id)
    assert done.status is RunStatus.TIMED_OUT and "did not stop" in done.error
    assert cancelled.is_set()


async def test_timeout_is_per_active_stretch_not_human_time(tmp_path: Path, monkeypatch) -> None:
    h = Harness(tmp_path, rescue_scripts())
    run = h.rt.submit(f"Rescue {CART}")
    mgr = RunManager(h.rt, limits(timeout=5))
    await mgr.drain()
    assert h.store.get_run(run.run_id).status is RunStatus.AWAITING_APPROVAL
    await asyncio.sleep(0.1)  # stands in for hours of human time: no clock is running against the run
    [apr] = h.store.list_approvals(run_id=run.run_id)
    h.rt.decide(apr.approval_id, approve=True, decided_by="alice")
    await mgr.drain()
    assert h.store.get_run(run.run_id).status is RunStatus.SUCCEEDED


# ---------------------------------------------------------------- serve / shutdown
async def test_serve_picks_up_new_work_and_shuts_down(tmp_path: Path) -> None:
    h, _ = slow_harness(tmp_path, delay=0.05)
    mgr = RunManager(h.rt, limits(2))
    stop = asyncio.Event()
    server = asyncio.create_task(mgr.serve(stop, poll_seconds=5))
    await asyncio.sleep(0.05)
    ids = [h.rt.submit(f"live {i}").run_id for i in range(3)]
    mgr.wake()
    for _ in range(200):
        if all(h.store.get_run(i).status is RunStatus.SUCCEEDED for i in ids):
            break
        await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(server, 5)
    assert all(h.store.get_run(i).status is RunStatus.SUCCEEDED for i in ids)


async def test_shutdown_requeues_in_flight_runs(tmp_path: Path) -> None:
    h, gauge = slow_harness(tmp_path, delay=30)
    run = h.rt.submit("long")
    mgr = RunManager(h.rt, limits(1))
    await mgr.dispatch()
    for _ in range(100):
        if gauge["now"]:
            break
        await asyncio.sleep(0.02)
    await mgr.shutdown()
    r = h.store.get_run(run.run_id)
    assert r.status is RunStatus.QUEUED and "will resume" in r.error
    assert mgr.active == 0


# ---------------------------------------------------------------- limits config
def test_env_may_only_lower_policy_limits(tmp_path: Path) -> None:
    h = Harness(tmp_path, {})
    lim = h.rt.policy.limits
    assert RunnerLimits.from_policy(h.rt, env={}) == RunnerLimits(lim.max_concurrent_runs, lim.run_timeout_seconds)
    lowered = RunnerLimits.from_policy(h.rt, env={"AEGIS_MAX_CONCURRENT_RUNS": "1", "AEGIS_RUN_TIMEOUT_SECONDS": "30"})
    assert (lowered.max_concurrent, lowered.run_timeout_seconds) == (1, 30)
    raised = RunnerLimits.from_policy(h.rt, env={"AEGIS_MAX_CONCURRENT_RUNS": "99"})
    assert raised.max_concurrent == lim.max_concurrent_runs  # can't exceed policy.yaml
    for bad in ("0", "-1", "lots"):
        with pytest.raises(ValueError):
            RunnerLimits.from_policy(h.rt, env={"AEGIS_MAX_CONCURRENT_RUNS": bad})
    with pytest.raises(ValueError):
        RunManager(h.rt, RunnerLimits(0, 10))


# ---------------------------------------------------------------- crash recovery (real process kill)
def child(var: Path, mode: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, str(HERE / "crash_child.py"), str(var), mode],
                          capture_output=True, text=True, timeout=120)


def test_killed_process_resumes_without_reexecuting_tools(tmp_path: Path) -> None:
    parked = child(tmp_path, "park")
    assert parked.returncode == 0, parked.stderr
    run_id = parked.stdout.strip().splitlines()[-1]

    h = Harness(tmp_path, rescue_scripts())  # "the operator", approving from another process
    [apr] = h.store.list_approvals(run_id=run_id)
    h.rt.decide(apr.approval_id, approve=True, decided_by="alice")

    crashed = child(tmp_path, "crash")  # resumes, executes reroute_cart, then the process is killed
    assert crashed.returncode == 17, crashed.stderr
    assert h.store.get_run(run_id).status is RunStatus.RUNNING  # left behind by the dead process
    assert len(h.interventions()) == 1  # the reroute happened before the kill

    restarted = Harness(tmp_path, rescue_scripts())
    mgr = RunManager(restarted.rt, limits(2))
    assert mgr.recover() == [run_id]
    asyncio.run(mgr.drain())

    done = restarted.store.get_run(run_id)
    assert done.status is RunStatus.SUCCEEDED and done.result_text == "Coordinator: cart rescued."
    assert len(restarted.interventions()) == 1 and restarted.cart_status() == RESCUED
    executed = [e for e in restarted.store.list_audit(run_id=run_id) if e.event_type == "tool.executed"]
    assert len(executed) == 1  # reroute_cart ran exactly once across three processes
    # The restarted process only had to make the model calls that never completed: the operator's
    # hand-back and the coordinator's summary. get_cart / reroute_cart were not called again.
    assert restarted.model_calls == {"operator": 1, "coordinator": 1}
    assert restarted.store.verify_audit_chain() == (True, None)
    assert restarted.cart_status() != OPEN


async def test_unexpected_crash_marks_run_failed_not_stuck(tmp_path: Path, monkeypatch) -> None:
    h, _ = slow_harness(tmp_path, delay=0.01)
    run = h.rt.submit("boom")

    async def broken(run_id, **kw):
        h.store.transition_run(run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)
        raise RuntimeError("bug outside advance()'s own error handling")

    monkeypatch.setattr(h.rt, "advance", broken)
    mgr = RunManager(h.rt, limits(1))
    await mgr.drain()
    done = h.store.get_run(run.run_id)
    assert done.status is RunStatus.FAILED and "internal error: RuntimeError" in done.error
    assert mgr.active == 0 and not mgr._tasks
