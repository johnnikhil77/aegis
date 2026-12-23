"""Phase 1: leases, fences, reclaim, dead-lettering and the DB-enforced v2 rules
(docs/v2/task-state-machine.md T1-T12, R1-R7, I1-I8)."""

from __future__ import annotations

import json
import os
import random
import sqlite3
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

import pytest

from aegis.distributed.store import (
    FAILURE_ATTEMPTS_EXHAUSTED,
    DistributedStore,
    LeaseLost,
    NoLease,
    RunRetryPolicy,
    SchemaUpgradeRequired,
    holding,
)
from aegis.store import ApprovalStatus, IllegalTransition, RunStatus, Store
import pgtest
from harness import FakeClock

HERE = Path(__file__).resolve().parent
TTL = 30.0
EFFECTS = "CREATE TABLE IF NOT EXISTS effects (id INTEGER PRIMARY KEY, note TEXT NOT NULL) STRICT;"


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(tmp_path: Path, clock: FakeClock) -> DistributedStore:
    return pgtest.make_store(tmp_path / "aegis.db", clock=clock, extra_schema=[EFFECTS], rng=random.Random(7),
                            retry=RunRetryPolicy(max_failures=3, base_delay=5, max_delay=300, jitter=0.0))


def effect_rows(store: DistributedStore) -> int:
    with store.read() as conn:
        return conn.execute("SELECT COUNT(*) FROM effects").fetchone()[0]


def add_effect(store: DistributedStore, run_id: str, key: str = "k1"):
    return store.execute_once(f"{run_id}:{key}", run_id=run_id, tool_name="add_note", args={"k": key},
                              effect=lambda conn: {"id": conn.execute(
                                  "INSERT INTO effects(note) VALUES (?)", (key,)).lastrowid})


# ------------------------------------------------------------------ schema and opening

def test_new_database_starts_at_schema_v2(store: DistributedStore) -> None:
    assert store.schema_version() == 2
    run = store.create_run("t")
    info = store.lease_info(run.run_id)
    assert (info.status, info.fence, info.lease_owner, info.failures, info.max_failures) == \
        (RunStatus.QUEUED, 0, None, 0, 3)


@pytest.mark.sqlite_only("v1 databases are SQLite files")
def test_existing_v1_database_requires_explicit_migration(tmp_path: Path) -> None:
    Store(tmp_path / "aegis.db").create_run("v1 data")
    with pytest.raises(SchemaUpgradeRequired, match="aegis migrate --to 2"):
        DistributedStore(tmp_path / "aegis.db")
    assert Store(tmp_path / "aegis.db").schema_version() == 1  # untouched


@pytest.mark.sqlite_only("v1 databases are SQLite files")
def test_v1_store_class_refuses_v2_database(store: DistributedStore) -> None:
    from aegis.store import StoreError

    with pytest.raises(StoreError, match="newer than this code"):
        Store(store.path)


@pytest.mark.sqlite_only("v1 databases are SQLite files")
def test_v1_binary_refuses_v2_database(store: DistributedStore, tmp_path: Path) -> None:
    """The real v1.0.0 store.py, loaded from the git tag, refuses a schema v2 database."""
    try:
        source = subprocess.run(["git", "show", "v1.0.0:src/aegis/store.py"], capture_output=True, text=True,
                                check=True, cwd=HERE).stdout
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("git tag v1.0.0 is not available in this checkout")
    module = tmp_path / "aegis_store_v1_0_0.py"
    module.write_text(source, encoding="utf-8")
    code = ("import sys; sys.path.insert(0, sys.argv[1]); import aegis_store_v1_0_0 as v1\n"
            "try:\n    v1.Store(sys.argv[2])\nexcept v1.StoreError as e:\n    print('REFUSED', e)\n"
            "else:\n    print('OPENED')")
    out = subprocess.run([sys.executable, "-c", code, str(tmp_path), str(store.path)], capture_output=True,
                         text=True, timeout=60).stdout
    assert out.startswith("REFUSED") and "newer than this code" in out


# ------------------------------------------------------------------ claiming

def test_claim_sets_lease_and_advances_fence(store: DistributedStore, clock: FakeClock) -> None:
    run = store.create_run("t")
    lease = store.claim_next("w1", lease_ttl=TTL)
    assert lease is not None and lease.fence == 1 and lease.worker_id == "w1"
    info = store.lease_info(run.run_id)
    assert info.status is RunStatus.RUNNING and info.lease_owner == "w1"
    assert info.lease_expires_at == clock.t + timedelta(seconds=TTL)
    assert store.claim_next("w2", lease_ttl=TTL) is None  # nothing else is claimable
    assert store.claim(run.run_id, "w2", lease_ttl=TTL) is None  # not QUEUED any more
    assert [e.event_type for e in store.list_audit(run_id=run.run_id)][-1] == "run.claimed"


def test_fence_increments_per_claim(store: DistributedStore, clock: FakeClock) -> None:
    run = store.create_run("t")
    fences = []
    for worker in ("w1", "w2", "w3"):
        lease = store.claim(run.run_id, worker, lease_ttl=TTL)
        fences.append(lease.fence)
        store.release(lease, reason="shutdown", failed=False)
    assert fences == [1, 2, 3]
    claimed = [e.detail["fence"] for e in store.list_audit(run_id=run.run_id) if e.event_type == "run.claimed"]
    assert claimed == [1, 2, 3]  # I2: distinct, monotonic


def test_claim_next_takes_oldest_and_respects_not_before(store: DistributedStore, clock: FakeClock) -> None:
    first = store.create_run("first")
    clock.advance(seconds=1)
    second = store.create_run("second")
    lease = store.claim_next("w1", lease_ttl=TTL)
    assert lease.run_id == first.run_id
    store.release(lease, reason="model 503", failed=True)  # backoff 5 s
    assert store.lease_info(first.run_id).not_before == clock.t + timedelta(seconds=5)
    assert store.claim_next("w1", lease_ttl=TTL).run_id == second.run_id  # first is backing off
    assert store.claim_next("w1", lease_ttl=TTL) is None
    clock.advance(seconds=5)
    assert store.claim_next("w1", lease_ttl=TTL).run_id == first.run_id


def test_max_running_is_enforced_at_claim(store: DistributedStore) -> None:
    for i in range(3):
        store.create_run(f"t{i}")
    assert store.claim_next("w1", lease_ttl=TTL, max_running=2) is not None
    assert store.claim_next("w2", lease_ttl=TTL, max_running=2) is not None
    assert store.claim_next("w3", lease_ttl=TTL, max_running=2) is None


def test_cancel_requested_runs_are_not_claimed(store: DistributedStore) -> None:
    run = store.create_run("t")
    with store.write() as conn:
        conn.execute("UPDATE runs SET cancel_requested_at = '2026-12-19T12:00:00.000000+00:00' WHERE run_id = ?",
                     (run.run_id,))
    assert store.claim(run.run_id, "w1", lease_ttl=TTL) is None
    assert store.claim_next("w1", lease_ttl=TTL) is None


def test_claim_is_atomic_under_contention(tmp_path: Path) -> None:
    """Real processes racing on one database: every run is claimed exactly once (I1, I2)."""
    db = tmp_path / "aegis.db"
    store = pgtest.make_store(db)
    runs = {store.create_run(f"t{i}").run_id for i in range(60)}
    go = tmp_path / "go"
    procs = [subprocess.Popen([sys.executable, str(HERE / "claim_child.py"), str(db), f"w{i}", str(go)],
                              env={**os.environ, **pgtest.child_env(db)}, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for i in range(6)]
    go.write_text("go")
    claimed: list[tuple[str, int]] = []
    for p in procs:
        out, err = p.communicate(timeout=120)
        assert p.returncode == 0, err
        claimed += [tuple(x) for x in json.loads(out)]
    ids = [r for r, _ in claimed]
    assert sorted(ids) == sorted(runs) and len(set(ids)) == len(ids)  # each exactly once
    assert {f for _, f in claimed} == {1}
    assert all(store.get_run(r).status is RunStatus.SUCCEEDED for r in runs)
    assert store.verify_audit_chain() == (True, None)


# ------------------------------------------------------------------ holding a lease

def test_renew_extends_and_reports_cancel(store: DistributedStore, clock: FakeClock) -> None:
    run = store.create_run("t")
    lease = store.claim_next("w1", lease_ttl=TTL)
    clock.advance(seconds=20)
    renewed = store.renew(lease, lease_ttl=TTL)
    assert renewed.lease.expires_at == clock.t + timedelta(seconds=TTL)
    assert renewed.cancel_requested is False
    with store.write() as conn:
        conn.execute("UPDATE runs SET cancel_requested_at = ? WHERE run_id = ?", (clock.t.isoformat(), run.run_id))
    assert store.renew(renewed.lease, lease_ttl=TTL).cancel_requested is True


def test_renew_does_not_resurrect_expired_lease(store: DistributedStore, clock: FakeClock) -> None:
    store.create_run("t")
    lease = store.claim_next("w1", lease_ttl=TTL)
    clock.advance(seconds=TTL + 0.001)
    with pytest.raises(LeaseLost, match="expired"):
        store.renew(lease, lease_ttl=TTL)  # R6, even though nobody reclaimed it yet


def test_reclaim_requires_skew(store: DistributedStore, clock: FakeClock) -> None:
    run = store.create_run("t")
    store.claim_next("w1", lease_ttl=TTL)
    clock.advance(seconds=TTL + 4)
    assert store.reclaim_expired(skew=5) == []  # expired, but within the skew allowance
    clock.advance(seconds=2)
    [result] = store.reclaim_expired(skew=5)
    assert (result.run_id, result.previous_owner, result.fence, result.status) == \
        (run.run_id, "w1", 1, RunStatus.QUEUED)
    info = store.lease_info(run.run_id)
    assert info.lease_owner is None and info.failures == 1 and info.not_before is not None
    assert store.reclaim_expired(skew=5) == []  # idempotent


def test_fenced_write_rejected_with_stale_fence(store: DistributedStore, clock: FakeClock) -> None:
    """A zombie (w1) cannot finish, release, renew or execute after w2 re-claimed the run (S10)."""
    run = store.create_run("t")
    zombie = store.claim_next("w1", lease_ttl=TTL)
    clock.advance(seconds=TTL + 10)
    store.reclaim_expired(skew=5)
    clock.advance(seconds=10)  # past the backoff
    owner = store.claim(run.run_id, "w2", lease_ttl=TTL)
    assert owner.fence == 2
    for attempt in (lambda: store.finish(zombie, RunStatus.SUCCEEDED, result_text="zombie"),
                    lambda: store.release(zombie, reason="x", failed=False),
                    lambda: store.renew(zombie, lease_ttl=TTL)):
        with pytest.raises(LeaseLost):
            attempt()
    with holding(zombie), pytest.raises(LeaseLost):
        add_effect(store, run.run_id)
    assert effect_rows(store) == 0
    with holding(owner):
        assert add_effect(store, run.run_id).replayed is False
    assert store.finish(owner, RunStatus.SUCCEEDED, result_text="owner").result_text == "owner"
    assert effect_rows(store) == 1


def test_finish_paths_clear_the_lease(store: DistributedStore) -> None:
    for to in (RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.TIMED_OUT, RunStatus.CANCELLED):
        run = store.create_run(str(to))
        lease = store.claim(run.run_id, "w1", lease_ttl=TTL)
        done = store.finish(lease, to, error="e" if to is not RunStatus.SUCCEEDED else None)
        info = store.lease_info(run.run_id)
        assert done.status is to and info.lease_owner is None and info.lease_expires_at is None
        assert done.finished_at is not None
    with pytest.raises(IllegalTransition):
        run = store.create_run("x")
        store.finish(store.claim(run.run_id, "w1", lease_ttl=TTL), RunStatus.QUEUED)


def test_park_requires_a_pending_approval_and_frees_the_lease(store: DistributedStore) -> None:
    run = store.create_run("t")
    lease = store.claim(run.run_id, "w1", lease_ttl=TTL)
    with pytest.raises(IllegalTransition, match="PENDING approval"):
        store.finish(lease, RunStatus.AWAITING_APPROVAL)
    with holding(lease):
        approval = store.create_approval(run_id=run.run_id, tool_name="reroute_cart", args={"cart_id": "C1"},
                                         function_call_id="fc1", ttl_seconds=60)
    parked = store.finish(lease, RunStatus.AWAITING_APPROVAL)
    assert parked.status is RunStatus.AWAITING_APPROVAL and store.lease_info(run.run_id).lease_owner is None
    # v1's approval path (unfenced, API side) still works on a v2 database:
    store.decide_approval(approval.approval_id, approve=True, decided_by="op")
    store.transition_run(run.run_id, RunStatus.QUEUED, expected=RunStatus.AWAITING_APPROVAL)
    assert store.claim(run.run_id, "w2", lease_ttl=TTL).fence == 2


# ------------------------------------------------------------------ fenced v1 writes

def test_worker_only_writes_need_the_lease(store: DistributedStore) -> None:
    run = store.create_run("t")
    lease = store.claim(run.run_id, "w1", lease_ttl=TTL)
    with pytest.raises(NoLease):
        add_effect(store, run.run_id)
    with pytest.raises(NoLease):
        store.create_approval(run_id=run.run_id, tool_name="reroute_cart", args={}, function_call_id="f",
                              ttl_seconds=60)
    with pytest.raises(NoLease):
        store.bind_session(run.run_id, session_id="s")
    other = store.create_run("other")
    other_lease = store.claim(other.run_id, "w1", lease_ttl=TTL)
    with holding(other_lease), pytest.raises(NoLease):  # a lease for a different run does not count
        add_effect(store, run.run_id)
    with holding(lease):
        assert add_effect(store, run.run_id).replayed is False
        assert add_effect(store, run.run_id).replayed is True  # v1 idempotency still applies
        store.bind_session(run.run_id, session_id="s", invocation_id="inv")
    assert effect_rows(store) == 1


def test_execute_once_fenced_consumes_approval_only_for_current_owner(store: DistributedStore,
                                                                      clock: FakeClock) -> None:
    run = store.create_run("t")
    first = store.claim(run.run_id, "w1", lease_ttl=TTL)
    with holding(first):
        approval = store.create_approval(run_id=run.run_id, tool_name="reroute_cart", args={"cart_id": "C1"},
                                         function_call_id="fc1", ttl_seconds=600)
    store.finish(first, RunStatus.AWAITING_APPROVAL)
    store.decide_approval(approval.approval_id, approve=True, decided_by="op")
    store.transition_run(run.run_id, RunStatus.QUEUED, expected=RunStatus.AWAITING_APPROVAL)
    zombie = store.claim(run.run_id, "w1", lease_ttl=TTL)
    clock.advance(seconds=TTL + 10)
    store.reclaim_expired(skew=5)
    clock.advance(seconds=10)
    owner = store.claim(run.run_id, "w2", lease_ttl=TTL)

    def consume(lease):
        with holding(lease):
            return store.execute_once(approval.approval_id, run_id=run.run_id, tool_name="reroute_cart",
                                      args={"cart_id": "C1"}, approval_id=approval.approval_id,
                                      effect=lambda conn: {"ok": conn.execute(
                                          "INSERT INTO effects(note) VALUES ('reroute')").lastrowid})

    with pytest.raises(LeaseLost):
        consume(zombie)
    assert store.get_approval(approval.approval_id).status is ApprovalStatus.APPROVED  # not consumed by zombie
    assert consume(owner).replayed is False
    assert store.get_approval(approval.approval_id).status is ApprovalStatus.CONSUMED
    assert effect_rows(store) == 1


# ------------------------------------------------------------------ failures and dead-lettering

def test_release_without_failure_requeues_immediately(store: DistributedStore) -> None:
    run = store.create_run("t")
    lease = store.claim(run.run_id, "w1", lease_ttl=TTL)
    store.release(lease, reason="shutdown", failed=False)
    info = store.lease_info(run.run_id)
    assert (info.status, info.failures, info.not_before) == (RunStatus.QUEUED, 0, None)


def test_retryable_failures_back_off_exponentially_then_dead_letter(store: DistributedStore,
                                                                    clock: FakeClock) -> None:
    run = store.create_run("t")
    delays = []
    for _ in range(2):
        lease = store.claim(run.run_id, "w1", lease_ttl=TTL)
        store.release(lease, reason="model 503", failed=True)
        info = store.lease_info(run.run_id)
        delays.append((info.not_before - clock.t).total_seconds())
        clock.advance(seconds=delays[-1])
    assert delays == [5.0, 10.0]
    lease = store.claim(run.run_id, "w1", lease_ttl=TTL)
    final = store.release(lease, reason="model 503", failed=True)
    assert final.status is RunStatus.FAILED
    info = store.lease_info(run.run_id)
    assert (info.failures, info.failure_kind) == (3, FAILURE_ATTEMPTS_EXHAUSTED)  # I8
    assert "run.dead_lettered" in [e.event_type for e in store.list_audit(run_id=run.run_id)]


def test_poison_run_dead_letters_through_lease_expiry(store: DistributedStore, clock: FakeClock) -> None:
    """A run whose worker dies every time ends FAILED after max_failures, never loops (F14, L8)."""
    run = store.create_run("t")
    for _ in range(3):
        clock.advance(seconds=400)  # past any backoff
        assert store.claim(run.run_id, "w", lease_ttl=TTL) is not None
        clock.advance(seconds=TTL + 10)  # the worker died
        store.reclaim_expired(skew=5)
    info = store.lease_info(run.run_id)
    assert (info.status, info.failures, info.failure_kind) == (RunStatus.FAILED, 3, FAILURE_ATTEMPTS_EXHAUSTED)
    clock.advance(seconds=400)
    assert store.claim(run.run_id, "w", lease_ttl=TTL) is None


def test_claim_fails_a_queued_run_whose_budget_is_spent(store: DistributedStore) -> None:
    run = store.create_run("t", max_failures=5)
    assert store.lease_info(run.run_id).max_failures == 5
    with store.write() as conn:  # an operator lowered the budget below the failures already counted
        conn.execute("UPDATE runs SET failures = 2, max_failures = 2 WHERE run_id = ?", (run.run_id,))
    assert store.claim_next("w1", lease_ttl=TTL) is None
    info = store.lease_info(run.run_id)
    assert (info.status, info.failure_kind) == (RunStatus.FAILED, FAILURE_ATTEMPTS_EXHAUSTED)  # T2x


def test_retry_policy_delay_bounds() -> None:
    policy, rng = RunRetryPolicy(base_delay=5, max_delay=300, jitter=0.25), random.Random(3)
    for failures in range(1, 12):
        base = min(300, 5 * 2 ** (failures - 1))
        assert all(0.75 * base <= policy.delay(failures, rng) <= 1.25 * base for _ in range(20))
    with pytest.raises(ValueError):
        RunRetryPolicy(max_failures=0)


# ------------------------------------------------------------------ database-enforced rules

@pytest.mark.parametrize("sql, message", [
    ("UPDATE runs SET status = 'RUNNING' WHERE run_id = :r",
     "lease if and only if|advance the fence"),  # unleased claim: either rule rejects it
    ("UPDATE runs SET status = 'RUNNING', lease_owner = 'x', lease_expires_at = 'z' WHERE run_id = :r",
     "advance the fence"),  # claim without fence+1
    ("UPDATE runs SET fence = 5 WHERE run_id = :r", "fence changes only"),
    ("UPDATE runs SET status = 'SUCCEEDED' WHERE run_id = :r", "illegal run status transition"),
    ("UPDATE runs SET lease_owner = 'x' WHERE run_id = :r", "lease if and only if"),
])
def test_db_rejects_illegal_updates_of_queued_runs(store: DistributedStore, sql: str, message: str) -> None:
    run = store.create_run("t")
    with pytest.raises(sqlite3.IntegrityError, match=message), store.write() as conn:
        conn.execute(sql, {"r": run.run_id})


@pytest.mark.parametrize("sql, message", [
    ("UPDATE runs SET status = 'SUCCEEDED' WHERE run_id = :r", "lease if and only if"),  # lease left behind
    ("UPDATE runs SET lease_owner = 'thief' WHERE run_id = :r", "cannot change owner"),
    ("UPDATE runs SET fence = fence - 1 WHERE run_id = :r", "fence changes only"),
    ("UPDATE runs SET fence = fence + 1 WHERE run_id = :r", "fence changes only"),
    ("UPDATE runs SET failures = -1 WHERE run_id = :r", "cannot decrease|CHECK constraint"),
])
def test_db_rejects_illegal_updates_of_running_runs(store: DistributedStore, sql: str, message: str) -> None:
    run = store.create_run("t")
    store.claim(run.run_id, "w1", lease_ttl=TTL)
    with pytest.raises(sqlite3.IntegrityError, match=message), store.write() as conn:
        conn.execute(sql, {"r": run.run_id})


def test_db_rejects_decreasing_failures_and_bad_inserts(store: DistributedStore, clock: FakeClock) -> None:
    run = store.create_run("t")
    store.release(store.claim(run.run_id, "w1", lease_ttl=TTL), reason="503", failed=True)
    with pytest.raises(sqlite3.IntegrityError, match="cannot decrease"), store.write() as conn:
        conn.execute("UPDATE runs SET failures = 0 WHERE run_id = ?", (run.run_id,))
    with pytest.raises(sqlite3.IntegrityError, match="start QUEUED"), store.write() as conn:
        conn.execute("INSERT INTO runs(run_id, task, user_id, status, created_at, updated_at, fence) "
                     "VALUES ('run-x', 't', 'u', 'QUEUED', 'a', 'a', 3)")


def test_v1_unleased_claim_cannot_run_against_a_v2_database(store: DistributedStore) -> None:
    """v1's claim (transition_run QUEUED -> RUNNING without a lease) is refused twice over: by
    DistributedStore (Phase 2) and, should v1's own code run, by the database trigger."""
    run = store.create_run("t")
    with pytest.raises(IllegalTransition, match="claim"):
        store.transition_run(run.run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)
    with pytest.raises(sqlite3.IntegrityError, match="lease if and only if|advance the fence"):
        Store.transition_run(store, run.run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)  # v1's method
    assert store.lease_info(run.run_id).status is RunStatus.QUEUED


# ------------------------------------------------------------------ workers

def test_heartbeat_upserts_and_worker_state_only_moves_forward(store: DistributedStore, clock: FakeClock) -> None:
    w = store.heartbeat("w1", state="STARTING", capacity=3, active_runs=0)
    clock.advance(seconds=5)
    w2 = store.heartbeat("w1", state="ACTIVE", capacity=3, active_runs=2)
    assert (w2.state, w2.active_runs, w2.started_at) == ("ACTIVE", 2, w.started_at)
    assert w2.last_heartbeat_at > w.last_heartbeat_at
    store.heartbeat("w1", state="DRAINING", capacity=3, active_runs=1)
    with pytest.raises(sqlite3.IntegrityError, match="illegal worker state"):
        store.heartbeat("w1", state="ACTIVE", capacity=3, active_runs=1)
    with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
        store.heartbeat("w2", state="ACTIVE", capacity=1, active_runs=2)
    with pytest.raises(ValueError):
        store.heartbeat("w3", state="ZOMBIE", capacity=1, active_runs=0)
    assert [w.worker_id for w in store.list_workers()] == ["w1"]


# ------------------------------------------------------------------ added after mutation checks

def test_stale_lease_of_the_same_worker_is_rejected(store: DistributedStore, clock: FakeClock) -> None:
    """The fence, not the worker id, identifies a claim: a worker that re-claims a run after
    losing it cannot use its old lease (e.g. a restarted worker that reuses its id)."""
    run = store.create_run("t")
    old = store.claim(run.run_id, "w1", lease_ttl=TTL)
    clock.advance(seconds=TTL + 10)
    store.reclaim_expired(skew=5)
    clock.advance(seconds=10)
    new = store.claim(run.run_id, "w1", lease_ttl=TTL)
    assert (old.worker_id, new.worker_id, new.fence) == ("w1", "w1", 2)
    with pytest.raises(LeaseLost):
        store.finish(old, RunStatus.SUCCEEDED)
    with pytest.raises(LeaseLost):
        store.renew(old, lease_ttl=TTL)
    with holding(old), pytest.raises(LeaseLost):
        add_effect(store, run.run_id)
    assert effect_rows(store) == 0
    assert store.finish(new, RunStatus.SUCCEEDED).status is RunStatus.SUCCEEDED


def test_lease_with_current_fence_but_wrong_owner_is_rejected(store: DistributedStore) -> None:
    from aegis.distributed.store import Lease

    run = store.create_run("t")
    real = store.claim(run.run_id, "w1", lease_ttl=TTL)
    forged = Lease(run.run_id, "w2", real.fence, real.expires_at)
    with pytest.raises(LeaseLost):
        store.finish(forged, RunStatus.SUCCEEDED)
    with holding(forged), pytest.raises(LeaseLost):
        add_effect(store, run.run_id)
    assert store.lease_info(run.run_id).lease_owner == "w1"


def test_claim_of_a_specific_run_respects_backoff(store: DistributedStore, clock: FakeClock) -> None:
    run = store.create_run("t")
    store.release(store.claim(run.run_id, "w1", lease_ttl=TTL), reason="503", failed=True)
    assert store.claim(run.run_id, "w1", lease_ttl=TTL) is None  # an early wake-up does not bypass not_before
    clock.advance(seconds=5)
    assert store.claim(run.run_id, "w1", lease_ttl=TTL).fence == 2
