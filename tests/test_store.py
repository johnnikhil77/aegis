"""Persistence-layer tests: invariants S4 (append-only audit) and S5 (read-only
reads), run/approval state machines, idempotent execution, Windows file locks,
and concurrent writers."""

from __future__ import annotations

import os
import sqlite3
import threading
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from aegis.store import (
    ApprovalError,
    ApprovalExpired,
    ApprovalStatus,
    IdempotencyConflict,
    IllegalTransition,
    NotFound,
    RunStatus,
    SCHEMA_VERSION,
    Store,
    StoreError,
    args_hash,
)


class FakeClock:
    def __init__(self) -> None:
        self.t = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.t

    def advance(self, **kw: float) -> None:
        self.t += timedelta(**kw)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(tmp_path: Path, clock: FakeClock) -> Store:
    return Store(tmp_path / "aegis.db", clock=clock)


def raw(store: Store) -> sqlite3.Connection:
    """A plain read-write connection, bypassing the Store API (attacker's view)."""
    conn = sqlite3.connect(store.path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    return conn


def running_run(store: Store) -> str:
    run = store.create_run("task")
    store.transition_run(run.run_id, RunStatus.RUNNING)
    return run.run_id


def approved(store: Store, run_id: str, args: dict, *, ttl: int = 600) -> str:
    a = store.create_approval(run_id=run_id, tool_name="reroute_cart", args=args,
                              function_call_id="fc-1", ttl_seconds=ttl)
    store.decide_approval(a.approval_id, approve=True, decided_by="human")
    return a.approval_id


# ---------------------------------------------------------------- schema
def test_schema_initialization_is_idempotent(tmp_path: Path, clock: FakeClock) -> None:
    s1 = Store(tmp_path / "x.db", clock=clock)
    s1.create_run("t")
    s2 = Store(tmp_path / "x.db", clock=clock)  # re-open: no errors, data intact
    assert s2.schema_version() == SCHEMA_VERSION
    assert len(s2.list_runs()) == 1


def test_wal_and_foreign_keys(store: Store) -> None:
    with closing(raw(store)) as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    with store.write() as conn:
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO approvals VALUES ('a','no-such-run','t','{}',?,'fc',NULL,'PENDING','x','y',NULL,NULL,NULL,NULL)",
                ("0" * 64,),
            )


def test_refuses_newer_schema(tmp_path: Path, clock: FakeClock) -> None:
    s = Store(tmp_path / "x.db", clock=clock)
    with closing(raw(s)) as conn:
        conn.execute("UPDATE schema_meta SET value = '999' WHERE key = 'schema_version'")
    with pytest.raises(StoreError, match="newer than this code"):
        Store(tmp_path / "x.db", clock=clock)


def test_extra_schema_hook(tmp_path: Path, clock: FakeClock) -> None:
    s = Store(tmp_path / "x.db", clock=clock,
              extra_schema=["CREATE TABLE IF NOT EXISTS carts (cart_id TEXT PRIMARY KEY) STRICT;"])
    with s.read() as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE name='carts'").fetchone()


# ---------------------------------------------------------------- S5 read-only
def test_s5_read_connection_cannot_write(store: Store) -> None:
    with store.read() as conn:
        with pytest.raises(sqlite3.OperationalError, match="readonly|read-only|query_only"):
            conn.execute("INSERT INTO schema_meta(key, value) VALUES ('x', 'y')")
        with pytest.raises(sqlite3.OperationalError):
            conn.execute("CREATE TABLE evil (x TEXT)")


# ---------------------------------------------------------------- S4 audit
def test_s4_audit_log_rejects_update_and_delete(store: Store) -> None:
    store.append_audit("test.event", actor="tester", detail={"k": "v"})
    with closing(raw(store)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("UPDATE audit_log SET actor = 'mallory'")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM audit_log")
    assert len(store.list_audit()) == 1


def test_audit_chain_verifies_and_detects_tampering(store: Store) -> None:
    for i in range(5):
        store.append_audit("e", actor="a", detail={"i": i})
    assert store.verify_audit_chain() == (True, None)
    # An attacker with file access drops the trigger and edits history.
    with closing(raw(store)) as conn:
        conn.execute("DROP TRIGGER audit_log_no_update")
        conn.execute("UPDATE audit_log SET detail_json = '{\"i\":99}' WHERE seq = 3")
    assert store.verify_audit_chain() == (False, 3)


def test_audit_chain_detects_deletion(store: Store) -> None:
    for i in range(4):
        store.append_audit("e", actor="a", detail={"i": i})
    with closing(raw(store)) as conn:
        conn.execute("DROP TRIGGER audit_log_no_delete")
        conn.execute("DELETE FROM audit_log WHERE seq = 2")
    assert store.verify_audit_chain() == (False, 3)


def test_audit_rejects_non_json_detail(store: Store) -> None:
    with pytest.raises(TypeError):
        store.append_audit("e", actor="a", detail={"obj": object()})
    assert store.list_audit() == []  # rolled back


# ---------------------------------------------------------------- runs
def test_run_lifecycle_and_audit(store: Store) -> None:
    run = store.create_run("Save CART-2026-0002")
    assert run.status is RunStatus.QUEUED and run.attempts == 0
    run = store.transition_run(run.run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)
    assert run.attempts == 1 and run.started_at is not None
    run = store.bind_session(run.run_id, session_id="s-1", invocation_id="e-1")
    run = store.transition_run(run.run_id, RunStatus.AWAITING_APPROVAL)
    run = store.transition_run(run.run_id, RunStatus.QUEUED)
    run = store.transition_run(run.run_id, RunStatus.RUNNING)
    assert run.attempts == 2
    run = store.transition_run(run.run_id, RunStatus.SUCCEEDED, result_text="done")
    assert run.finished_at is not None and run.result_text == "done"
    assert (run.session_id, run.invocation_id) == ("s-1", "e-1")
    events = [e.event_type for e in store.list_audit(run_id=run.run_id)]
    assert events[0] == "run.created" and events.count("run.transition") == 5


def test_illegal_run_transitions(store: Store) -> None:
    run = store.create_run("t")
    with pytest.raises(IllegalTransition):
        store.transition_run(run.run_id, RunStatus.SUCCEEDED)  # QUEUED -> SUCCEEDED
    store.transition_run(run.run_id, RunStatus.CANCELLED)
    with pytest.raises(IllegalTransition):
        store.transition_run(run.run_id, RunStatus.RUNNING)  # terminal


def test_compare_and_set_guard(store: Store) -> None:
    run = store.create_run("t")
    store.transition_run(run.run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)
    with pytest.raises(IllegalTransition, match="expected"):  # second worker loses the race
        store.transition_run(run.run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)


def test_terminal_run_frozen_at_db_level(store: Store) -> None:
    run = store.create_run("t")
    store.transition_run(run.run_id, RunStatus.CANCELLED)
    with closing(raw(store)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="terminal"):
            conn.execute("UPDATE runs SET status = 'RUNNING' WHERE run_id = ?", (run.run_id,))


def test_runs_to_recover(store: Store) -> None:
    rid = running_run(store)
    store.create_run("queued only")
    assert [r.run_id for r in store.runs_to_recover()] == [rid]


def test_not_found(store: Store) -> None:
    with pytest.raises(NotFound):
        store.get_run("nope")
    with pytest.raises(NotFound):
        store.get_approval("nope")


# ---------------------------------------------------------------- approvals
def test_approval_approve_flow(store: Store) -> None:
    rid = running_run(store)
    a = store.create_approval(run_id=rid, tool_name="reroute_cart", args={"cart_id": "C2"},
                              function_call_id="fc-1", confirmation_call_id="cc-1", ttl_seconds=60)
    assert a.status is ApprovalStatus.PENDING and a.args_hash == args_hash("reroute_cart", {"cart_id": "C2"})
    assert [x.approval_id for x in store.list_approvals(ApprovalStatus.PENDING)] == [a.approval_id]
    a = store.decide_approval(a.approval_id, approve=True, decided_by="human", reason="ok")
    assert a.status is ApprovalStatus.APPROVED and a.decided_by == "human"
    with pytest.raises(ApprovalError, match="not PENDING"):
        store.decide_approval(a.approval_id, approve=False, decided_by="human")


def test_approval_expires(store: Store, clock: FakeClock) -> None:
    rid = running_run(store)
    a = store.create_approval(run_id=rid, tool_name="t", args={}, function_call_id="fc", ttl_seconds=60)
    clock.advance(seconds=61)
    with pytest.raises(ApprovalExpired):
        store.decide_approval(a.approval_id, approve=True, decided_by="human")
    assert store.get_approval(a.approval_id).status is ApprovalStatus.EXPIRED  # persisted despite raise


def test_expire_stale_approvals(store: Store, clock: FakeClock) -> None:
    rid = running_run(store)
    store.create_approval(run_id=rid, tool_name="t", args={}, function_call_id="a", ttl_seconds=10)
    keep = store.create_approval(run_id=rid, tool_name="t", args={}, function_call_id="b", ttl_seconds=100)
    clock.advance(seconds=11)
    assert store.expire_stale_approvals() == 1
    assert store.get_approval(keep.approval_id).status is ApprovalStatus.PENDING


def test_approval_db_level_guards(store: Store) -> None:
    rid = running_run(store)
    a = store.create_approval(run_id=rid, tool_name="t", args={"x": 1}, function_call_id="fc", ttl_seconds=60)
    with closing(raw(store)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="illegal approval status transition"):
            conn.execute("UPDATE approvals SET status = 'CONSUMED' WHERE approval_id = ?", (a.approval_id,))
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            conn.execute("UPDATE approvals SET args_json = '{\"x\":2}' WHERE approval_id = ?", (a.approval_id,))
        with pytest.raises(sqlite3.IntegrityError, match="cannot be deleted"):
            conn.execute("DELETE FROM approvals")


# ---------------------------------------------------------------- execute_once
def _effect_counter(store: Store):
    with store.write() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS effects (n INTEGER) STRICT")
    calls = {"n": 0}

    def effect(conn: sqlite3.Connection) -> dict:
        calls["n"] += 1
        conn.execute("INSERT INTO effects VALUES (1)")
        return {"status": "RESCUED"}

    def committed() -> int:
        with store.read() as conn:
            return conn.execute("SELECT COUNT(*) FROM effects").fetchone()[0]

    return effect, calls, committed


def test_sensitive_execution_consumes_approval_once(store: Store) -> None:
    rid = running_run(store)
    args = {"cart_id": "C2"}
    apr = approved(store, rid, args)
    effect, calls, committed = _effect_counter(store)

    first = store.execute_once(apr, run_id=rid, tool_name="reroute_cart", args=args,
                               effect=effect, approval_id=apr, tier="SENSITIVE")
    assert first.replayed is False and first.result == {"status": "RESCUED"}
    assert store.get_approval(apr).status is ApprovalStatus.CONSUMED

    # Resume after a crash replays the same call: no second side effect.
    second = store.execute_once(apr, run_id=rid, tool_name="reroute_cart", args=args,
                                effect=effect, approval_id=apr, tier="SENSITIVE")
    assert second.replayed is True and second.result == first.result
    assert calls["n"] == 1 and committed() == 1
    assert [e.event_type for e in store.list_audit(run_id=rid)].count("tool.executed") == 1


def test_sensitive_execution_rejects_changed_args(store: Store) -> None:
    rid = running_run(store)
    apr = approved(store, rid, {"cart_id": "C2"})
    effect, calls, committed = _effect_counter(store)
    with pytest.raises(ApprovalError, match="does not match"):
        store.execute_once("k1", run_id=rid, tool_name="reroute_cart", args={"cart_id": "C9"},
                           effect=effect, approval_id=apr)
    assert calls["n"] == 0 and committed() == 0
    assert store.get_approval(apr).status is ApprovalStatus.APPROVED  # untouched, still usable


@pytest.mark.parametrize("decision", ["deny", "pending", "expired", "wrong_run"])
def test_sensitive_execution_requires_valid_approval(store: Store, clock: FakeClock, decision: str) -> None:
    rid = running_run(store)
    args = {"cart_id": "C2"}
    a = store.create_approval(run_id=rid, tool_name="reroute_cart", args=args,
                              function_call_id="fc", ttl_seconds=60)
    run_for_call = rid
    if decision == "deny":
        store.decide_approval(a.approval_id, approve=False, decided_by="human")
    elif decision == "expired":
        store.decide_approval(a.approval_id, approve=True, decided_by="human")
        clock.advance(seconds=61)
    elif decision == "wrong_run":
        store.decide_approval(a.approval_id, approve=True, decided_by="human")
        run_for_call = running_run(store)
    effect, calls, committed = _effect_counter(store)
    with pytest.raises(ApprovalError):
        store.execute_once("k", run_id=run_for_call, tool_name="reroute_cart", args=args,
                           effect=effect, approval_id=a.approval_id)
    assert calls["n"] == 0 and committed() == 0


def test_failed_effect_rolls_back_everything(store: Store) -> None:
    rid = running_run(store)
    args = {"cart_id": "C2"}
    apr = approved(store, rid, args)
    effect, calls, committed = _effect_counter(store)

    def boom(conn: sqlite3.Connection) -> dict:
        effect(conn)
        raise RuntimeError("tool crashed mid-transaction")

    with pytest.raises(RuntimeError):
        store.execute_once(apr, run_id=rid, tool_name="reroute_cart", args=args, effect=boom, approval_id=apr)
    assert committed() == 0
    assert store.get_approval(apr).status is ApprovalStatus.APPROVED  # retry is still possible
    retry = store.execute_once(apr, run_id=rid, tool_name="reroute_cart", args=args, effect=effect, approval_id=apr)
    assert retry.replayed is False and committed() == 1


def test_idempotency_key_conflict(store: Store) -> None:
    rid = running_run(store)
    store.execute_once("k", run_id=rid, tool_name="add_note", args={"t": "a"}, effect=lambda c: {"ok": 1})
    with pytest.raises(IdempotencyConflict):
        store.execute_once("k", run_id=rid, tool_name="add_note", args={"t": "b"}, effect=lambda c: {"ok": 1})


def test_tool_executions_append_only(store: Store) -> None:
    rid = running_run(store)
    store.execute_once("k", run_id=rid, tool_name="add_note", args={}, effect=lambda c: {"ok": 1})
    with closing(raw(store)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM tool_executions")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("UPDATE tool_executions SET result_json = '{}'")


# ---------------------------------------------------------------- platform / concurrency
def test_no_leaked_file_handles(tmp_path: Path, clock: FakeClock) -> None:
    """Regression (docs/spike-hour0.md #2): every connection is closed, so the
    files can be deleted on Windows immediately after use."""
    s = Store(tmp_path / "h.db", clock=clock)
    rid = running_run(s)
    apr = approved(s, rid, {"a": 1})
    s.execute_once(apr, run_id=rid, tool_name="reroute_cart", args={"a": 1}, effect=lambda c: {}, approval_id=apr)
    s.list_audit()
    s.verify_audit_chain()
    del s
    for f in tmp_path.iterdir():
        os.remove(f)  # PermissionError (WinError 32) if any handle leaked
    assert not any(tmp_path.iterdir())


def test_concurrent_writers_keep_audit_chain_intact(tmp_path: Path) -> None:
    s = Store(tmp_path / "c.db", busy_timeout_ms=30_000)
    errors: list[BaseException] = []

    def worker(n: int) -> None:
        try:
            for i in range(25):
                s.append_audit("concurrent", actor=f"w{n}", detail={"i": i})
        except BaseException as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors
    assert len(s.list_audit(limit=10_000)) == 150
    assert s.verify_audit_chain() == (True, None)


def test_rejects_naive_datetimes(tmp_path: Path) -> None:
    s = Store(tmp_path / "n.db", clock=lambda: datetime(2026, 1, 1))
    with pytest.raises(ValueError, match="naive"):
        s.create_run("t")
