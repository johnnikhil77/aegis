"""Phase 3: run-level retry, cancellation, graceful drain, wake-up hints, orphaned claims and
shared model pacing (docs/v2/implementation-roadmap.md, Phase 3)."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from pathlib import Path
from typing import Any

import pytest
from google.adk.errors import StaleSessionError
from google.genai import errors as genai_errors

from aegis.cli import EXIT_OK, EXIT_USAGE, main
from aegis.distributed.errors import FAILURE_NON_RETRYABLE, is_retryable
from aegis.distributed.faults import FaultPlan, FaultRule
from aegis.distributed.pacing import SharedRequestPacer, interval_from_env, resolve_shared_model
from aegis.distributed.store import (
    FAILURE_ATTEMPTS_EXHAUSTED,
    DistributedStore,
    LeaseLost,
    RunRetryPolicy,
    holding,
)
from aegis.models import ScriptedLlm
from aegis.store import ApprovalStatus, IllegalTransition, RunStatus
from aegis.tools.demo_ops import DEMO_SCHEMA
import pgtest
from harness_v2 import V2Harness, note_scripts, rescue_scripts

TTL = 30.0


def server_error(code: int = 503) -> genai_errors.APIError:
    return genai_errors.ServerError(code, {"error": {"code": code, "message": "busy", "status": "UNAVAILABLE"}})


def client_error(code: int, details: list | None = None) -> genai_errors.APIError:
    body: dict[str, Any] = {"code": code, "message": "no", "status": "X"}
    if details is not None:
        body["details"] = details
    return genai_errors.ClientError(code, {"error": body})


@pytest.fixture()
def store(tmp_path: Path) -> DistributedStore:
    return pgtest.make_store(tmp_path / "aegis.db",
                            retry=RunRetryPolicy(max_failures=3, base_delay=5, max_delay=60, jitter=0))


# ------------------------------------------------------------------ error classification
def test_error_classification() -> None:
    daily = [{"@type": "type.googleapis.com/google.rpc.QuotaFailure",
              "violations": [{"quotaId": "GenerateRequestsPerDayPerProjectPerModel-FreeTier"}]}]
    assert is_retryable(server_error(503)) and is_retryable(server_error(500))
    assert is_retryable(client_error(429))
    assert not is_retryable(client_error(429, daily))  # a per-day quota will not clear by retrying
    assert not is_retryable(client_error(400)) and not is_retryable(client_error(403))
    assert is_retryable(StaleSessionError("stale"))
    assert is_retryable(sqlite3.OperationalError("database is locked"))
    assert is_retryable(ConnectionResetError()) and is_retryable(TimeoutError())
    assert not is_retryable(ValueError("bug")) and not is_retryable(None)
    assert not is_retryable(LeaseLost("someone else's run now"))
    for cause, expected in ((sqlite3.OperationalError("locked"), True), (server_error(503), True), (ValueError("bug"), False),
                            (LeaseLost("not ours"), False)):
        wrapped = RuntimeError("Error in plugin 'aegis_audit'")  # as ADK does with a plugin's exception
        wrapped.__cause__ = cause
        assert is_retryable(wrapped) is expected
    assert not is_retryable(RuntimeError("no cause"))


@pytest.mark.parametrize(("error", "status"), [(sqlite3.OperationalError("connection lost"), RunStatus.SUCCEEDED),
                                               (ValueError("bug"), RunStatus.FAILED)])
@pytest.mark.parametrize("event", ["policy.allowed", "agent.transfer"])
def test_an_outage_during_an_audit_write_is_retried(tmp_path: Path, monkeypatch, event: str, error: Exception,
                                                    status: RunStatus) -> None:
    """The audit plugin writes before and after each tool call, and ADK wraps what it raises."""
    from aegis.distributed.store import DistributedStore

    h, broken, append = V2Harness(tmp_path, note_scripts()), [], DistributedStore.append_audit

    def flaky(self, event_type: str, **kw):
        if event_type == event and not broken:
            broken.append(kw.get("tool_name"))
            raise error
        return append(self, event_type, **kw)

    monkeypatch.setattr(DistributedStore, "append_audit", flaky)
    run_id = h.store.create_run("x").run_id
    deadline = time.monotonic() + 30
    while h.store.get_run(run_id).status is RunStatus.QUEUED and time.monotonic() < deadline:
        h.drain()  # returns while the retry is still backing off
        time.sleep(0.05)
    assert broken and h.store.get_run(run_id).status is status
    if status is RunStatus.SUCCEEDED:
        assert h.store.lease_info(run_id).failures == 1 and len(h.notes(run_id)) == 1
        assert h.store.verify_audit().ok


def test_fail_retries_retryable_errors_with_backoff(store: DistributedStore) -> None:
    run_id = store.create_run("t").run_id
    lease = store.claim(run_id, "w", lease_ttl=TTL)
    out = store.fail(lease, error="503 busy", exc=server_error())
    info = store.lease_info(run_id)
    assert out.status is RunStatus.QUEUED and info.failures == 1 and info.not_before is not None
    assert store.claim(run_id, "w", lease_ttl=TTL) is None  # backing off
    assert store.list_audit(run_id=run_id)[-1].event_type == "run.released"


def test_fail_dead_letters_when_the_budget_is_spent(tmp_path: Path) -> None:
    s = pgtest.make_store(tmp_path / "a.db", retry=RunRetryPolicy(max_failures=1, base_delay=0, max_delay=0))
    run_id = s.create_run("t").run_id
    out = s.fail(s.claim(run_id, "w", lease_ttl=TTL), error="503", exc=server_error())
    assert out.status is RunStatus.FAILED
    assert s.lease_info(run_id).failure_kind == FAILURE_ATTEMPTS_EXHAUSTED


def test_fail_non_retryable_fails_at_once(store: DistributedStore) -> None:
    run_id = store.create_run("t").run_id
    out = store.fail(store.claim(run_id, "w", lease_ttl=TTL), error="bad request", exc=client_error(400))
    info = store.lease_info(run_id)
    assert out.status is RunStatus.FAILED and info.failure_kind == FAILURE_NON_RETRYABLE and info.failures == 0


def test_v1_failure_path_uses_the_exception_being_handled(store: DistributedStore) -> None:
    """v1's runtime calls transition_run(FAILED) inside its except block: that exception decides."""
    run_id = store.create_run("t").run_id
    lease = store.claim(run_id, "w", lease_ttl=TTL)
    with holding(lease):
        try:
            raise server_error()
        except Exception:
            out = store.transition_run(run_id, RunStatus.FAILED, error="ServerError: busy")
    assert out.status is RunStatus.QUEUED and store.lease_info(run_id).failures == 1


# ------------------------------------------------------------------ cancellation (store)
def test_cancel_queued_run(store: DistributedStore) -> None:
    run_id = store.create_run("t").run_id
    out = store.request_cancel(run_id, by="alice")
    assert out.status is RunStatus.CANCELLED and out.finished_at is not None
    assert store.claim(run_id, "w", lease_ttl=TTL) is None
    with pytest.raises(IllegalTransition, match="already CANCELLED"):
        store.request_cancel(run_id, by="alice")


def test_cancel_running_run_is_a_request_the_owner_completes(store: DistributedStore) -> None:
    run_id = store.create_run("t").run_id
    lease = store.claim(run_id, "w", lease_ttl=TTL)
    assert store.request_cancel(run_id, by="alice").status is RunStatus.RUNNING
    store.request_cancel(run_id, by="bob")  # repeated: no-op
    assert store.list_audit(run_id=run_id)[-1].event_type == "run.cancel_requested"
    assert sum(e.event_type == "run.cancel_requested" for e in store.list_audit(run_id=run_id)) == 1
    renewed = store.renew(lease, lease_ttl=TTL)
    assert renewed.cancel_requested
    # The owner's abort ends the stretch as TIMED_OUT/FAILED/parked; a requested cancel wins.
    out = store.finish(renewed.lease, RunStatus.TIMED_OUT, error="aborted")
    assert out.status is RunStatus.CANCELLED
    assert store.list_audit(run_id=run_id)[-1].detail["requested_by"] == "alice"


def test_work_that_finished_stays_succeeded_despite_a_late_cancel(store: DistributedStore) -> None:
    run_id = store.create_run("t").run_id
    lease = store.claim(run_id, "w", lease_ttl=TTL)
    store.request_cancel(run_id, by="alice")
    assert store.finish(lease, RunStatus.SUCCEEDED, result_text="done").status is RunStatus.SUCCEEDED


def test_cancel_wins_over_a_shutdown_release_and_over_reclaim(store: DistributedStore) -> None:
    a = store.create_run("a").run_id
    lease = store.claim(a, "w", lease_ttl=TTL)
    store.request_cancel(a, by="alice")
    assert store.release(lease, reason="shutdown", failed=False).status is RunStatus.CANCELLED

    b = store.create_run("b").run_id
    store.claim(b, "dead", lease_ttl=0.05)
    store.request_cancel(b, by="alice")
    time.sleep(0.15)
    reclaimed = store.reclaim_expired(skew=0)
    assert [(r.run_id, r.status) for r in reclaimed] == [(b, RunStatus.CANCELLED)]
    assert store.lease_info(b).failures == 0  # a cancelled run is not a failed one


def test_cancel_parked_run_expires_its_approvals(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, rescue_scripts())
    run_id = h.store.create_run("rescue").run_id
    h.drain()
    assert h.store.get_run(run_id).status is RunStatus.AWAITING_APPROVAL
    (approval,) = h.store.list_approvals(run_id=run_id)
    out = h.store.request_cancel(run_id, by="alice")
    assert out.status is RunStatus.CANCELLED
    assert h.store.get_approval(approval.approval_id).status is ApprovalStatus.EXPIRED
    from aegis.store import ApprovalError
    with pytest.raises(ApprovalError):  # F17: a decision after the cancel changes nothing
        h.rt.decide(approval.approval_id, approve=True, decided_by="bob")
    assert h.store.get_run(run_id).status is RunStatus.CANCELLED
    assert h.drain("B").claimed == 0
    assert h.interventions() == []
    assert h.store.verify_audit_chain()[0]


# ------------------------------------------------------------------ wake-ups, orphans, pacing (store)
def test_wakeups_are_published_and_read_once(store: DistributedStore) -> None:
    old = store.create_run("old").run_id
    sub = store.wakeups.subscribe()  # sees only hints published from now on
    assert sub.poll() == []
    new = store.create_run("new").run_id
    store.wakeups.publish(new)  # duplicate hint
    hints = sub.poll()
    assert set(hints) == {new} and old not in hints
    assert sub.poll() == []


def test_due_wakeups_cover_lost_hints_and_retries_that_became_due(tmp_path: Path) -> None:
    s = pgtest.make_store(tmp_path / "a.db", retry=RunRetryPolicy(base_delay=0.3, max_delay=0.3, jitter=0))
    lost = s.create_run("hint lost").run_id
    with s.write() as conn:
        conn.execute("DELETE FROM wakeups")
    retry = s.create_run("retry").run_id
    s.release(s.claim(retry, "w", lease_ttl=TTL), reason="503", failed=True)
    assert s.due_for_wakeup(stale_after=60) == [lost]  # the retry is still backing off
    time.sleep(0.4)
    assert set(s.due_for_wakeup(stale_after=60)) == {lost, retry}
    assert s.republish_due_wakeups(stale_after=60) == 2
    assert s.due_for_wakeup(stale_after=60) == []


def test_leases_held_by(store: DistributedStore) -> None:
    run_id = store.create_run("t").run_id
    lease = store.claim(run_id, "w", lease_ttl=TTL)
    assert store.leases_held_by("w") == [lease]
    assert store.leases_held_by("other") == []


def test_shared_pacing_spaces_reservations_across_store_handles(tmp_path: Path) -> None:
    a = pgtest.make_store(tmp_path / "a.db")
    b = pgtest.make_store(tmp_path / "a.db")  # another process's connection to the same database
    waits = [a.reserve_request_slot("model:m", interval=0.5), b.reserve_request_slot("model:m", interval=0.5),
             a.reserve_request_slot("model:m", interval=0.5)]
    assert waits[0] == 0
    assert 0.4 < waits[1] <= 0.5 and 0.9 < waits[2] <= 1.0
    assert b.reserve_request_slot("model:other", interval=0.5) == 0  # keys are independent


def test_shared_pacer_waits(tmp_path: Path) -> None:
    s = pgtest.make_store(tmp_path / "a.db")
    p1, p2 = SharedRequestPacer(s, "model:m", 0.3), SharedRequestPacer(s, "model:m", 0.3)

    async def go() -> float:
        start = time.monotonic()
        await p1.wait()
        await p2.wait()
        await p1.wait()
        return time.monotonic() - start

    assert 0.55 < asyncio.run(go()) < 1.5


def test_resolve_shared_model(tmp_path: Path) -> None:
    s = pgtest.make_store(tmp_path / "a.db")
    env = {"GOOGLE_API_KEY": "placeholder-for-a-unit-test", "AEGIS_MODEL": "gemini-test-model"}
    model = resolve_shared_model(s, env=env, min_request_interval=4)("coordinator")
    assert isinstance(model.pacer, SharedRequestPacer) and model.pacer.key == "model:gemini-test-model"
    assert resolve_shared_model(s, env=env, min_request_interval=0)("coordinator").pacer is None
    assert interval_from_env({"AEGIS_MIN_REQUEST_INTERVAL": "4"}) == 4.0
    assert interval_from_env({}) == 0.0


@pytest.mark.sqlite_only("PostgreSQL databases start with every table")
def test_tables_added_after_v2_are_created_on_open(tmp_path: Path) -> None:
    s = pgtest.make_store(tmp_path / "a.db")
    with s.write() as conn:
        conn.execute("DROP TABLE rate_buckets")
    s2 = pgtest.make_store(tmp_path / "a.db")
    assert s2.reserve_request_slot("k", interval=1) == 0
    assert s2.schema_version() == 2


# ------------------------------------------------------------------ worker behaviour
async def wait_for_status(h: V2Harness, run_id: str, status: RunStatus, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while h.store.lease_info(run_id).status is not status:
        assert time.monotonic() < deadline, f"{run_id} never reached {status}"
        await asyncio.sleep(0.02)


async def wait_for_owner(h: V2Harness, run_id: str, owner: str, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while h.store.lease_info(run_id).lease_owner != owner:
        assert time.monotonic() < deadline, f"{owner} never claimed {run_id}"
        await asyncio.sleep(0.02)


class FlakyLlm(ScriptedLlm):
    """Raises the next exception from ``plan["errors"]`` (shared by every agent) before replying."""

    plan: Any = None

    async def generate_content_async(self, llm_request, stream: bool = False):
        if self.plan["errors"]:
            raise self.plan["errors"].pop(0)
        async for response in super().generate_content_async(llm_request, stream):
            yield response


def flaky(h: V2Harness, errors: list[BaseException]):
    plan = {"errors": list(errors)}

    def factory(name: str) -> ScriptedLlm:
        return FlakyLlm(steps=list(h.scripts.get(name, [])), final_text=f"{name}: done", plan=plan)
    return factory, plan


def test_model_overload_is_retried_by_another_attempt(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    model, _ = flaky(h, [server_error(503)])
    run_id = h.store.create_run("note").run_id
    stats = asyncio.run(h.worker("A", model=model).run(idle_exit=1.0))
    info = h.store.lease_info(run_id)
    assert info.status is RunStatus.SUCCEEDED and info.failures == 1 and info.fence == 2
    assert stats.outcomes == {"QUEUED": 1, "SUCCEEDED": 1}
    assert len(h.notes(run_id)) == 1


def test_persistent_overload_is_dead_lettered(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts(), max_failures=2)
    model, _ = flaky(h, [server_error(503) for _ in range(5)])
    run_id = h.store.create_run("note", max_failures=2).run_id
    asyncio.run(h.worker("A", model=model).run(idle_exit=1.0))
    info = h.store.lease_info(run_id)
    assert info.status is RunStatus.FAILED and info.failure_kind == FAILURE_ATTEMPTS_EXHAUSTED


def test_bad_request_fails_without_retry(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    model, plan = flaky(h, [client_error(400), server_error(503)])
    run_id = h.store.create_run("note").run_id
    asyncio.run(h.worker("A", model=model).run(idle_exit=0.5))
    info = h.store.lease_info(run_id)
    assert info.status is RunStatus.FAILED and info.failure_kind == FAILURE_NON_RETRYABLE
    assert info.fence == 1 and len(plan["errors"]) == 1  # one attempt only


def test_cancel_stops_a_running_run(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id

    async def go():
        task = asyncio.create_task(h.worker("A", model=h.slow_model(20.0), abort_grace=2.0).drain())
        await wait_for_status(h, run_id, RunStatus.RUNNING)
        asked = time.monotonic()
        h.store.request_cancel(run_id, by="alice")
        stats = await task
        return stats, time.monotonic() - asked

    stats, took = asyncio.run(go())
    assert stats.outcomes == {"CANCELLED": 1}
    assert took < 5  # renew every 0.5 s, then ADK's abort (or abort_grace)
    assert h.store.get_run(run_id).status is RunStatus.CANCELLED
    assert h.notes(run_id) == []
    events = h.events(run_id)
    assert "run.cancel_requested" in events and events[-1] == "run.cancelled"


def test_graceful_stop_lets_a_short_run_finish(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id

    async def go():
        stop = asyncio.Event()
        task = asyncio.create_task(h.worker("A", model=h.slow_model(1.0), drain_budget=10).run(stop))
        await wait_for_status(h, run_id, RunStatus.RUNNING)
        stop.set()
        return await task

    stats = asyncio.run(go())
    assert stats.outcomes == {"SUCCEEDED": 1}
    assert h.store.get_run(run_id).status is RunStatus.SUCCEEDED


def test_graceful_stop_releases_what_does_not_finish_in_budget(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id

    async def go():
        stop = asyncio.Event()
        task = asyncio.create_task(h.worker("A", model=h.slow_model(20.0), drain_budget=0.5).run(stop))
        await wait_for_status(h, run_id, RunStatus.RUNNING)
        stop.set()
        started = time.monotonic()
        stats = await task
        return stats, time.monotonic() - started

    stats, took = asyncio.run(go())
    info = h.store.lease_info(run_id)
    assert stats.outcomes == {"RELEASED": 1} and took < 3
    assert info.status is RunStatus.QUEUED and info.failures == 0 and info.not_before is None


def test_force_stop_skips_the_drain_budget(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id

    async def go():
        stop = asyncio.Event()
        worker = h.worker("A", model=h.slow_model(20.0), drain_budget=60)
        task = asyncio.create_task(worker.run(stop))
        await wait_for_status(h, run_id, RunStatus.RUNNING)
        stop.set()
        await asyncio.sleep(0.3)
        worker.force_stop()
        started = time.monotonic()
        stats = await task
        return stats, time.monotonic() - started

    stats, took = asyncio.run(go())
    assert stats.outcomes == {"RELEASED": 1} and took < 3


def test_idle_worker_claims_on_a_wakeup_hint(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())

    async def go():
        stop = asyncio.Event()
        # The backstop poll and the reaper's re-publishing would take a minute: only the hint can wake B.
        worker = h.worker("B", poll_interval=60.0, reap_interval=60.0)
        task = asyncio.create_task(worker.run(stop))
        await asyncio.sleep(1.0)  # idle, past its first poll
        other = pgtest.make_store(tmp_path / "aegis.db", extra_schema=[DEMO_SCHEMA])  # e.g. `aegis run --queue-only`
        run_id = other.create_run("note").run_id
        for _ in range(200):
            if h.store.get_run(run_id).status is RunStatus.SUCCEEDED:
                break
            await asyncio.sleep(0.05)
        stop.set()
        return run_id, await task

    run_id, stats = asyncio.run(go())
    run = h.store.get_run(run_id)
    assert run.status is RunStatus.SUCCEEDED, (run.error, h.events(run_id))
    assert stats.hinted_claims >= 1


def test_claim_whose_result_was_lost_is_adopted(tmp_path: Path) -> None:
    """F10: the claim committed, then the worker saw an error. Its reaper finds the lease and drives the run."""
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id
    plan = FaultPlan([FaultRule("after_claim_commit", "store_error")], crash_mode="raise")
    stats = asyncio.run(h.worker("A", fault_plan=plan).run(idle_exit=1.5))
    info = h.store.lease_info(run_id)
    assert stats.adopted == 1 and info.status is RunStatus.SUCCEEDED
    assert info.fence == 1 and info.failures == 0  # no second claim, nothing counted
    assert len(h.notes(run_id)) == 1


def test_crash_after_the_final_commit_leaves_nothing_to_redo(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id
    plan = FaultPlan([FaultRule("after_transition_commit", "crash")], crash_mode="raise")
    stats = asyncio.run(h.worker("A", fault_plan=plan).drain())
    assert stats.outcomes == {"CRASHED": 1}
    assert h.store.get_run(run_id).status is RunStatus.SUCCEEDED
    assert h.drain("B").claimed == 0
    assert len(h.notes(run_id)) == 1 and h.store.lease_info(run_id).fence == 1


# ------------------------------------------------------------------ CLI and API
def cli(var: Path, *argv: str, capsys) -> tuple[int, str]:
    with pgtest.cli_env(var / "aegis.db"):
        code = main(["--var-dir", str(var), *argv])
    return code, capsys.readouterr().out


def test_cli_cancel(tmp_path: Path, capsys, monkeypatch) -> None:
    monkeypatch.setenv("AEGIS_MODEL", "scripted:demo/rescue_script.yaml")
    var = tmp_path / "var"
    assert cli(var, "seed", capsys=capsys)[0] == EXIT_OK
    assert cli(var, "migrate", "--to", "2", capsys=capsys)[0] == (EXIT_USAGE if pgtest.active() else EXIT_OK)
    run_id = pgtest.make_store(var / "aegis.db", extra_schema=[DEMO_SCHEMA]).create_run("x").run_id
    code, out = cli(var, "cancel", run_id, "--by", "alice", capsys=capsys)
    assert code == EXIT_OK and "CANCELLED" in out
    assert cli(var, "cancel", run_id, capsys=capsys)[0] == EXIT_USAGE  # already cancelled
    assert cli(var, "cancel", "run-missing", capsys=capsys)[0] == EXIT_USAGE


@pytest.mark.sqlite_only("v1 databases are SQLite files")
def test_cli_cancel_needs_v2(tmp_path: Path, capsys, monkeypatch) -> None:
    monkeypatch.setenv("AEGIS_MODEL", "scripted:demo/rescue_script.yaml")
    var = tmp_path / "var"
    cli(var, "seed", capsys=capsys)
    assert cli(var, "cancel", "run-x", capsys=capsys)[0] == EXIT_USAGE


def test_api_cancel(tmp_path: Path) -> None:
    from fastapi.testclient import TestClient

    from aegis.distributed.api import create_distributed_app

    h = V2Harness(tmp_path, note_scripts())
    queued = h.store.create_run("q").run_id
    running = h.store.create_run("r").run_id
    h.store.claim(running, "w", lease_ttl=TTL)
    client = TestClient(create_distributed_app(h.rt, None, run_worker_in_background=False),
                        base_url="http://127.0.0.1")
    headers = {"x-aegis-request": "1"}
    r = client.post(f"/api/runs/{queued}/cancel", json={"cancelled_by": "alice"}, headers=headers)
    assert r.status_code == 200 and r.json() == {"run_id": queued, "status": "CANCELLED", "cancel_requested": False}
    r = client.post(f"/api/runs/{running}/cancel", json={}, headers=headers)
    assert r.status_code == 200 and r.json()["cancel_requested"] is True
    with h.store.read() as conn:
        by = conn.execute("SELECT cancel_requested_by FROM runs WHERE run_id = ?", (running,)).fetchone()[0]
    assert by == "api:local"
    assert client.post(f"/api/runs/{queued}/cancel", json={}, headers=headers).status_code == 409
    assert client.post("/api/runs/run-nope/cancel", json={}, headers=headers).status_code == 404
    assert client.post(f"/api/runs/{running}/cancel", json={}).status_code == 403  # CSRF header (v1 guard)
    assert client.post(f"/api/runs/{running}/cancel", json={"cancelled_by": "a b"}, headers=headers).status_code == 422


def test_json_summary_reports_phase3_counters(tmp_path: Path) -> None:
    from harness_v2 import finish

    h = V2Harness(tmp_path, note_scripts())
    h.store.create_run("note")
    code, summary, _ = finish(h.spawn_worker("P", idle_exit=1.0))
    # Under load a cold start can outlast the 3 s test lease: then LEASE_LOST, hand back, retry.
    assert code == 0 and summary["outcomes"].get("SUCCEEDED") == 1, summary
    assert {"adopted", "hinted_claims"} <= set(summary)
    assert json.dumps(summary)


def test_signal_drains_a_worker_process(tmp_path: Path) -> None:
    """SIGTERM / CTRL_BREAK: the worker drains, hands back what it holds without counting a
    failure, and exits 0; a second worker finishes every run with exactly one effect."""
    from harness_v2 import finish, graceful_stop

    h = V2Harness(tmp_path, note_scripts())
    run_ids = [h.store.create_run(f"note {i}").run_id for i in range(3)]
    plan = {"faults": [{"point": "before_effect_commit", "action": "hang", "seconds": 4, "times": 1}]}
    proc = h.spawn_worker("P", fault_plan=plan, idle_exit=None, drain_budget=0)
    deadline = time.monotonic() + 60
    while not any(h.store.lease_info(r).status is RunStatus.RUNNING for r in run_ids):
        assert time.monotonic() < deadline and proc.poll() is None
        time.sleep(0.05)
    time.sleep(1.0)  # inside the hang
    graceful_stop(proc)
    code, summary, err = finish(proc, timeout=60)
    assert code == 0, err[-2000:]
    # With no --idle-exit, only the handled signal ends the process with 0 (an unhandled
    # Ctrl+Break or a kill exits non-zero), and a clean shutdown leaves nothing RUNNING.
    assert summary is not None and summary["worker_id"] == "P"
    assert set(summary["outcomes"]) <= {"SUCCEEDED", "RELEASED"}, summary
    for r in run_ids:
        info = h.store.lease_info(r)
        assert info.lease_owner is None and info.failures == 0, (r, info)
    h.drain("B")
    for r in run_ids:
        assert h.store.get_run(r).status is RunStatus.SUCCEEDED
        assert len(h.notes(r)) == 1


def test_claim_next_skips_excluded_runs(store: DistributedStore) -> None:
    first = store.create_run("first").run_id
    second = store.create_run("second").run_id
    lease = store.claim_next("w", lease_ttl=TTL, exclude=[first])
    assert lease is not None and lease.run_id == second
    assert store.claim_next("w", lease_ttl=TTL, exclude=[first]) is None


def test_a_run_still_winding_down_is_not_claimed_again(tmp_path: Path) -> None:
    """A lost lease's task can outlive the loss (ADK cleanup). While it does, the same worker must
    not claim the run again: two tasks for one run would also hide one from the capacity count."""
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id

    async def go():
        worker = h.worker("A", model=h.slow_model(20.0), capacity=2)  # a free slot: only exclusion stops it
        task = asyncio.create_task(worker.drain())
        await wait_for_owner(h, run_id, "A")
        old = worker._tasks[run_id]
        info = h.store.lease_info(run_id)
        from aegis.distributed.store import Lease
        h.store.release(Lease(run_id, "A", info.fence, info.lease_expires_at), reason="taken", failed=False)
        # The run is QUEUED and claimable again, but A still has the old task: A must not take it.
        assert worker._fill() == 0
        assert worker._tasks[run_id] is old
        # Once the old task is gone A may claim it again (fence 2); cancel that attempt to finish fast.
        deadline = time.monotonic() + 30
        while h.store.lease_info(run_id).fence != 2:
            assert time.monotonic() < deadline and not task.done(), "A did not claim the run again"
            await asyncio.sleep(0.02)
        h.store.request_cancel(run_id, by="test")
        return await task

    stats = asyncio.run(go())
    assert stats.runs == [(run_id, 1, "LEASE_LOST"), (run_id, 2, "CANCELLED")]
    assert stats.max_active == 1


def test_a_lapsed_lease_keeps_its_slot_until_handed_back(tmp_path: Path) -> None:
    """The keeper finds its lease expired (the event loop stalled past it) and stops the run
    without writing. The worker itself hands the run back at once (fenced, one counted failure;
    its reaper is off, so nobody else could), and it never holds two leases with capacity 1."""
    h = V2Harness(tmp_path, note_scripts())
    first = h.store.create_run("first").run_id
    h.store.create_run("second")

    async def go():
        worker = h.worker("A", model=h.slow_model(20.0), capacity=1, reap_interval=60.0)
        task = asyncio.create_task(worker.run(idle_exit=None))
        await wait_for_owner(h, first, "A")
        time.sleep(3.2)  # a stall longer than the 3 s lease: the next renewal finds it expired
        deadline = time.monotonic() + 10
        while not any(e.event_type == "run.released" for e in h.store.list_audit(run_id=first)):
            with h.store.read() as conn:
                held = conn.execute("SELECT COUNT(*) FROM runs WHERE status = 'RUNNING' AND lease_owner = 'A'"
                                    ).fetchone()[0]
            assert held <= 1, "A holds two leases with capacity 1"
            assert time.monotonic() < deadline, "A never handed the lapsed run back"
            await asyncio.sleep(0.01)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        return worker

    import contextlib
    worker = asyncio.run(go())
    released = [e for e in h.store.list_audit(run_id=first) if e.event_type == "run.released"][0]
    assert released.actor == "A" and "lapsed" in released.detail["reason"]
    assert h.store.lease_info(first).failures >= 1
    assert worker.stats.max_active == 1

def test_a_revoked_lease_writes_nothing(store: DistributedStore) -> None:
    """After a worker gives a lease up (R4) its own process refuses session, audit and v1-path
    writes under it, even while the database still names it; handing the run back stays allowed."""
    run_id = store.create_run("t").run_id
    lease = store.claim(run_id, "w", lease_ttl=TTL)
    store.revoke(lease)
    with pytest.raises(LeaseLost, match="gave up"):
        store.check_lease(lease)
    with holding(lease):
        with pytest.raises(LeaseLost):
            store.append_audit("tool.call", actor="w", run_id=run_id)
        with pytest.raises(LeaseLost):
            store.transition_run(run_id, RunStatus.SUCCEEDED)
    assert store.lease_info(run_id).lease_owner == "w"
    assert store.release(lease, reason="handed back", failed=True).status is RunStatus.QUEUED


def test_an_expired_lease_cannot_append_to_the_session(store: DistributedStore) -> None:
    run_id = store.create_run("t").run_id
    lease = store.claim(run_id, "w", lease_ttl=0.05)
    time.sleep(0.1)
    with pytest.raises(LeaseLost, match="expired"):
        store.check_lease(lease)


def test_lease_lost_in_v1_failure_path_is_not_written_as_failed(store: DistributedStore) -> None:
    """v1's runtime reports any exception as FAILED. A LeaseLost (e.g. the session fence found the
    lease expired) must not become a FAILED written under a fence that still matches."""
    run_id = store.create_run("t").run_id
    lease = store.claim(run_id, "w", lease_ttl=TTL)
    with holding(lease):
        try:
            raise LeaseLost("lease expired")
        except LeaseLost:
            with pytest.raises(LeaseLost):
                store.transition_run(run_id, RunStatus.FAILED, error="LeaseLost: lease expired")
    assert store.lease_info(run_id).status is RunStatus.RUNNING


def test_a_stale_lease_holds_its_slot_while_the_hand_back_fails(tmp_path: Path) -> None:
    """If the store refuses the hand-back, the given-up lease still names the worker, so it keeps
    counting against capacity: a worker never holds more leases than its capacity (I12)."""
    h = V2Harness(tmp_path, note_scripts())
    first = h.store.create_run("first").run_id
    second = h.store.create_run("second").run_id

    async def go():
        worker = h.worker("A", model=h.slow_model(20.0), capacity=1, reap_interval=60.0)
        real_release = worker.store.release

        def failing_release(lease, **kw):
            if lease.run_id == first:
                raise sqlite3.OperationalError("database is locked")
            return real_release(lease, **kw)

        worker.store.release = failing_release  # type: ignore[method-assign]
        task = asyncio.create_task(worker.run(idle_exit=None))
        await wait_for_owner(h, first, "A")
        time.sleep(3.2)  # past the 3 s lease: the keeper gives it up
        deadline = time.monotonic() + 10
        while first not in worker._stale:
            assert time.monotonic() < deadline
            await asyncio.sleep(0.02)
        await asyncio.sleep(1.5)  # many ticks: settle keeps failing, claiming must not happen
        assert h.store.lease_info(second).status is RunStatus.QUEUED
        assert h.store.lease_info(first).lease_owner == "A"
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    import contextlib
    asyncio.run(go())
