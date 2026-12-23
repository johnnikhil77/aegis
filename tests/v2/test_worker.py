"""Phase 2: the worker, in-process (docs/v2/failure-recovery-design.md §6.2; real time, fast leases)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from google.adk.events import Event
from google.genai import types

from aegis.cli import EXIT_AWAITING, EXIT_OK, EXIT_USAGE, main
from aegis.distributed.api import create_distributed_app
from aegis.distributed.faults import (
    OPT_IN_ENV,
    FaultInjectionRefused,
    FaultPlan,
    FaultRule,
    load_fault_plan,
)
from aegis.distributed.store import FAILURE_ATTEMPTS_EXHAUSTED, LeaseLost, NoLease, RunRetryPolicy, holding
from aegis.distributed.worker import WorkerConfig
from aegis.policy import STATE_RUN_ID
from aegis.store import ApprovalStatus, IllegalTransition, RunStatus, Store
import pgtest
from harness_v2 import ROOT, V2Harness, note_scripts, rescue_scripts

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")


def crash_at(point: str, tool: str | None = None, **kw) -> FaultPlan:
    return FaultPlan([FaultRule(point, "crash", tool=tool, **kw)], crash_mode="raise")


def function_responses(h: V2Harness, run_id: str, name: str) -> list[dict]:
    async def go() -> list[dict]:
        run = h.store.get_run(run_id)
        s = await h.rt.session_service.get_session(app_name=h.rt.app.name, user_id=run.user_id,
                                                   session_id=run.session_id or run_id)
        return [dict(fr.response or {}) for ev in s.events for fr in ev.get_function_responses() if fr.name == name]
    return asyncio.run(go())


def park_and_approve(h: V2Harness) -> tuple[str, str]:
    run = h.store.create_run("rescue the VIP cart")
    h.drain("parker")
    assert h.store.get_run(run.run_id).status is RunStatus.AWAITING_APPROVAL
    [approval] = h.store.list_approvals(status=ApprovalStatus.PENDING, run_id=run.run_id)
    h.rt.decide(approval.approval_id, approve=True, decided_by="op")
    return run.run_id, approval.approval_id


# ------------------------------------------------------------------ happy paths

def test_worker_runs_a_write_run_to_success(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    run = h.store.create_run("add a note")
    stats = h.drain("w1")
    done = h.store.get_run(run.run_id)
    assert (done.status, done.result_text) == (RunStatus.SUCCEEDED, "Coordinator: note added.")
    assert stats.outcomes == {"SUCCEEDED": 1} and h.claims(run.run_id) == [("w1", 1)]
    assert len(h.notes(run.run_id)) == 1
    [fenced] = [e for e in h.store.list_audit(run_id=run.run_id) if e.event_type == "tool.fenced"]
    assert fenced.detail["fence"] == 1 and fenced.actor == "w1"  # I3 evidence, in the effect's transaction
    [w] = h.store.list_workers()
    assert (w.worker_id, w.state, w.active_runs) == ("w1", "STOPPED", 0)
    assert h.store.verify_audit_chain() == (True, None)


def test_parked_run_holds_no_lease_and_resumes_on_another_worker(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, rescue_scripts())
    run_id, approval_id = park_and_approve(h)
    info = h.store.lease_info(run_id)
    assert info.status is RunStatus.QUEUED and info.lease_owner is None  # parked runs held no lease (I11)
    h.drain("resumer")
    assert h.store.get_run(run_id).status is RunStatus.SUCCEEDED
    assert h.claims(run_id) == [("parker", 1), ("resumer", 2)]
    assert len(h.interventions()) == 1 and h.store.get_approval(approval_id).status is ApprovalStatus.CONSUMED


def test_several_workers_complete_every_run_exactly_once(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    runs = [h.store.create_run(f"note {i}").run_id for i in range(12)]

    async def go():
        return await asyncio.gather(*(h.worker(f"w{i}").run(idle_exit=0.5) for i in range(3)))

    stats = asyncio.run(go())
    assert sum(s.claimed for s in stats) == 12
    for run_id in runs:
        assert h.store.get_run(run_id).status is RunStatus.SUCCEEDED
        assert len(h.notes(run_id)) == 1 and [f for _, f in h.claims(run_id)] == [1]
    assert h.store.verify_audit_chain() == (True, None)


def test_worker_never_exceeds_capacity_or_global_max_running(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    runs = [h.store.create_run(f"note {i}").run_id for i in range(8)]
    seen: list[int] = []

    async def sample(done: asyncio.Event) -> None:
        while not done.is_set():
            with h.store.read() as conn:
                seen.append(conn.execute("SELECT COUNT(*) FROM runs WHERE status = 'RUNNING'").fetchone()[0])
            await asyncio.sleep(0.02)

    async def go():
        done = asyncio.Event()
        sampler = asyncio.create_task(sample(done))
        workers = [h.worker(f"w{i}", capacity=3, max_running=2, model=h.slow_model(0.2)) for i in range(2)]
        stats = await asyncio.gather(*(w.run(idle_exit=0.5) for w in workers))
        done.set()
        await sampler
        return stats

    stats = asyncio.run(go())
    assert all(s.max_active <= 3 for s in stats)  # per-worker capacity (I12)
    assert max(seen) <= 2 and max(seen) >= 1      # global max_running (I12)
    assert all(h.store.get_run(r).status is RunStatus.SUCCEEDED for r in runs)


def test_heartbeat_reports_a_live_worker_then_stopped(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())

    async def go():
        stop = asyncio.Event()
        task = asyncio.create_task(h.worker("hb").run(stop))
        await asyncio.sleep(1.0)
        live = h.store.live_workers(stale_after=2)
        stop.set()
        await task
        return live

    live = asyncio.run(go())
    assert [(w.worker_id, w.state) for w in live] == [("hb", "ACTIVE")]
    [w] = h.store.list_workers()
    assert w.state == "STOPPED" and h.store.live_workers(stale_after=2) == []


# ------------------------------------------------------------------ failures

@pytest.mark.parametrize("kind", ["WRITE", "SENSITIVE"])
def test_crash_after_effect_commit_replays_not_reexecutes(tmp_path: Path, kind: str) -> None:
    """F2: the worker dies after the effect committed but before ADK saved the function response.
    The next owner resumes; ADK re-dispatches the same call and execute_once replays it."""
    if kind == "WRITE":
        h = V2Harness(tmp_path, note_scripts())
        run_id, tool = h.store.create_run("note").run_id, "add_note"
    else:
        h = V2Harness(tmp_path, rescue_scripts())
        (run_id, approval_id), tool = park_and_approve(h), "reroute_cart"
    first = asyncio.run(h.worker("A", fault_plan=crash_at("after_effect_commit", tool)).drain())
    assert first.outcomes == {"CRASHED": 1}
    second = asyncio.run(h.worker("B").run(idle_exit=6))  # reclaims once A's lease lapses
    assert second.outcomes == {"SUCCEEDED": 1}
    assert h.store.get_run(run_id).status is RunStatus.SUCCEEDED
    assert len(h.executions(run_id)) == 1
    # Responses from the tool itself (ADK also stores a placeholder when it asks for confirmation).
    [response] = [r for r in function_responses(h, run_id, tool) if "replayed" in r]
    assert response["replayed"] is True  # B got the stored result, not a second execution
    assert h.session_function_calls(run_id).count(tool) == 1  # ADK did not re-sample the model
    assert h.store.lease_info(run_id).failures == 1
    if kind == "WRITE":
        assert len(h.notes(run_id)) == 1
    else:
        assert len(h.interventions()) == 1
        assert h.store.get_approval(approval_id).status is ApprovalStatus.CONSUMED
        assert h.events(run_id).count("tool.executed") == 1


def test_crash_before_effect_commit_executes_once(tmp_path: Path) -> None:
    """F3: nothing committed before the crash; the next owner executes the tool once."""
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id
    asyncio.run(h.worker("A", fault_plan=crash_at("before_effect_commit", "add_note")).drain())
    assert h.executions(run_id) == []
    asyncio.run(h.worker("B").run(idle_exit=6))
    assert h.store.get_run(run_id).status is RunStatus.SUCCEEDED
    assert len(h.notes(run_id)) == 1 and len(h.executions(run_id)) == 1
    [response] = [r for r in function_responses(h, run_id, "add_note") if "replayed" in r]
    assert response["replayed"] is False
    fences = [e.detail["fence"] for e in h.store.list_audit(run_id=run_id) if e.event_type == "tool.fenced"]
    assert fences == [2]


def test_store_outage_during_renew_stops_run_without_writes(tmp_path: Path) -> None:
    """F9/R4: renewals fail until the lease margin; the worker stops the run and the run writes
    nothing more. Phase 3: the worker then hands the lease back itself (a fenced release, one
    counted failure) instead of leaving it to expire; here only renewals fail, so that succeeds.
    In a real outage the release fails too and lease expiry recovers the run (as in Phase 2)."""
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id
    outage = FaultPlan([FaultRule("during_renew", "store_error", times=None)], crash_mode="raise")
    h.retry = RunRetryPolicy(base_delay=60, max_delay=60, jitter=0)  # A must not claim it again
    first = asyncio.run(h.worker("A", fault_plan=outage, model=h.slow_model(6.0)).drain())
    assert first.outcomes == {"LEASE_LOST": 1}
    audit = h.store.list_audit(run_id=run_id, limit=100)
    assert [e.event_type for e in audit] == ["run.created", "run.claimed", "run.released"]  # no run writes
    assert audit[-1].actor == "A" and "lapsed" in audit[-1].detail["reason"]
    info = h.store.lease_info(run_id)
    assert info.lease_owner is None and info.failures == 1 and h.notes(run_id) == []
    with h.store.write() as conn:  # let the backoff pass
        conn.execute("UPDATE runs SET not_before = NULL WHERE run_id = ?", (run_id,))
    second = asyncio.run(h.worker("B").run(idle_exit=6))
    assert second.outcomes == {"SUCCEEDED": 1}
    assert h.claims(run_id) == [("A", 1), ("B", 2)]
    assert len(h.notes(run_id)) == 1 and h.store.lease_info(run_id).failures == 1


def test_shutdown_releases_leases_without_counting_a_failure(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id

    async def go():
        stop = asyncio.Event()
        task = asyncio.create_task(h.worker("A", model=h.slow_model(5.0)).run(stop))
        for _ in range(200):
            if h.store.lease_info(run_id).lease_owner == "A":
                break
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.3)
        stop.set()
        return await task

    stats = asyncio.run(go())
    assert stats.outcomes == {"RELEASED": 1}
    info = h.store.lease_info(run_id)
    assert (info.status, info.failures, info.not_before, info.lease_owner) == (RunStatus.QUEUED, 0, None, None)
    assert "run.released" in h.events(run_id)
    h.drain("B")
    assert h.store.get_run(run_id).status is RunStatus.SUCCEEDED
    assert h.claims(run_id) == [("A", 1), ("B", 2)] and len(h.notes(run_id)) == 1


def test_poison_run_dead_letters_after_max_failures(tmp_path: Path) -> None:
    """F14 in-process: every claim of the run kills its worker; after max_failures it is FAILED."""
    h = V2Harness(tmp_path, note_scripts(), max_failures=2)
    run_id = h.store.create_run("poison").run_id
    for i in range(2):
        stats = asyncio.run(h.worker(f"A{i}", fault_plan=crash_at("after_claim")).run(idle_exit=5))
        assert "CRASHED" in stats.outcomes
    asyncio.run(h.worker("reaper").run(idle_exit=5))
    info = h.store.lease_info(run_id)
    assert (info.status, info.failures, info.failure_kind) == (RunStatus.FAILED, 2, FAILURE_ATTEMPTS_EXHAUSTED)
    assert [f for _, f in h.claims(run_id)] == [1, 2] and h.notes(run_id) == []


# ------------------------------------------------------------------ v1 paths under a lease

def test_v1_paths_are_lease_aware(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    run = h.store.create_run("t")
    with pytest.raises(IllegalTransition, match="workers"):
        asyncio.run(h.rt.advance(run.run_id))
    with pytest.raises(IllegalTransition, match="claim"):
        h.store.transition_run(run.run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)
    assert h.rt.recover() == []
    lease = h.store.claim(run.run_id, "w1", lease_ttl=30)
    with pytest.raises(IllegalTransition, match="unleased|lease"):  # no lease in context: refused by the DB
        try:
            h.store.transition_run(run.run_id, RunStatus.SUCCEEDED)
        except Exception as exc:
            raise IllegalTransition(f"lease: {exc}") from exc
    with holding(lease):
        h.store.append_audit("test.event", actor="w1", run_id=run.run_id)  # fenced, current: allowed
        released = h.store.transition_run(run.run_id, RunStatus.QUEUED, error="handing back")
    assert released.status is RunStatus.QUEUED and h.store.lease_info(run.run_id).failures == 0
    stale = lease
    current = h.store.claim(run.run_id, "w2", lease_ttl=30)
    with holding(stale), pytest.raises(LeaseLost):
        h.store.append_audit("zombie.event", actor="w1", run_id=run.run_id)
    h.store.append_audit("api.event", actor="api", run_id=run.run_id)  # no lease in context: v1 behaviour
    with holding(current):
        assert h.store.transition_run(run.run_id, RunStatus.SUCCEEDED, result_text="ok").status \
            is RunStatus.SUCCEEDED
    assert "zombie.event" not in h.events(run.run_id)


def test_session_appends_need_the_current_lease(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    run = h.store.create_run("t")
    svc = h.rt.session_service

    async def go():
        session = await svc.create_session(app_name="aegis", user_id="u", session_id=run.run_id,
                                           state={STATE_RUN_ID: run.run_id})
        event = Event(author="user", invocation_id="inv-1",
                      content=types.Content(role="user", parts=[types.Part.from_text(text="hi")]))
        with pytest.raises(NoLease):
            await svc.append_event(session, event)
        lease = h.store.claim(run.run_id, "w1", lease_ttl=30)
        with holding(lease):
            await svc.append_event(session, event)
        h.store.release(lease, reason="x", failed=False)
        h.store.claim(run.run_id, "w2", lease_ttl=30)
        with holding(lease), pytest.raises(LeaseLost):
            await svc.append_event(session, event.model_copy(update={"id": "e2"}))
        stored = await svc.get_session(app_name="aegis", user_id="u", session_id=run.run_id)
        return len(stored.events)

    assert asyncio.run(go()) == 1


def test_worker_config_rejects_lapsing_leases() -> None:
    with pytest.raises(ValueError, match="lapse"):
        WorkerConfig(worker_id="w", lease_ttl=10, renew_interval=8, renew_margin=3)
    with pytest.raises(ValueError):
        WorkerConfig(worker_id="w", capacity=0)


# ------------------------------------------------------------------ fault injection is opt-in (S15)

@pytest.mark.sqlite_only("fault plans load only on SQLite (S15)")
def test_fault_injection_refused_without_opt_in(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts(), seed=False)
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({"faults": [{"point": "after_claim", "action": "crash"}]}), encoding="utf-8")
    with pytest.raises(FaultInjectionRefused, match=OPT_IN_ENV):
        load_fault_plan(plan, store=h.store, env={})
    with pytest.raises(FaultInjectionRefused, match=OPT_IN_ENV):
        load_fault_plan(plan, store=h.store, env={OPT_IN_ENV: "true"})
    loaded = load_fault_plan(plan, store=h.store, env={OPT_IN_ENV: "1"})
    assert loaded.crash_mode == "exit" and loaded.rules[0].point == "after_claim"
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"faults": [{"point": "nowhere", "action": "crash"}]}), encoding="utf-8")
    with pytest.raises(ValueError, match="unknown fault point"):
        load_fault_plan(bad, store=h.store, env={OPT_IN_ENV: "1"})


def test_fault_injection_refused_on_non_sqlite_store(tmp_path: Path) -> None:
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({"faults": []}), encoding="utf-8")
    v1 = Store(tmp_path / "v1.db")
    with pytest.raises(FaultInjectionRefused, match="local SQLite"):
        load_fault_plan(plan, store=v1, env={OPT_IN_ENV: "1"})

    class RemoteStore:  # stands in for a future Postgres or Firestore store
        path = "postgresql://db.example/aegis"

    with pytest.raises(FaultInjectionRefused, match="local SQLite"):
        load_fault_plan(plan, store=RemoteStore(), env={OPT_IN_ENV: "1"})


# ------------------------------------------------------------------ CLI and API

@pytest.fixture
def v2_cli(tmp_path: Path, monkeypatch) -> Path:
    for var in ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENAI_USE_VERTEXAI", "AEGIS_POLICY", OPT_IN_ENV):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AEGIS_VAR_DIR", str(tmp_path / "var"))
    monkeypatch.setenv("AEGIS_MODEL", f"scripted:{ROOT / 'demo' / 'rescue_script.yaml'}")
    monkeypatch.chdir(tmp_path)
    for key, value in pgtest.child_env(tmp_path / "var" / "aegis.db").items():
        monkeypatch.setenv(key, value)
    assert main(["seed"]) == EXIT_OK
    if not pgtest.active():
        assert main(["migrate", "--to", "2"]) == EXIT_OK
    return tmp_path / "var"


def test_cli_v2_run_approve_with_embedded_worker(v2_cli: Path, capsys) -> None:
    capsys.readouterr()
    assert main(["run", "rescue the VIP cart"]) == EXIT_AWAITING
    out = capsys.readouterr().out
    approval_id = out.split("Approval needed ")[1].split(":")[0]
    assert main(["approve", approval_id]) == EXIT_OK
    assert "SUCCEEDED" in capsys.readouterr().out
    assert main(["workers"]) == EXIT_OK
    out = capsys.readouterr().out
    assert out.count("embedded-") == 2 and "STOPPED" in out
    assert main(["audit", "verify"]) == EXIT_OK and main(["runs", "list"]) == EXIT_OK


def test_cli_run_leaves_work_to_live_workers(v2_cli: Path, capsys) -> None:
    from aegis.tools.demo_ops import DEMO_SCHEMA

    store = pgtest.make_store(v2_cli / "aegis.db", extra_schema=[DEMO_SCHEMA])
    store.register_worker("busy-worker", capacity=2)
    store.heartbeat("busy-worker", state="ACTIVE", capacity=2, active_runs=0)
    capsys.readouterr()
    assert main(["run", "do something"]) == EXIT_OK
    out = capsys.readouterr().out
    assert "1 live worker(s) will process it" in out and "QUEUED" in out


def test_cli_worker_refuses_fault_plan_without_opt_in(v2_cli: Path, tmp_path: Path, capsys) -> None:
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({"faults": [{"point": "after_claim", "action": "crash"}]}), encoding="utf-8")
    assert main(["worker", "--fault-plan", str(plan), "--idle-exit", "0"]) == EXIT_USAGE
    assert "fault injection is disabled" in capsys.readouterr().err


@pytest.mark.sqlite_only("v1 databases are SQLite files")
def test_cli_worker_needs_a_v2_database(tmp_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setenv("AEGIS_MODEL", f"scripted:{ROOT / 'demo' / 'rescue_script.yaml'}")
    monkeypatch.chdir(tmp_path)
    assert main(["--var-dir", str(tmp_path / "v1"), "seed"]) == EXIT_OK
    assert main(["--var-dir", str(tmp_path / "v1"), "worker", "--idle-exit", "0"]) == EXIT_USAGE
    assert "aegis migrate --to 2" in capsys.readouterr().err
    assert main(["--var-dir", str(tmp_path / "v1"), "run", "x", "--queue-only"]) == EXIT_OK  # v1 untouched


def test_api_lists_workers_read_only(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts())
    h.store.register_worker("w1", capacity=2)
    h.store.heartbeat("w1", state="ACTIVE", capacity=2, active_runs=1)
    client = TestClient(create_distributed_app(h.rt, None, run_worker_in_background=False),
                        base_url="http://127.0.0.1")
    rows = client.get("/api/workers").json()
    assert [(r["worker_id"], r["state"], r["live"], r["active_runs"]) for r in rows] == [("w1", "ACTIVE", True, 1)]
    assert client.post("/api/workers", headers={"x-aegis-request": "1"}, json={}).status_code in (403, 405, 415)
    assert client.get("/api/workers", headers={"host": "evil.example"}).status_code == 421  # v1 guard applies
    assert client.get("/api/runs").status_code == 200


def test_lost_lease_stops_the_run_promptly(tmp_path: Path) -> None:
    """The lease keeper cancels a run as soon as renewal reports the lease lost, even when the run
    would not write anything for a long time (here: a 20 s model call). Found by mutation testing:
    without the keeper's cancel, the zombie only stops at its next fenced write."""
    import time

    from aegis.distributed.store import Lease

    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("note").run_id

    async def go():
        task = asyncio.create_task(h.worker("A", model=h.slow_model(20.0)).drain())
        for _ in range(200):
            info = h.store.lease_info(run_id)
            if info.lease_owner == "A":
                break
            await asyncio.sleep(0.02)
        await asyncio.sleep(1.0)  # A is now inside its 20 s model call, writing nothing
        assert h.events(run_id) == ["run.created", "run.claimed"]
        # Another party takes the run over (as a reaper and a new owner would after a pause).
        h.store.release(Lease(run_id, "A", info.fence, info.lease_expires_at), reason="taken over", failed=False)
        h.store.claim(run_id, "B", lease_ttl=30)
        lost_at = time.monotonic()
        stats = await task
        return stats, time.monotonic() - lost_at

    stats, stopped_after = asyncio.run(go())
    assert stats.outcomes == {"LEASE_LOST": 1}
    assert stopped_after < 5, f"the zombie kept running for {stopped_after:.1f}s"
    assert h.store.lease_info(run_id).lease_owner == "B"
    assert h.events(run_id)[-1] == "run.claimed"  # nothing from A after the takeover


def test_a_renewal_due_as_the_run_ends_is_not_a_lost_lease(tmp_path: Path, monkeypatch) -> None:
    """The run's last write ends its lease. A keeper whose renewal comes due in that moment must not
    report the finished run as LEASE_LOST. Another task keeps the event loop busy, as other runs'
    database calls do, so here a renewal is nearly always due."""
    import time

    from aegis.distributed.store import LeaseLost, RenewResult

    h = V2Harness(tmp_path, note_scripts())
    for i in range(2):
        h.store.create_run(f"note {i}")
    worker = h.worker("A", lease_ttl=60.0, renew_interval=0.001)
    ended: set[str] = set()
    real_finish = worker.store.finish

    def finish(lease, *args, **kw):
        out = real_finish(lease, *args, **kw)
        ended.add(lease.run_id)
        return out

    def renew(lease, *, lease_ttl):  # the store's answer, without a database write per tick
        if lease.run_id in ended:
            raise LeaseLost(f"{lease.run_id}: already finished")
        return RenewResult(lease, cancel_requested=False)

    monkeypatch.setattr(worker.store, "finish", finish)
    monkeypatch.setattr(worker.store, "renew", renew)

    async def busy() -> None:
        while True:
            time.sleep(0.002)
            await asyncio.sleep(0)

    async def go():
        other = asyncio.create_task(busy())
        try:
            return await worker.drain()
        finally:
            other.cancel()

    assert asyncio.run(go()).outcomes == {"SUCCEEDED": 2}
