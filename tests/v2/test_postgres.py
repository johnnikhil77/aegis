"""Phase 5: what only PostgreSQL has. Concurrent transactions, lost connections, database roles,
and the session fence. (Everything else in tests/v2 runs on both databases, see conftest.py.)"""

from __future__ import annotations

import asyncio
import secrets
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

import pgtest
from aegis.cli import EXIT_OK, EXIT_USAGE, main
from aegis.distributed.store import DistributedStore, LeaseLost, SchemaUpgradeRequired, holding
from aegis.store import Approval, ApprovalError, ApprovalStatus, RunStatus
from aegis.tools.demo_ops import DEMO_SCHEMA
from harness_v2 import V2Harness, note_scripts, rescue_scripts

pytestmark = pytest.mark.postgres_only
TTL = 30.0
EFFECTS = "CREATE TABLE IF NOT EXISTS effects (id INTEGER PRIMARY KEY, note TEXT NOT NULL) STRICT;"


@pytest.fixture
def store(tmp_path: Path) -> Any:
    return pgtest.make_store(tmp_path / "aegis.db", extra_schema=[EFFECTS])


def together(*jobs: Callable[[], Any]) -> list[Any]:
    """Run the jobs in threads released at the same moment. Returns results or exceptions."""
    barrier, out = threading.Barrier(len(jobs)), [None] * len(jobs)

    def run(i: int, job: Callable[[], Any]) -> None:
        barrier.wait()
        try:
            out[i] = job()
        except Exception as exc:  # noqa: BLE001 - returned to the test
            out[i] = exc

    threads = [threading.Thread(target=run, args=(i, job)) for i, job in enumerate(jobs)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
        assert not t.is_alive(), "deadlock"
    return out


# ------------------------------------------------------------------ translation
def test_placeholders_and_schema_translation() -> None:
    from aegis.distributed.pgsql import translate_ddl, translate_sql

    assert translate_sql("a = ? AND b LIKE 'x?%' AND c = :id::text") == "a = %s AND b LIKE 'x?%%' AND c = %(id)s::text"
    assert translate_sql("SELECT 5 % 2, 'it''s ?'") == "SELECT 5 %% 2, 'it''s ?'"
    for unknown in ("CREATE TABLE t (a INTEGER)",  # not STRICT
                    "CREATE TRIGGER t AFTER INSERT ON x BEGIN DELETE FROM y; END",
                    "CREATE TABLE t (a TEXT DEFAULT (strftime('%s', 'now'))) STRICT",
                    "DROP TABLE x", "CREATE VIRTUAL TABLE t USING fts5(a)"):
        with pytest.raises(ValueError):
            translate_ddl(unknown)


def test_store_describes_itself_without_the_password(store: Any) -> None:
    password = pgtest.ADMIN_URL.split("://")[1].split("@")[0].split(":")[1]
    assert password not in str(store.path) and str(store.path).startswith("postgresql://127.0.0.1")
    from aegis.distributed.backend import CoordinationStore

    assert isinstance(store, CoordinationStore)


# ------------------------------------------------------------------ concurrent transactions
def test_a_claimed_run_is_skipped_not_waited_for(store: Any) -> None:
    first, second = store.create_run("first").run_id, store.create_run("second").run_id
    with store.write() as conn:
        store._run_to_claim(conn, first)  # another worker is claiming it right now
        started = time.monotonic()
        assert store.claim(first, "B", lease_ttl=TTL) is None
        assert store.claim_next("B", lease_ttl=TTL).run_id == second
        assert time.monotonic() - started < 5
    assert store.claim_next("B", lease_ttl=TTL).run_id == first


def test_fence_compare_and_set_holds_without_the_row_lock(store: Any, monkeypatch) -> None:
    """The claim's ``AND fence = ?`` decides under read committed even if both claimers read the
    same row first (as if the row lock were missing)."""
    met = threading.Barrier(2)

    def unlocked(conn: Any, run_id: str) -> Any:
        row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        met.wait(timeout=20)
        return row

    monkeypatch.setattr(store, "_run_to_claim", unlocked)
    run_id = store.create_run("x").run_id
    leases = together(*(lambda w=w: store.claim(run_id, w, lease_ttl=TTL) for w in ("A", "B")))
    assert sorted(x is None for x in leases) == [False, True], leases
    assert store.lease_info(run_id).fence == 1
    assert [e.event_type for e in store.list_audit(run_id=run_id)] == ["run.created", "run.claimed"]


def test_max_running_holds_under_contention(store: Any) -> None:
    for i in range(8):
        store.create_run(f"r{i}")
    leases = together(*(lambda w=w: store.claim_next(f"w{w}", lease_ttl=TTL, max_running=2) for w in range(8)))
    assert not [x for x in leases if isinstance(x, Exception)], leases
    assert len([x for x in leases if x is not None]) == 2


def test_effects_run_one_at_a_time(store: Any) -> None:
    """v1's tools check a precondition and then write, trusting that no other effect commits in
    between. Two runs doing that at once must not both pass the check."""
    leases = [store.claim(store.create_run(f"r{i}").run_id, "w", lease_ttl=TTL) for i in range(2)]

    def effect(conn: Any) -> dict:
        taken = conn.execute("SELECT COUNT(*) FROM effects").fetchone()[0]
        time.sleep(0.3)
        if not taken:
            conn.execute("INSERT INTO effects(note) VALUES ('taken')")
        return {"won": not taken}

    def job(lease: Any) -> bool:
        with holding(lease):
            return store.execute_once(lease.run_id, run_id=lease.run_id, tool_name="t", args={},
                                      effect=effect).result["won"]

    assert sorted(together(*(lambda x=x: job(x) for x in leases))) == [False, True]


def test_runs_ending_together_extend_one_anchor_chain(store: Any, monkeypatch) -> None:
    from aegis.distributed import audit

    runs = [store.create_run(f"r{i}").run_id for i in range(5)]
    real = audit.anchor_hash

    def slow(*args, **kw):  # between reading the chain's end and extending it
        time.sleep(0.2)
        return real(*args, **kw)

    monkeypatch.setattr(audit, "anchor_hash", slow)
    results = together(*(lambda r=r: store.request_cancel(r, by="someone") for r in runs))
    monkeypatch.undo()
    assert not [r for r in results if isinstance(r, Exception)]
    assert all(store.get_run(r).status is RunStatus.CANCELLED for r in runs)
    report = store.verify_audit()
    assert report.ok, report.problems


def test_an_approval_is_decided_once(store: Any, monkeypatch) -> None:
    lease = store.claim(store.create_run("x").run_id, "w", lease_ttl=TTL)
    with holding(lease):
        apr = store.create_approval(run_id=lease.run_id, tool_name="t", args={}, function_call_id="c",
                                    ttl_seconds=600).approval_id
    append = store._append_audit

    def slow(*args, **kw):  # keep the first decision's transaction open, so the others really overlap it
        time.sleep(0.4)
        return append(*args, **kw)

    monkeypatch.setattr(store, "_append_audit", slow)
    results = together(*(lambda i=i: store.decide_approval(apr, approve=i % 2 == 0, decided_by=f"p{i}")
                         for i in range(6)))
    decided = [r for r in results if not isinstance(r, Exception)]
    assert len(decided) == 1 and store.get_approval(apr).decided_by == decided[0].decided_by
    assert all(isinstance(r, (Approval, ApprovalError)) for r in results), results  # told so, not a database error
    assert len([e for e in store.list_audit(run_id=lease.run_id) if e.event_type.startswith("approval.")]) == 2


def test_processes_may_start_together_on_an_empty_database(tmp_path: Path) -> None:
    path = tmp_path / "aegis.db"
    pgtest.url_for(path)

    def start() -> bool:
        store = pgtest.make_store(path, extra_schema=[DEMO_SCHEMA])
        asyncio.run(pgtest.make_sessions(tmp_path, store).prepare_tables())
        return store.verify_audit().ok

    assert together(*[start] * 4) == [True] * 4


def test_append_only_tables_cannot_be_truncated(store: Any) -> None:
    store.create_run("x")
    for table in ("audit_log", "audit_anchor", "tool_executions", "approvals", "runs"):
        with pytest.raises(sqlite3.IntegrityError, match="cannot be truncated"), store.write() as conn:
            conn.execute(f"TRUNCATE {table} CASCADE")
    assert store.verify_audit().ok


# ------------------------------------------------------------------ lost connections
def terminate(store: Any) -> None:
    """The server ends every other connection to this store's database (a failover, an admin)."""
    import psycopg

    with psycopg.connect(store.url, autocommit=True) as conn:
        conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                     "WHERE datname = current_database() AND pid <> pg_backend_pid()")


def test_idle_connections_the_server_closed_are_replaced(store: Any) -> None:
    run_id = store.create_run("x").run_id
    terminate(store)
    assert store.get_run(run_id).run_id == run_id
    terminate(store)
    assert store.claim(run_id, "w", lease_ttl=TTL) is not None


def test_connection_lost_before_commit_writes_nothing(store: Any) -> None:
    run_id = store.create_run("x").run_id
    with pytest.raises(sqlite3.OperationalError), store.write() as conn:  # retryable (errors.py)
        conn.execute("UPDATE runs SET error = 'half done' WHERE run_id = ?", (run_id,))
        terminate(store)
    assert store.get_run(run_id).error is None
    assert store.create_run("next").run_id  # the pool recovered


def test_a_failed_transaction_never_reports_success(store: Any) -> None:
    """PostgreSQL answers COMMIT after a swallowed error with a silent rollback."""
    with pytest.raises(sqlite3.OperationalError, match="rolled back"), store.write() as conn:
        conn.execute("INSERT INTO effects(note) VALUES ('lost')")
        try:
            conn.execute("INSERT INTO effects(note) VALUES (NULL)")
        except sqlite3.IntegrityError:
            pass
    with store.read() as conn:
        assert conn.execute("SELECT COUNT(*) FROM effects").fetchone()[0] == 0


@pytest.fixture
def commit_answer_lost(monkeypatch) -> Iterator[Callable[[], None]]:
    """The next COMMIT succeeds on the server, but the client only sees its connection break."""
    from aegis.distributed.pgsql import PgConnection, PgOperationalError

    real, armed = PgConnection.execute, []

    def execute(self: Any, sql: str, params: Any = ()) -> Any:
        out = real(self, sql, params)
        if armed and sql == "COMMIT":
            armed.clear()
            raise PgOperationalError("server closed the connection unexpectedly")
        return out

    monkeypatch.setattr(PgConnection, "execute", execute)
    yield lambda: armed.append(1)


def test_unknown_commit_outcome_is_idempotent(store: Any, commit_answer_lost) -> None:
    from aegis.distributed.errors import is_retryable

    run_id = store.create_run("x").run_id
    commit_answer_lost()
    with pytest.raises(sqlite3.OperationalError) as lost:
        store.claim(run_id, "w", lease_ttl=TTL)
    assert is_retryable(lost.value)
    [lease] = store.leases_held_by("w")  # how a worker finds a claim it never learned about
    assert store.claim(run_id, "w2", lease_ttl=TTL) is None

    def once() -> Any:
        with holding(lease):
            return store.execute_once("key", run_id=run_id, tool_name="t", args={}, effect=lambda conn: {
                "id": conn.execute("INSERT INTO effects(note) VALUES ('x')").lastrowid})

    commit_answer_lost()
    with pytest.raises(sqlite3.OperationalError):
        once()
    assert once().replayed
    with store.read() as conn:
        assert conn.execute("SELECT COUNT(*) FROM effects").fetchone()[0] == 1

    commit_answer_lost()
    with pytest.raises(sqlite3.OperationalError):
        store.finish(lease, RunStatus.SUCCEEDED)
    with pytest.raises(LeaseLost):  # repeating it changes nothing: the run is already finished
        store.finish(lease, RunStatus.SUCCEEDED)
    events = [e.event_type for e in store.list_audit(run_id=run_id)]
    assert events == ["run.created", "run.claimed", "tool.fenced", "tool.executed", "run.transition"]
    assert store.verify_audit().ok


def test_a_worker_survives_losing_every_connection(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, note_scripts(), max_failures=10)
    run_ids = [h.store.create_run(f"r{i}").run_id for i in range(2)]

    async def go() -> Any:
        task = asyncio.create_task(h.worker("A", model=h.slow_model(0.5), lease_ttl=10.0).run(idle_exit=2.0))
        for _ in range(3):
            await asyncio.sleep(0.8)
            await asyncio.to_thread(terminate, h.store)
        return await task

    asyncio.run(go())
    for run_id in run_ids:
        assert h.store.get_run(run_id).status is RunStatus.SUCCEEDED
        assert len(h.notes(run_id)) == 1
        assert h.session_function_calls(run_id) == ["transfer_to_agent", "add_note", "transfer_to_agent"]
    assert h.store.verify_audit().ok


# ------------------------------------------------------------------ session fence
def test_an_open_session_append_keeps_the_run_from_being_claimed(store: Any) -> None:
    """The appending transaction holds FOR KEY SHARE on the run: nobody can take the run over
    until it ends, and the owner's own renewals go through."""
    run_id = store.create_run("x").run_id
    lease = store.claim(run_id, "A", lease_ttl=TTL)
    with store.write() as conn:
        conn.execute("SELECT 1 FROM runs WHERE run_id = ? FOR KEY SHARE", (run_id,))
        lease = store.renew(lease, lease_ttl=TTL).lease
        store.release(lease, reason="handed back", failed=False)
        assert store.claim(run_id, "B", lease_ttl=TTL) is None
        assert store.claim_next("B", lease_ttl=TTL) is None
    assert store.claim(run_id, "B", lease_ttl=TTL).fence == 2


def test_the_lease_is_checked_inside_the_append(tmp_path: Path, monkeypatch) -> None:
    """The takeover happens after every check that could run before ADK's transaction begins."""
    from google.adk.events import Event
    from google.genai import types

    from aegis.policy import STATE_RUN_ID

    h = V2Harness(tmp_path, note_scripts())
    run_id = h.store.create_run("x").run_id
    lease = h.store.claim(run_id, "A", lease_ttl=TTL)
    service = h.rt.session_service

    async def append(session: Any) -> None:
        await service.append_event(session, Event(author="user", content=types.Content(parts=[types.Part(text="hi")])))

    async def count() -> int:
        return len((await service.get_session(app_name="a", user_id="u", session_id=run_id)).events)

    async def go() -> None:
        session = await service.create_session(app_name="a", user_id="u", session_id=run_id,
                                               state={STATE_RUN_ID: run_id})
        with holding(lease):
            await append(session)
            assert await count() == 1

            def taken_over(_lease: Any) -> None:
                h.store.release(lease, reason="taken over", failed=False)
                assert h.store.claim(run_id, "B", lease_ttl=TTL)

            monkeypatch.setattr(h.store, "_refuse_revoked", lambda _: None)
            monkeypatch.setattr("aegis.distributed.pgsession.owning_lease", lambda _s: taken_over(lease) or lease)
            with pytest.raises(LeaseLost, match="nothing was appended"):
                await append(session)
            assert await count() == 1

    asyncio.run(go())


# ------------------------------------------------------------------ roles (S5, S12)
@pytest.fixture
def login(tmp_path: Path) -> Iterator[Callable[..., str]]:
    """login(*roles) -> URL of a new login that is a member of those roles, on tmp_path's database."""
    names: list[str] = []

    def create(*roles: str) -> str:
        name, password = f"aegis_test_{secrets.token_hex(4)}", secrets.token_hex(12)
        pgtest.admin_execute(f"CREATE ROLE {name} LOGIN PASSWORD '{password}' IN ROLE {', '.join(roles)}")
        names.append(name)
        scheme, rest = pgtest.url_for(tmp_path / "aegis.db").split("://")
        return f"{scheme}://{name}:{password}@{rest.split('@')[1]}"

    yield create
    for name in names:
        pgtest.admin_execute(f"DROP ROLE {name}")


@pytest.fixture
def h(tmp_path: Path) -> V2Harness:
    from aegis.distributed.pgroles import install_roles

    h = V2Harness(tmp_path, rescue_scripts())
    asyncio.run(h.rt.session_service.prepare_tables())
    install_roles(h.store)
    assert install_roles(h.store) == ["aegis_api", "aegis_worker", "aegis_readonly"]  # safe to repeat
    return h


def as_login(url: str, **kw: Any) -> DistributedStore:
    from aegis.distributed.pgstore import PostgresStore

    store = PostgresStore(url, extra_schema=[DEMO_SCHEMA], **kw)
    pgtest._opened.append(store)
    return store


def test_worker_role_cannot_decide_approval(h: V2Harness, login) -> None:
    worker, api = as_login(login("aegis_worker")), as_login(login("aegis_api"))
    lease = worker.claim(api.create_run("x").run_id, "w", lease_ttl=TTL)
    with holding(lease):
        apr = worker.create_approval(run_id=lease.run_id, tool_name="reroute_cart", args={}, function_call_id="c",
                                     ttl_seconds=600)
    for approve in (True, False):
        with pytest.raises(sqlite3.ProgrammingError, match="permission denied|only members of aegis_api"):
            worker.decide_approval(apr.approval_id, approve=approve, decided_by="mallory")
    for sql in ("UPDATE approvals SET status = 'APPROVED'",
                "INSERT INTO approvals SELECT 'apr-forged', run_id, tool_name, args_json, args_hash, 'c2', "
                "confirmation_call_id, 'APPROVED', requested_at, expires_at FROM approvals",
                "UPDATE approvals SET decided_by = 'alice', reason = 'ok'",
                "ALTER TABLE approvals DISABLE TRIGGER ALL", "DELETE FROM audit_log",
                "UPDATE audit_log SET actor = 'x'"):
        with pytest.raises(sqlite3.Error, match="permission denied|only members|must be owner"), worker.write() as conn:
            conn._run(sql)
    assert worker.get_approval(apr.approval_id).status is ApprovalStatus.PENDING
    assert api.decide_approval(apr.approval_id, approve=True, decided_by="alice").status is ApprovalStatus.APPROVED


def test_api_role_cannot_claim_or_run_tools(h: V2Harness, login) -> None:
    api = as_login(login("aegis_api"))
    run_id = api.create_run("x", max_failures=5).run_id
    with pytest.raises(sqlite3.ProgrammingError, match="permission denied"):
        api.claim(run_id, "api", lease_ttl=TTL)
    for table in ("tool_executions", "live_checkout_carts", "cart_interventions", "events"):
        with pytest.raises(sqlite3.ProgrammingError, match="permission denied"), api.write() as conn:
            conn.execute(f"DELETE FROM {table}")
    assert api.request_cancel(run_id, by="alice").status is RunStatus.CANCELLED


def test_read_only_role_cannot_write(h: V2Harness, login) -> None:
    url = login("aegis_readonly")
    reader = as_login(url)
    run_id = h.store.create_run("x").run_id
    assert reader.get_run(run_id).run_id == run_id and reader.verify_audit().ok
    with pytest.raises(sqlite3.ProgrammingError, match="permission denied"):
        reader.create_run("y")
    # read() is read-only whatever the login: the owner's too, and READ tools use nothing else.
    with pytest.raises(sqlite3.OperationalError, match="read-only transaction"), h.store.read() as conn:
        conn.execute("UPDATE runs SET error = 'x'")
    split = as_login(pgtest.url_for(h.store.path), read_url=url)
    with split.read() as conn:
        assert conn.execute("SELECT current_user LIKE 'aegis_test_%' AS separate").fetchone()["separate"]


def test_least_privilege_logins_complete_an_approval_run(h: V2Harness, login) -> None:
    """The whole flow with the documented grants and nothing more."""
    worker_url, api = login("aegis_worker"), as_login(login("aegis_api"))
    real = h.fresh_process

    def worker_process(model: Any = None) -> Any:
        store = as_login(worker_url, retry=h.retry)
        rt = real(model, store=store)
        return rt

    h.fresh_process = worker_process  # type: ignore[method-assign]
    run_id = api.create_run("rescue").run_id
    assert h.drain("w1").outcomes == {"AWAITING_APPROVAL": 1}
    [apr] = api.list_approvals(status=ApprovalStatus.PENDING)
    api.decide_approval(apr.approval_id, approve=True, decided_by="alice")
    api.transition_run(run_id, RunStatus.QUEUED, expected=RunStatus.AWAITING_APPROVAL)
    assert h.drain("w2").outcomes == {"SUCCEEDED": 1}
    assert len(h.interventions()) == 1 and api.verify_audit().ok


# ------------------------------------------------------------------ setup and CLI
def test_cli_db_init_and_setup_errors(tmp_path: Path, monkeypatch, capsys) -> None:
    from aegis.distributed.pgstore import PostgresStore

    monkeypatch.chdir(tmp_path)
    assert main(["db", "init"]) == EXIT_USAGE and "AEGIS_DATABASE_URL" in capsys.readouterr().err
    path = tmp_path / "aegis.db"
    with pytest.raises(SchemaUpgradeRequired, match="aegis db init"):
        PostgresStore(pgtest.url_for(path), create=False)
    with pgtest.cli_env(path):
        assert main(["db", "init", "--roles"]) == EXIT_OK
        out = capsys.readouterr().out
        assert "schema v2" in out and "aegis_worker" in out
        assert main(["db", "init"]) == EXIT_OK  # repeatable
        assert main(["migrate", "--to", "2"]) == EXIT_USAGE
        assert main(["audit", "verify"]) == EXIT_OK
    capsys.readouterr()
    for bad in ("mysql://u:hunter2@h/db", "postgresql://u:hunter2@127.0.0.1:1/db"):
        monkeypatch.setenv("AEGIS_DATABASE_URL", bad)
        assert main(["runs", "list"]) == EXIT_USAGE
        err = capsys.readouterr().err
        assert "hunter2" not in err and "Traceback" not in err
