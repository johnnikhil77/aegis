"""AEGIS command-line interface.

  aegis seed                          load the offline demo dataset
  aegis run "<task>" [--queue-only]   submit a task and process it now
  aegis runs list [--status S]        list runs
  aegis runs show <run_id>            run details, approvals and audit trail
  aegis approvals list [--all]        pending approvals (or all)
  aegis approve <approval_id>         approve, then resume the run
  aegis deny <approval_id>            deny, then resume the run (the tool never runs)
  aegis audit verify                  check the audit log's hash chain
  aegis audit anchor --to FILE        v2: export the audit anchor head outside the database
  aegis eval [--live]                 run the behavioural eval set
  aegis serve [--port N]              localhost API + background run manager
  aegis migrate --to 2                v2: upgrade the database for distributed workers
  aegis worker [--capacity N]         v2: a worker process (any number per database)
  aegis workers                       v2: list workers and their heartbeats
  aegis cancel <run_id>               v2: cancel a run (a running one stops at its next renewal)

Exit codes: 0 ok, 1 run failed/timed out/cancelled, 2 usage or configuration
error, 10 run is waiting for approval.

Configuration comes from the environment (and .env): AEGIS_MODEL, AEGIS_VAR_DIR,
AEGIS_POLICY, AEGIS_MAX_CONCURRENT_RUNS, AEGIS_RUN_TIMEOUT_SECONDS.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

from aegis import __version__

EXIT_OK, EXIT_RUN_FAILED, EXIT_USAGE, EXIT_AWAITING = 0, 1, 2, 10


class CliError(Exception):
    pass


def _out(text: str = "") -> None:
    print(text, flush=True)


def _actor() -> str:
    try:
        return f"cli:{getpass.getuser()}"
    except Exception:  # noqa: BLE001 - no user name available (service account, container)
        return "cli:unknown"


# ---------------------------------------------------------------- wiring
def _db_path(args: argparse.Namespace) -> Path:
    from aegis.store import default_db_path

    return Path(args.var_dir) / "aegis.db" if args.var_dir else default_db_path()


def _is_v2(args: argparse.Namespace) -> bool:
    """A schema v2 (distributed) database. New and v1 databases keep v1's behaviour."""
    if os.environ.get("AEGIS_DATABASE_URL"):  # PostgreSQL is v2 only (aegis.distributed.backend)
        return True
    db = _db_path(args)
    if not db.is_file():
        return False
    import sqlite3
    import time

    from aegis.distributed.migrate import read_schema_version

    for delay in (0.1, 0.3, 1.0, None):
        try:
            return read_schema_version(db) >= 2
        except Exception as exc:  # noqa: BLE001 - not a readable AEGIS database: let the v1 path report it
            # An I/O error says nothing about the schema. SQLite on Windows gives short ones when
            # another process using the database dies.
            code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
            if code not in (sqlite3.SQLITE_IOERR, sqlite3.SQLITE_CANTOPEN, sqlite3.SQLITE_PROTOCOL):
                return False
            if delay is None:
                raise CliError(f"cannot read {db}: {exc}") from exc
            time.sleep(delay)
    raise AssertionError("unreachable")


def _store(args: argparse.Namespace):
    from aegis.tools.demo_ops import DEMO_SCHEMA, open_demo_store

    if _is_v2(args):
        from aegis.distributed.backend import open_store

        return open_store(_db_path(args), extra_schema=[DEMO_SCHEMA])
    return open_demo_store(_db_path(args))


def _runtime(args: argparse.Namespace):
    from aegis.models import ModelConfigError
    from aegis.policy import PolicyError
    from aegis.runtime import open_runtime

    try:
        if _is_v2(args):
            from aegis.distributed.runtime import open_distributed_runtime

            return open_distributed_runtime(var_dir=args.var_dir, policy_path=args.policy)
        return open_runtime(var_dir=args.var_dir, policy_path=args.policy)
    except (ModelConfigError, PolicyError) as exc:
        raise CliError(str(exc)) from None


def _manager(rt):
    from aegis.runner import RunManager, RunnerLimits

    try:
        return RunManager(rt, RunnerLimits.from_policy(rt))
    except ValueError as exc:
        raise CliError(str(exc)) from None


def _require_seeded(store) -> None:
    with store.read() as conn:
        if not conn.execute("SELECT COUNT(*) FROM live_checkout_carts").fetchone()[0]:
            raise CliError("the demo database is empty: run `aegis seed` first")


# ---------------------------------------------------------------- formatting
def _fmt_time(dt) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%SZ") if dt else "-"


def _print_run_outcome(store, run) -> int:
    from aegis.store import ApprovalStatus, RunStatus

    _out(f"Run {run.run_id}: {run.status}")
    if run.status is RunStatus.SUCCEEDED:
        _out(run.result_text or "(no final text)")
        return EXIT_OK
    if run.status is RunStatus.AWAITING_APPROVAL:
        for a in store.list_approvals(status=ApprovalStatus.PENDING, run_id=run.run_id):
            _out(f"  Approval needed {a.approval_id}: {a.tool_name} {json.dumps(a.args, sort_keys=True)}"
                 f"  (expires {_fmt_time(a.expires_at)})")
            _out(f"    aegis approve {a.approval_id}    |    aegis deny {a.approval_id}")
        return EXIT_AWAITING
    if run.status is RunStatus.QUEUED:
        _out("Queued; `aegis serve` (or the next `aegis run`/`approve`) will process it.")
        return EXIT_OK
    if run.error:
        _out(f"  error: {run.error}")
    return EXIT_RUN_FAILED


async def _process(rt, run_id: str):
    """Process queued work now, unless another AEGIS process (e.g. `aegis serve`) owns the runner lock."""
    from aegis.distributed.runtime import DistributedRuntime
    from aegis.locking import runner_lock_for

    if isinstance(rt, DistributedRuntime):
        return await _process_v2(rt, run_id)
    lock = runner_lock_for(rt.store.path)
    if not lock.try_acquire():
        pid = lock.holder_pid()
        _out(f"Another AEGIS process{f' (pid {pid})' if pid else ''} is processing runs; it will pick this up.")
        return rt.store.get_run(run_id)
    try:
        mgr = _manager(rt)
        mgr.recover()  # safe: holding the lock means no other process has runs in flight
        await mgr.drain()
    finally:
        lock.release()
    return rt.store.get_run(run_id)


async def _process_v2(rt, run_id: str):
    """v2: live workers process the run; with none, an embedded worker does it now (v1's behaviour)."""
    from aegis.distributed.api import DEFAULT_STALE_AFTER
    from aegis.distributed.worker import Worker, WorkerConfig, default_worker_id

    live = rt.store.live_workers(stale_after=DEFAULT_STALE_AFTER)
    if live:
        _out(f"{len(live)} live worker(s) will process it (`aegis workers` lists them).")
        return rt.store.get_run(run_id)
    try:
        config = WorkerConfig.from_policy(rt, worker_id=f"embedded-{default_worker_id()}")
    except ValueError as exc:
        raise CliError(str(exc)) from None
    await Worker(rt, config).drain()
    return rt.store.get_run(run_id)


# ---------------------------------------------------------------- commands
def _cmd_seed(args: argparse.Namespace) -> int:
    from aegis.tools.demo_ops import DEFAULT_SEED_DIR, SeedError, load_seed

    store = _store(args)
    try:
        counts = load_seed(store, Path(args.seed_dir) if args.seed_dir else DEFAULT_SEED_DIR)
    except SeedError as exc:
        raise CliError(str(exc)) from None
    if not counts:
        how = "use a new database" if os.environ.get("AEGIS_DATABASE_URL") else "delete the var/ folder"
        _out(f"Already seeded: {store.path} ({how} to start over).")
    else:
        _out(f"Seeded {store.path}: " + ", ".join(f"{t}={n}" for t, n in counts.items()))
    return EXIT_OK


def _cmd_run(args: argparse.Namespace) -> int:
    from aegis.models import describe_model

    task = " ".join(args.task).strip()
    if not task or len(task) > 2000:
        raise CliError("the task must be 1-2000 characters")
    rt = _runtime(args)
    _require_seeded(rt.store)
    run = rt.submit(task, user_id=_actor())
    _out(f"Submitted {run.run_id} (model: {describe_model()})")
    if args.queue_only:
        return _print_run_outcome(rt.store, run)
    return _print_run_outcome(rt.store, asyncio.run(_process(rt, run.run_id)))


def _cmd_runs_list(args: argparse.Namespace) -> int:
    from aegis.store import RunStatus

    store = _store(args)
    status = RunStatus(args.status.upper()) if args.status else None
    runs = store.list_runs(status, limit=args.limit)
    if not runs:
        _out("No runs.")
        return EXIT_OK
    _out(f"{'RUN':<17} {'STATUS':<18} {'CREATED':<21} TASK")
    for r in runs:
        task = r.task if len(r.task) <= 60 else r.task[:57] + "..."
        _out(f"{r.run_id:<17} {r.status:<18} {_fmt_time(r.created_at):<21} {task}")
    return EXIT_OK


def _cmd_runs_show(args: argparse.Namespace) -> int:
    from aegis.store import NotFound

    store = _store(args)
    try:
        run = store.get_run(args.run_id)
    except NotFound as exc:
        raise CliError(str(exc)) from None
    if args.json:
        _out(json.dumps(run_detail(store, run.run_id), indent=2, default=str))
        return EXIT_OK
    _out(f"Run       {run.run_id}\nStatus    {run.status}\nTask      {run.task}\nUser      {run.user_id}")
    _out(f"Created   {_fmt_time(run.created_at)}   Finished {_fmt_time(run.finished_at)}   Attempts {run.attempts}")
    if run.result_text:
        _out(f"Result    {run.result_text}")
    if run.error:
        _out(f"Error     {run.error}")
    approvals = store.list_approvals(run_id=run.run_id)
    if approvals:
        _out("\nApprovals")
        for a in approvals:
            who = f" by {a.decided_by}" if a.decided_by else ""
            _out(f"  {a.approval_id}  {a.status:<9} {a.tool_name} {json.dumps(a.args, sort_keys=True)}{who}")
    _out("\nAudit trail")
    for e in store.list_audit(run_id=run.run_id):
        bits = " ".join(x for x in (e.tool_name, e.decision) if x)
        _out(f"  #{e.seq:<5} {_fmt_time(e.ts)}  {e.actor:<14} {e.event_type:<20} {bits}")
    return EXIT_OK


def run_detail(store, run_id: str) -> dict[str, Any]:
    """Run + approvals + audit trail as plain data (shared with the API)."""
    from dataclasses import asdict

    run = store.get_run(run_id)
    return {
        "run": asdict(run),
        "approvals": [asdict(a) for a in store.list_approvals(run_id=run_id)],
        "audit": [asdict(e) for e in store.list_audit(run_id=run_id)],
    }


def _cmd_approvals_list(args: argparse.Namespace) -> int:
    from aegis.store import ApprovalStatus

    store = _store(args)
    store.expire_stale_approvals()
    approvals = store.list_approvals(status=None if args.all else ApprovalStatus.PENDING)
    if not approvals:
        _out("No approvals." if args.all else "No pending approvals.")
        return EXIT_OK
    _out(f"{'APPROVAL':<17} {'STATUS':<9} {'RUN':<17} {'EXPIRES':<21} CALL")
    for a in approvals:
        _out(f"{a.approval_id:<17} {a.status:<9} {a.run_id:<17} {_fmt_time(a.expires_at):<21} "
             f"{a.tool_name} {json.dumps(a.args, sort_keys=True)}")
    return EXIT_OK


def _decide(args: argparse.Namespace, approve: bool) -> int:
    from aegis.store import ApprovalError, NotFound

    rt = _runtime(args)
    try:
        a = rt.decide(args.approval_id, approve=approve, decided_by=_actor(), reason=args.reason)
        _out(f"{'Approved' if approve else 'Denied'} {a.approval_id} ({a.tool_name} "
             f"{json.dumps(a.args, sort_keys=True)}) for run {a.run_id}")
        run_id = a.run_id
    except NotFound as exc:
        raise CliError(str(exc)) from None
    except ApprovalError as exc:  # includes ApprovalExpired
        _out(f"Not recorded: {exc}")
        try:
            run_id = rt.store.get_approval(args.approval_id).run_id
        except NotFound:
            return EXIT_USAGE
        if args.no_resume:
            return EXIT_USAGE
        _print_run_outcome(rt.store, asyncio.run(_process(rt, run_id)))
        return EXIT_USAGE
    if args.no_resume:
        return _print_run_outcome(rt.store, rt.store.get_run(run_id))
    return _print_run_outcome(rt.store, asyncio.run(_process(rt, run_id)))


def _cmd_audit_verify(args: argparse.Namespace) -> int:
    anchors = getattr(args, "anchors", None)
    if _is_v2(args):
        return _audit_verify_v2(args, anchors)
    if anchors:
        raise CliError("--anchors needs a schema v2 database (external anchors are a v2 feature)")
    ok, bad = _store(args).verify_audit_chain()
    if ok:
        _out("Audit chain OK.")
        return EXIT_OK
    _out(f"Audit chain BROKEN at entry #{bad}.")
    return EXIT_RUN_FAILED


def _audit_verify_v2(args: argparse.Namespace, anchors: str | None) -> int:
    from aegis.distributed.audit import FileAnchorSink

    if anchors and not Path(anchors).is_file():
        raise CliError(f"{anchors} does not exist")
    report = _store(args).verify_audit(sink=FileAnchorSink(anchors) if anchors else None)
    _out(f"v1 chain: {report.legacy_entries} entries, sealed as anchor 1." if report.sealed
         else f"v1 chain: {report.legacy_entries} entries (not sealed).")
    _out(f"Run chains: {report.chains} chains, {report.chain_entries} entries. Anchors: {report.anchors}.")
    if anchors:
        _out(f"External anchors checked: {report.external_checked}.")
    if report.ok:
        _out("Audit chain OK.")
        return EXIT_OK
    for problem in report.problems:
        _out(f"  - {problem}")
    _out("Audit chain BROKEN" + (f" (first bad entry #{report.first_bad_seq})." if report.first_bad_seq else "."))
    return EXIT_RUN_FAILED


def _cmd_audit_anchor(args: argparse.Namespace) -> int:
    from aegis.distributed.audit import FileAnchorSink

    if not _is_v2(args):
        raise CliError("anchor export needs a schema v2 database (`aegis migrate --to 2`)")
    sink = FileAnchorSink(args.to)
    try:
        last = sink.last()
    except ValueError as exc:
        raise CliError(str(exc)) from None
    record = _store(args).export_anchor(sink, last=last)
    if record is None:
        _out(f"Anchor head already exported to {args.to}.")
    else:
        _out(f"Exported anchor {record.anchor_seq} ({record.anchor_hash[:16]}...) to {args.to}.")
    return EXIT_OK


LIVE_EVAL_DELAY_SECONDS = 4.0  # 60 s / 15 requests: the Gemini free tier's per-minute limit


def _cmd_eval(args: argparse.Namespace) -> int:
    from datetime import UTC, datetime

    from aegis.evals import EvalCaseError, load_cases, run_suite, write_report
    from aegis.models import SCRIPTED_PREFIX, ModelConfigError, describe_model, resolve_model

    try:
        cases = load_cases(args.cases)
    except (OSError, EvalCaseError, ModelConfigError) as exc:
        raise CliError(str(exc)) from None
    if args.only:
        unknown = set(args.only) - {c.id for c in cases}
        if unknown:
            raise CliError(f"unknown case id(s): {sorted(unknown)}")
        cases = [c for c in cases if c.id in args.only]
    live_model = None
    if args.delay is not None and not args.live:
        raise CliError("--delay only applies with --live (offline scripts make no model requests)")
    if args.delay is not None and not 0 <= args.delay <= 600:
        raise CliError("--delay must be between 0 and 600 seconds")
    if args.live:
        if os.environ.get("AEGIS_MODEL", "").startswith(SCRIPTED_PREFIX):
            raise CliError("--live needs AEGIS_MODEL to name a Gemini model, not a script")
        delay = LIVE_EVAL_DELAY_SECONDS if args.delay is None else args.delay
        try:
            live_model = resolve_model(min_request_interval=delay)
        except ModelConfigError as exc:
            raise CliError(str(exc)) from None
        pacing = f"model requests at least {delay:g}s apart" if delay else "no request pacing"
        _out(f"Live evals against {describe_model()}, {pacing} (this calls the model API and may cost money).")
    results = asyncio.run(run_suite(cases, live_model=live_model, timeout_seconds=args.timeout))
    for r in results:
        mark = "SKIP" if r.skipped else ("PASS" if r.passed else "FAIL")
        _out(f"{mark} {r.id:<24} {r.status:<18} {r.duration_s:>6.2f}s  {r.skipped or '; '.join(r.failures)}")
    ran = [r for r in results if not r.skipped]
    passed = sum(r.passed for r in ran)
    var = Path(args.var_dir or os.environ.get("AEGIS_VAR_DIR", "var"))
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    report = write_report(results, var / "evals" / f"{'live' if args.live else 'offline'}-{stamp}.jsonl")
    _out(f"{passed}/{len(ran)} passed ({len(results) - len(ran)} skipped). Report: {report}")
    return EXIT_OK if passed == len(ran) else EXIT_RUN_FAILED


def _cmd_migrate(args: argparse.Namespace) -> int:
    """v2: one-way schema migration (docs/v2/implementation-roadmap.md, Phase 1)."""
    from aegis.distributed.migrate import MigrationError, migrate_to_v2

    if os.environ.get("AEGIS_DATABASE_URL"):
        raise CliError("migrate upgrades a SQLite file; unset AEGIS_DATABASE_URL first (a PostgreSQL database "
                       "starts at schema v2: `aegis db init`)")
    db = Path(args.var_dir or os.environ.get("AEGIS_VAR_DIR", "var")) / "aegis.db"
    try:
        report = migrate_to_v2(db, backup=not args.no_backup)
    except MigrationError as exc:
        raise CliError(str(exc)) from None
    if not report.changed:
        _out(f"{report.db_path} is already at schema v{report.to_version}; nothing to do.")
        return EXIT_OK
    _out(f"Migrated {report.db_path} from schema v{report.from_version} to v{report.to_version}.")
    _out(f"Backup: {report.backup_path}" if report.backup_path else "No backup was made (--no-backup).")
    if report.requeued:
        _out(f"Re-queued {len(report.requeued)} run(s) left RUNNING by a stopped v1 process: {', '.join(report.requeued)}")
    _out("Start workers with `aegis worker`; `aegis run` and `aegis approve` process runs themselves when no "
         "worker is live. AEGIS v1.0.0 can no longer open this database; to go back, restore the backup.")
    return EXIT_OK


def _cmd_pubsub_init(args: argparse.Namespace) -> int:
    """v2: create the Pub/Sub topic and subscriptions, on the emulator only."""
    from aegis.distributed.pubsub import SUBSCRIPTION_ENV, TOPIC_ENV, create_resources, pubsub_config

    config = pubsub_config()
    if config is None:
        raise CliError(f"set {TOPIC_ENV} and {SUBSCRIPTION_ENV} first")
    try:
        created = create_resources(config)
    except Exception as exc:
        if isinstance(exc, ValueError):  # a configuration error: already a clear message
            raise
        raise CliError(f"the Pub/Sub emulator did not answer: {type(exc).__name__}") from None
    for name in created:
        _out(f"Created {name}")
    _out(f"Pub/Sub is ready ({len(created)} created, {4 - len(created)} already there).")
    return EXIT_OK


def _cmd_db_init(args: argparse.Namespace) -> int:
    """v2: create the PostgreSQL schema and ADK's session tables; with --roles, the database roles."""
    if not os.environ.get("AEGIS_DATABASE_URL"):
        raise CliError("set AEGIS_DATABASE_URL to a PostgreSQL database (SQLite needs no init)")
    store = _store(args)
    from aegis.distributed.backend import open_sessions

    async def sessions() -> None:
        service = open_sessions(Path(args.var_dir or "var"), store)
        try:
            await service.prepare_tables()
        finally:
            await service.close()

    asyncio.run(sessions())
    _out(f"{store.path} is ready (schema v{store.schema_version()}).")
    if args.roles:
        from aegis.distributed.pgroles import install_login, install_roles

        _out(f"Roles: {', '.join(install_roles(store))}. Create a login per process, e.g. "
             "CREATE ROLE worker1 LOGIN PASSWORD '...' IN ROLE aegis_worker;")
        for item in args.login or ():
            kind, _, variable = item.partition("=")
            if kind not in ("api", "worker", "readonly") or not variable:
                raise CliError("--login looks like api=ENV_VARIABLE, worker=ENV_VARIABLE or readonly=ENV_VARIABLE")
            if not os.environ.get(variable):
                raise CliError(f"{variable} is not set (it must hold the {kind} login's database URL)")
            try:
                _out(f"Login {install_login(store, kind, os.environ[variable])}: {kind}")
            except ValueError as exc:
                raise CliError(str(exc)) from None
    elif args.login:
        raise CliError("--login needs --roles")
    return EXIT_OK


def _cmd_worker(args: argparse.Namespace) -> int:
    """v2: one worker process. Stops on Ctrl+C / SIGTERM (releasing its runs) or after --idle-exit."""
    import signal

    from aegis.distributed.faults import FaultInjectionRefused, load_fault_plan
    from aegis.distributed.audit import FileAnchorSink, LogAnchorSink
    from aegis.distributed.worker import Worker, WorkerConfig

    if not _is_v2(args):
        raise CliError(f"{_db_path(args)} is not a schema v2 database: run `aegis seed` and "
                       "`aegis migrate --to 2` first")
    if args.min_request_interval is not None:
        if args.min_request_interval < 0:
            raise CliError("--min-request-interval must be >= 0")
        os.environ["AEGIS_MIN_REQUEST_INTERVAL"] = str(args.min_request_interval)  # read by the runtime
    rt = _runtime(args)
    _require_seeded(rt.store)
    try:
        config = WorkerConfig.from_policy(
            rt, worker_id=args.worker_id, capacity=args.capacity, lease_ttl=args.lease_ttl,
            renew_interval=args.renew_interval, renew_margin=args.renew_margin, skew=args.skew,
            heartbeat_interval=args.heartbeat_interval, reap_interval=args.reap_interval,
            poll_interval=args.poll_interval, max_running=args.max_running, drain_budget=args.drain_budget,
            republish_after=args.republish_after, anchor_interval=args.anchor_interval,
            anchor_sink=FileAnchorSink(args.anchor_file) if args.anchor_file else
            LogAnchorSink() if args.anchor_log else None)
    except ValueError as exc:
        raise CliError(str(exc)) from None
    plan = None
    if args.fault_plan:
        try:
            plan = load_fault_plan(args.fault_plan, store=rt.store)
        except FaultInjectionRefused as exc:
            raise CliError(str(exc)) from None
    if args.idle_exit is not None and args.idle_exit < 0:
        raise CliError("--idle-exit must be >= 0")
    if args.retry_base_delay is not None or args.retry_max_delay is not None:
        from dataclasses import replace

        try:
            rt.store.retry = replace(rt.store.retry, **{k: v for k, v in (
                ("base_delay", args.retry_base_delay), ("max_delay", args.retry_max_delay)) if v is not None})
        except ValueError as exc:
            raise CliError(str(exc)) from None
    worker = Worker(rt, config, fault_plan=plan)

    async def main_loop():
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()

        def on_signal(*_: object) -> None:  # first: drain gracefully; second: hand runs back now
            loop.call_soon_threadsafe(worker.force_stop if stop.is_set() else stop.set)

        # SIGBREAK: Ctrl+Break, or CTRL_BREAK_EVENT from a supervisor (Windows has no SIGTERM delivery).
        for sig in (signal.SIGINT, getattr(signal, "SIGTERM", None), getattr(signal, "SIGBREAK", None)):
            if sig is not None:
                signal.signal(sig, on_signal)
        return await worker.run(stop, idle_exit=args.idle_exit)

    if not args.json_summary:
        _out(f"Worker {config.worker_id}: capacity {config.capacity}, lease {config.lease_ttl:g}s "
             f"(Ctrl+C to stop and hand back its runs)")
    stats = asyncio.run(main_loop())
    if args.json_summary:
        _out(json.dumps({"worker_id": config.worker_id, "claimed": stats.claimed, "outcomes": stats.outcomes,
                         "runs": stats.runs, "reclaimed": stats.reclaimed, "max_active": stats.max_active,
                         "adopted": stats.adopted, "hinted_claims": stats.hinted_claims}))
    else:
        _out(f"Worker {config.worker_id} stopped: claimed {stats.claimed}, "
             + (", ".join(f"{k.lower()} {v}" for k, v in sorted(stats.outcomes.items())) or "no runs"))
    _exit_if_threads_linger(EXIT_OK)
    return EXIT_OK


def _exit_if_threads_linger(code: int, grace: float = 2.0) -> None:
    """A stopped worker must exit, or its supervisor waits forever. ADK's aiosqlite connections run
    in non-daemon threads, and a run cancelled while a connection is opening (or waiting on a
    busy lock) can leave one behind that never stops. Every AEGIS write has committed by now
    (the store is synchronous), so after a short grace period end the process anyway."""
    import threading
    import time

    deadline = time.monotonic() + grace
    for t in threading.enumerate():
        if t is not threading.main_thread() and not t.daemon:
            t.join(max(0.0, deadline - time.monotonic()))
    lingering = [t.name for t in threading.enumerate() if t is not threading.main_thread() and not t.daemon
                 and t.is_alive()]
    if lingering:
        logging.getLogger(__name__).warning("ending the process with %d lingering thread(s): %s", len(lingering), ", ".join(lingering[:5]))
        logging.shutdown()
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(code)


def _cmd_workers(args: argparse.Namespace) -> int:
    from aegis.distributed.api import worker_rows

    if not _is_v2(args):
        raise CliError(f"{_db_path(args)} is not a schema v2 database (workers need `aegis migrate --to 2`)")
    rows = worker_rows(_runtime(args), stale_after=args.stale_after)
    if not rows:
        _out("No workers have registered.")
        return EXIT_OK
    width = max(6, *(len(w["worker_id"]) for w in rows))
    _out(f"{'WORKER':<{width}} {'STATE':<9} {'LIVE':<5} {'RUNS':<7} {'LAST HEARTBEAT':<21} HOST/PID")
    for w in rows:
        _out(f"{w['worker_id']:<{width}} {w['state']:<9} {'yes' if w['live'] else 'no':<5} "
             f"{w['active_runs']}/{w['capacity']:<5} {_fmt_time(w['last_heartbeat_at']):<21} {w['host']}/{w['pid']}")
    return EXIT_OK


def _cmd_cancel(args: argparse.Namespace) -> int:
    from aegis.store import IllegalTransition, NotFound, RunStatus

    if not _is_v2(args):
        raise CliError(f"{_db_path(args)} is not a schema v2 database (cancel needs `aegis migrate --to 2`)")
    rt = _runtime(args)
    try:
        run = rt.store.request_cancel(args.run_id, by=args.by)
    except NotFound as exc:
        raise CliError(str(exc)) from None
    except IllegalTransition as exc:
        raise CliError(f"cannot cancel: {exc}") from None
    if run.status is RunStatus.RUNNING:
        _out(f"{run.run_id}: cancel requested; its worker stops it at the next lease renewal")
    else:
        _out(f"{run.run_id}: {run.status}")
    return EXIT_OK


def _cmd_serve(args: argparse.Namespace) -> int:
    from aegis.api import serve

    from aegis.api import check_bind_host
    from aegis.locking import LockHeld, runner_lock_for

    try:
        check_bind_host(args.host)
    except ValueError as exc:
        raise CliError(str(exc)) from None
    rt = _runtime(args)
    _require_seeded(rt.store)
    from aegis.distributed.runtime import DistributedRuntime

    if isinstance(rt, DistributedRuntime):  # v2: leases coordinate; no runner lock, any number of servers
        from aegis.distributed.api import serve_distributed
        from aegis.distributed.worker import Worker, WorkerConfig, default_worker_id

        try:
            worker = Worker(rt, WorkerConfig.from_policy(rt, worker_id=f"serve-{default_worker_id()}"))
            asyncio.run(serve_distributed(rt, worker, host=args.host, port=args.port))
        except ValueError as exc:
            raise CliError(str(exc)) from None
        except KeyboardInterrupt:
            pass
        return EXIT_OK
    try:
        with runner_lock_for(rt.store.path):  # held for the server's lifetime
            asyncio.run(serve(rt, _manager(rt), host=args.host, port=args.port))
    except LockHeld as exc:
        raise CliError(f"{exc}; stop it first") from None
    except ValueError as exc:
        raise CliError(str(exc)) from None
    except KeyboardInterrupt:
        pass
    return EXIT_OK


# ---------------------------------------------------------------- parser
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="aegis", description="AEGIS local agent runtime",
                                     formatter_class=argparse.RawDescriptionHelpFormatter,
                                     epilog="Exit codes: 0 ok, 1 run failed, 2 usage/config error, 10 awaiting approval.")
    parser.add_argument("-V", "--version", action="version", version=f"aegis {__version__}")
    parser.add_argument("--var-dir", help="data folder (default: $AEGIS_VAR_DIR or ./var)")
    parser.add_argument("--policy", help="policy file (default: $AEGIS_POLICY or the repo's policy.yaml)")
    parser.add_argument("-v", "--verbose", action="store_true", help="show ADK and HTTP server logs")
    sub = parser.add_subparsers(dest="command")

    p = sub.add_parser("seed", help="load the offline demo dataset")
    p.add_argument("--seed-dir", help="directory with the seed CSVs (default: data/seed)")
    p.set_defaults(func=_cmd_seed)

    p = sub.add_parser("run", help="submit a task and process it now")
    p.add_argument("task", nargs="+", help="what you want done, in plain language")
    p.add_argument("--queue-only", action="store_true", help="only queue it (for a running `aegis serve`)")
    p.set_defaults(func=_cmd_run)

    runs = sub.add_parser("runs", help="inspect runs").add_subparsers(dest="runs_command", required=True)
    p = runs.add_parser("list", help="list runs")
    p.add_argument("--status", help="QUEUED, RUNNING, AWAITING_APPROVAL, SUCCEEDED, FAILED, CANCELLED, TIMED_OUT")
    p.add_argument("--limit", type=int, default=50)
    p.set_defaults(func=_cmd_runs_list)
    p = runs.add_parser("show", help="run details, approvals and audit trail")
    p.add_argument("run_id")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_runs_show)

    approvals = sub.add_parser("approvals", help="inspect approvals").add_subparsers(dest="approvals_command",
                                                                                    required=True)
    p = approvals.add_parser("list", help="pending approvals")
    p.add_argument("--all", action="store_true", help="include decided, consumed and expired ones")
    p.set_defaults(func=_cmd_approvals_list)

    for name, approve in (("approve", True), ("deny", False)):
        p = sub.add_parser(name, help=f"{name} a pending approval, then resume its run")
        p.add_argument("approval_id")
        p.add_argument("--reason", help="recorded in the audit log")
        p.add_argument("--no-resume", action="store_true", help="record the decision only")
        p.set_defaults(func=lambda a, _approve=approve: _decide(a, _approve))

    audit = sub.add_parser("audit", help="audit log tools").add_subparsers(dest="audit_command", required=True)
    p = audit.add_parser("verify", help="check the audit log's hash chain")
    p.add_argument("--anchors", metavar="FILE", help="v2: also check anchors exported to FILE")
    p.set_defaults(func=_cmd_audit_verify)
    p = audit.add_parser("anchor", help="v2: export the audit anchor head outside the database")
    p.add_argument("--to", required=True, metavar="FILE", help="JSON-lines file to append to")
    p.set_defaults(func=_cmd_audit_anchor)

    p = sub.add_parser("eval", help="run the behavioural eval set (offline scripts, or --live)")
    p.add_argument("--cases", default=str(Path(__file__).resolve().parents[2] / "evals" / "cases.jsonl"))
    p.add_argument("--live", action="store_true", help="use the configured Gemini model instead of the scripts")
    p.add_argument("--only", nargs="+", metavar="ID", help="run only these case ids")
    p.add_argument("--timeout", type=float, help="per-run timeout in seconds (may only lower policy.yaml's)")
    p.add_argument("--delay", type=float, metavar="SECONDS",
                   help=f"--live only: start model requests at least this far apart, across all cases "
                        f"(default {LIVE_EVAL_DELAY_SECONDS:g}, i.e. at most 15 requests/minute for the free tier; "
                        f"0 disables)")
    p.set_defaults(func=_cmd_eval)

    p = sub.add_parser("migrate", help="v2: upgrade the database schema (one-way; backs up first)")
    p.add_argument("--to", type=int, choices=[2], required=True, help="target schema version")
    p.add_argument("--no-backup", action="store_true", help="skip the backup copy (not recommended)")
    p.set_defaults(func=_cmd_migrate)

    db = sub.add_parser("db", help="v2: PostgreSQL database tools").add_subparsers(dest="db_command", required=True)
    p = db.add_parser("init", help="create the schema in the database named by AEGIS_DATABASE_URL")
    p.add_argument("--roles", action="store_true", help="also create the API, worker and read-only roles")
    p.add_argument("--login", action="append", metavar="KIND=ENV_VARIABLE",
                   help="also create or update the login in that variable's database URL "
                        "(KIND: api, worker or readonly; repeatable; needs --roles)")
    p.set_defaults(func=_cmd_db_init)

    pubsub = sub.add_parser("pubsub", help="v2: Pub/Sub wake-up tools (emulator only)")
    p = pubsub.add_subparsers(dest="pubsub_command", required=True).add_parser(
        "init", help="create the topic, subscription and dead-letter topic on the Pub/Sub emulator")
    p.set_defaults(func=_cmd_pubsub_init)

    p = sub.add_parser("worker", help="v2: run a worker (claims runs from the shared database)")
    p.add_argument("--worker-id", help="unique id (default: host-pid-random)")
    p.add_argument("--capacity", type=int, help="runs at once (default: policy.yaml's max_concurrent_runs)")
    p.add_argument("--lease-ttl", type=float, help="lease length in seconds (default 30)")
    p.add_argument("--renew-interval", type=float, help="renew leases every N seconds (default 10)")
    p.add_argument("--renew-margin", type=float, help="stop a run this long before an unrenewable lease ends (5)")
    p.add_argument("--skew", type=float, help="clock-skew allowance before reclaiming a lease (default 5)")
    p.add_argument("--heartbeat-interval", type=float, help="seconds between heartbeats (default 5)")
    p.add_argument("--reap-interval", type=float, help="seconds between reaper passes (default 5)")
    p.add_argument("--poll-interval", type=float, help="seconds between backstop queue polls (default 1)")
    p.add_argument("--max-running", type=int, help="global cap on RUNNING runs across all workers")
    p.add_argument("--retry-base-delay", type=float, help="backoff after a run's first failure (default 5 s)")
    p.add_argument("--retry-max-delay", type=float, help="longest backoff between a run's attempts (default 300 s)")
    p.add_argument("--idle-exit", type=float, metavar="SECONDS", help="exit after this long with nothing to do")
    p.add_argument("--drain-budget", type=float, help="on stop, seconds for in-flight runs to park or finish (5)")
    p.add_argument("--republish-after", type=float, help="re-announce runs unclaimed for N seconds (default 30)")
    p.add_argument("--min-request-interval", type=float, metavar="SECONDS",
                   help="space live model requests across all workers (default $AEGIS_MIN_REQUEST_INTERVAL or 0)")
    where = p.add_mutually_exclusive_group()
    where.add_argument("--anchor-file", metavar="FILE", help="export the audit anchor head to FILE (one file per worker)")
    where.add_argument("--anchor-log", action="store_true", help="export the audit anchor head as log events (cloud)")
    p.add_argument("--anchor-interval", type=float, metavar="SECONDS", help="anchor export interval (default 300)")
    p.add_argument("--fault-plan", help=argparse.SUPPRESS)  # tests only; needs AEGIS_ALLOW_FAULT_INJECTION=1
    p.add_argument("--json-summary", action="store_true", help="print a JSON summary line on exit")
    p.set_defaults(func=_cmd_worker)

    p = sub.add_parser("workers", help="v2: list workers and their heartbeats")
    p.add_argument("--stale-after", type=float, default=15.0, help="heartbeat age that counts as not live")
    p.set_defaults(func=_cmd_workers)

    p = sub.add_parser("cancel", help="v2: cancel a run")
    p.add_argument("run_id")
    p.add_argument("--by", default="cli-user", help="who is cancelling (recorded in the audit log)")
    p.set_defaults(func=_cmd_cancel)

    p = sub.add_parser("serve-cloud", help="v2: the API for Google Cloud, behind Identity-Aware Proxy")
    p.add_argument("--port", type=int, help="default: $PORT or 8080")
    p.set_defaults(func=_cmd_serve_cloud)

    p = sub.add_parser("serve", help="localhost API and background run manager")
    p.add_argument("--host", default="127.0.0.1", help="loopback address only (127.0.0.1, ::1 or localhost)")
    p.add_argument("--port", type=int, default=8765)
    p.set_defaults(func=_cmd_serve)
    return parser


def _cmd_serve_cloud(args: argparse.Namespace) -> int:
    """v2: the API behind Google Identity-Aware Proxy. No worker, no model key."""
    from aegis.distributed.cloud_api import cloud_api_config, open_api_runtime, serve_cloud

    if not os.environ.get("AEGIS_DATABASE_URL"):
        raise CliError("serve-cloud needs AEGIS_DATABASE_URL (PostgreSQL)")
    try:
        config = cloud_api_config(os.environ)
        port = args.port or int(os.environ.get("PORT") or 8080)
    except ValueError as exc:
        raise CliError(str(exc)) from None
    asyncio.run(serve_cloud(open_api_runtime(var_dir=args.var_dir, policy_path=args.policy), config, port=port))
    return EXIT_OK


def _configure_logging(verbose: bool, var_dir: str | None) -> None:
    from aegis.logs import CLOUD_FORMAT, configure_cloud_logging, configure_jsonl_logging

    if os.environ.get("AEGIS_LOG_FORMAT") == CLOUD_FORMAT:
        configure_cloud_logging()
        if not verbose:
            logging.getLogger("google_adk").setLevel(logging.ERROR)
            logging.getLogger("google").setLevel(logging.ERROR)
        return
    logging.basicConfig(level=logging.INFO if verbose else logging.WARNING, format="%(name)s: %(message)s")
    for h in logging.getLogger().handlers:  # the console stays quiet; the JSONL file gets INFO events
        h.setLevel(logging.INFO if verbose else logging.WARNING)
    configure_jsonl_logging(var_dir or os.environ.get("AEGIS_VAR_DIR", "var"))
    if not verbose:
        # ADK logs performance hints and per-call notes at WARNING; AEGIS's own warnings still show.
        logging.getLogger("google_adk").setLevel(logging.ERROR)
        logging.getLogger("google").setLevel(logging.ERROR)


def _on_postgres(args: argparse.Namespace) -> int:
    """Run a command against AEGIS_DATABASE_URL, reporting connection problems without a traceback."""
    import sqlite3

    from aegis.distributed.store import SchemaUpgradeRequired

    try:
        from aegis.distributed.pgsql import check_url

        check_url(os.environ["AEGIS_DATABASE_URL"])
    except (ImportError, ValueError) as exc:
        raise CliError(f"AEGIS_DATABASE_URL: {exc}") from None
    try:
        return args.func(args)
    except (SchemaUpgradeRequired, sqlite3.OperationalError, sqlite3.ProgrammingError) as exc:
        raise CliError(f"database: {exc}") from exc


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    except SystemExit as exc:  # argparse exits for --version/--help/errors
        return int(exc.code or 0)
    if not getattr(args, "func", None):
        parser.print_help()
        return EXIT_OK
    try:
        from dotenv import find_dotenv, load_dotenv

        # Search from the current folder, not from this source file: otherwise the project's
        # .env (with real keys) is loaded wherever aegis runs, including inside tests.
        load_dotenv(find_dotenv(usecwd=True), override=False)  # real environment wins over .env
    except ImportError:  # pragma: no cover
        pass
    _configure_logging(args.verbose, args.var_dir)
    from aegis.store import StoreError

    from aegis.distributed.pubsub import PubSubConfigError

    try:
        if os.environ.get("AEGIS_DATABASE_URL"):
            return _on_postgres(args)
        return args.func(args)
    except (CliError, PubSubConfigError) as exc:
        print(f"aegis: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except StoreError as exc:
        if "newer than this code" not in str(exc):
            raise
        print(f"aegis: {exc}: this database was migrated for AEGIS v2 (`aegis migrate --to 2`) and this command "
              "cannot open it. To go back to v1, restore the copy in the backups folder.", file=sys.stderr)
        return EXIT_USAGE
    finally:
        from aegis.logs import close_jsonl_logging

        close_jsonl_logging()


if __name__ == "__main__":
    raise SystemExit(main())
