"""AEGIS command-line interface.

  aegis seed                          load the offline demo dataset
  aegis run "<task>" [--queue-only]   submit a task and process it now
  aegis runs list [--status S]        list runs
  aegis runs show <run_id>            run details, approvals and audit trail
  aegis approvals list [--all]        pending approvals (or all)
  aegis approve <approval_id>         approve, then resume the run
  aegis deny <approval_id>            deny, then resume the run (the tool never runs)
  aegis audit verify                  check the audit log's hash chain
  aegis eval [--live]                 run the behavioural eval set
  aegis serve [--port N]              localhost API + background run manager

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
def _store(args: argparse.Namespace):
    from aegis.store import default_db_path
    from aegis.tools.demo_ops import open_demo_store

    return open_demo_store(Path(args.var_dir) / "aegis.db" if args.var_dir else default_db_path())


def _runtime(args: argparse.Namespace):
    from aegis.models import ModelConfigError
    from aegis.policy import PolicyError
    from aegis.runtime import open_runtime

    try:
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
    from aegis.locking import runner_lock_for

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


# ---------------------------------------------------------------- commands
def _cmd_seed(args: argparse.Namespace) -> int:
    from aegis.tools.demo_ops import DEFAULT_SEED_DIR, SeedError, load_seed

    store = _store(args)
    try:
        counts = load_seed(store, Path(args.seed_dir) if args.seed_dir else DEFAULT_SEED_DIR)
    except SeedError as exc:
        raise CliError(str(exc)) from None
    if not counts:
        _out(f"Already seeded: {store.path} (delete the var/ folder to start over).")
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
    ok, bad = _store(args).verify_audit_chain()
    if ok:
        _out("Audit chain OK.")
        return EXIT_OK
    _out(f"Audit chain BROKEN at entry #{bad}.")
    return EXIT_RUN_FAILED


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
    p.set_defaults(func=_cmd_audit_verify)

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

    p = sub.add_parser("serve", help="localhost API and background run manager")
    p.add_argument("--host", default="127.0.0.1", help="loopback address only (127.0.0.1, ::1 or localhost)")
    p.add_argument("--port", type=int, default=8765)
    p.set_defaults(func=_cmd_serve)
    return parser


def _configure_logging(verbose: bool, var_dir: str | None) -> None:
    from aegis.logs import configure_jsonl_logging

    logging.basicConfig(level=logging.INFO if verbose else logging.WARNING, format="%(name)s: %(message)s")
    for h in logging.getLogger().handlers:  # the console stays quiet; the JSONL file gets INFO events
        h.setLevel(logging.INFO if verbose else logging.WARNING)
    configure_jsonl_logging(var_dir or os.environ.get("AEGIS_VAR_DIR", "var"))
    if not verbose:
        # ADK logs performance hints and per-call notes at WARNING; AEGIS's own warnings still show.
        logging.getLogger("google_adk").setLevel(logging.ERROR)
        logging.getLogger("google").setLevel(logging.ERROR)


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
    try:
        return args.func(args)
    except CliError as exc:
        print(f"aegis: {exc}", file=sys.stderr)
        return EXIT_USAGE
    finally:
        from aegis.logs import close_jsonl_logging

        close_jsonl_logging()


if __name__ == "__main__":
    raise SystemExit(main())
