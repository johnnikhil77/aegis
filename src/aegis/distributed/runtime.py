"""AegisRuntime for distributed workers: the v1 run logic, driven under a lease.

Nothing in v1's run logic changes. The worker claims a run (``DistributedStore.claim_next``)
and calls ``advance_claimed(lease)``, which runs v1's ``_advance_running`` inside
``holding(lease)``. Every store write that logic makes is then fenced: ``transition_run``
becomes ``finish``/``release``, and ``execute_once``, ``create_approval``, ``bind_session``,
``append_audit`` and ADK session appends check the lease (docs/v2/distributed-architecture.md §6).
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from pathlib import Path
from typing import Any

from google.adk.sessions import Session

from aegis.distributed.backend import open_sessions, open_store
from aegis.distributed.store import DistributedStore, Lease, holding
from aegis.logs import log_event
from aegis.runtime import (
    CONFIRM_FC,
    AegisRuntime,
    DriveResult,
    RunStateError,
    default_policy_path,
    outstanding_confirmations,
)
from aegis.store import ApprovalStatus, IllegalTransition, Run, RunStatus


def unanswered_calls(session: Session) -> list[str]:
    """Names of the tools that an agent called and that never returned anything to it."""
    answered = {r.id for e in session.events for r in e.get_function_responses()}
    return [c.name or "?" for e in session.events if e.author != "user" for c in e.get_function_calls()
            if c.name != CONFIRM_FC and c.id not in answered]


class DistributedRuntime(AegisRuntime):
    store: DistributedStore

    async def advance(self, run_id: str, **_: Any) -> Run:
        raise IllegalTransition("in distributed mode runs are processed by workers (aegis.distributed.worker)")

    def recover(self) -> list[str]:
        # v1's recovery re-queues every RUNNING run, which is only safe when no other process
        # can be running them. Workers use lease expiry instead (DistributedStore.reclaim_expired).
        return []

    async def _drive(self, run: Run, message: Any, invocation_id: str | None,
                     abort_signal: asyncio.Event | None) -> DriveResult:
        """v1's, plus a check: an invocation that ended while it still owed a tool call did not do its
        work, whatever ADK made of it. Fail the run rather than record a success."""
        result = await super()._drive(run, message, invocation_id, abort_signal)
        if abort_signal is None or not abort_signal.is_set():
            session = await self._get_session(run)
            if (owed := unanswered_calls(session)) and not outstanding_confirmations(session):
                raise RunStateError(f"the agents stopped without running {', '.join(owed)}")
        return result

    async def advance_claimed(self, lease: Lease, *, abort_signal: asyncio.Event | None = None,
                              on_abort: RunStatus = RunStatus.TIMED_OUT) -> Run:
        """Take a run this worker has claimed as far as it can go. Raises LeaseLost if the lease
        is lost on the way; then nothing more was written for the run."""
        with holding(lease):
            run = self.store.get_run(lease.run_id)
            started = time.monotonic()
            log_event("run.started", run_id=run.run_id, worker=lease.worker_id, fence=lease.fence,
                      attempt=run.attempts, resume=run.session_id is not None)
            out = await self._advance_running(run, abort_signal, on_abort)
            fields: dict[str, Any] = {"run_id": run.run_id, "status": str(out.status), "worker": lease.worker_id,
                                      "fence": lease.fence, "duration_ms": round((time.monotonic() - started) * 1000)}
            if out.status is RunStatus.AWAITING_APPROVAL:
                fields["pending_approvals"] = len(self.store.list_approvals(status=ApprovalStatus.PENDING,
                                                                            run_id=run.run_id))
                log_event("run.parked", **fields)
            else:
                if out.error:
                    fields["error"] = out.error
                log_event("run.finished", logging.INFO if out.status is RunStatus.SUCCEEDED else logging.WARNING,
                          **fields)
            return out


def open_distributed_runtime(*, var_dir: Path | str | None = None, policy_path: Path | str | None = None,
                             model: Any = None, workspace_root: Path | str | None = None,
                             store: DistributedStore | None = None,
                             min_request_interval: float | None = None) -> DistributedRuntime:
    """v2 twin of aegis.runtime.open_runtime: same agents, tools and policy, over a schema v2
    store with the fenced session service (aegis.distributed.backend picks the database). Live models are paced through the store
    (aegis.distributed.pacing) when ``min_request_interval`` (default: AEGIS_MIN_REQUEST_INTERVAL) > 0."""
    from aegis.agents import build_app
    from aegis.policy import load_policy
    from aegis.tools.demo_ops import DEMO_SCHEMA
    from aegis.tools.packs import DEFAULT_WORKSPACE_ROOT, build_registry

    var = Path(var_dir) if var_dir else Path(os.environ.get("AEGIS_VAR_DIR", "var"))
    var.mkdir(parents=True, exist_ok=True)
    store = store or open_store(var / "aegis.db", extra_schema=[DEMO_SCHEMA])
    registry = build_registry(store, workspace_root or DEFAULT_WORKSPACE_ROOT)
    policy = load_policy(policy_path or default_policy_path(), registry)
    if model is None:
        from aegis.distributed.pacing import interval_from_env, resolve_shared_model

        interval = interval_from_env() if min_request_interval is None else min_request_interval
        model = resolve_shared_model(store, min_request_interval=interval)
    app = build_app(policy, registry, store, model)
    return DistributedRuntime(store=store, app=app, session_service=open_sessions(var, store), policy=policy)
