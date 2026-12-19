"""Drive one AEGIS run through ADK: start, park for approval, resume, recover.

The human never talks to ADK directly. The approvals table is the single source
of truth:

1. A SENSITIVE call makes ADK emit ``adk_request_confirmation`` and end the
   invocation. ``advance`` then records one AEGIS approval per outstanding
   confirmation (tool, args, args hash, expiry, both call ids) and parks the run
   as AWAITING_APPROVAL.
2. ``decide`` records a person's decision. When no approval of the run is still
   PENDING, the run goes back to QUEUED.
3. The next ``advance`` answers each confirmation from the stored decision
   (only APPROVED counts as yes; DENIED and EXPIRED are no) and resumes the same
   invocation. The tool then consumes the approval inside its own transaction
   (Store.execute_once), so it runs at most once, and only with the exact
   arguments that were approved.

Everything here is derived from the persisted session and store, so a fresh
process can continue any run (see ``recover``). Event walking follows
references/project-05-adk-mcp-app/auraretail_agent/runtime.py:117-162, with a
persistent session store instead of InMemorySessionService (D6).

Concurrency limits, timeouts and the queue loop are aegis.runner's job (Hour 7).
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from google.adk.apps import App
from google.adk.events import Event
from google.adk.runners import Runner
from google.adk.sessions import BaseSessionService, Session
from google.adk.sessions.sqlite_session_service import SqliteSessionService
from google.genai import types

from aegis.logs import log_event
from aegis.policy import STATE_RUN_ID, Policy, load_policy
from aegis.secret_scan import redact
from aegis.store import (
    TERMINAL_RUN_STATUSES,
    Approval,
    ApprovalExpired,
    ApprovalStatus,
    IllegalTransition,
    Run,
    RunStatus,
    Store,
)

log = logging.getLogger(__name__)

CONFIRM_FC = "adk_request_confirmation"


class RunAlreadyClaimed(IllegalTransition):
    """The run was not QUEUED when we tried to claim it: another worker has it, or it already finished."""


class RunStateError(Exception):
    """Raised for runs that can't be advanced (wrong state, inconsistent session)."""


@dataclass
class DriveResult:
    invocation_ids: list[str] = field(default_factory=list)
    final_text: str | None = None
    events: int = 0


@dataclass(frozen=True)
class PendingConfirmation:
    confirmation_call_id: str
    function_call_id: str
    tool_name: str
    args: dict[str, Any]
    invocation_id: str


def outstanding_confirmations(session: Session) -> list[PendingConfirmation]:
    """Confirmation requests in the session that have not been answered yet."""
    asked: dict[str, PendingConfirmation] = {}
    answered: set[str] = set()
    for ev in session.events:
        for fc in ev.get_function_calls():
            if fc.name == CONFIRM_FC and fc.id:
                orig = dict((fc.args or {}).get("originalFunctionCall") or {})
                asked[fc.id] = PendingConfirmation(
                    confirmation_call_id=fc.id,
                    function_call_id=str(orig.get("id") or ""),
                    tool_name=str(orig.get("name") or ""),
                    args=dict(orig.get("args") or {}),
                    invocation_id=ev.invocation_id,
                )
        for fr in ev.get_function_responses():
            if fr.name == CONFIRM_FC and fr.id:
                answered.add(fr.id)
    return [p for cid, p in asked.items() if cid not in answered]


def _text_of(ev: Event) -> str | None:
    if not ev.content or not ev.content.parts:
        return None
    texts = [p.text for p in ev.content.parts if p.text and not getattr(p, "thought", False)]
    return "\n".join(texts) if texts else None


def _final_text(events: list[Event]) -> str | None:
    """Text of the last final agent response in ``events`` (None if the last turn wasn't final)."""
    for ev in reversed(events):
        if ev.author == "user":
            return None
        if ev.is_final_response() and (text := _text_of(ev)):
            return text
        if ev.get_function_calls() or ev.get_function_responses():
            return None
    return None


class AegisRuntime:
    def __init__(self, *, store: Store, app: App, session_service: BaseSessionService, policy: Policy) -> None:
        self.store = store
        self.app = app
        self.policy = policy
        self.session_service = session_service
        self.runner = Runner(app=app, session_service=session_service)

    # ---------------------------------------------------------------- public API
    def submit(self, task: str, *, user_id: str = "local-user") -> Run:
        return self.store.create_run(task, user_id=user_id)

    async def advance(self, run_id: str, *, abort_signal: asyncio.Event | None = None,
                      on_abort: RunStatus = RunStatus.CANCELLED) -> Run:
        """Take a QUEUED run as far as it can go: to SUCCEEDED, FAILED or AWAITING_APPROVAL."""
        try:
            run = self.store.transition_run(run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)
        except IllegalTransition as exc:
            raise RunAlreadyClaimed(str(exc)) from None
        started = time.monotonic()
        log_event("run.started", run_id=run_id, attempt=run.attempts, resume=run.session_id is not None)
        out = await self._advance_running(run, abort_signal, on_abort)
        fields: dict[str, Any] = {"run_id": run_id, "status": str(out.status),
                                  "duration_ms": round((time.monotonic() - started) * 1000)}
        if out.status is RunStatus.AWAITING_APPROVAL:
            fields["pending_approvals"] = len(self.store.list_approvals(status=ApprovalStatus.PENDING, run_id=run_id))
            log_event("run.parked", **fields)
        else:
            if out.error:
                fields["error"] = out.error
            log_event("run.finished", logging.INFO if out.status is RunStatus.SUCCEEDED else logging.WARNING,
                      **fields)
        return out

    async def _advance_running(self, run: Run, abort_signal: asyncio.Event | None, on_abort: RunStatus) -> Run:
        run_id = run.run_id
        try:
            session = await self._ensure_session(run)
            if self._finished_already(session):
                # A previous process got the final answer but died before recording it.
                return self.store.transition_run(run_id, RunStatus.SUCCEEDED,
                                                 result_text=_final_text(session.events) or "")
            message, invocation_id = await self._next_input(run, session)
            if message is None and invocation_id is None:
                return self.store.get_run(run_id)  # parked again by _next_input
            result = await self._drive(run, message, invocation_id, abort_signal)
            if abort_signal is not None and abort_signal.is_set():
                return self.store.transition_run(run_id, on_abort, error=f"aborted ({on_abort})")
            session = await self._get_session(run)
            pending = outstanding_confirmations(session)
            if pending:
                self._ensure_approvals(run, pending)
                return self.store.transition_run(run_id, RunStatus.AWAITING_APPROVAL)
            return self.store.transition_run(run_id, RunStatus.SUCCEEDED, result_text=result.final_text or "")
        except Exception as exc:
            log.error("run %s failed: %s", run_id, redact(f"{type(exc).__name__}: {exc}"))
            current = self.store.get_run(run_id)
            if current.status in TERMINAL_RUN_STATUSES:
                raise
            return self.store.transition_run(run_id, RunStatus.FAILED,
                                             error=redact(f"{type(exc).__name__}: {exc}")[:2000])

    def decide(self, approval_id: str, *, approve: bool, decided_by: str, reason: str | None = None) -> Approval:
        """Record a human decision. Releases the run to QUEUED once nothing is PENDING."""
        try:
            approval = self.store.decide_approval(approval_id, approve=approve, decided_by=decided_by, reason=reason)
        except ApprovalExpired:
            self.release_if_ready(self.store.get_approval(approval_id).run_id)
            raise
        self.release_if_ready(approval.run_id)
        log_event("approval.decided", run_id=approval.run_id, approval_id=approval_id, status=str(approval.status),
                  tool=approval.tool_name, decided_by=decided_by)
        return approval

    def release_if_ready(self, run_id: str) -> bool:
        """AWAITING_APPROVAL -> QUEUED when every approval of the run is decided (or expired)."""
        if self.store.get_run(run_id).status is not RunStatus.AWAITING_APPROVAL:
            return False
        if self.store.list_approvals(status=ApprovalStatus.PENDING, run_id=run_id):
            return False
        try:
            self.store.transition_run(run_id, RunStatus.QUEUED, expected=RunStatus.AWAITING_APPROVAL)
        except IllegalTransition:
            return False  # someone else released it first
        return True

    def sweep_expired(self) -> int:
        """Expire stale approvals; release runs that were only waiting on them. Returns runs released."""
        self.store.expire_stale_approvals()
        return sum(self.release_if_ready(r.run_id) for r in self.store.list_runs(RunStatus.AWAITING_APPROVAL, 10_000))

    def recover(self) -> list[str]:
        """Re-queue runs a dead process left RUNNING. ``advance`` resumes them from their checkpoint."""
        recovered = []
        for run in self.store.runs_to_recover():
            try:
                self.store.transition_run(run.run_id, RunStatus.QUEUED, expected=RunStatus.RUNNING,
                                          error="recovered after process exit")
                recovered.append(run.run_id)
            except IllegalTransition:
                pass
        return recovered

    # ---------------------------------------------------------------- internals
    async def _get_session(self, run: Run) -> Session:
        session = await self.session_service.get_session(app_name=self.app.name, user_id=run.user_id,
                                                         session_id=run.session_id or run.run_id)
        if session is None:
            raise RunStateError(f"session for run {run.run_id} is missing")
        return session

    async def _ensure_session(self, run: Run) -> Session:
        session_id = run.session_id or run.run_id
        session = await self.session_service.get_session(app_name=self.app.name, user_id=run.user_id,
                                                         session_id=session_id)
        if session is None:
            session = await self.session_service.create_session(
                app_name=self.app.name, user_id=run.user_id, session_id=session_id,
                state={STATE_RUN_ID: run.run_id},
            )
        elif session.state.get(STATE_RUN_ID) != run.run_id:
            raise RunStateError(f"session {session_id} belongs to run {session.state.get(STATE_RUN_ID)!r}")
        if run.session_id is None:
            self.store.bind_session(run.run_id, session_id=session_id)
        return session

    @staticmethod
    def _finished_already(session: Session) -> bool:
        return bool(session.events) and not outstanding_confirmations(session) and \
            _final_text(session.events) is not None

    async def _next_input(self, run: Run, session: Session) -> tuple[types.Content | None, str | None]:
        if not session.events:
            return types.Content(role="user", parts=[types.Part.from_text(text=run.task)]), None
        invocation_id = run.invocation_id or session.events[-1].invocation_id
        pending = outstanding_confirmations(session)
        if not pending:
            return None, invocation_id  # crash recovery: continue the invocation from its checkpoint
        approvals = self._ensure_approvals(run, pending)
        if any(a.status is ApprovalStatus.PENDING for a in approvals):
            # Not decided yet (e.g. recovered mid-pause): park the run again.
            self.store.transition_run(run.run_id, RunStatus.AWAITING_APPROVAL)
            return None, None
        parts = [
            types.Part(function_response=types.FunctionResponse(
                id=p.confirmation_call_id, name=CONFIRM_FC,
                response={"confirmed": a.status is ApprovalStatus.APPROVED},
            ))
            for p, a in zip(pending, approvals, strict=True)
        ]
        return types.Content(role="user", parts=parts), pending[0].invocation_id

    def _ensure_approvals(self, run: Run, pending: list[PendingConfirmation]) -> list[Approval]:
        """One stored approval per outstanding confirmation (idempotent)."""
        out = []
        for p in pending:
            existing = self.store.find_approval(run_id=run.run_id, function_call_id=p.function_call_id)
            if existing is not None and existing.confirmation_call_id == p.confirmation_call_id:
                out.append(existing)
                continue
            out.append(self.store.create_approval(
                run_id=run.run_id, tool_name=p.tool_name, args=p.args, function_call_id=p.function_call_id,
                confirmation_call_id=p.confirmation_call_id,
                ttl_seconds=self.policy.limits.approval_ttl_seconds,
            ))
        return out

    async def _drive(self, run: Run, message: types.Content | None, invocation_id: str | None,
                     abort_signal: asyncio.Event | None) -> DriveResult:
        result = DriveResult()
        events: list[Event] = []
        async for ev in self.runner.run_async(
            user_id=run.user_id, session_id=run.session_id or run.run_id, new_message=message,
            invocation_id=invocation_id, abort_signal=abort_signal,
        ):
            result.events += 1
            events.append(ev)
            if ev.invocation_id and ev.invocation_id not in result.invocation_ids:
                result.invocation_ids.append(ev.invocation_id)
                if invocation_id is None and len(result.invocation_ids) == 1:
                    self.store.bind_session(run.run_id, session_id=run.session_id or run.run_id,
                                            invocation_id=ev.invocation_id)
                    run = self.store.get_run(run.run_id)
        result.final_text = _final_text(events)
        return result


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def default_policy_path() -> Path:
    return Path(os.environ.get("AEGIS_POLICY") or PROJECT_ROOT / "policy.yaml")


def open_runtime(*, var_dir: Path | str | None = None, policy_path: Path | str | None = None,
                 model: Any = None, workspace_root: Path | str | None = None) -> AegisRuntime:
    """Wire the real stack: var/aegis.db, var/sessions.db, policy.yaml, the tool packs, the agents.

    ``model``: a model factory/instance; default resolves ``AEGIS_MODEL`` (aegis.models.resolve_model),
    which refuses a Gemini model without credentials.
    """
    from aegis.agents import build_app
    from aegis.models import resolve_model
    from aegis.tools.demo_ops import open_demo_store
    from aegis.tools.packs import DEFAULT_WORKSPACE_ROOT, build_registry

    var = Path(var_dir) if var_dir else Path(os.environ.get("AEGIS_VAR_DIR", "var"))
    var.mkdir(parents=True, exist_ok=True)
    store = open_demo_store(var / "aegis.db")
    registry = build_registry(store, workspace_root or DEFAULT_WORKSPACE_ROOT)
    policy = load_policy(policy_path or default_policy_path(), registry)
    app = build_app(policy, registry, store, model if model is not None else resolve_model())
    return AegisRuntime(store=store, app=app, session_service=SqliteSessionService(db_path=str(var / "sessions.db")),
                        policy=policy)
