"""ADK session store with a lease check before every append (docs/v2/distributed-architecture.md §6.4).

ADK's session events are not written in AEGIS's transaction, so this is the layered defence
the design describes, not a fence in the strict sense:

1. before each append, the worker's lease for the session's run must still be current
   (``DistributedStore.check_lease``); otherwise ``LeaseLost`` and nothing is appended;
2. ADK's own stale-writer detection (``StaleSessionError``) catches the remaining window
   (a takeover between the check and the append);
3. tools, approvals and run transitions are strongly fenced, so even an event that slips
   through cannot cause a side effect.

An append without the run's lease in the current context is refused (``NoLease``): in
distributed mode only the run's owner writes its session.

**Crash reports are not stored.** When an exception leaves an agent, ADK appends an event with
only an error code and message. After a tool call that never finished, that event makes ADK take
the call for one that is answered from outside: resuming the invocation would stop at once, and
the run would look finished without having run the tool. Left out, the session looks the same as
after a crash, and ADK runs the call again. The error itself is in the run's record and the logs.
"""

from __future__ import annotations

from google.adk.events import Event
from google.adk.sessions import Session
from google.adk.sessions.sqlite_session_service import SqliteSessionService

from aegis.distributed import faults
from aegis.distributed.store import DistributedStore, Lease, NoLease, held_lease
from aegis.policy import STATE_RUN_ID


def owning_lease(session: Session) -> Lease | None:
    """The lease under which the current context may append to ``session``; None if the session is
    not an AEGIS run's. Raises NoLease for a run whose lease the context does not hold."""
    run_id = session.state.get(STATE_RUN_ID)
    faults.hit("before_session_append", run_id)
    if not run_id:
        return None
    lease = held_lease(run_id)
    if lease is None:
        raise NoLease(f"appending to the session of {run_id} needs the run's lease in distributed mode")
    return lease


def is_crash_report(event: Event) -> bool:
    """ADK's note that a node raised (google.adk.workflow._node_runner), as opposed to a model's
    answer with an error code (which has a finish reason, usage or model version) or an abort."""
    return bool(event.error_code) and event.error_code != "INVOCATION_ABORTED" and event.author != "user" \
        and event.content is None and event.finish_reason is None and event.usage_metadata is None \
        and event.model_version is None


class FencedSqliteSessionService(SqliteSessionService):
    def __init__(self, db_path: str, *, store: DistributedStore) -> None:
        super().__init__(db_path=db_path)
        self.store = store

    def _check(self, session: Session) -> str | None:
        lease = owning_lease(session)
        if lease is None:
            return None
        self.store.check_lease(lease)
        return lease.run_id

    async def append_event(self, session: Session, event: Event) -> Event:
        if event.partial:
            return await super().append_event(session, event)
        run_id = self._check(session)
        if run_id and is_crash_report(event):
            return event
        out = await super().append_event(session, event)
        faults.hit("after_session_append", run_id)
        return out

    async def append_events(self, session: Session, events: list[Event]) -> list[Event]:
        if all(e.partial for e in events):
            return await super().append_events(session, events)
        run_id = self._check(session)
        left_out = [bool(run_id) and is_crash_report(e) for e in events]
        stored = iter(await super().append_events(session, [e for e, out in zip(events, left_out, strict=True) if not out]))
        faults.hit("after_session_append", run_id)
        return [e if out else next(stored) for e, out in zip(events, left_out, strict=True)]
