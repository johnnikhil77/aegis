"""ADK sessions in PostgreSQL, fenced in the transaction that appends (architecture §10.2).

On SQLite the lease is checked just before ADK appends (session.py), which leaves a small window.
Here sessions live in the same database as the runs, so the check joins ADK's own transaction: a
``begin`` listener on the engine (ADK uses the same hook for SQLite) reads the run's row ``FOR KEY
SHARE`` and refuses unless the lease is current. A claim needs ``FOR UPDATE`` on that row, so no
other worker can own the run before the append has committed or rolled back.

psycopg's async connections need a selector event loop, which is not Windows' default, and pooled
connections belong to one loop. The service therefore runs its database work on one private loop in
a daemon thread, whatever loop the caller uses.
"""

from __future__ import annotations

import asyncio
import selectors
import threading
from collections.abc import Coroutine
from contextvars import ContextVar
from typing import Any

import psycopg
from google.adk.events import Event
from google.adk.sessions import Session
from google.adk.sessions.database_session_service import DatabaseSessionService
from sqlalchemy import event as sa_event
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import create_async_engine

from aegis.distributed import faults
from aegis.distributed.pgsql import ConnectionPool, PgOperationalError, convert_error
from aegis.distributed.pgstore import PostgresStore
from aegis.distributed.session import is_crash_report, owning_lease
from aegis.distributed.store import Lease, LeaseLost
from aegis.store import _iso

#: The lease every transaction begun in this context must hold.
_FENCE: ContextVar[Lease | None] = ContextVar("aegis_session_fence", default=None)


class FencedPostgresSessionService(DatabaseSessionService):
    def __init__(self, url: str, *, store: PostgresStore) -> None:
        engine = create_async_engine(
            make_url(url).set(drivername="postgresql+psycopg"), pool_size=4, max_overflow=8, pool_pre_ping=True,
            pool_recycle=300, connect_args={"options": ConnectionPool.OPTIONS, "connect_timeout": 10,
                                            "application_name": "aegis-sessions"})
        super().__init__(db_engine=engine)
        self.store = store
        sa_event.listen(engine.sync_engine, "begin", self._check_fence)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_lock = threading.Lock()
        self._prepare_lock = asyncio.Lock()  # used on the private loop only

    def _check_fence(self, conn: Any) -> None:
        lease = _FENCE.get()
        if lease is None:
            return
        row = conn.exec_driver_sql(
            "SELECT 1 FROM runs WHERE run_id = %s AND status = 'RUNNING' AND fence = %s AND lease_owner = %s "
            "AND lease_expires_at > %s FOR KEY SHARE",
            (lease.run_id, lease.fence, lease.worker_id, _iso(self.store.now()))).fetchone()
        if row is None:
            raise LeaseLost(f"{lease.run_id}: lease fence {lease.fence} held by {lease.worker_id} is no longer "
                            "current; nothing was appended")

    # ---- the private loop ------------------------------------------------------------------
    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        with self._loop_lock:
            if self._loop is None:
                self._loop = asyncio.SelectorEventLoop(selectors.SelectSelector())
                threading.Thread(target=self._loop.run_forever, name="aegis-sessions", daemon=True).start()
            return self._loop

    async def _run(self, work: Coroutine[Any, Any, Any]) -> Any:
        """Await ``work`` on the private loop. It sees the caller's context variables."""
        loop = self._ensure_loop()
        try:
            if asyncio.get_running_loop() is loop:
                return await work
            return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(work, loop))
        except DBAPIError as exc:  # the classes the retry policy knows (errors.py)
            if exc.connection_invalidated or not isinstance(exc.orig, psycopg.Error):
                raise PgOperationalError(str(exc.orig or exc)) from exc
            raise convert_error(exc.orig) from exc
        except PoolTimeout as exc:
            raise PgOperationalError(str(exc)) from exc

    # ---- fenced writes ---------------------------------------------------------------------
    async def append_event(self, session: Session, event: Event) -> Event:
        if event.partial:
            return await super().append_event(session, event)
        lease = owning_lease(session)
        if lease is None:
            return await self._run(super().append_event(session, event))
        self.store._refuse_revoked(lease)
        if is_crash_report(event):
            return event
        token = _FENCE.set(lease)
        try:
            out = await self._run(super().append_event(session, event))
        finally:
            _FENCE.reset(token)
        faults.hit("after_session_append", lease.run_id)
        return out

    # ---- everything else, on the private loop --------------------------------------------------
    async def prepare_tables(self) -> None:
        if not self._tables_created:
            await self._run(self._prepare())

    async def warm_up(self) -> None:
        """Connect, create the tables if needed and compile the queries (seconds in a new process)."""
        await self.get_session(app_name="aegis", user_id="-", session_id="-")

    async def _prepare(self) -> None:
        """Create ADK's tables. Processes starting together would race each other's CREATE TABLE,
        so one database-wide lock is held, on a connection of the store, while ADK creates them."""
        async with self._prepare_lock:
            token = _FENCE.set(None)
            try:
                with self.store._raw_write() as conn:
                    self.store._lock(conn, "sessions-schema")
                    await super().prepare_tables()
            finally:
                _FENCE.reset(token)

    async def create_session(self, **kwargs: Any) -> Session:
        return await self._run(super().create_session(**kwargs))

    async def get_session(self, **kwargs: Any) -> Session | None:
        return await self._run(super().get_session(**kwargs))

    async def list_sessions(self, **kwargs: Any) -> Any:
        return await self._run(super().list_sessions(**kwargs))

    async def delete_session(self, **kwargs: Any) -> None:
        await self._run(super().delete_session(**kwargs))

    async def get_user_state(self, **kwargs: Any) -> dict[str, Any]:
        return await self._run(super().get_user_state(**kwargs))

    async def close(self) -> None:
        await self._run(self.db_engine.dispose())
        with self._loop_lock:
            loop, self._loop = self._loop, None
        if loop is not None:
            loop.call_soon_threadsafe(loop.stop)
