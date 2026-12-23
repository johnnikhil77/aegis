"""Which database AEGIS v2 runs on (docs/v2/implementation-roadmap.md, Phase 5).

SQLite in the data folder, unless ``AEGIS_DATABASE_URL`` names a PostgreSQL database:

    AEGIS_DATABASE_URL       postgresql://user:password@host:5432/database
    AEGIS_DATABASE_READ_URL  optional second login for reads, a member of aegis_readonly (S5)

Environment variables only: a command line with a password in it is visible to other users.

Wake-up hints travel through that database too, unless ``AEGIS_PUBSUB_TOPIC`` is set
(``aegis.distributed.pubsub``).
"""

from __future__ import annotations

import os
from collections.abc import Callable, Collection, Mapping
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from aegis.distributed.store import (
    DistributedStore,
    Lease,
    LeaseInfo,
    ReclaimResult,
    RenewResult,
    WorkerInfo,
)
from aegis.store import Run, RunStatus

DATABASE_URL_ENV = "AEGIS_DATABASE_URL"
READ_URL_ENV = "AEGIS_DATABASE_READ_URL"


@runtime_checkable
class CoordinationStore(Protocol):
    """What workers, the reaper and the API need from the shared state. ``DistributedStore``
    (SQLite) and ``PostgresStore`` implement it; the v2 suite runs against both."""

    def create_run(self, task: str, *, user_id: str = ..., run_id: str | None = ...,
                   max_failures: int | None = ...) -> Run: ...
    def claim(self, run_id: str, worker_id: str, *, lease_ttl: float, max_running: int | None = ...) -> Lease | None: ...
    def claim_next(self, worker_id: str, *, lease_ttl: float, max_running: int | None = ...,
                   exclude: Collection[str] = ...) -> Lease | None: ...
    def leases_held_by(self, worker_id: str) -> list[Lease]: ...
    def lease_info(self, run_id: str) -> LeaseInfo: ...
    def check_lease(self, lease: Lease) -> None: ...
    def renew(self, lease: Lease, *, lease_ttl: float) -> RenewResult: ...
    def finish(self, lease: Lease, to: RunStatus, *, error: str | None = ..., result_text: str | None = ...,
               failure_kind: str | None = ...) -> Run: ...
    def release(self, lease: Lease, *, reason: str, failed: bool) -> Run: ...
    def revoke(self, lease: Lease) -> None: ...
    def reclaim_expired(self, *, skew: float, limit: int = ...) -> list[ReclaimResult]: ...
    def request_cancel(self, run_id: str, *, by: str) -> Run: ...
    def record_wakeups(self, run_ids: Collection[str]) -> None: ...
    def republish_due_wakeups(self, *, stale_after: float, limit: int = ...) -> int: ...
    def reserve_request_slot(self, key: str, *, interval: float) -> float: ...
    def register_worker(self, worker_id: str, *, capacity: int, host: str | None = ..., pid: int | None = ...,
                        version: str | None = ...) -> WorkerInfo: ...
    def heartbeat(self, worker_id: str, *, state: str, capacity: int, active_runs: int, host: str | None = ...,
                  pid: int | None = ..., version: str | None = ...) -> WorkerInfo: ...


def database_url(env: Mapping[str, str] | None = None) -> str | None:
    return (os.environ if env is None else env).get(DATABASE_URL_ENV) or None


def open_store(path: Path | str, *, clock: Callable[[], Any] | None = None, **kwargs: Any) -> DistributedStore:
    """The v2 store: PostgreSQL if AEGIS_DATABASE_URL is set, otherwise the SQLite file ``path``."""
    if clock is not None:
        kwargs["clock"] = clock
    from aegis.distributed.pubsub import PubSubWakeupBus, pubsub_config

    pubsub = pubsub_config()  # before opening anything: it may refuse
    url = database_url()
    store: DistributedStore
    if url is None:
        store = DistributedStore(path, **kwargs)
    else:
        from aegis.distributed.pgstore import PostgresStore

        store = PostgresStore(url, read_url=os.environ.get(READ_URL_ENV) or None, **kwargs)
    if pubsub is not None:
        store.wakeups = PubSubWakeupBus(store, pubsub)
    return store


def open_sessions(var: Path, store: DistributedStore) -> Any:
    """The fenced ADK session service that belongs to ``store``."""
    if getattr(store, "url", None) is None:
        from aegis.distributed.session import FencedSqliteSessionService

        return FencedSqliteSessionService(str(var / "sessions.db"), store=store)
    from aegis.distributed.pgsession import FencedPostgresSessionService

    return FencedPostgresSessionService(store.url, store=store)  # type: ignore[attr-defined, arg-type]
