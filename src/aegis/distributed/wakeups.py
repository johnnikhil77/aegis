"""Wake-up hints: "run X may be claimable now" (docs/v2/distributed-architecture.md §4, §8.1).

A hint carries only a run id and is **disposable**: it may be lost, duplicated, delayed or
reordered, and none of that matters for correctness. The claim CAS decides who runs what; a
worker that acts on a stale or duplicate hint simply fails to claim. Lost hints cost latency
only, because workers also poll and the reaper re-publishes hints for claimable runs that
nobody has picked up (``DistributedStore.due_for_wakeup``).

``StoreWakeupBus`` is the local transport: a publish records the run in the ``wakeups`` table,
and subscribers read new rows with a cheap indexed read instead of contending for the write lock
with ``claim_next`` on every poll. ``aegis.distributed.pubsub`` is the Pub/Sub transport.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Protocol

from aegis.secret_scan import redact

if TYPE_CHECKING:
    from aegis.distributed.store import DistributedStore

log = logging.getLogger(__name__)


class WakeupBus(Protocol):
    def publish(self, run_id: str) -> None:
        """Best effort. Never raises."""

    def publish_many(self, run_ids: list[str]) -> None:
        """Best effort. Never raises."""

    def flush(self, timeout: float = ...) -> bool:
        """Wait for hints still being sent. False if the time ran out."""

    def subscribe(self, *, limit: int = ...) -> WakeupSubscription:
        """``limit``: about how many hints the subscriber can act on at once."""


class WakeupSubscription(Protocol):
    def poll(self) -> list[str]:
        """Run ids hinted since the last poll (possibly with duplicates). Never raises."""

    def settle(self, run_id: str, *, done: bool) -> None:
        """Answer a hint from ``poll``. ``done``: a claim was tried, whatever came of it. Otherwise it
        could not be (no free slot, store down), and the hint may go to another worker."""

    def close(self) -> None:
        """Stop receiving; hints not settled may go to another worker."""


class StoreWakeupBus:
    def __init__(self, store: DistributedStore) -> None:
        self.store = store

    def publish(self, run_id: str) -> None:
        try:
            self.store.record_wakeup(run_id)
        except Exception as exc:  # a hint is disposable: the reaper re-publishes it
            log.warning("could not publish a wake-up for %s: %s", run_id, redact(str(exc)))

    def publish_many(self, run_ids: list[str]) -> None:
        try:
            self.store.record_wakeups(run_ids)
        except Exception as exc:
            log.warning("could not publish %d wake-up(s): %s", len(run_ids), redact(str(exc)))

    def flush(self, timeout: float = 5.0) -> bool:
        return True  # publishing is a committed write

    def subscribe(self, *, limit: int = 100) -> StoreWakeupSubscription:
        return StoreWakeupSubscription(self.store)


class StoreWakeupSubscription:
    """Reads hints recorded after the moment it was created (older runs are found by polling)."""

    def __init__(self, store: DistributedStore) -> None:
        self.store = store
        self._cursor = store.wakeup_cursor()

    def poll(self) -> list[str]:
        try:
            rows = self.store.wakeups_since(self._cursor)
        except Exception as exc:
            log.warning("could not read wake-ups: %s", redact(str(exc)))
            return []
        if rows:
            self._cursor = rows[-1][1]
        return [run_id for run_id, _ in rows]

    def settle(self, run_id: str, *, done: bool) -> None:
        """Nothing to do: every worker reads every row, so nobody waits for this one's answer."""

    def close(self) -> None:
        pass
