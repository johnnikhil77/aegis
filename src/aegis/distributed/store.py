"""DistributedStore: v1's Store plus leases with fencing tokens (docs/v2/task-state-machine.md).

Every method that changes a run on behalf of a worker takes the worker's ``Lease`` and checks
``status = RUNNING AND fence = lease.fence AND lease_owner = lease.worker_id`` inside the same
transaction as the write (S10). A worker that lost its lease (zombie) cannot commit anything.

The three v1 writes that only an executing worker makes (``execute_once``, ``create_approval``,
``bind_session``) are fenced through v1's ``_guard_run_write`` hook: the worker registers its
lease with ``holding(lease)`` (a context variable, so it follows the run's asyncio task and
threads started with asyncio.to_thread), and tools need no new parameter.

Clocks decide only *when* a lease may be reclaimed (``skew`` covers disagreement); safety rests
on the fence alone (R7).
"""

from __future__ import annotations

import os
import random
import socket
import sqlite3
import sys
from collections.abc import Callable, Collection, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

from aegis import __version__
from aegis.distributed import audit, faults
from aegis.distributed.schema import SCHEMA_VERSION_V2, V2_ADDITIVE_STATEMENTS, V2_RUN_TRANSITIONS, WORKER_STATES
from aegis.store import (
    TERMINAL_RUN_STATUSES,
    Approval,
    ApprovalStatus,
    AuditEntry,
    ExecutionResult,
    IllegalTransition,
    Run,
    RunStatus,
    Store,
    StoreError,
    _dt,
    _iso,
    canonical_json,
)

FAILURE_ATTEMPTS_EXHAUSTED = "ATTEMPTS_EXHAUSTED"


class LeaseLost(StoreError):
    """The caller no longer owns the run (fence or owner changed, run left RUNNING, or lease expired)."""


class NoLease(LeaseLost):
    """A worker-only write was attempted without holding the run's lease in this context."""


class SchemaUpgradeRequired(StoreError):
    pass


@dataclass(frozen=True, slots=True)
class Lease:
    run_id: str
    worker_id: str
    fence: int
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class RenewResult:
    lease: Lease
    cancel_requested: bool


@dataclass(frozen=True, slots=True)
class LeaseInfo:
    run_id: str
    status: RunStatus
    fence: int
    lease_owner: str | None
    lease_expires_at: datetime | None
    not_before: datetime | None
    failures: int
    max_failures: int
    cancel_requested_at: datetime | None
    failure_kind: str | None

    @classmethod
    def from_row(cls, r: sqlite3.Row) -> LeaseInfo:
        return cls(r["run_id"], RunStatus(r["status"]), r["fence"], r["lease_owner"], _dt(r["lease_expires_at"]),
                   _dt(r["not_before"]), r["failures"], r["max_failures"], _dt(r["cancel_requested_at"]),
                   r["failure_kind"])


@dataclass(frozen=True, slots=True)
class ReclaimResult:
    run_id: str
    previous_owner: str | None
    fence: int
    status: RunStatus  # QUEUED (will be retried) or FAILED (attempts exhausted)


@dataclass(frozen=True, slots=True)
class WorkerInfo:
    worker_id: str
    host: str
    pid: int
    state: str
    capacity: int
    active_runs: int
    version: str
    started_at: datetime
    last_heartbeat_at: datetime


@dataclass(frozen=True)
class RunRetryPolicy:
    """Run-level retry (layer L2 in docs/v2/failure-recovery-design.md §3)."""

    max_failures: int = 3
    base_delay: float = 5.0
    max_delay: float = 300.0
    jitter: float = 0.25

    def __post_init__(self) -> None:
        if self.max_failures < 1:
            raise ValueError("max_failures must be at least 1")
        if not 0 <= self.jitter < 1:
            raise ValueError("jitter must be in [0, 1)")
        if not 0 <= self.base_delay <= self.max_delay:
            raise ValueError("retry delays must satisfy 0 <= base_delay <= max_delay")

    def delay(self, failures: int, rng: random.Random | None = None) -> float:
        """Backoff before the next attempt after ``failures`` failures (failures >= 1)."""
        base = min(self.max_delay, self.base_delay * 2 ** max(0, failures - 1))
        return max(0.0, base * (1 + (rng or random).uniform(-self.jitter, self.jitter)))


# ---------------------------------------------------------------- lease context
_LEASES: ContextVar[Mapping[str, Lease]] = ContextVar("aegis_leases", default=MappingProxyType({}))


@contextmanager
def holding(lease: Lease) -> Iterator[Lease]:
    """Register ``lease`` as held by the current task/context for the duration of the block."""
    token = _LEASES.set(MappingProxyType({**_LEASES.get(), lease.run_id: lease}))
    try:
        yield lease
    finally:
        _LEASES.reset(token)


def held_lease(run_id: str) -> Lease | None:
    return _LEASES.get().get(run_id)


# ---------------------------------------------------------------- store
class DistributedStore(Store):
    supported_schema_version = SCHEMA_VERSION_V2

    def __init__(self, path: Path | str | None = None, *, retry: RunRetryPolicy | None = None,
                 rng: random.Random | None = None, **kwargs: Any) -> None:
        candidate = Path(path) if path is not None else None
        fresh = candidate is not None and (not candidate.exists() or candidate.stat().st_size == 0)
        super().__init__(path, **kwargs)
        self._setup(fresh=fresh, retry=retry, rng=rng)

    def _setup(self, *, fresh: bool, retry: RunRetryPolicy | None, rng: random.Random | None) -> None:
        """Everything after opening the database (shared with aegis.distributed.pgstore)."""
        self.retry = retry or RunRetryPolicy()
        self._rng = rng or random.Random()
        from aegis.distributed.wakeups import StoreWakeupBus

        self.wakeups: Any = StoreWakeupBus(self)  # replaceable transport (backend.open_store: Pub/Sub)
        self._revoked: set[tuple[str, int]] = set()  # leases this process gave up (see revoke())
        self._chains = False  # per-run audit chains are installed (set below)
        self._touched: dict[int, set[str]] = {}  # write connection -> chains it appended to
        version = self.schema_version()
        if version == 1:
            if not fresh:
                raise SchemaUpgradeRequired(
                    f"{self.path} uses schema v1; back it up with `aegis migrate --to 2` before running v2 workers")
            from aegis.distributed.migrate import apply_v2  # new, empty database: nothing to back up

            apply_v2(self, reason="new database", backup_path=None)
        self._upgrade_additive()
        self._chains = True

    def _upgrade_additive(self) -> None:
        with self.write() as conn:  # tables added after the v2 baseline (IF NOT EXISTS; schema stays 2)
            for statement in V2_ADDITIVE_STATEMENTS:
                conn.execute(statement)
            # A database migrated by a pre-release v2 build has no per-run chains yet: seal its
            # (verified) global chain now, as the migration does.
            audit.install_audit_chains(conn, ts=_iso(self.now()), reason="pre-release v2 database")

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        """v1's write transaction; before it commits, the heads of the run chains it extended are
        anchored if the run is now parked or finished (docs/v2/distributed-architecture.md §7)."""
        with super().write() as conn:
            key = id(conn)
            self._touched[key] = set()
            try:
                yield conn
                touched = self._touched.get(key)
                if touched:
                    audit.anchor_heads(conn, touched, ts=_iso(self.now()), lock=lambda: self._lock(conn, "anchor"))
            finally:
                self._touched.pop(key, None)

    # ---- backend seam ------------------------------------------------------------------
    # SQLite's write transactions exclude each other (BEGIN IMMEDIATE), so reading a row and then
    # writing it is safe and these are plain reads. PostgreSQL's are concurrent: pgstore overrides
    # them to take the row and advisory locks that make the same sequences safe there.
    def _lock(self, conn: sqlite3.Connection, name: str) -> None:
        """Serialize the rest of this transaction with others that take the lock ``name``."""

    def _run_row(self, conn: sqlite3.Connection, run_id: str) -> sqlite3.Row | None:
        """The run's row, protected from other writers until the transaction ends."""
        return conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()

    def _run_to_claim(self, conn: sqlite3.Connection, run_id: str) -> sqlite3.Row | None:
        return self._run_row(conn, run_id)

    def _claimable(self, conn: sqlite3.Connection, now: str, exclude: list[str]) -> Iterator[sqlite3.Row]:
        """Claimable QUEUED runs, oldest first."""
        not_in = f" AND run_id NOT IN ({', '.join('?' * len(exclude))})" if exclude else ""
        yield from conn.execute(
            "SELECT * FROM runs WHERE status = 'QUEUED' AND cancel_requested_at IS NULL "
            f"AND (not_before IS NULL OR not_before <= ?){not_in} ORDER BY created_at LIMIT 50",
            (now, *exclude)).fetchall()

    def _expired(self, conn: sqlite3.Connection, cutoff: str, limit: int) -> list[sqlite3.Row]:
        return conn.execute("SELECT * FROM runs WHERE status = 'RUNNING' AND lease_expires_at < ? "
                            "ORDER BY lease_expires_at LIMIT ?", (cutoff, limit)).fetchall()

    # ---- runs ------------------------------------------------------------------------
    def create_run(self, task: str, *, user_id: str = "local-user", run_id: str | None = None,
                   max_failures: int | None = None) -> Run:
        run = super().create_run(task, user_id=user_id, run_id=run_id)
        limit = self.retry.max_failures if max_failures is None else max_failures
        if limit != 3:  # the column default; avoid a second write in the common case
            with self.write() as conn:
                conn.execute("UPDATE runs SET max_failures = ? WHERE run_id = ? AND status = 'QUEUED' AND fence = 0",
                             (limit, run.run_id))
        self.wakeups.publish(run.run_id)
        return run

    def lease_info(self, run_id: str) -> LeaseInfo:
        with self.read() as conn:
            return LeaseInfo.from_row(self._lease_row(conn, run_id))

    def _lease_row(self, conn: sqlite3.Connection, run_id: str) -> sqlite3.Row:
        row = self._run_row(conn, run_id)
        if row is None:
            from aegis.store import NotFound

            raise NotFound(f"run {run_id!r} not found")
        return row

    # ---- claiming --------------------------------------------------------------------
    def claim(self, run_id: str, worker_id: str, *, lease_ttl: float, max_running: int | None = None) -> Lease | None:
        """Claim one specific run (a wake-up named it). None if it is not claimable now."""
        with self.write() as conn:
            if max_running is not None:
                self._lock(conn, "claims")  # counting RUNNING runs and adding one must not interleave
            row = self._run_to_claim(conn, run_id)
            lease = None if row is None else self._try_claim(conn, row, worker_id, lease_ttl, max_running)
        if lease is not None:
            faults.hit("after_claim_commit", run_id)
        return lease

    def claim_next(self, worker_id: str, *, lease_ttl: float, max_running: int | None = None,
                   exclude: Collection[str] = ()) -> Lease | None:
        """Claim the oldest claimable QUEUED run. Runs whose attempt budget is spent are failed on the way.
        ``exclude``: run ids the caller must not take (it is still winding down an earlier attempt)."""
        with self.write() as conn:
            if max_running is not None:
                self._lock(conn, "claims")
            lease = None
            for row in self._claimable(conn, _iso(self.now()), list(exclude)[:500]):
                lease = self._try_claim(conn, row, worker_id, lease_ttl, max_running)
                if lease is not None:
                    break
                if max_running is not None and self._running_count(conn) >= max_running:
                    break
        if lease is not None:
            faults.hit("after_claim_commit", lease.run_id)  # F10: the commit happened, the caller may not learn it
        return lease

    def leases_held_by(self, worker_id: str) -> list[Lease]:
        """RUNNING runs leased to ``worker_id`` (to find claims whose outcome the worker never learned)."""
        with self.read() as conn:
            rows = conn.execute("SELECT run_id, fence, lease_expires_at FROM runs WHERE status = 'RUNNING' "
                                "AND lease_owner = ?", (worker_id,)).fetchall()
        return [Lease(r["run_id"], worker_id, r["fence"], _dt(r["lease_expires_at"])) for r in rows]  # type: ignore[arg-type]

    @staticmethod
    def _running_count(conn: sqlite3.Connection) -> int:
        return conn.execute("SELECT COUNT(*) FROM runs WHERE status = 'RUNNING'").fetchone()[0]

    def _try_claim(self, conn: sqlite3.Connection, row: sqlite3.Row, worker_id: str, lease_ttl: float,
                   max_running: int | None) -> Lease | None:
        if lease_ttl <= 0:
            raise ValueError("lease_ttl must be positive")
        now = self.now()
        if row["status"] != RunStatus.QUEUED or row["cancel_requested_at"] is not None:
            return None
        if row["not_before"] is not None and _dt(row["not_before"]) > now:
            return None
        run_id = row["run_id"]
        if row["failures"] >= row["max_failures"]:
            self._dead_letter(conn, run_id, from_status=RunStatus.QUEUED,
                              error=f"attempt budget of {row['max_failures']} spent")
            return None
        if max_running is not None and self._running_count(conn) >= max_running:
            return None
        fence = row["fence"] + 1
        expires = now + timedelta(seconds=lease_ttl)
        ts = _iso(now)
        cur = conn.execute(
            "UPDATE runs SET status = 'RUNNING', lease_owner = ?, lease_expires_at = ?, fence = ?, "
            "attempts = attempts + 1, started_at = COALESCE(started_at, ?), updated_at = ? "
            "WHERE run_id = ? AND status = 'QUEUED' AND fence = ?",
            (worker_id, _iso(expires), fence, ts, ts, run_id, row["fence"]))
        if cur.rowcount != 1:
            return None
        self._append_audit(conn, "run.claimed", actor=worker_id, run_id=run_id, decision="RUNNING",
                           detail={"worker": worker_id, "fence": fence, "failures": row["failures"]})
        return Lease(run_id, worker_id, fence, expires)

    # ---- holding ---------------------------------------------------------------------
    def _check_lease(self, conn: sqlite3.Connection, lease: Lease) -> sqlite3.Row:
        row = self._run_row(conn, lease.run_id)
        if row is None:
            raise LeaseLost(f"run {lease.run_id} does not exist")
        if row["status"] != RunStatus.RUNNING or row["fence"] != lease.fence or row["lease_owner"] != lease.worker_id:
            raise LeaseLost(f"{lease.run_id}: lease fence {lease.fence} held by {lease.worker_id} is no longer "
                            f"current (status {row['status']}, fence {row['fence']}, owner {row['lease_owner']})")
        return row

    def renew(self, lease: Lease, *, lease_ttl: float) -> RenewResult:
        """Extend a lease that has not expired yet (R6). Reports a pending cancel request."""
        with self.write() as conn:
            row = self._check_lease(conn, lease)
            now = self.now()
            if _dt(row["lease_expires_at"]) <= now:
                raise LeaseLost(f"{lease.run_id}: lease expired at {row['lease_expires_at']}; it is not renewed")
            expires = now + timedelta(seconds=lease_ttl)
            conn.execute("UPDATE runs SET lease_expires_at = ? WHERE run_id = ? AND fence = ? AND status = 'RUNNING'",
                         (_iso(expires), lease.run_id, lease.fence))
            return RenewResult(Lease(lease.run_id, lease.worker_id, lease.fence, expires),
                               cancel_requested=row["cancel_requested_at"] is not None)

    def finish(self, lease: Lease, to: RunStatus, *, error: str | None = None, result_text: str | None = None,
               failure_kind: str | None = None) -> Run:
        """Fenced RUNNING -> AWAITING_APPROVAL | SUCCEEDED | FAILED | TIMED_OUT | CANCELLED (T4-T8)."""
        to = RunStatus(to)
        if to not in V2_RUN_TRANSITIONS[RunStatus.RUNNING] or to is RunStatus.QUEUED:
            raise IllegalTransition(f"finish() cannot move a run to {to}; use release()")
        with self.write() as conn:
            row = self._check_lease(conn, lease)
            if row["cancel_requested_at"] is not None and to is not RunStatus.SUCCEEDED:
                # A requested cancel wins over parking, failing or timing out (T8); a run that
                # finished its work stays SUCCEEDED.
                run = self._cancel(conn, row, actor=lease.worker_id, fence=lease.fence,
                                   reason=f"cancelled by {row['cancel_requested_by'] or 'request'}")
                assert run is not None  # the lease check above holds in this transaction
                return run
            if to is RunStatus.CANCELLED:
                run = self._cancel(conn, row, actor=lease.worker_id, fence=lease.fence, reason=error or "cancelled")
                assert run is not None
                return run
            if to is RunStatus.AWAITING_APPROVAL and not conn.execute(
                    "SELECT 1 FROM approvals WHERE run_id = ? AND status = ?",
                    (lease.run_id, ApprovalStatus.PENDING)).fetchone():
                raise IllegalTransition(f"{lease.run_id}: cannot park without a PENDING approval")
            ts = _iso(self.now())
            sets = ["status = ?", "lease_owner = NULL", "lease_expires_at = NULL", "updated_at = ?"]
            params: list[Any] = [to, ts]
            if to in TERMINAL_RUN_STATUSES:
                sets.append("finished_at = ?")
                params.append(ts)
            for col, val in (("error", error), ("result_text", result_text), ("failure_kind", failure_kind)):
                if val is not None:
                    sets.append(f"{col} = ?")
                    params.append(val)
            conn.execute(f"UPDATE runs SET {', '.join(sets)} WHERE run_id = ? AND fence = ? AND status = 'RUNNING'",
                         (*params, lease.run_id, lease.fence))
            self._append_audit(conn, "run.transition", actor=lease.worker_id, run_id=lease.run_id, decision=str(to),
                               detail={"from": "RUNNING", "to": str(to), "fence": lease.fence, "error": error})
            out = self._get_run(conn, lease.run_id)
        faults.hit("after_transition_commit", lease.run_id)
        return out

    def release(self, lease: Lease, *, reason: str, failed: bool) -> Run:
        """Fenced RUNNING -> QUEUED (T9). ``failed``: count a retryable failure and back off;
        when the budget is spent the run becomes FAILED (ATTEMPTS_EXHAUSTED) instead."""
        with self.write() as conn:
            row = self._check_lease(conn, lease)
            run = self._requeue(conn, row, actor=lease.worker_id, reason=reason, failed=failed,
                                event="run.released")
        if run is not None and run.status is RunStatus.QUEUED:
            self.wakeups.publish(run.run_id)  # a backoff makes it due later; the reaper re-publishes then
        return run  # type: ignore[return-value]

    def reclaim_expired(self, *, skew: float, limit: int = 100) -> list[ReclaimResult]:
        """Reaper (T10): RUNNING runs whose lease ended more than ``skew`` seconds ago go back to
        QUEUED with a counted failure and backoff (or FAILED when the budget is spent).
        Compare-and-set on the observed fence, so a concurrent renewal or reclaim wins cleanly."""
        if skew < 0:
            raise ValueError("skew must be >= 0")
        out: list[ReclaimResult] = []
        with self.write() as conn:
            cutoff = _iso(self.now() - timedelta(seconds=skew))
            for row in self._expired(conn, cutoff, limit):
                run = self._requeue(conn, row, actor="aegis.reaper", reason="lease expired", failed=True,
                                    event="run.lease_expired", require_expired_before=cutoff)
                if run is not None:
                    out.append(ReclaimResult(row["run_id"], row["lease_owner"], row["fence"], run.status))
        for r in out:
            if r.status is RunStatus.QUEUED:
                self.wakeups.publish(r.run_id)
        return out

    def _requeue(self, conn: sqlite3.Connection, row: sqlite3.Row, *, actor: str, reason: str, failed: bool,
                 event: str, require_expired_before: str | None = None) -> Run | None:
        run_id, fence = row["run_id"], row["fence"]
        if row["cancel_requested_at"] is not None:  # never resume a run someone asked to cancel (§5)
            return self._cancel(conn, row, actor=actor, fence=fence, require_expired_before=require_expired_before,
                                reason=f"cancelled by {row['cancel_requested_by'] or 'request'} ({reason})")
        failures = row["failures"] + (1 if failed else 0)
        if failed and failures >= row["max_failures"]:
            return self._dead_letter(conn, run_id, from_status=RunStatus.RUNNING, fence=fence, failures=failures,
                                     error=f"{reason}; attempt budget of {row['max_failures']} spent", actor=actor,
                                     require_expired_before=require_expired_before)
        now = self.now()
        not_before = _iso(now + timedelta(seconds=self.retry.delay(failures, self._rng))) if failed else None
        guard, params = self._fence_guard(fence, require_expired_before)
        cur = conn.execute(
            "UPDATE runs SET status = 'QUEUED', lease_owner = NULL, lease_expires_at = NULL, failures = ?, "
            f"not_before = ?, error = ?, updated_at = ? WHERE run_id = ? {guard}",
            (failures, not_before, reason, _iso(now), run_id, *params))
        if cur.rowcount != 1:
            return None
        self._append_audit(conn, event, actor=actor, run_id=run_id, decision="QUEUED",
                           detail={"from": "RUNNING", "to": "QUEUED", "fence": fence, "owner": row["lease_owner"],
                                   "reason": reason, "failures": failures, "not_before": not_before})
        return self._get_run(conn, run_id)

    # ---- cancellation (T8, T12, T13) ------------------------------------------------------
    def request_cancel(self, run_id: str, *, by: str) -> Run:
        """Cancel a run. QUEUED or AWAITING_APPROVAL: CANCELLED now (T12). RUNNING: record the
        request (T13); the owner cancels on its next renewal (T8), or the reaper does if the owner
        died. A repeated request is a no-op. Terminal: IllegalTransition."""
        with self.write() as conn:
            row = self._lease_row(conn, run_id)
            status = RunStatus(row["status"])
            if status in TERMINAL_RUN_STATUSES:
                raise IllegalTransition(f"{run_id} is already {status}")
            if status is RunStatus.RUNNING:
                if row["cancel_requested_at"] is None:
                    ts = _iso(self.now())
                    conn.execute("UPDATE runs SET cancel_requested_at = ?, cancel_requested_by = ?, updated_at = ? "
                                 "WHERE run_id = ? AND status = 'RUNNING' AND cancel_requested_at IS NULL",
                                 (ts, by, ts, run_id))
                    self._append_audit(conn, "run.cancel_requested", actor=by, run_id=run_id, decision="RUNNING",
                                       detail={"owner": row["lease_owner"], "fence": row["fence"]})
                return self._get_run(conn, run_id)
            conn.execute("UPDATE runs SET cancel_requested_at = COALESCE(cancel_requested_at, ?), "
                         "cancel_requested_by = COALESCE(cancel_requested_by, ?) WHERE run_id = ? AND status = ?",
                         (_iso(self.now()), by, run_id, status))
            row = self._lease_row(conn, run_id)
            run = self._cancel(conn, row, actor=by, fence=None, reason=f"cancelled by {by}")
            if run is None:
                raise IllegalTransition(f"{run_id} changed state while being cancelled; try again")
            return run

    def _cancel(self, conn: sqlite3.Connection, row: sqlite3.Row, *, actor: str, fence: int | None, reason: str,
                require_expired_before: str | None = None) -> Run | None:
        """Move a run to CANCELLED and expire its open approvals, in the caller's transaction.
        ``fence``: the owner's or reaper's fence for a RUNNING run (CAS); None for QUEUED/parked runs."""
        run_id = row["run_id"]
        ts = _iso(self.now())
        if fence is None:
            guard, params = "AND status = ?", [row["status"]]
        else:
            guard, params = self._fence_guard(fence, require_expired_before)
        cur = conn.execute(
            "UPDATE runs SET status = 'CANCELLED', lease_owner = NULL, lease_expires_at = NULL, error = ?, "
            f"finished_at = ?, updated_at = ? WHERE run_id = ? {guard}", (reason, ts, ts, run_id, *params))
        if cur.rowcount != 1:
            return None
        for r in conn.execute("SELECT * FROM approvals WHERE run_id = ? AND status IN (?, ?)",
                              (run_id, ApprovalStatus.PENDING, ApprovalStatus.APPROVED)).fetchall():
            self._set_approval_status(conn, Approval.from_row(r), ApprovalStatus.EXPIRED, actor=actor)
        self._append_audit(conn, "run.cancelled", actor=actor, run_id=run_id, decision="CANCELLED",
                           detail={"from": row["status"], "fence": fence, "reason": reason,
                                   "requested_by": row["cancel_requested_by"]})
        return self._get_run(conn, run_id)

    # ---- wake-ups (local bus records; docs/v2/distributed-architecture.md §8.1) ---------
    def record_wakeup(self, run_id: str) -> None:
        self.record_wakeups([run_id])

    def record_wakeups(self, run_ids: Collection[str]) -> None:
        """Record hints for several runs in one transaction (the write lock is the scarce resource)."""
        if not run_ids:
            return
        ts = _iso(self.now())
        with self.write() as conn:
            conn.executemany("INSERT INTO wakeups(run_id, last_published_at) VALUES (?, ?) ON CONFLICT(run_id) DO "
                             "UPDATE SET last_published_at = excluded.last_published_at, "
                             "publish_count = wakeups.publish_count + 1", [(r, ts) for r in sorted(set(run_ids))])

    def wakeup_cursor(self) -> str:
        with self.read() as conn:
            row = conn.execute("SELECT MAX(last_published_at) FROM wakeups").fetchone()
        return row[0] or ""

    def republish_due_wakeups(self, *, stale_after: float, limit: int = 20) -> int:
        """Reaper: re-publish hints for claimable runs nobody picked up (lost hint, backoff now due),
        oldest first and at most ``limit`` per pass: with a backlog, workers are busy and claim
        from the queue as slots free up, so more hints would only cost writes."""
        due = self.due_for_wakeup(stale_after=stale_after, limit=limit)
        self.wakeups.publish_many(due)
        return len(due)

    def wakeups_since(self, cursor: str | None, *, limit: int = 100) -> list[tuple[str, str]]:
        """(run_id, published_at) of wake-ups recorded after ``cursor`` (an ISO timestamp), oldest first."""
        with self.read() as conn:
            rows = conn.execute("SELECT run_id, last_published_at FROM wakeups WHERE last_published_at > ? "
                                "ORDER BY last_published_at LIMIT ?", (cursor or "", limit)).fetchall()
        return [(r[0], r[1]) for r in rows]

    def due_for_wakeup(self, *, stale_after: float, limit: int = 100) -> list[str]:
        """Claimable QUEUED runs whose last wake-up is missing, older than ``stale_after`` seconds,
        or older than their backoff deadline (a retry that has just become due)."""
        now = self.now()
        with self.read() as conn:
            rows = conn.execute(
                "SELECT r.run_id FROM runs r LEFT JOIN wakeups w ON w.run_id = r.run_id "
                "WHERE r.status = 'QUEUED' AND r.cancel_requested_at IS NULL "
                "AND (r.not_before IS NULL OR r.not_before <= :now) "
                "AND (w.last_published_at IS NULL OR w.last_published_at < :stale "
                "     OR (r.not_before IS NOT NULL AND w.last_published_at < r.not_before)) "
                "ORDER BY r.created_at LIMIT :limit",
                {"now": _iso(now), "stale": _iso(now - timedelta(seconds=stale_after)), "limit": limit}).fetchall()
        return [r[0] for r in rows]

    # ---- shared model request pacing (L9) ------------------------------------------------
    def reserve_request_slot(self, key: str, *, interval: float) -> float:
        """Reserve the next start time for a request against ``key`` (e.g. a model name), at least
        ``interval`` seconds after the previous reservation by any process. Returns seconds to wait."""
        if interval < 0:
            raise ValueError("interval must be >= 0")
        now = self.now()
        with self.write() as conn:
            self._lock(conn, f"rate:{key}")
            row = conn.execute("SELECT next_at FROM rate_buckets WHERE key = ?", (key,)).fetchone()
            slot = max(now, _dt(row["next_at"])) if row else now  # type: ignore[type-var]
            conn.execute("INSERT INTO rate_buckets(key, next_at, interval_s) VALUES (?, ?, ?) ON CONFLICT(key) "
                         "DO UPDATE SET next_at = excluded.next_at, interval_s = excluded.interval_s",
                         (key, _iso(slot + timedelta(seconds=interval)), interval))
        return max(0.0, (slot - now).total_seconds())

    @staticmethod
    def _fence_guard(fence: int | None, require_expired_before: str | None) -> tuple[str, list[Any]]:
        if fence is None:
            return "AND status = 'QUEUED'", []
        clause, params = "AND status = 'RUNNING' AND fence = ?", [fence]
        if require_expired_before is not None:
            clause += " AND lease_expires_at < ?"
            params.append(require_expired_before)
        return clause, params

    def _dead_letter(self, conn: sqlite3.Connection, run_id: str, *, from_status: RunStatus, error: str,
                     fence: int | None = None, failures: int | None = None, actor: str = "aegis",
                     require_expired_before: str | None = None) -> Run | None:
        ts = _iso(self.now())
        guard, params = self._fence_guard(fence if from_status is RunStatus.RUNNING else None, require_expired_before)
        sets = "status = 'FAILED', lease_owner = NULL, lease_expires_at = NULL, failure_kind = ?, error = ?, " \
               "finished_at = ?, updated_at = ?"
        values: list[Any] = [FAILURE_ATTEMPTS_EXHAUSTED, error, ts, ts]
        if failures is not None:
            sets += ", failures = ?"
            values.append(failures)
        cur = conn.execute(f"UPDATE runs SET {sets} WHERE run_id = ? {guard}", (*values, run_id, *params))
        if cur.rowcount != 1:
            return None
        self._append_audit(conn, "run.dead_lettered", actor=actor, run_id=run_id, decision="FAILED",
                           detail={"from": str(from_status), "failure_kind": FAILURE_ATTEMPTS_EXHAUSTED,
                                   "error": error, "fence": fence})
        return self._get_run(conn, run_id)

    # ---- worker-only v1 writes are fenced (S10) ---------------------------------------
    def _guard_run_write(self, conn: sqlite3.Connection, run_id: str, operation: str) -> None:
        lease = held_lease(run_id)
        if lease is None:
            raise NoLease(f"{operation} for {run_id} needs the run's lease in distributed mode")
        self._refuse_revoked(lease)
        self._check_lease(conn, lease)

    def transition_run(self, run_id: str, to: RunStatus, *, expected: Any = None, error: str | None = None,
                       result_text: str | None = None, actor: str = "aegis") -> Run:
        """v1's transition, made lease-aware so v1's runtime code runs unchanged inside a worker.

        * The caller holds the run's lease (``holding``): RUNNING -> QUEUED becomes a fenced
          ``release`` (no failure counted), anything else a fenced ``finish``.
        * No lease: claiming is refused (only ``claim``/``claim_next`` may start a run); other
          moves (approval release, cancel of a QUEUED or parked run) are v1's unleased transition.
          The database refuses to move a leased run this way (trigger runs_v2_lease_iff_running).
        """
        to = RunStatus(to)
        lease = held_lease(run_id)
        if lease is not None:
            self._refuse_revoked(lease)
            if to is RunStatus.RUNNING:
                raise IllegalTransition(f"{run_id} is already claimed (fence {lease.fence})")
            if to is RunStatus.QUEUED:
                return self.release(lease, reason=error or "released", failed=False)
            if to is RunStatus.AWAITING_APPROVAL:
                faults.hit("before_park", run_id)
            if to is RunStatus.FAILED:
                return self.fail(lease, error=error or "failed", exc=sys.exc_info()[1])
            return self.finish(lease, to, error=error, result_text=result_text)
        if to is RunStatus.RUNNING:
            raise IllegalTransition(f"{run_id}: in distributed mode a run starts only through claim()")
        run = super().transition_run(run_id, to, expected=expected, error=error, result_text=result_text,
                                     actor=actor)
        if to is RunStatus.QUEUED:  # an approval decision released a parked run (T11)
            self.wakeups.publish(run_id)
        return run

    def fail(self, lease: Lease, *, error: str, exc: BaseException | None) -> Run:
        """The owner reports a failed stretch (T6/T9). A retryable error (aegis.distributed.errors)
        is counted and retried after backoff, or FAILED/ATTEMPTS_EXHAUSTED when the budget is spent;
        anything else is FAILED/NON_RETRYABLE at once.

        v1's runtime reports failures from inside its ``except`` block, so ``transition_run`` passes
        ``sys.exc_info()``: the exception being handled. Without one the failure is non-retryable,
        which is v1's behaviour."""
        from aegis.distributed.errors import FAILURE_NON_RETRYABLE, is_retryable, root_error

        exc = root_error(exc)
        if isinstance(exc, LeaseLost):  # the run is not ours to judge: stop without writing (R4)
            raise exc
        if is_retryable(exc):
            return self.release(lease, reason=f"retryable: {error}"[:2000], failed=True)
        return self.finish(lease, RunStatus.FAILED, error=error, failure_kind=FAILURE_NON_RETRYABLE)

    def append_audit(self, event_type: str, *, actor: str, run_id: str | None = None, tool_name: str | None = None,
                     tier: str | None = None, decision: str | None = None,
                     detail: dict[str, Any] | None = None, event_id: str | None = None) -> AuditEntry:
        """A worker's audit events for its run are fenced too, so a zombie cannot add to a run's
        history. Callers without the run's lease (API, CLI) write as in v1. Appending an
        ``event_id`` that exists already returns the existing entry and writes nothing."""
        lease = held_lease(run_id) if run_id else None
        if lease is not None:
            self._refuse_revoked(lease)
        with self.write() as conn:
            if lease is not None:
                self._check_lease(conn, lease)
            return self._append_audit(conn, event_type, actor=actor, run_id=run_id, tool_name=tool_name,
                                      tier=tier, decision=decision, detail=detail, event_id=event_id)

    def _append_audit(self, conn: sqlite3.Connection, event_type: str, *, actor: str, run_id: str | None = None,
                      tool_name: str | None = None, tier: str | None = None, decision: str | None = None,
                      detail: dict[str, Any] | None = None, event_id: str | None = None) -> AuditEntry:
        """Append to the run's own chain (``@system`` without a run) inside the caller's write
        transaction. Before the chains are installed (opening a new database) this is v1's append."""
        if not self._chains:
            return super()._append_audit(conn, event_type, actor=actor, run_id=run_id, tool_name=tool_name,
                                         tier=tier, decision=decision, detail=detail)
        if not conn.in_transaction:
            raise StoreError("audit appends must run inside a write transaction")
        chain = run_id or audit.SYSTEM_CHAIN
        run = self._run_row(conn, run_id) if run_id else None  # one writer per run chain
        if run is None:
            self._lock(conn, f"chain:{chain}")  # no run row to serialize on
        if event_id is None:
            event_id = audit.event_id_for(chain, event_type, fence=run["fence"] if run else None, detail=detail or {})
        row, appended = audit.append_chain_entry(
            conn, ts=_iso(self.now()), chain=chain, event_id=event_id, run_id=run_id, actor=actor,
            event_type=event_type, tool_name=tool_name, tier=tier, decision=decision,
            detail_json=canonical_json(detail or {}))
        if appended:
            touched = self._touched.get(id(conn))
            if touched is not None:
                touched.add(chain)
            else:  # a connection this store did not open: anchor now
                audit.anchor_heads(conn, [chain], ts=_iso(self.now()), lock=lambda: self._lock(conn, "anchor"))
        return AuditEntry.from_row(row)  # type: ignore[arg-type]

    # ---- audit verification and external anchors ---------------------------------------
    def verify_audit(self, *, sink: audit.AnchorSink | None = None) -> audit.AuditReport:
        """The legacy (v1) chain, its seal, the anchor chain, every run chain, the anchored heads
        and, if given, the external anchors."""
        with self._snapshot() as conn:
            return audit.verify(conn, sink=sink)

    @contextmanager
    def _snapshot(self) -> Iterator[sqlite3.Connection]:
        """A read connection whose statements all see one point in time. Verification compares
        tables with each other, so writers committing in between would look like tampering."""
        with self.read() as conn:
            conn.execute("BEGIN")
            try:
                yield conn
            finally:
                conn.execute("ROLLBACK")

    def verify_audit_chain(self) -> tuple[bool, int | None]:
        """v1's interface over the v2 verification: (ok, first bad entry's seq if a row is to blame)."""
        report = self.verify_audit()
        return (True, None) if report.ok else (False, report.first_bad_seq)

    def export_anchor(self, sink: audit.AnchorSink, *, last: audit.AnchorRecord | None = None) -> audit.AnchorRecord | None:
        """Export the anchor chain's head to ``sink`` unless ``last`` already names it."""
        with self.read() as conn:
            head = audit.anchor_head(conn)
        if head is None or (last is not None and last.anchor_seq == head[0] and last.anchor_hash == head[1]):
            return None
        record = audit.AnchorRecord(head[0], head[1], _iso(self.now()))
        sink.export(record)
        return record

    def execute_once(self, idempotency_key: str, *, run_id: str, tool_name: str, args: dict[str, Any],
                     effect: Callable[[sqlite3.Connection], Any], approval_id: str | None = None,
                     tier: str | None = None, actor: str = "aegis") -> ExecutionResult:
        """v1's execute_once (fenced by the hook) plus two fault points and a ``tool.fenced`` audit
        record, written in the effect's transaction, naming the fence it committed under (I3)."""
        lease = held_lease(run_id)

        def fenced_effect(conn: sqlite3.Connection) -> Any:
            self._lock(conn, "effects")  # tools read, decide and write as v1's exclusive writer
            result = effect(conn)
            if lease is not None:
                self._append_audit(conn, "tool.fenced", actor=lease.worker_id, run_id=run_id, tool_name=tool_name,
                                   detail={"fence": lease.fence, "idempotency_key": idempotency_key})
            return result

        # Outside the transaction: a hang here must not hold SQLite's write lock (it models a
        # paused process that wakes up after losing its lease).
        faults.hit("before_effect_commit", run_id, tool=tool_name)
        result = super().execute_once(idempotency_key, run_id=run_id, tool_name=tool_name, args=args,
                                      effect=fenced_effect, approval_id=approval_id, tier=tier, actor=actor)
        if not result.replayed:
            faults.hit("after_effect_commit", run_id, tool=tool_name)
        return result

    def revoke(self, lease: Lease) -> None:
        """This process has stopped driving the run without writing (R4): from now on its own
        writes under ``lease`` are refused here, without asking the database (which may still
        name it as the owner until the lease is reclaimed). ``release`` stays allowed so the
        worker can hand the run back."""
        self._revoked.add((lease.run_id, lease.fence))

    def _refuse_revoked(self, lease: Lease) -> None:
        if (lease.run_id, lease.fence) in self._revoked:
            raise LeaseLost(f"{lease.run_id}: this worker gave up lease fence {lease.fence}")

    def check_lease(self, lease: Lease) -> None:
        """Raise LeaseLost unless ``lease`` is still the run's current, unexpired lease and this
        process has not given it up (read-only; the session service's fence)."""
        self._refuse_revoked(lease)
        with self.read() as conn:
            row = self._check_lease(conn, lease)
        if _dt(row["lease_expires_at"]) <= self.now():
            raise LeaseLost(f"{lease.run_id}: lease expired at {row['lease_expires_at']}")

    # ---- workers ---------------------------------------------------------------------
    def register_worker(self, worker_id: str, *, capacity: int, host: str | None = None, pid: int | None = None,
                        version: str | None = None) -> WorkerInfo:
        """(Re)start a worker row in STARTING. A reused id replaces its old row."""
        ts = _iso(self.now())
        with self.write() as conn:
            conn.execute("DELETE FROM workers WHERE worker_id = ?", (worker_id,))
            conn.execute(
                "INSERT INTO workers(worker_id, host, pid, state, capacity, active_runs, version, started_at, "
                "last_heartbeat_at) VALUES (?, ?, ?, 'STARTING', ?, 0, ?, ?, ?)",
                (worker_id, host or socket.gethostname(), pid if pid is not None else os.getpid(), capacity,
                 version or __version__, ts, ts))
            return self._worker(conn, worker_id)

    def live_workers(self, *, stale_after: float) -> list[WorkerInfo]:
        """Workers that can take runs now: STARTING or ACTIVE with a heartbeat within ``stale_after``
        seconds. Observational only: leases, not heartbeats, decide who owns a run."""
        cutoff = self.now() - timedelta(seconds=stale_after)
        return [w for w in self.list_workers() if w.state in ("STARTING", "ACTIVE") and w.last_heartbeat_at >= cutoff]

    def heartbeat(self, worker_id: str, *, state: str, capacity: int, active_runs: int,
                  host: str | None = None, pid: int | None = None, version: str | None = None) -> WorkerInfo:
        if state not in WORKER_STATES:
            raise ValueError(f"unknown worker state {state!r}")
        ts = _iso(self.now())
        with self.write() as conn:
            conn.execute(
                "INSERT INTO workers(worker_id, host, pid, state, capacity, active_runs, version, started_at, "
                "last_heartbeat_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(worker_id) DO UPDATE SET "
                "state = excluded.state, capacity = excluded.capacity, active_runs = excluded.active_runs, "
                "last_heartbeat_at = excluded.last_heartbeat_at",
                (worker_id, host or socket.gethostname(), pid if pid is not None else os.getpid(), state, capacity,
                 active_runs, version or __version__, ts, ts))
            return self._worker(conn, worker_id)

    def list_workers(self) -> list[WorkerInfo]:
        with self.read() as conn:
            ids = [r[0] for r in conn.execute("SELECT worker_id FROM workers ORDER BY started_at")]
            return [self._worker(conn, w) for w in ids]

    @staticmethod
    def _worker(conn: sqlite3.Connection, worker_id: str) -> WorkerInfo:
        r = conn.execute("SELECT * FROM workers WHERE worker_id = ?", (worker_id,)).fetchone()
        return WorkerInfo(r["worker_id"], r["host"], r["pid"], r["state"], r["capacity"], r["active_runs"],
                          r["version"], _dt(r["started_at"]), _dt(r["last_heartbeat_at"]))  # type: ignore[arg-type]


def open_distributed_store(path: Path | str, *, extra_schema: tuple[str, ...] = (),
                           clock: Callable[[], datetime] | None = None, **kwargs: Any) -> DistributedStore:
    return DistributedStore(path, extra_schema=extra_schema, **({"clock": clock} if clock else {}), **kwargs)
