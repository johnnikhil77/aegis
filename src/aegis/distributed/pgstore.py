"""PostgresStore: DistributedStore on PostgreSQL (docs/v2/implementation-roadmap.md, Phase 5).

The logic, the SQL and the schema are DistributedStore's. What differs is concurrency. SQLite lets
one write transaction run at a time; PostgreSQL runs them side by side, so this store takes the
locks that make each read-then-write sequence safe:

* **a run's row** (``FOR NO KEY UPDATE``) by every write that reads the run: ownership checks,
  transitions, approvals, effects, and appends to the run's audit chain;
* **claims and reclaims** skip rows another transaction has locked (``SKIP LOCKED``);
* **advisory locks** for what is not one row: ``claims`` (only with a global ``max_running``),
  ``effects`` (tool effects, which v1's tools write as an exclusive writer), ``rate:<key>``,
  ``chain:<name>`` for chains without a run, and ``anchor`` (the global anchor chain).

Lock order, so transactions cannot deadlock: claims, run row, approval row, effects, chain, anchor.
Only claiming and reclaiming touch several runs, and they never wait for a run row.

**Session fence.** ADK's appends commit in their own transaction in this database (pgsession). They
check the lease and hold ``FOR KEY SHARE`` on the run's row until they commit. Renewals do not
conflict with that, so a worker cannot block on its own append. Claims do: they take ``FOR UPDATE``
and skip the run while an append is open. So an append commits before the next claim, or is refused.
"""

from __future__ import annotations

import random
import sqlite3
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

from aegis.distributed import audit
from aegis.distributed.pgsql import ConnectionPool, PgConnection, describe_url
from aegis.distributed.store import DistributedStore, RunRetryPolicy, SchemaUpgradeRequired
from aegis.store import SCHEMA_SQL, SCHEMA_VERSION, Approval, ApprovalStatus, NotFound, Run, StoreError, _iso

#: What the translated schema lacks. Row triggers do not fire on TRUNCATE, and v1 orders approvals
#: by SQLite's implicit ``rowid``.
_APPEND_ONLY = ("audit_log", "audit_anchor", "tool_executions", "approvals", "runs")
PG_STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE approvals ADD COLUMN rowid BIGINT GENERATED ALWAYS AS IDENTITY",
    "CREATE FUNCTION aegis_no_truncate() RETURNS trigger LANGUAGE plpgsql AS $aegis$ BEGIN RAISE EXCEPTION "
    "USING MESSAGE = TG_TABLE_NAME || ' cannot be truncated', ERRCODE = 'integrity_constraint_violation'; "
    "END $aegis$",
    *(f"CREATE TRIGGER {t}_no_truncate BEFORE TRUNCATE ON {t} FOR EACH STATEMENT "
      "EXECUTE FUNCTION aegis_no_truncate()" for t in _APPEND_ONLY),
)


class PostgresStore(DistributedStore):
    def __init__(self, url: str, *, read_url: str | None = None, clock: Callable[[], datetime] | None = None,
                 extra_schema: Sequence[str] = (), retry: RunRetryPolicy | None = None,
                 rng: random.Random | None = None, create: bool = True) -> None:
        """``read_url``: optional second login for read() (a member of ``aegis_readonly``, S5).
        ``create``: set up an empty database; otherwise, or without the right to, it must exist."""
        # Not v1's __init__: it creates a folder and a SQLite file.
        self.url = url  # holds the credentials: never log or print it
        self._pool = ConnectionPool(url)
        self._read_pool = ConnectionPool(read_url) if read_url else self._pool
        self.path: Any = describe_url(url)  # for messages; never the credentials
        self._clock = clock or (lambda: datetime.now(UTC))
        self._chains, self._touched = False, {}
        fresh = self._create_schema(extra_schema) if create else False
        if not fresh:
            self._require_schema()
        self._setup(fresh=fresh, retry=retry, rng=rng)

    # ---- schema ------------------------------------------------------------------------
    def _create_schema(self, extra_schema: Sequence[str]) -> bool:
        """Create everything in one transaction, unless it exists. True if it was created."""
        with self._raw_write() as conn:
            if audit.has_audit_chains(conn):
                return False
            self._lock(conn, "schema")  # several processes may start on an empty database at once
            if audit.has_audit_chains(conn):
                return False
            if audit._has_table(conn, "schema_meta"):
                raise SchemaUpgradeRequired(f"{self.path} holds an incomplete AEGIS schema")
            from aegis.distributed.migrate import apply_v2_in
            from aegis.distributed.schema import V2_ADDITIVE_STATEMENTS

            conn.executescript(SCHEMA_SQL)
            for script in extra_schema:
                conn.executescript(script)
            conn.execute("INSERT INTO schema_meta(key, value) VALUES ('schema_version', ?)", (str(SCHEMA_VERSION),))
            apply_v2_in(self, conn, reason="new database", backup_path=None)
            for statement in V2_ADDITIVE_STATEMENTS:
                conn.execute(statement)
            for statement in PG_STATEMENTS:
                conn._run(statement)
            # v1's append numbered the legacy entries itself: continue the sequence after them.
            conn.execute("SELECT setval(pg_get_serial_sequence('audit_log', 'seq'), MAX(seq)) FROM audit_log")
            return True

    def _require_schema(self) -> None:
        with self.read() as conn:
            if not audit.has_audit_chains(conn):
                raise SchemaUpgradeRequired(f"{self.path} has no AEGIS schema: run `aegis db init` as its owner")
            row = conn.execute("SELECT value FROM schema_meta WHERE key = 'schema_version'").fetchone()
        if int(row["value"]) > self.supported_schema_version:
            raise StoreError(f"database schema v{row['value']} is newer than this code "
                             f"(v{self.supported_schema_version})")

    def _upgrade_additive(self) -> None:
        """Nothing to add: PostgreSQL databases are created with the complete v2 schema."""

    # ---- connections --------------------------------------------------------------------
    def _connect_rw(self) -> PgConnection:  # type: ignore[override]
        return self._pool.take(writable=True)

    @contextmanager
    def _raw_write(self) -> Iterator[PgConnection]:
        """A write transaction without the anchoring of write() (there may be no tables yet)."""
        conn = self._connect_rw()
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")
        finally:
            conn.close()

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        """A read-only transaction with one snapshot. The server refuses writes (S5)."""
        conn = self._read_pool.take(writable=False)
        try:
            conn.begin("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            try:
                yield conn  # type: ignore[misc]
            finally:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
        finally:
            conn.close()

    _snapshot = read

    def close(self) -> None:
        self._pool.close()
        self._read_pool.close()

    # ---- locks ----------------------------------------------------------------------------
    def _lock(self, conn: Any, name: str) -> None:
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", (f"aegis:{name}",))

    def _run_row(self, conn: Any, run_id: str) -> Any:
        lock = " FOR NO KEY UPDATE" if conn.writable else ""
        return conn.execute(f"SELECT * FROM runs WHERE run_id = ?{lock}", (run_id,)).fetchone()

    def _run_to_claim(self, conn: Any, run_id: str) -> Any:
        return conn.execute("SELECT * FROM runs WHERE run_id = ? FOR UPDATE SKIP LOCKED", (run_id,)).fetchone()

    def _claimable(self, conn: Any, now: str, exclude: list[str]) -> Iterator[Any]:
        seen = list(exclude)
        for _ in range(50):  # one at a time: locking a batch would hide it from the other workers
            row = conn.execute(
                "SELECT * FROM runs WHERE status = 'QUEUED' AND cancel_requested_at IS NULL "
                "AND (not_before IS NULL OR not_before <= ?) AND NOT (run_id = ANY(?)) "
                "ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED", (now, seen)).fetchone()
            if row is None:
                return
            seen.append(row["run_id"])
            yield row

    def _expired(self, conn: Any, cutoff: str, limit: int) -> list[Any]:
        return conn.execute("SELECT * FROM runs WHERE status = 'RUNNING' AND lease_expires_at < ? "
                            "ORDER BY lease_expires_at LIMIT ? FOR NO KEY UPDATE SKIP LOCKED",
                            (cutoff, limit)).fetchall()

    def _get_run(self, conn: Any, run_id: str) -> Run:  # type: ignore[override]
        row = self._run_row(conn, run_id)
        if row is None:
            raise NotFound(f"run {run_id!r} not found")
        return Run.from_row(row)

    def _get_approval(self, conn: Any, approval_id: str) -> Approval:  # type: ignore[override]
        if conn.writable:  # the run before its approval, as in every other transaction
            owner = conn.execute("SELECT run_id FROM approvals WHERE approval_id = ?", (approval_id,)).fetchone()
            if owner is not None:
                self._run_row(conn, owner["run_id"])
        lock = " FOR NO KEY UPDATE" if conn.writable else ""
        row = conn.execute(f"SELECT * FROM approvals WHERE approval_id = ?{lock}", (approval_id,)).fetchone()
        if row is None:
            raise NotFound(f"approval {approval_id!r} not found")
        return Approval.from_row(row)

    def expire_stale_approvals(self) -> int:
        """v1's sweep, one approval per transaction: it may touch many runs, and waiting for one
        while holding another could deadlock."""
        now = _iso(self.now())
        with self.read() as conn:
            stale = [r[0] for r in conn.execute(
                "SELECT approval_id FROM approvals WHERE status IN (?, ?) AND expires_at <= ? ORDER BY expires_at",
                (ApprovalStatus.PENDING, ApprovalStatus.APPROVED, now))]
        expired = 0
        for approval_id in stale:
            with self.write() as conn:
                a = self._get_approval(conn, approval_id)
                if a.status in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED):  # still, now that it is locked
                    self._set_approval_status(conn, a, ApprovalStatus.EXPIRED, actor="aegis")
                    expired += 1
        return expired
