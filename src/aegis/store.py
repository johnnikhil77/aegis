"""AEGIS local persistence layer (SQLite).

One file, ``var/aegis.db``, holds AEGIS's own state. ADK conversation events
live separately in ``var/sessions.db`` (``SqliteSessionService``).

Tables
------
runs             Run lifecycle + the (session_id, invocation_id) resume key.
approvals        Human approval requests for SENSITIVE tool calls, bound to an
                 exact args hash and an expiry.
tool_executions  One row per side-effecting tool execution, keyed by an
                 idempotency key and written in the SAME transaction as the side
                 effect. A replay after a crash returns the stored result
                 instead of re-executing (see docs/spike-hour0.md, implication 1).
audit_log        Append-only, hash-chained event log.

Guarantees enforced by the database itself (not just by this module)
--------------------------------------------------------------------
* ``audit_log`` and ``tool_executions`` reject UPDATE and DELETE (triggers).
* ``approvals`` cannot be deleted; what was approved (tool, args, hash, run,
  expiry) cannot change; status can only move
  PENDING -> APPROVED | DENIED | EXPIRED, then APPROVED -> CONSUMED | EXPIRED.
* A run in a terminal state cannot change status.
* Read access goes through a ``mode=ro`` + ``query_only`` connection, which
  cannot write.

Connection discipline
---------------------
Every operation opens a short-lived connection and closes it explicitly.
``with sqlite3.connect(...)`` only commits; it does not close, and leaked
handles lock the files on Windows. Write transactions use ``BEGIN IMMEDIATE``
so concurrent writers queue on ``busy_timeout`` instead of deadlocking.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
GENESIS_HASH = "0" * 64


# --------------------------------------------------------------------------
# Status enums and transition rules
# --------------------------------------------------------------------------
class RunStatus(StrEnum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    TIMED_OUT = "TIMED_OUT"


TERMINAL_RUN_STATUSES = frozenset(
    {RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED, RunStatus.TIMED_OUT}
)

RUN_TRANSITIONS: dict[RunStatus, frozenset[RunStatus]] = {
    RunStatus.QUEUED: frozenset({RunStatus.RUNNING, RunStatus.CANCELLED}),
    RunStatus.RUNNING: frozenset(
        {
            RunStatus.AWAITING_APPROVAL,
            RunStatus.SUCCEEDED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
            RunStatus.TIMED_OUT,
            RunStatus.QUEUED,  # re-queued for resume after a crash
        }
    ),
    RunStatus.AWAITING_APPROVAL: frozenset(
        {RunStatus.QUEUED, RunStatus.CANCELLED, RunStatus.FAILED}
    ),
    **{s: frozenset() for s in TERMINAL_RUN_STATUSES},
}


class ApprovalStatus(StrEnum):
    PENDING = "PENDING"
    APPROVED = "APPROVED"
    DENIED = "DENIED"
    EXPIRED = "EXPIRED"
    CONSUMED = "CONSUMED"


# --------------------------------------------------------------------------
# Errors
# --------------------------------------------------------------------------
class StoreError(Exception):
    """Base class for store errors."""


class NotFound(StoreError):
    pass


class IllegalTransition(StoreError):
    pass


class ApprovalError(StoreError):
    """An approval is missing, not approved, expired, or doesn't match the call."""


class ApprovalExpired(ApprovalError):
    pass


class IdempotencyConflict(StoreError):
    """An idempotency key was reused for a different tool or arguments."""


# --------------------------------------------------------------------------
# Hashing helpers
# --------------------------------------------------------------------------
def canonical_json(obj: Any) -> str:
    """Deterministic JSON. Raises TypeError for non-JSON values (no silent str())."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def args_hash(tool_name: str, args: dict[str, Any]) -> str:
    """Hash that binds an approval to one exact tool call."""
    return hashlib.sha256(canonical_json({"tool": tool_name, "args": args}).encode("utf-8")).hexdigest()


def _iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError("naive datetime; AEGIS stores UTC-aware timestamps only")
    return dt.astimezone(UTC).isoformat(timespec="microseconds")


def _dt(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def default_db_path() -> Path:
    return Path(os.environ.get("AEGIS_VAR_DIR", "var")) / "aegis.db"


# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------
def _in_list(values: Iterable[str]) -> str:
    return ", ".join(f"'{v}'" for v in values)


_RUN_STATUSES = _in_list(RunStatus)
_APPROVAL_STATUSES = _in_list(ApprovalStatus)
_TERMINAL = _in_list(sorted(TERMINAL_RUN_STATUSES))

SCHEMA_SQL = f"""
BEGIN;

CREATE TABLE IF NOT EXISTS schema_meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS runs (
  run_id         TEXT PRIMARY KEY,
  task           TEXT NOT NULL,
  user_id        TEXT NOT NULL,
  status         TEXT NOT NULL CHECK (status IN ({_RUN_STATUSES})),
  session_id     TEXT,
  invocation_id  TEXT,
  attempts       INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  error          TEXT,
  result_text    TEXT,
  created_at     TEXT NOT NULL,
  updated_at     TEXT NOT NULL,
  started_at     TEXT,
  finished_at    TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status, created_at);

CREATE TABLE IF NOT EXISTS approvals (
  approval_id           TEXT PRIMARY KEY,
  run_id                TEXT NOT NULL REFERENCES runs(run_id),
  tool_name             TEXT NOT NULL,
  args_json             TEXT NOT NULL,
  args_hash             TEXT NOT NULL CHECK (length(args_hash) = 64),
  function_call_id      TEXT NOT NULL,
  confirmation_call_id  TEXT,
  status                TEXT NOT NULL CHECK (status IN ({_APPROVAL_STATUSES})),
  requested_at          TEXT NOT NULL,
  expires_at            TEXT NOT NULL,
  decided_at            TEXT,
  decided_by            TEXT,
  reason                TEXT,
  consumed_at           TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS idx_approvals_status ON approvals(status, requested_at);
CREATE INDEX IF NOT EXISTS idx_approvals_run ON approvals(run_id);

CREATE TABLE IF NOT EXISTS tool_executions (
  idempotency_key  TEXT PRIMARY KEY,
  run_id           TEXT NOT NULL REFERENCES runs(run_id),
  tool_name        TEXT NOT NULL,
  args_hash        TEXT NOT NULL,
  approval_id      TEXT UNIQUE REFERENCES approvals(approval_id),
  result_json      TEXT NOT NULL,
  executed_at      TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS audit_log (
  seq         INTEGER PRIMARY KEY,
  ts          TEXT NOT NULL,
  run_id      TEXT,
  actor       TEXT NOT NULL,
  event_type  TEXT NOT NULL,
  tool_name   TEXT,
  tier        TEXT,
  decision    TEXT,
  detail_json TEXT NOT NULL,
  prev_hash   TEXT NOT NULL,
  entry_hash  TEXT NOT NULL UNIQUE
) STRICT;
CREATE INDEX IF NOT EXISTS idx_audit_run ON audit_log(run_id, seq);

-- Append-only: audit_log
CREATE TRIGGER IF NOT EXISTS audit_log_no_update BEFORE UPDATE ON audit_log
BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;
CREATE TRIGGER IF NOT EXISTS audit_log_no_delete BEFORE DELETE ON audit_log
BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;

-- Append-only: tool_executions
CREATE TRIGGER IF NOT EXISTS tool_executions_no_update BEFORE UPDATE ON tool_executions
BEGIN SELECT RAISE(ABORT, 'tool_executions is append-only'); END;
CREATE TRIGGER IF NOT EXISTS tool_executions_no_delete BEFORE DELETE ON tool_executions
BEGIN SELECT RAISE(ABORT, 'tool_executions is append-only'); END;

-- Approvals: no delete, approved call details immutable, legal transitions only
CREATE TRIGGER IF NOT EXISTS approvals_no_delete BEFORE DELETE ON approvals
BEGIN SELECT RAISE(ABORT, 'approvals cannot be deleted'); END;
CREATE TRIGGER IF NOT EXISTS approvals_immutable_fields
BEFORE UPDATE OF approval_id, run_id, tool_name, args_json, args_hash,
                 function_call_id, requested_at, expires_at ON approvals
BEGIN SELECT RAISE(ABORT, 'approved call details are immutable'); END;
CREATE TRIGGER IF NOT EXISTS approvals_status_transition
BEFORE UPDATE OF status ON approvals
WHEN NOT (
  (OLD.status = 'PENDING'  AND NEW.status IN ('APPROVED', 'DENIED', 'EXPIRED')) OR
  (OLD.status = 'APPROVED' AND NEW.status IN ('CONSUMED', 'EXPIRED'))
)
BEGIN SELECT RAISE(ABORT, 'illegal approval status transition'); END;

-- Runs: terminal states are frozen
CREATE TRIGGER IF NOT EXISTS runs_terminal_frozen BEFORE UPDATE OF status ON runs
WHEN OLD.status IN ({_TERMINAL})
BEGIN SELECT RAISE(ABORT, 'run is in a terminal state'); END;

COMMIT;
"""


# --------------------------------------------------------------------------
# Records
# --------------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class Run:
    run_id: str
    task: str
    user_id: str
    status: RunStatus
    session_id: str | None
    invocation_id: str | None
    attempts: int
    error: str | None
    result_text: str | None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None

    @classmethod
    def from_row(cls, r: sqlite3.Row) -> Run:
        return cls(
            run_id=r["run_id"],
            task=r["task"],
            user_id=r["user_id"],
            status=RunStatus(r["status"]),
            session_id=r["session_id"],
            invocation_id=r["invocation_id"],
            attempts=r["attempts"],
            error=r["error"],
            result_text=r["result_text"],
            created_at=_dt(r["created_at"]),  # type: ignore[arg-type]
            updated_at=_dt(r["updated_at"]),  # type: ignore[arg-type]
            started_at=_dt(r["started_at"]),
            finished_at=_dt(r["finished_at"]),
        )


@dataclass(frozen=True, slots=True)
class Approval:
    approval_id: str
    run_id: str
    tool_name: str
    args: dict[str, Any]
    args_hash: str
    function_call_id: str
    confirmation_call_id: str | None
    status: ApprovalStatus
    requested_at: datetime
    expires_at: datetime
    decided_at: datetime | None
    decided_by: str | None
    reason: str | None
    consumed_at: datetime | None

    @classmethod
    def from_row(cls, r: sqlite3.Row) -> Approval:
        return cls(
            approval_id=r["approval_id"],
            run_id=r["run_id"],
            tool_name=r["tool_name"],
            args=json.loads(r["args_json"]),
            args_hash=r["args_hash"],
            function_call_id=r["function_call_id"],
            confirmation_call_id=r["confirmation_call_id"],
            status=ApprovalStatus(r["status"]),
            requested_at=_dt(r["requested_at"]),  # type: ignore[arg-type]
            expires_at=_dt(r["expires_at"]),  # type: ignore[arg-type]
            decided_at=_dt(r["decided_at"]),
            decided_by=r["decided_by"],
            reason=r["reason"],
            consumed_at=_dt(r["consumed_at"]),
        )


@dataclass(frozen=True, slots=True)
class AuditEntry:
    seq: int
    ts: datetime
    run_id: str | None
    actor: str
    event_type: str
    tool_name: str | None
    tier: str | None
    decision: str | None
    detail: dict[str, Any]
    prev_hash: str
    entry_hash: str

    @classmethod
    def from_row(cls, r: sqlite3.Row) -> AuditEntry:
        return cls(
            seq=r["seq"],
            ts=_dt(r["ts"]),  # type: ignore[arg-type]
            run_id=r["run_id"],
            actor=r["actor"],
            event_type=r["event_type"],
            tool_name=r["tool_name"],
            tier=r["tier"],
            decision=r["decision"],
            detail=json.loads(r["detail_json"]),
            prev_hash=r["prev_hash"],
            entry_hash=r["entry_hash"],
        )


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    result: Any
    replayed: bool  # True: returned a stored result; the side effect did not run again


def _audit_hash(prev_hash: str, seq: int, ts: str, run_id: str | None, actor: str, event_type: str,
                tool_name: str | None, tier: str | None, decision: str | None, detail_json: str) -> str:
    body = canonical_json(
        {
            "seq": seq, "ts": ts, "run_id": run_id, "actor": actor, "event_type": event_type,
            "tool_name": tool_name, "tier": tier, "decision": decision, "detail": detail_json,
        }
    )
    return hashlib.sha256((prev_hash + body).encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------
# Store
# --------------------------------------------------------------------------
class Store:
    """Synchronous SQLite store. Async callers wrap calls in ``asyncio.to_thread``."""

    #: Highest schema version this class can open. Subclasses that understand a newer schema
    #: (aegis.distributed.store) raise it; v1 refuses anything newer than SCHEMA_VERSION.
    supported_schema_version: int = SCHEMA_VERSION

    def __init__(
        self,
        path: Path | str | None = None,
        *,
        clock: Callable[[], datetime] | None = None,
        busy_timeout_ms: int = 5000,
        extra_schema: Sequence[str] = (),
    ) -> None:
        self.path = Path(path or default_db_path()).resolve()
        self._clock = clock or (lambda: datetime.now(UTC))
        self._busy_timeout_ms = busy_timeout_ms
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize(extra_schema)

    # ---- connections -----------------------------------------------------
    def now(self) -> datetime:
        return self._clock()

    def _configure(self, conn: sqlite3.Connection) -> sqlite3.Connection:
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {int(self._busy_timeout_ms)}")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    def _connect_rw(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, isolation_level=None, timeout=self._busy_timeout_ms / 1000)
        return self._configure(conn)

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        """One ``BEGIN IMMEDIATE`` transaction on a fresh connection, always closed.

        Do not call other ``Store`` write methods inside the block (they would open
        a second writer and wait on the first); use the ``conn``-taking internals.
        """
        with closing(self._connect_rw()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            else:
                conn.execute("COMMIT")

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        """Read-only connection: opened ``mode=ro`` and set ``query_only``."""
        uri = self.path.as_uri() + "?mode=ro"
        conn = sqlite3.connect(uri, uri=True, isolation_level=None, timeout=self._busy_timeout_ms / 1000)
        with closing(conn):
            self._configure(conn)
            conn.execute("PRAGMA query_only = ON")
            yield conn

    def _initialize(self, extra_schema: Sequence[str]) -> None:
        with closing(self._connect_rw()) as conn:
            mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
            if str(mode).lower() != "wal":
                raise StoreError(f"could not enable WAL mode (got {mode!r})")
            conn.executescript(SCHEMA_SQL)
            for script in extra_schema:
                conn.executescript(script)
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT value FROM schema_meta WHERE key = 'schema_version'").fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO schema_meta(key, value) VALUES ('schema_version', ?)", (str(SCHEMA_VERSION),)
                )
            elif int(row["value"]) > self.supported_schema_version:
                conn.execute("ROLLBACK")
                raise StoreError(
                    f"database schema v{row['value']} is newer than this code (v{self.supported_schema_version})"
                )
            conn.execute("COMMIT")

    def schema_version(self) -> int:
        with self.read() as conn:
            return int(conn.execute("SELECT value FROM schema_meta WHERE key='schema_version'").fetchone()[0])

    # ---- runs ------------------------------------------------------------
    def create_run(self, task: str, *, user_id: str = "local-user", run_id: str | None = None) -> Run:
        run_id = run_id or f"run-{uuid.uuid4().hex[:12]}"
        ts = _iso(self.now())
        with self.write() as conn:
            conn.execute(
                "INSERT INTO runs(run_id, task, user_id, status, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (run_id, task, user_id, RunStatus.QUEUED, ts, ts),
            )
            self._append_audit(conn, "run.created", actor=user_id, run_id=run_id,
                               detail={"task": task})
            return self._get_run(conn, run_id)

    def get_run(self, run_id: str) -> Run:
        with self.read() as conn:
            return self._get_run(conn, run_id)

    def list_runs(self, status: RunStatus | None = None, limit: int = 100) -> list[Run]:
        with self.read() as conn:
            if status is None:
                rows = conn.execute("SELECT * FROM runs ORDER BY created_at DESC LIMIT ?", (limit,))
            else:
                rows = conn.execute(
                    "SELECT * FROM runs WHERE status = ? ORDER BY created_at LIMIT ?", (status, limit)
                )
            return [Run.from_row(r) for r in rows]

    def runs_to_recover(self) -> list[Run]:
        """Runs a previous process left RUNNING (it crashed or was killed)."""
        return self.list_runs(RunStatus.RUNNING, limit=10_000)

    def transition_run(
        self,
        run_id: str,
        to: RunStatus,
        *,
        expected: RunStatus | Iterable[RunStatus] | None = None,
        error: str | None = None,
        result_text: str | None = None,
        actor: str = "aegis",
    ) -> Run:
        """Atomically move a run to ``to``. Raises IllegalTransition if not allowed.

        ``expected`` is a compare-and-set guard: fail if the current status
        is not one of these (e.g. two workers racing for the same QUEUED run).
        """
        to = RunStatus(to)
        with self.write() as conn:
            current = self._get_run(conn, run_id)
            if expected is not None:
                allowed = {RunStatus(expected)} if isinstance(expected, str) else {RunStatus(e) for e in expected}
                if current.status not in allowed:
                    raise IllegalTransition(
                        f"{run_id}: expected status in {sorted(allowed)}, found {current.status}"
                    )
            if to not in RUN_TRANSITIONS[current.status]:
                raise IllegalTransition(f"{run_id}: {current.status} -> {to} is not allowed")
            ts = _iso(self.now())
            sets = ["status = ?", "updated_at = ?"]
            params: list[Any] = [to, ts]
            if to is RunStatus.RUNNING:
                sets.append("attempts = attempts + 1")
                if current.started_at is None:
                    sets.append("started_at = ?")
                    params.append(ts)
            if to in TERMINAL_RUN_STATUSES:
                sets.append("finished_at = ?")
                params.append(ts)
            if error is not None:
                sets.append("error = ?")
                params.append(error)
            if result_text is not None:
                sets.append("result_text = ?")
                params.append(result_text)
            conn.execute(f"UPDATE runs SET {', '.join(sets)} WHERE run_id = ?", (*params, run_id))
            self._append_audit(conn, "run.transition", actor=actor, run_id=run_id,
                               decision=str(to),
                               detail={"from": str(current.status), "to": str(to), "error": error})
            return self._get_run(conn, run_id)

    def bind_session(self, run_id: str, *, session_id: str, invocation_id: str | None = None) -> Run:
        """Record the ADK resume key (session_id, invocation_id) for a run."""
        with self.write() as conn:
            self._get_run(conn, run_id)
            self._guard_run_write(conn, run_id, "bind_session")
            conn.execute(
                "UPDATE runs SET session_id = ?, invocation_id = COALESCE(?, invocation_id), "
                "updated_at = ? WHERE run_id = ?",
                (session_id, invocation_id, _iso(self.now()), run_id),
            )
            return self._get_run(conn, run_id)

    def _guard_run_write(self, conn: sqlite3.Connection, run_id: str, operation: str) -> None:
        """Extension point, called first inside the transaction of each write that only the
        process executing a run makes (execute_once, create_approval, bind_session).

        v1 has a single runner per data folder (aegis.locking), so there is nothing to check.
        aegis.distributed.store overrides it to require the caller's lease fence (S10).
        Raise to abort the transaction.
        """

    @staticmethod
    def _get_run(conn: sqlite3.Connection, run_id: str) -> Run:
        row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            raise NotFound(f"run {run_id!r} not found")
        return Run.from_row(row)

    # ---- approvals -------------------------------------------------------
    def create_approval(
        self,
        *,
        run_id: str,
        tool_name: str,
        args: dict[str, Any],
        function_call_id: str,
        ttl_seconds: int,
        confirmation_call_id: str | None = None,
        requested_by: str = "aegis",
    ) -> Approval:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        approval_id = f"apr-{uuid.uuid4().hex[:12]}"
        now = self.now()
        h = args_hash(tool_name, args)
        with self.write() as conn:
            self._get_run(conn, run_id)
            self._guard_run_write(conn, run_id, "create_approval")
            conn.execute(
                "INSERT INTO approvals(approval_id, run_id, tool_name, args_json, args_hash, "
                "function_call_id, confirmation_call_id, status, requested_at, expires_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (approval_id, run_id, tool_name, canonical_json(args), h, function_call_id,
                 confirmation_call_id, ApprovalStatus.PENDING, _iso(now),
                 _iso(now + timedelta(seconds=ttl_seconds))),
            )
            self._append_audit(conn, "approval.requested", actor=requested_by, run_id=run_id,
                               tool_name=tool_name, tier="SENSITIVE",
                               detail={"approval_id": approval_id, "args_hash": h,
                                       "function_call_id": function_call_id})
            return self._get_approval(conn, approval_id)

    def get_approval(self, approval_id: str) -> Approval:
        with self.read() as conn:
            return self._get_approval(conn, approval_id)

    def find_approval(self, *, run_id: str, function_call_id: str) -> Approval | None:
        """Latest approval for one ADK function call in one run (None if never requested)."""
        with self.read() as conn:
            row = conn.execute(
                "SELECT * FROM approvals WHERE run_id = ? AND function_call_id = ? "
                "ORDER BY requested_at DESC, rowid DESC LIMIT 1",
                (run_id, function_call_id),
            ).fetchone()
            return Approval.from_row(row) if row else None

    def list_approvals(
        self, status: ApprovalStatus | None = None, *, run_id: str | None = None
    ) -> list[Approval]:
        clauses, params = [], []
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.read() as conn:
            rows = conn.execute(f"SELECT * FROM approvals {where} ORDER BY requested_at", params)
            return [Approval.from_row(r) for r in rows]

    def decide_approval(
        self, approval_id: str, *, approve: bool, decided_by: str, reason: str | None = None
    ) -> Approval:
        """Approve or deny a PENDING approval. Raises ApprovalExpired past its expiry."""
        expired = False
        with self.write() as conn:
            a = self._get_approval(conn, approval_id)
            if a.status is not ApprovalStatus.PENDING:
                raise ApprovalError(f"{approval_id} is {a.status}, not PENDING")
            now = self.now()
            if now >= a.expires_at:
                expired = True
                self._set_approval_status(conn, a, ApprovalStatus.EXPIRED, actor="aegis")
            else:
                new = ApprovalStatus.APPROVED if approve else ApprovalStatus.DENIED
                conn.execute(
                    "UPDATE approvals SET status = ?, decided_at = ?, decided_by = ?, reason = ? "
                    "WHERE approval_id = ?",
                    (new, _iso(now), decided_by, reason, approval_id),
                )
                self._append_audit(conn, f"approval.{new.lower()}", actor=decided_by, run_id=a.run_id,
                                   tool_name=a.tool_name, tier="SENSITIVE", decision=str(new),
                                   detail={"approval_id": approval_id, "args_hash": a.args_hash,
                                           "reason": reason})
        if expired:
            raise ApprovalExpired(f"{approval_id} expired at {a.expires_at.isoformat()}")
        return self.get_approval(approval_id)

    def expire_stale_approvals(self) -> int:
        """Mark PENDING/APPROVED approvals past their expiry as EXPIRED."""
        now = _iso(self.now())
        with self.write() as conn:
            rows = conn.execute(
                "SELECT * FROM approvals WHERE status IN (?, ?) AND expires_at <= ?",
                (ApprovalStatus.PENDING, ApprovalStatus.APPROVED, now),
            ).fetchall()
            for r in rows:
                self._set_approval_status(conn, Approval.from_row(r), ApprovalStatus.EXPIRED, actor="aegis")
            return len(rows)

    def _set_approval_status(self, conn: sqlite3.Connection, a: Approval, status: ApprovalStatus,
                             *, actor: str) -> None:
        conn.execute("UPDATE approvals SET status = ? WHERE approval_id = ?", (status, a.approval_id))
        self._append_audit(conn, f"approval.{status.lower()}", actor=actor, run_id=a.run_id,
                           tool_name=a.tool_name, tier="SENSITIVE", decision=str(status),
                           detail={"approval_id": a.approval_id})

    @staticmethod
    def _get_approval(conn: sqlite3.Connection, approval_id: str) -> Approval:
        row = conn.execute("SELECT * FROM approvals WHERE approval_id = ?", (approval_id,)).fetchone()
        if row is None:
            raise NotFound(f"approval {approval_id!r} not found")
        return Approval.from_row(row)

    def _consume_approval(self, conn: sqlite3.Connection, approval_id: str, *, run_id: str,
                          tool_name: str, call_hash: str) -> Approval:
        a = self._get_approval(conn, approval_id)
        if a.status is not ApprovalStatus.APPROVED:
            raise ApprovalError(f"{approval_id} is {a.status}, not APPROVED")
        if self.now() >= a.expires_at:
            raise ApprovalExpired(f"{approval_id} expired at {a.expires_at.isoformat()}")
        if a.run_id != run_id:
            raise ApprovalError(f"{approval_id} belongs to run {a.run_id}, not {run_id}")
        if a.tool_name != tool_name or a.args_hash != call_hash:
            raise ApprovalError(f"{approval_id} does not match this call (tool or arguments differ)")
        conn.execute(
            "UPDATE approvals SET status = ?, consumed_at = ? WHERE approval_id = ?",
            (ApprovalStatus.CONSUMED, _iso(self.now()), approval_id),
        )
        return a

    # ---- idempotent tool execution ---------------------------------------
    def execute_once(
        self,
        idempotency_key: str,
        *,
        run_id: str,
        tool_name: str,
        args: dict[str, Any],
        effect: Callable[[sqlite3.Connection], Any],
        approval_id: str | None = None,
        tier: str | None = None,
        actor: str = "aegis",
    ) -> ExecutionResult:
        """Run ``effect`` at most once per ``idempotency_key``.

        In ONE transaction: replay check → (consume approval) → effect(conn) →
        record execution → audit. A crash before COMMIT leaves no trace, so a
        retry executes; a crash after COMMIT is replayed from the stored result.
        ``effect`` receives the transaction's connection and must make its
        changes through it. Its return value must be JSON-serializable.
        """
        call_hash = args_hash(tool_name, args)
        with self.write() as conn:
            self._guard_run_write(conn, run_id, "execute_once")
            prior = conn.execute(
                "SELECT * FROM tool_executions WHERE idempotency_key = ?", (idempotency_key,)
            ).fetchone()
            if prior is not None:
                if prior["tool_name"] != tool_name or prior["args_hash"] != call_hash:
                    raise IdempotencyConflict(
                        f"key {idempotency_key!r} was used for a different call"
                    )
                return ExecutionResult(result=json.loads(prior["result_json"]), replayed=True)

            self._get_run(conn, run_id)
            if approval_id is not None:
                self._consume_approval(conn, approval_id, run_id=run_id, tool_name=tool_name,
                                       call_hash=call_hash)
            result = effect(conn)
            result_json = canonical_json(result)
            conn.execute(
                "INSERT INTO tool_executions(idempotency_key, run_id, tool_name, args_hash, "
                "approval_id, result_json, executed_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (idempotency_key, run_id, tool_name, call_hash, approval_id, result_json,
                 _iso(self.now())),
            )
            self._append_audit(conn, "tool.executed", actor=actor, run_id=run_id, tool_name=tool_name,
                               tier=tier, decision="EXECUTED",
                               detail={"idempotency_key": idempotency_key, "args_hash": call_hash,
                                       "approval_id": approval_id})
        return ExecutionResult(result=result, replayed=False)

    # ---- audit log -------------------------------------------------------
    def append_audit(
        self,
        event_type: str,
        *,
        actor: str,
        run_id: str | None = None,
        tool_name: str | None = None,
        tier: str | None = None,
        decision: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> AuditEntry:
        with self.write() as conn:
            return self._append_audit(conn, event_type, actor=actor, run_id=run_id, tool_name=tool_name,
                                      tier=tier, decision=decision, detail=detail)

    def _append_audit(
        self,
        conn: sqlite3.Connection,
        event_type: str,
        *,
        actor: str,
        run_id: str | None = None,
        tool_name: str | None = None,
        tier: str | None = None,
        decision: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> AuditEntry:
        """Append inside the caller's (IMMEDIATE) transaction, so the chain is serialized."""
        if not conn.in_transaction:
            raise StoreError("audit appends must run inside a write transaction")
        last = conn.execute("SELECT seq, entry_hash FROM audit_log ORDER BY seq DESC LIMIT 1").fetchone()
        seq = (last["seq"] + 1) if last else 1
        prev = last["entry_hash"] if last else GENESIS_HASH
        ts = _iso(self.now())
        detail_json = canonical_json(detail or {})
        h = _audit_hash(prev, seq, ts, run_id, actor, event_type, tool_name, tier, decision, detail_json)
        conn.execute(
            "INSERT INTO audit_log(seq, ts, run_id, actor, event_type, tool_name, tier, decision, "
            "detail_json, prev_hash, entry_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (seq, ts, run_id, actor, event_type, tool_name, tier, decision, detail_json, prev, h),
        )
        return AuditEntry(seq, _dt(ts), run_id, actor, event_type, tool_name, tier, decision,  # type: ignore[arg-type]
                          json.loads(detail_json), prev, h)

    def list_audit(self, *, run_id: str | None = None, limit: int = 1000) -> list[AuditEntry]:
        with self.read() as conn:
            if run_id is None:
                rows = conn.execute("SELECT * FROM audit_log ORDER BY seq LIMIT ?", (limit,))
            else:
                rows = conn.execute(
                    "SELECT * FROM audit_log WHERE run_id = ? ORDER BY seq LIMIT ?", (run_id, limit)
                )
            return [AuditEntry.from_row(r) for r in rows]

    def verify_audit_chain(self) -> tuple[bool, int | None]:
        """Recompute the hash chain. Returns (ok, first_bad_seq)."""
        prev = GENESIS_HASH
        expected_seq = 1
        with self.read() as conn:
            for r in conn.execute("SELECT * FROM audit_log ORDER BY seq"):
                if r["seq"] != expected_seq or r["prev_hash"] != prev:
                    return False, r["seq"]
                h = _audit_hash(prev, r["seq"], r["ts"], r["run_id"], r["actor"], r["event_type"],
                                r["tool_name"], r["tier"], r["decision"], r["detail_json"])
                if h != r["entry_hash"]:
                    return False, r["seq"]
                prev = h
                expected_seq += 1
        return True, None
