"""One-way migration of an AEGIS database from schema v1 to v2 (`aegis migrate --to 2`).

Safety rules:

1. Refuse while any v1 AEGIS process holds the data folder's runner lock (aegis.locking):
   it could be processing runs, and v1 code cannot run against schema v2 anyway.
2. Refuse a database whose audit chain does not verify: never migrate tampered history.
3. Back up first with SQLite's online backup API (consistent even in WAL mode) and check
   the copy (integrity + audit chain) before touching the original.
4. Everything else happens in ONE write transaction: re-queue runs a dead v1 process left
   RUNNING (the v1 recovery rule, valid because rule 1 proves no v1 process is alive),
   apply the v2 statements, bump schema_version, audit the migration, then seal the v1
   audit chain as the anchor chain's genesis (aegis.distributed.audit). A failure rolls back
   to the untouched v1 database.

ADK's sessions database (var/sessions.db) is not changed by this migration.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from aegis.distributed.audit import install_audit_chains
from aegis.distributed.schema import SCHEMA_VERSION_V2, V2_STATEMENTS
from aegis.locking import runner_lock_for
from aegis.store import GENESIS_HASH, RunStatus, Store, StoreError, _audit_hash, _iso


class MigrationError(StoreError):
    pass


@dataclass(frozen=True)
class MigrationReport:
    db_path: Path
    from_version: int
    to_version: int
    backup_path: Path | None
    requeued: list[str] = field(default_factory=list)

    @property
    def changed(self) -> bool:
        return self.from_version != self.to_version


def read_schema_version(db_path: Path | str) -> int:
    """The schema version without opening the database for writing."""
    uri = Path(db_path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        row = conn.execute("SELECT value FROM schema_meta WHERE key = 'schema_version'").fetchone()
    if row is None:
        raise MigrationError(f"{db_path} has no schema_version; is it an AEGIS database?")
    return int(row[0])


def backup_database(db_path: Path, backup_dir: Path, *, label: str = "v1") -> Path:
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    target = backup_dir / f"{db_path.stem}-{label}-{stamp}{db_path.suffix}"
    with closing(sqlite3.connect(db_path)) as src, closing(sqlite3.connect(target)) as dst:
        src.backup(dst)
        # The copy inherits WAL mode; make it a plain single-file database so it can be
        # checked read-only and moved around without -wal/-shm companions.
        dst.execute("PRAGMA journal_mode = DELETE")
    # Check the copy read-only: opening it as a Store would switch it to WAL mode and run DDL.
    with closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as check:
        result = check.execute("PRAGMA integrity_check").fetchone()[0]
        if result != "ok":
            raise MigrationError(f"backup {target} failed its integrity check: {result}")
        bad = first_broken_audit_seq(check)
    if bad is not None:
        raise MigrationError(f"backup {target} has a broken audit chain at seq {bad}")
    return target


def first_broken_audit_seq(conn: sqlite3.Connection) -> int | None:
    """Store.verify_audit_chain on an arbitrary (read-only) connection. None if the chain verifies."""
    prev, expected = GENESIS_HASH, 1
    for r in conn.execute("SELECT seq, ts, run_id, actor, event_type, tool_name, tier, decision, detail_json, "
                          "prev_hash, entry_hash FROM audit_log ORDER BY seq"):
        seq, ts, run_id, actor, event_type, tool_name, tier, decision, detail_json, prev_hash, entry_hash = r
        if seq != expected or prev_hash != prev:
            return seq
        h = _audit_hash(prev, seq, ts, run_id, actor, event_type, tool_name, tier, decision, detail_json)
        if h != entry_hash:
            return seq
        prev, expected = h, expected + 1
    return None


def apply_v2(store: Store, *, reason: str, backup_path: Path | None) -> list[str]:
    """Run the in-transaction part of the migration on an open v1 Store. Returns re-queued run ids."""
    with store.write() as conn:
        return apply_v2_in(store, conn, reason=reason, backup_path=backup_path)


def apply_v2_in(store: Store, conn: Any, *, reason: str, backup_path: Path | None) -> list[str]:
    """``apply_v2`` inside the caller's write transaction (pgstore creates its whole schema in one)."""
    requeued: list[str] = []
    version = int(conn.execute("SELECT value FROM schema_meta WHERE key = 'schema_version'").fetchone()[0])
    if version != 1:
        raise MigrationError(f"expected schema v1 inside the migration transaction, found v{version}")
    ts = _iso(store.now())
    for (run_id,) in conn.execute("SELECT run_id FROM runs WHERE status = ? ORDER BY created_at",
                                  (RunStatus.RUNNING,)).fetchall():
        conn.execute("UPDATE runs SET status = ?, updated_at = ?, error = ? WHERE run_id = ?",
                     (RunStatus.QUEUED, ts, "re-queued by the schema v2 migration", run_id))
        Store._append_audit(store, conn, "run.transition", actor="aegis.migrate", run_id=run_id,
                            decision=str(RunStatus.QUEUED),
                            detail={"from": "RUNNING", "to": "QUEUED", "error": "re-queued by migration"})
        requeued.append(run_id)
    for statement in V2_STATEMENTS:
        conn.execute(statement)
    conn.execute("UPDATE schema_meta SET value = ? WHERE key = 'schema_version'", (str(SCHEMA_VERSION_V2),))
    # The last two entries of the v1 chain (explicitly v1's append, whatever the store class):
    Store._append_audit(store, conn, "schema.migrated", actor="aegis.migrate",
                        detail={"from": 1, "to": SCHEMA_VERSION_V2, "reason": reason,
                                "backup": backup_path.name if backup_path else None,
                                "requeued": requeued})
    # ...then seal it: anchor 1 names its last entry, and new entries go to per-run chains.
    install_audit_chains(conn, ts=ts, reason=reason)
    return requeued


def migrate_to_v2(db_path: Path | str, *, backup: bool = True, backup_dir: Path | None = None,
                  clock: Callable[[], datetime] | None = None) -> MigrationReport:
    db_path = Path(db_path).resolve()
    if not db_path.exists():
        raise MigrationError(f"{db_path} does not exist (run `aegis seed` first, or start v2 on a new folder)")
    version = read_schema_version(db_path)
    if version == SCHEMA_VERSION_V2:
        return MigrationReport(db_path, version, version, None)
    if version != 1:
        raise MigrationError(f"cannot migrate schema v{version} to v{SCHEMA_VERSION_V2}")

    lock = runner_lock_for(db_path)
    if not lock.try_acquire():
        pid = lock.holder_pid()
        raise MigrationError(f"an AEGIS v1 process{f' (pid {pid})' if pid else ''} is using {db_path.parent}; "
                             "stop it before migrating")
    try:
        store = Store(db_path, **({"clock": clock} if clock else {}))
        ok, bad_seq = store.verify_audit_chain()
        if not ok:
            raise MigrationError(f"audit chain is broken at seq {bad_seq}; refusing to migrate")
        backup_path = backup_database(db_path, backup_dir or db_path.parent / "backups") if backup else None
        requeued = apply_v2(store, reason="aegis migrate --to 2", backup_path=backup_path)
    finally:
        lock.release()
    return MigrationReport(db_path, 1, SCHEMA_VERSION_V2, backup_path, requeued)
