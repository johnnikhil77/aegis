"""Phase 1: schema v1 -> v2 migration and the `aegis migrate --to 2` command."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

import aegis.distributed.migrate as migrate_mod
from aegis.cli import EXIT_AWAITING, EXIT_OK, EXIT_USAGE, main
from aegis.distributed.migrate import MigrationError, migrate_to_v2, read_schema_version
from aegis.distributed.store import DistributedStore
from aegis.locking import runner_lock_for
from aegis.store import ApprovalStatus, RunStatus, Store
from aegis.tools.demo_ops import DEMO_SCHEMA, load_seed, open_demo_store

pytestmark = pytest.mark.sqlite_only("migrates v1 databases, which are SQLite files")
ROOT = Path(__file__).resolve().parents[2]


def columns(db: Path, table: str = "runs") -> set[str]:
    with closing(sqlite3.connect(db)) as conn:
        return {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}


@pytest.fixture
def v1_db(tmp_path: Path) -> dict:
    """A v1 database with seed data and runs in several states, as v1.0.0 leaves it."""
    db = tmp_path / "var" / "aegis.db"
    store = open_demo_store(db)
    load_seed(store)
    queued = store.create_run("queued")
    orphan = store.create_run("left running by a crashed v1 process")
    store.transition_run(orphan.run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)
    parked = store.create_run("parked")
    store.transition_run(parked.run_id, RunStatus.RUNNING)
    approval = store.create_approval(run_id=parked.run_id, tool_name="reroute_cart", args={"cart_id": "C"},
                                     function_call_id="fc", ttl_seconds=3600)
    store.transition_run(parked.run_id, RunStatus.AWAITING_APPROVAL)
    done = store.create_run("done")
    store.transition_run(done.run_id, RunStatus.RUNNING)
    store.transition_run(done.run_id, RunStatus.SUCCEEDED, result_text="ok")
    return {"db": db, "store": store, "queued": queued.run_id, "orphan": orphan.run_id, "parked": parked.run_id,
            "done": done.run_id, "approval": approval.approval_id, "audit": len(store.list_audit(limit=10_000))}


def test_migration_backs_up_and_upgrades(v1_db: dict) -> None:
    db = v1_db["db"]
    report = migrate_to_v2(db)
    assert (report.from_version, report.to_version, report.changed) == (1, 2, True)
    assert report.requeued == [v1_db["orphan"]]

    # The backup is a faithful, single-file v1 database that v1 code opens and verifies.
    backup = report.backup_path
    assert backup is not None and backup.parent == db.parent / "backups"
    assert not Path(f"{backup}-wal").exists() and not Path(f"{backup}-shm").exists()
    v1 = Store(backup)
    assert v1.schema_version() == 1 and v1.verify_audit_chain() == (True, None)
    assert v1.get_run(v1_db["orphan"]).status is RunStatus.RUNNING  # as it was before migrating
    assert len(v1.list_audit(limit=10_000)) == v1_db["audit"]

    # The migrated database: v2, same data, history intact and extended.
    assert read_schema_version(db) == 2
    assert {"lease_owner", "lease_expires_at", "fence", "not_before", "failures", "max_failures",
            "cancel_requested_at", "failure_kind"} <= columns(db)
    store = DistributedStore(db, extra_schema=[DEMO_SCHEMA])
    assert store.verify_audit_chain() == (True, None)
    events = store.list_audit(limit=10_000)
    assert len(events) == v1_db["audit"] + 2  # re-queue + schema.migrated
    assert events[-1].event_type == "schema.migrated" and events[-1].detail["requeued"] == [v1_db["orphan"]]
    assert events[-1].detail["backup"] == backup.name
    statuses = {r: store.get_run(v1_db[r]).status for r in ("queued", "orphan", "parked", "done")}
    assert statuses == {"queued": RunStatus.QUEUED, "orphan": RunStatus.QUEUED,
                        "parked": RunStatus.AWAITING_APPROVAL, "done": RunStatus.SUCCEEDED}
    for key in ("queued", "orphan", "parked", "done"):
        info = store.lease_info(v1_db[key])
        assert (info.fence, info.failures, info.lease_owner) == (0, 0, None)
    assert store.get_approval(v1_db["approval"]).status is ApprovalStatus.PENDING
    with store.read() as conn:
        assert conn.execute("SELECT COUNT(*) FROM live_checkout_carts").fetchone()[0] == 40
    # Migrated runs are claimable by v2 workers; the re-queued orphan resumes with fence 1.
    assert store.claim(v1_db["orphan"], "w1", lease_ttl=30).fence == 1


def test_migration_is_idempotent(v1_db: dict) -> None:
    first = migrate_to_v2(v1_db["db"])
    second = migrate_to_v2(v1_db["db"])
    assert second.changed is False and second.backup_path is None
    assert len(list(first.backup_path.parent.glob("*.db"))) == 1


def test_migration_refuses_while_a_v1_process_holds_the_runner_lock(v1_db: dict) -> None:
    lock = runner_lock_for(v1_db["db"])
    assert lock.try_acquire()
    try:
        with pytest.raises(MigrationError, match="stop it before migrating"):
            migrate_to_v2(v1_db["db"])
    finally:
        lock.release()
    assert read_schema_version(v1_db["db"]) == 1 and not (v1_db["db"].parent / "backups").exists()


def test_migration_refuses_a_tampered_audit_chain(v1_db: dict) -> None:
    with closing(sqlite3.connect(v1_db["db"])) as conn:
        conn.execute("DROP TRIGGER audit_log_no_update")
        conn.execute("UPDATE audit_log SET actor = 'mallory' WHERE seq = 2")
        conn.commit()
    with pytest.raises(MigrationError, match="audit chain is broken at seq 2"):
        migrate_to_v2(v1_db["db"])
    assert read_schema_version(v1_db["db"]) == 1


def test_migration_rolls_back_completely_on_failure(v1_db: dict, monkeypatch) -> None:
    monkeypatch.setattr(migrate_mod, "V2_STATEMENTS", (*migrate_mod.V2_STATEMENTS, "THIS IS NOT SQL"))
    with pytest.raises(sqlite3.OperationalError):
        migrate_to_v2(v1_db["db"])
    assert read_schema_version(v1_db["db"]) == 1
    assert "fence" not in columns(v1_db["db"])
    v1 = Store(v1_db["db"])
    assert v1.get_run(v1_db["orphan"]).status is RunStatus.RUNNING  # the re-queue rolled back too
    assert len(v1.list_audit(limit=10_000)) == v1_db["audit"] and v1.verify_audit_chain() == (True, None)


def test_migration_needs_an_existing_database(tmp_path: Path) -> None:
    with pytest.raises(MigrationError, match="does not exist"):
        migrate_to_v2(tmp_path / "nope.db")


# ------------------------------------------------------------------ CLI

@pytest.fixture
def cli_env(tmp_path: Path, monkeypatch) -> Path:
    for var in ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENAI_USE_VERTEXAI", "AEGIS_POLICY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AEGIS_VAR_DIR", str(tmp_path / "var"))
    monkeypatch.setenv("AEGIS_MODEL", f"scripted:{ROOT / 'demo' / 'rescue_script.yaml'}")
    monkeypatch.chdir(tmp_path)
    return tmp_path / "var"


def test_cli_migrate(cli_env: Path, capsys) -> None:
    assert main(["seed"]) == EXIT_OK
    assert main(["migrate", "--to", "2"]) == EXIT_OK
    out = capsys.readouterr().out
    assert "from schema v1 to v2" in out and "Backup:" in out
    assert main(["migrate", "--to", "2"]) == EXIT_OK
    assert "already at schema v2" in capsys.readouterr().out
    # Phase 2: the same commands work on the migrated database through the v2 store and an
    # embedded worker (Phase 1 refused them until workers existed).
    assert main(["runs", "list"]) == EXIT_OK
    assert main(["audit", "verify"]) == EXIT_OK
    assert main(["run", "hello"]) == EXIT_AWAITING  # the demo script parks for approval
    assert "AWAITING_APPROVAL" in capsys.readouterr().out


def test_cli_migrate_errors(cli_env: Path, capsys) -> None:
    assert main(["migrate", "--to", "2"]) == EXIT_USAGE  # nothing seeded yet
    assert "does not exist" in capsys.readouterr().err
    assert main(["migrate", "--to", "3"]) != EXIT_OK  # argparse: invalid choice
    main(["seed"])
    capsys.readouterr()
    lock = runner_lock_for(cli_env / "aegis.db")
    assert lock.try_acquire()
    try:
        assert main(["migrate", "--to", "2"]) == EXIT_USAGE
        assert "stop it before migrating" in capsys.readouterr().err
    finally:
        lock.release()
