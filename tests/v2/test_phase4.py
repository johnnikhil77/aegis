"""Phase 4: audit continuity (per-run chains, anchor chain, sealed v1 chain, external anchors)."""

from __future__ import annotations

import asyncio
import sqlite3
import threading
from contextlib import closing
from pathlib import Path

import pytest

from aegis.cli import EXIT_OK, EXIT_RUN_FAILED, EXIT_USAGE, main
from aegis.distributed import audit
from aegis.distributed.audit import SEAL_KIND, SYSTEM_CHAIN, AuditSealError, FileAnchorSink
from aegis.distributed.migrate import migrate_to_v2
from aegis.distributed.schema import SCHEMA_VERSION_V2, V2_STATEMENTS
from aegis.distributed.store import DistributedStore
from aegis.store import GENESIS_HASH, ApprovalStatus, RunStatus, Store
from aegis.tools.demo_ops import DEMO_SCHEMA, load_seed, open_demo_store
import pgtest
from harness_v2 import V2Harness, note_scripts, rescue_scripts


# ---- helpers ---------------------------------------------------------------------------
def rows(db: Path, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    with closing(pgtest.connect(db)) as conn:
        return conn.execute(sql, params).fetchall()


def admin(db: Path) -> sqlite3.Connection:
    """Someone with write access to the database: drops the append-only triggers first."""
    conn = pgtest.connect(db)
    pgtest.drop_audit_triggers(conn)
    return conn


def rehash_chain(conn: sqlite3.Connection, chain: str) -> dict[int, str]:
    """Recompute a chain's hashes after an edit, as a careful forger would. Returns chain_seq -> hash."""
    prev, out = GENESIS_HASH, {}
    for r in conn.execute("SELECT * FROM audit_log WHERE chain = ? ORDER BY chain_seq", (chain,)).fetchall():
        h = audit.chain_entry_hash(prev, chain=chain, chain_seq=r["chain_seq"], event_id=r["event_id"], ts=r["ts"],
                                   run_id=r["run_id"], actor=r["actor"], event_type=r["event_type"],
                                   tool_name=r["tool_name"], tier=r["tier"], decision=r["decision"],
                                   detail_json=r["detail_json"])
        conn.execute("UPDATE audit_log SET prev_hash = ?, entry_hash = ? WHERE seq = ?", (prev, h, r["seq"]))
        out[r["chain_seq"]] = h
        prev = h
    return out


def rehash_anchors(conn: sqlite3.Connection, chain: str, heads: dict[int, str]) -> None:
    prev = GENESIS_HASH
    for a in conn.execute("SELECT * FROM audit_anchor ORDER BY anchor_seq").fetchall():
        head = heads[a["chain_seq"]] if a["chain"] == chain else a["head_hash"]
        h = audit.anchor_hash(prev, anchor_seq=a["anchor_seq"], ts=a["ts"], kind=a["kind"], chain=a["chain"],
                              chain_seq=a["chain_seq"], head_hash=head, detail_json=a["detail_json"])
        conn.execute("UPDATE audit_anchor SET head_hash = ?, prev_hash = ?, anchor_hash = ? WHERE anchor_seq = ?",
                     (head, prev, h, a["anchor_seq"]))
        prev = h


def chain_of(db: Path, chain: str) -> list[sqlite3.Row]:
    return rows(db, "SELECT * FROM audit_log WHERE chain = ? ORDER BY chain_seq", (chain,))


def make_v1_db(tmp_path: Path) -> tuple[Path, str]:
    db = tmp_path / "var" / "aegis.db"
    store = open_demo_store(db)
    load_seed(store)
    done = store.create_run("done in v1")
    store.transition_run(done.run_id, RunStatus.RUNNING)
    store.transition_run(done.run_id, RunStatus.SUCCEEDED, result_text="ok")
    return db, done.run_id


def cli(var: Path, *argv: str, capsys) -> tuple[int, str]:
    with pgtest.cli_env(var / "aegis.db"):
        code = main(["--var-dir", str(var), *argv])
    return code, capsys.readouterr().out


@pytest.fixture()
def finished(tmp_path: Path) -> tuple[V2Harness, list[str]]:
    """Two runs that finished under a worker: each has a chain and an anchored head."""
    h = V2Harness(tmp_path / "var", note_scripts())
    runs = [h.store.create_run(f"note {i}").run_id for i in range(2)]
    stats = h.drain()
    assert stats.outcomes == {"SUCCEEDED": 2}
    assert h.store.verify_audit().ok
    return h, runs


# ---- sealing ---------------------------------------------------------------------------
@pytest.mark.sqlite_only("v1 databases are SQLite files")
def test_migration_seals_v1_chain(tmp_path: Path) -> None:
    db, old_run = make_v1_db(tmp_path)
    v1_rows = [tuple(r) for r in rows(db, "SELECT * FROM audit_log ORDER BY seq")]
    migrate_to_v2(db)
    store = DistributedStore(db, extra_schema=[DEMO_SCHEMA])

    legacy = rows(db, "SELECT * FROM audit_log WHERE chain IS NULL ORDER BY seq")
    assert [tuple(r)[:11] for r in legacy[:len(v1_rows)]] == v1_rows  # v1 history unchanged
    assert [r["event_type"] for r in legacy[len(v1_rows):]] == ["schema.migrated"]  # migration's own entry
    [seal] = rows(db, "SELECT * FROM audit_anchor")
    assert (seal["anchor_seq"], seal["kind"], seal["chain"]) == (1, SEAL_KIND, None)
    assert (seal["chain_seq"], seal["head_hash"]) == (legacy[-1]["seq"], legacy[-1]["entry_hash"])
    assert "aegis migrate --to 2" in seal["detail_json"]  # sealed by the migration itself, not on first open
    assert Store.verify_audit_chain(store) == (True, None)  # v1's own check still passes on the legacy rows...

    # ...because the v1 chain is closed: new events go to per-run chains, and the database
    # refuses a legacy append even from v1's code path.
    run_id = store.create_run("after the seal").run_id
    [entry] = chain_of(db, run_id)
    assert (entry["chain_seq"], entry["prev_hash"], entry["event_type"]) == (1, GENESIS_HASH, "run.created")
    with pytest.raises(sqlite3.IntegrityError, match="sealed"), store.write() as conn:
        Store._append_audit(store, conn, "forged", actor="x")
    report = store.verify_audit()
    assert report.ok and report.sealed, report.problems
    assert (report.legacy_entries, report.chains, report.anchors) == (len(v1_rows) + 1, 1, 1)
    assert old_run not in {r["chain"] for r in rows(db, "SELECT chain FROM audit_log")}


def test_new_database_is_sealed_at_creation(tmp_path: Path) -> None:
    store = pgtest.make_store(tmp_path / "aegis.db", extra_schema=[DEMO_SCHEMA])
    legacy = rows(store.path, "SELECT * FROM audit_log WHERE chain IS NULL")
    assert [r["event_type"] for r in legacy] == ["schema.migrated"]
    [seal] = rows(store.path, "SELECT * FROM audit_anchor")
    assert (seal["kind"], seal["chain_seq"], seal["head_hash"]) == (SEAL_KIND, 1, legacy[0]["entry_hash"])
    load_seed(store)  # an event without a run: the system chain, anchored at once
    [seeded] = chain_of(store.path, SYSTEM_CHAIN)
    assert seeded["event_type"] == "demo.seeded" and seeded["run_id"] is None
    assert rows(store.path, "SELECT chain, chain_seq FROM audit_anchor WHERE anchor_seq = 2")[0][0] == SYSTEM_CHAIN
    assert store.verify_audit().ok


def pre_release_v2_db(tmp_path: Path) -> Path:
    """A database as Phases 1-3 migrated it: schema 2, one global chain, no anchor table."""
    db = tmp_path / "aegis.db"
    store = Store(db, extra_schema=[DEMO_SCHEMA])
    run = store.create_run("old")
    with store.write() as conn:
        for statement in V2_STATEMENTS:
            conn.execute(statement)
        conn.execute("UPDATE schema_meta SET value = ? WHERE key = 'schema_version'", (str(SCHEMA_VERSION_V2),))
        store._append_audit(conn, "schema.migrated", actor="aegis.migrate", run_id=None, detail={"to": 2})
        store._append_audit(conn, "run.claimed", actor="w", run_id=run.run_id, detail={"fence": 1})
    return db


@pytest.mark.sqlite_only("v1 databases are SQLite files")
def test_pre_release_v2_database_is_sealed_on_open(tmp_path: Path) -> None:
    db = pre_release_v2_db(tmp_path)
    legacy = rows(db, "SELECT * FROM audit_log ORDER BY seq")
    store = DistributedStore(db, extra_schema=[DEMO_SCHEMA])
    [seal] = rows(db, "SELECT * FROM audit_anchor")
    assert (seal["chain_seq"], seal["head_hash"]) == (legacy[-1]["seq"], legacy[-1]["entry_hash"])
    assert "pre-release" in seal["detail_json"]
    DistributedStore(db, extra_schema=[DEMO_SCHEMA])  # a second open changes nothing
    assert len(rows(db, "SELECT * FROM audit_anchor")) == 1
    assert store.verify_audit().ok


@pytest.mark.sqlite_only("v1 databases are SQLite files")
def test_broken_legacy_chain_is_never_sealed(tmp_path: Path) -> None:
    db = pre_release_v2_db(tmp_path)
    with closing(admin(db)) as conn:
        conn.execute("UPDATE audit_log SET actor = 'mallory' WHERE seq = 1")
    with pytest.raises(AuditSealError, match="broken at seq 1"):
        DistributedStore(db, extra_schema=[DEMO_SCHEMA])
    assert rows(db, "SELECT name FROM sqlite_master WHERE name = 'audit_anchor'") == []  # rolled back


# ---- per-run chains and anchors ----------------------------------------------------------
def test_each_run_has_its_own_chain_anchored_when_it_ends(finished) -> None:
    h, runs = finished
    for run_id in runs:
        chain = chain_of(h.store.path, run_id)
        assert [r["chain_seq"] for r in chain] == list(range(1, len(chain) + 1))
        assert chain[0]["prev_hash"] == GENESIS_HASH
        assert all(b["prev_hash"] == a["entry_hash"] for a, b in zip(chain, chain[1:], strict=False))
        assert [r["event_type"] for r in chain][:2] == ["run.created", "run.claimed"]
        anchors = rows(h.store.path, "SELECT * FROM audit_anchor WHERE chain = ?", (run_id,))
        assert [(a["chain_seq"], a["head_hash"]) for a in anchors] == [(chain[-1]["chain_seq"],
                                                                        chain[-1]["entry_hash"])]
    assert all(r.run_id in runs for r in h.store.list_audit() if r.run_id)  # v1's listing still works


def test_parked_run_is_anchored_and_anchored_again_when_it_ends(tmp_path: Path) -> None:
    h = V2Harness(tmp_path, rescue_scripts())
    run_id = h.store.create_run("rescue").run_id
    assert h.drain("parker").outcomes == {"AWAITING_APPROVAL": 1}
    first = rows(h.store.path, "SELECT chain_seq FROM audit_anchor WHERE chain = ?", (run_id,))
    assert [a[0] for a in first] == [len(chain_of(h.store.path, run_id))]
    [approval] = h.store.list_approvals(status=ApprovalStatus.PENDING, run_id=run_id)
    h.rt.decide(approval.approval_id, approve=True, decided_by="op")
    assert h.drain("finisher").outcomes == {"SUCCEEDED": 1}
    anchors = [a[0] for a in rows(h.store.path, "SELECT chain_seq FROM audit_anchor WHERE chain = ?", (run_id,))]
    assert anchors[0] == first[0][0] and anchors[-1] == len(chain_of(h.store.path, run_id))
    assert anchors == sorted(anchors)
    assert h.store.verify_audit().ok


def test_duplicate_audit_append_is_noop(tmp_path: Path) -> None:
    store = pgtest.make_store(tmp_path / "aegis.db", extra_schema=[DEMO_SCHEMA])
    run_id = store.create_run("x").run_id
    first = store.append_audit("tool.note", actor="w", run_id=run_id, detail={"n": 1}, event_id="evt-1")
    again = store.append_audit("tool.note", actor="w", run_id=run_id, detail={"n": 1}, event_id="evt-1")
    assert again == first and len(chain_of(store.path, run_id)) == 2  # run.created + one note

    # Events with a natural identity get a deterministic id: a retried claim record is a no-op...
    lease = store.claim(run_id, "w", lease_ttl=30)
    with store.write() as conn:
        a = store._append_audit(conn, "run.claimed", actor="w", run_id=run_id, detail={"fence": lease.fence})
    assert [r["event_type"] for r in chain_of(store.path, run_id)].count("run.claimed") == 1
    assert a.event_type == "run.claimed"
    # ...while events without one are all recorded, even when identical.
    for _ in range(2):
        store.append_audit("tool.refused", actor="w", run_id=run_id, detail={"reason": "same"})
    assert [r["event_type"] for r in chain_of(store.path, run_id)].count("tool.refused") == 2
    assert store.verify_audit().ok


def test_chain_triggers_refuse_forks_and_rewrites(finished) -> None:
    h, runs = finished
    head = chain_of(h.store.path, runs[0])[-1]
    with closing(pgtest.connect(h.store.path)) as conn:
        insert = ("INSERT INTO audit_log(ts, run_id, actor, event_type, detail_json, prev_hash, entry_hash, chain, "
                  "chain_seq, event_id) VALUES ('t', ?, 'x', 'forged', '{}', ?, ?, ?, ?, ?)")
        with pytest.raises(sqlite3.IntegrityError, match="extend its chain"):  # a fork at an old position
            conn.execute(insert, (runs[0], GENESIS_HASH, "f" * 64, runs[0], 1, "e1"))
        with pytest.raises(sqlite3.IntegrityError, match="extend its chain"):  # right position, wrong link
            conn.execute(insert, (runs[0], "0" * 63 + "1", "f" * 64, runs[0], head["chain_seq"] + 1, "e2"))
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("UPDATE audit_anchor SET head_hash = 'x' WHERE anchor_seq = 2")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM audit_anchor")
        last_seq, last_hash = conn.execute(
            "SELECT anchor_seq, anchor_hash FROM audit_anchor ORDER BY anchor_seq DESC LIMIT 1").fetchone()
        for seq, prev in ((last_seq + 1, "p"), (last_seq + 2, last_hash)):  # a bad link; a skipped number
            with pytest.raises(sqlite3.IntegrityError, match="extend the anchor chain"):
                conn.execute("INSERT INTO audit_anchor(anchor_seq, ts, kind, chain, chain_seq, head_hash, "
                             "detail_json, prev_hash, anchor_hash) VALUES (?, 't', 'chain.head', ?, 1, 'h', '{}', ?, "
                             "'a')", (seq, runs[0], prev))
    with h.store.write() as conn:  # anchoring a head that is anchored already writes nothing
        assert audit.anchor_heads(conn, [runs[0], runs[1]], ts="t") == 0


# ---- tampering ----------------------------------------------------------------------------
@pytest.mark.parametrize("how", ["edit", "truncate", "rewrite", "drop_run", "legacy", "move", "append", "anchor_edit"])
def test_tampered_run_chain_detected(finished, how: str) -> None:
    h, runs = finished
    db, target = h.store.path, runs[0]
    chain = chain_of(db, target)
    middle = chain[len(chain) // 2]
    with closing(admin(db)) as conn:
        if how == "edit":
            conn.execute("UPDATE audit_log SET detail_json = '{\"forged\":true}' WHERE seq = ?", (middle["seq"],))
        elif how == "truncate":  # drop the end of a finished run's history
            conn.execute("DELETE FROM audit_log WHERE seq = ?", (chain[-1]["seq"],))
        elif how == "rewrite":  # edit, then recompute every later hash of the chain
            conn.execute("UPDATE audit_log SET actor = 'mallory' WHERE seq = ?", (middle["seq"],))
            rehash_chain(conn, target)
        elif how == "drop_run":  # remove the run and its whole history
            conn.execute("DELETE FROM audit_log WHERE chain = ?", (target,))
            conn.execute("DELETE FROM runs WHERE run_id = ?", (target,))
        elif how == "legacy":
            conn.execute("UPDATE audit_log SET actor = 'mallory' WHERE seq = 1")
        elif how == "move":  # move an entry to the other run's chain position
            conn.execute("UPDATE audit_log SET run_id = ? WHERE seq = ?", (runs[1], middle["seq"]))
        elif how == "append":  # a correctly linked and hashed entry after the run ended: triggers allow it
            last = chain[-1]
            forged = audit.chain_entry_hash(last["entry_hash"], chain=target, chain_seq=last["chain_seq"] + 1,
                                            event_id="e", ts=last["ts"], run_id=target, actor="mallory",
                                            event_type="forged", tool_name=None, tier=None, decision=None,
                                            detail_json="{}")
            conn.execute("INSERT INTO audit_log(ts, run_id, actor, event_type, detail_json, prev_hash, entry_hash, "
                         "chain, chain_seq, event_id) VALUES (?, ?, 'mallory', 'forged', '{}', ?, ?, ?, ?, 'e')",
                         (last["ts"], target, last["entry_hash"], forged, target, last["chain_seq"] + 1))
        elif how == "anchor_edit":  # change what an anchor records, leaving its hash
            conn.execute("UPDATE audit_anchor SET ts = '2000-01-01T00:00:00+00:00' WHERE chain = ?", (target,))
    report = h.store.verify_audit()
    assert not report.ok and report.problems
    assert h.store.verify_audit_chain()[0] is False
    if how in ("edit", "move"):
        assert report.first_bad_seq == middle["seq"]
        assert any(f"chain {target} entry {middle['chain_seq']}" in p for p in report.problems)
    elif how == "legacy":
        assert report.first_bad_seq == 1
    elif how == "anchor_edit":
        assert any("does not match its hash" in p and "anchor" in p for p in report.problems), report.problems
    else:
        assert any(target in p for p in report.problems), report.problems


def test_rewriting_the_anchor_chain_too_is_caught_by_external_anchors(finished, tmp_path: Path) -> None:
    """Someone who rewrites a run chain and the whole anchor chain consistently passes the
    in-database checks; only anchors exported earlier can tell."""
    h, runs = finished
    sink = FileAnchorSink(tmp_path / "anchors.jsonl")
    assert h.store.export_anchor(sink) is not None
    assert h.store.export_anchor(sink, last=sink.last()) is None  # nothing new to export
    with closing(admin(h.store.path)) as conn:
        conn.execute("UPDATE audit_log SET actor = 'mallory' WHERE chain = ? AND chain_seq = 2", (runs[0],))
        rehash_anchors(conn, runs[0], rehash_chain(conn, runs[0]))
    assert h.store.verify_audit().ok  # consistent forgery: the database alone cannot tell
    report = h.store.verify_audit(sink=sink)
    assert not report.ok and report.external_checked == 1
    assert "external anchor" in report.problems[0]


def test_external_anchors_from_a_worker_and_the_cli(tmp_path: Path, capsys) -> None:
    h = V2Harness(tmp_path / "var", note_scripts())
    h.store.create_run("note")
    sink = FileAnchorSink(tmp_path / "w.jsonl")
    assert h.drain(anchor_sink=sink).outcomes == {"SUCCEEDED": 1}
    records = list(sink.records())  # on the first reaper pass, then again when the worker stopped
    assert 1 <= len(records) <= 2 and [r.anchor_seq for r in records] == sorted({r.anchor_seq for r in records})
    with h.store.read() as conn:
        assert audit.anchor_head(conn) == (records[-1].anchor_seq, records[-1].anchor_hash)
    assert h.store.verify_audit(sink=sink).ok

    var, out_file = tmp_path / "var", tmp_path / "cli.jsonl"
    code, out = cli(var, "audit", "anchor", "--to", str(out_file), capsys=capsys)
    assert code == EXIT_OK and "Exported anchor" in out
    code, out = cli(var, "audit", "anchor", "--to", str(out_file), capsys=capsys)
    assert code == EXIT_OK and "already exported" in out
    code, out = cli(var, "audit", "verify", "--anchors", str(out_file), capsys=capsys)
    assert code == EXIT_OK and "Audit chain OK." in out and "External anchors checked: 1." in out
    assert cli(var, "audit", "verify", "--anchors", str(tmp_path / "missing"), capsys=capsys)[0] == EXIT_USAGE

    with closing(admin(var / "aegis.db")) as conn:
        conn.execute("UPDATE audit_log SET actor = 'mallory' WHERE chain IS NOT NULL AND chain_seq = 2")
    code, out = cli(var, "audit", "verify", capsys=capsys)
    assert code == EXIT_RUN_FAILED and "BROKEN" in out and "does not match its hash" in out


@pytest.mark.sqlite_only("v1 databases are SQLite files")
def test_audit_cli_on_v1_database(tmp_path: Path, capsys) -> None:
    var = tmp_path / "var"
    assert cli(var, "seed", capsys=capsys)[0] == EXIT_OK
    assert cli(var, "audit", "verify", capsys=capsys) == (EXIT_OK, "Audit chain OK.\n")  # v1 output, unchanged
    assert cli(var, "audit", "verify", "--anchors", "x", capsys=capsys)[0] == EXIT_USAGE
    assert cli(var, "audit", "anchor", "--to", "x", capsys=capsys)[0] == EXIT_USAGE


# ---- concurrency ----------------------------------------------------------------------------
def test_audit_chains_verify_under_concurrency(tmp_path: Path) -> None:
    """Separate store handles (as separate processes would have) append to many runs and the
    system chain at once; workers finish runs meanwhile. Every chain stays linear and verified."""
    h = V2Harness(tmp_path, note_scripts())
    runs = [h.store.create_run(f"note {i}").run_id for i in range(6)]
    errors: list[BaseException] = []

    def writer(n: int) -> None:
        try:
            store = pgtest.make_store(h.store.path, extra_schema=[DEMO_SCHEMA])
            for i in range(25):
                store.append_audit("test.event", actor=f"t{n}", run_id=runs[(n + i) % len(runs)], detail={"i": i})
                if i % 5 == 0:
                    store.append_audit("test.system", actor=f"t{n}", detail={"i": i})
        except BaseException as exc:  # noqa: BLE001 - reported below
            errors.append(exc)

    threads = [threading.Thread(target=writer, args=(n,)) for n in range(6)]
    for t in threads:
        t.start()

    async def workers():
        return await asyncio.gather(*(h.worker(f"w{i}").run(idle_exit=1.0) for i in range(3)))

    stats = asyncio.run(workers())
    for t in threads:
        t.join(timeout=120)
    assert not errors, errors
    assert sum(s.outcomes.get("SUCCEEDED", 0) for s in stats) == len(runs)
    report = h.store.verify_audit()
    assert report.ok, report.problems
    events = rows(h.store.path, "SELECT chain, COUNT(*) FROM audit_log WHERE event_type LIKE 'test.%' GROUP BY chain")
    assert sum(n for _, n in events) == 6 * 25 + 6 * 5
    for run_id in runs:  # finished runs: the head is anchored
        last = rows(h.store.path, "SELECT MAX(chain_seq) FROM audit_anchor WHERE chain = ?", (run_id,))[0][0]
        assert last == len(chain_of(h.store.path, run_id))


@pytest.mark.sqlite_only("copies a SQLite file")
def test_backup_copy_of_a_v2_database_verifies(finished, tmp_path: Path) -> None:
    """Verification needs only the database: a copy taken elsewhere checks the same."""
    h, _ = finished
    copy = tmp_path / "copy.db"
    with closing(sqlite3.connect(h.store.path)) as src, closing(sqlite3.connect(copy)) as dst:
        src.backup(dst)
    with closing(sqlite3.connect(copy)) as conn:
        conn.row_factory = sqlite3.Row
        assert audit.verify(conn).ok


def test_verification_reads_one_snapshot(finished, monkeypatch) -> None:
    """A run that finishes while the log is being verified is not mistaken for tampering: without a
    snapshot its chain appears after the anchors were read, so it looks unanchored."""
    h, _ = finished
    real, started = audit.verify, []

    class Busy:
        """The connection, but another writer finishes a run just before the chains are read."""

        def __init__(self, conn) -> None:
            self._conn = conn

        def __getattr__(self, name):
            return getattr(self._conn, name)

        def execute(self, sql, *args):
            if "chain IS NOT NULL ORDER BY" in sql and not started:
                started.append(1)
                h.store.request_cancel(h.store.create_run("meanwhile").run_id, by="someone")
            return self._conn.execute(sql, *args)

    monkeypatch.setattr(audit, "verify", lambda conn, **kw: real(Busy(conn), **kw))
    report = h.store.verify_audit()
    assert started and report.ok, report.problems
    assert h.store.verify_audit().chains == report.chains + 1  # the new run is there for the next check


@pytest.mark.sqlite_only("about reading a SQLite file")
@pytest.mark.parametrize("failures", [2, 99])
def test_a_read_error_is_not_mistaken_for_an_old_schema(finished, monkeypatch, capsys, failures: int) -> None:
    """A worker once refused to start on a good database, advising a migration, after one I/O error."""
    from aegis.distributed import migrate

    h, _ = finished
    real, calls = migrate.read_schema_version, []

    def flaky(path):
        calls.append(1)
        if len(calls) <= failures:
            exc = sqlite3.OperationalError("disk I/O error")
            exc.sqlite_errorcode = sqlite3.SQLITE_IOERR
            raise exc
        return real(path)

    monkeypatch.setattr(migrate, "read_schema_version", flaky)
    code = main(["--var-dir", str(h.var), "workers"])
    out = capsys.readouterr()
    if failures == 2:
        assert code == 0 and "w-drain" in out.out
    else:
        assert code != 0 and "disk I/O error" in out.err and "schema v2" not in out.err
