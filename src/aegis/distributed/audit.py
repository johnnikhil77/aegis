"""Audit continuity across workers (docs/v2/distributed-architecture.md §7, S4 and S14).

v1 keeps one global hash chain: every append reads the chain head inside the writer's
transaction. v2 keeps that history and stops extending it:

* **Legacy chain.** Every ``audit_log`` row written before the seal (``chain IS NULL``) stays in
  v1's global chain, verified exactly as v1 does.
* **Seal.** The first entry of the anchor chain, ``chain.migrated_from_v1``, records the legacy
  chain's last ``seq`` and ``entry_hash``. From then on the database refuses legacy rows.
* **Per-run chains.** Each new row carries ``chain`` (the run id, or ``@system`` for events
  without a run), ``chain_seq`` and ``event_id``; its ``prev_hash`` is the previous row of the
  same chain. Appends for one run are serialized by the run's lease or row lock, never by a
  global head. Triggers refuse a row that does not extend its chain by exactly one.
* **Anchor chain.** A low-rate global chain (``audit_anchor``). When a run parks or ends, the
  transaction that did it also anchors the run's chain head; system events anchor on every write.
* **External anchors.** ``AnchorSink`` exports the anchor head outside the database, so someone
  who can rewrite the whole database still cannot rewrite exported history unnoticed.
* **Idempotent appends.** An event with a natural identity (a claim under a fence, a transition,
  an approval status, an effect's idempotency key) gets a deterministic ``event_id``; appending it
  again is a no-op. Other events get a unique id, so repeated events are all recorded.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from aegis.logs import log_event
from aegis.store import GENESIS_HASH, TERMINAL_RUN_STATUSES, RunStatus, _audit_hash, canonical_json

SYSTEM_CHAIN = "@system"
SEAL_KIND = "chain.migrated_from_v1"
HEAD_KIND = "chain.head"
FORMAT = "aegis.audit.v2"

#: A run's chain head is anchored by the transaction that leaves the run in one of these.
ANCHORED_STATUSES = frozenset({RunStatus.AWAITING_APPROVAL, *TERMINAL_RUN_STATUSES})

#: Run in one write transaction, after the v2 statements (migration) or on opening a database
#: migrated by a pre-release v2 build. ``audit_log`` keeps every v1 column and trigger.
AUDIT_STATEMENTS: tuple[str, ...] = (
    "ALTER TABLE audit_log ADD COLUMN chain TEXT",
    "ALTER TABLE audit_log ADD COLUMN chain_seq INTEGER CHECK (chain_seq >= 1)",
    "ALTER TABLE audit_log ADD COLUMN event_id TEXT",
    "CREATE UNIQUE INDEX idx_audit_chain ON audit_log(chain, chain_seq) WHERE chain IS NOT NULL",
    "CREATE UNIQUE INDEX idx_audit_event_id ON audit_log(event_id) WHERE event_id IS NOT NULL",
    """CREATE TABLE audit_anchor (
  anchor_seq   INTEGER PRIMARY KEY CHECK (anchor_seq >= 1),
  ts           TEXT NOT NULL,
  kind         TEXT NOT NULL CHECK (kind IN ('chain.migrated_from_v1', 'chain.head')),
  chain        TEXT,
  chain_seq    INTEGER NOT NULL CHECK (chain_seq >= 0),
  head_hash    TEXT NOT NULL,
  detail_json  TEXT NOT NULL,
  prev_hash    TEXT NOT NULL,
  anchor_hash  TEXT NOT NULL UNIQUE,
  CHECK ((kind = 'chain.migrated_from_v1') = (chain IS NULL))
) STRICT""",
    "CREATE INDEX idx_anchor_chain ON audit_anchor(chain, chain_seq)",
    """CREATE TRIGGER audit_anchor_no_update BEFORE UPDATE ON audit_anchor
BEGIN SELECT RAISE(ABORT, 'audit_anchor is append-only'); END""",
    """CREATE TRIGGER audit_anchor_no_delete BEFORE DELETE ON audit_anchor
BEGIN SELECT RAISE(ABORT, 'audit_anchor is append-only'); END""",
    f"""CREATE TRIGGER audit_anchor_links BEFORE INSERT ON audit_anchor
WHEN NEW.anchor_seq != COALESCE((SELECT MAX(anchor_seq) FROM audit_anchor), 0) + 1
  OR NEW.prev_hash != COALESCE((SELECT anchor_hash FROM audit_anchor WHERE anchor_seq = NEW.anchor_seq - 1),
                               '{GENESIS_HASH}')
  OR ((NEW.anchor_seq = 1) != (NEW.kind = 'chain.migrated_from_v1'))
BEGIN SELECT RAISE(ABORT, 'an anchor must extend the anchor chain by one'); END""",
    """CREATE TRIGGER audit_log_legacy_sealed BEFORE INSERT ON audit_log
WHEN NEW.chain IS NULL AND EXISTS (SELECT 1 FROM audit_anchor)
BEGIN SELECT RAISE(ABORT, 'the v1 audit chain is sealed: new entries belong to a run chain'); END""",
    f"""CREATE TRIGGER audit_log_chain_links BEFORE INSERT ON audit_log
WHEN NEW.chain IS NOT NULL AND (
     NEW.chain_seq IS NULL OR NEW.event_id IS NULL
  OR NEW.chain_seq != COALESCE((SELECT MAX(chain_seq) FROM audit_log WHERE chain = NEW.chain), 0) + 1
  OR NEW.prev_hash != COALESCE((SELECT entry_hash FROM audit_log
                                WHERE chain = NEW.chain AND chain_seq = NEW.chain_seq - 1), '{GENESIS_HASH}'))
BEGIN SELECT RAISE(ABORT, 'an audit entry must extend its chain by one'); END""",
)


class AuditSealError(Exception):
    """The legacy chain does not verify, so it cannot be sealed."""


# ---- hashing ---------------------------------------------------------------------------
def chain_entry_hash(prev_hash: str, *, chain: str, chain_seq: int, event_id: str, ts: str, run_id: str | None,
                     actor: str, event_type: str, tool_name: str | None, tier: str | None, decision: str | None,
                     detail_json: str) -> str:
    """The global ``seq`` is storage order only and is not hashed: a chain's order is its own."""
    body = canonical_json({
        "format": FORMAT, "chain": chain, "chain_seq": chain_seq, "event_id": event_id, "ts": ts,
        "run_id": run_id, "actor": actor, "event_type": event_type, "tool_name": tool_name, "tier": tier,
        "decision": decision, "detail": detail_json,
    })
    return hashlib.sha256((prev_hash + body).encode("utf-8")).hexdigest()


def anchor_hash(prev_hash: str, *, anchor_seq: int, ts: str, kind: str, chain: str | None, chain_seq: int,
                head_hash: str, detail_json: str) -> str:
    body = canonical_json({
        "format": FORMAT, "anchor_seq": anchor_seq, "ts": ts, "kind": kind, "chain": chain,
        "chain_seq": chain_seq, "head_hash": head_hash, "detail": detail_json,
    })
    return hashlib.sha256((prev_hash + body).encode("utf-8")).hexdigest()


# ---- event identity ----------------------------------------------------------------------
_PER_FENCE = frozenset({"run.claimed", "run.released", "run.reclaimed", "run.dead_lettered", "run.cancelled",
                        "run.cancel_requested"})


def natural_key(event_type: str, *, fence: int | None, detail: Mapping[str, Any]) -> tuple | None:
    """What makes this event the same event if it is appended twice; None if nothing does."""
    if event_type == "run.created":
        return (event_type,)
    if event_type in _PER_FENCE:
        return (event_type, fence)
    if event_type == "run.transition" and "from" in detail and "to" in detail:
        return (event_type, fence, detail["from"], detail["to"])
    if event_type.startswith("approval.") and detail.get("approval_id"):
        return (event_type, detail["approval_id"])
    if event_type in ("tool.executed", "tool.fenced") and detail.get("idempotency_key"):
        return (event_type, detail["idempotency_key"])
    return None


def event_id_for(chain: str, event_type: str, *, fence: int | None, detail: Mapping[str, Any]) -> str:
    key = natural_key(event_type, fence=fence, detail=detail)
    if key is None:
        return "u-" + uuid.uuid4().hex
    return "k-" + hashlib.sha256(canonical_json({"chain": chain, "key": list(key)}).encode("utf-8")).hexdigest()


# ---- schema ------------------------------------------------------------------------------
def has_audit_chains(conn: sqlite3.Connection) -> bool:
    return _has_table(conn, "audit_anchor")


def first_broken_legacy_seq(conn: sqlite3.Connection) -> int | None:
    """v1's verification of the legacy chain (rows with no ``chain``; all rows on a v1 schema)."""
    where = " WHERE chain IS NULL" if _has_column(conn, "audit_log", "chain") else ""
    prev, expected = GENESIS_HASH, 1
    for r in conn.execute("SELECT seq, ts, run_id, actor, event_type, tool_name, tier, decision, detail_json, "
                          f"prev_hash, entry_hash FROM audit_log{where} ORDER BY seq"):
        if r[0] != expected or r[9] != prev:
            return r[0]
        h = _audit_hash(prev, r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7], r[8])
        if h != r[10]:
            return r[0]
        prev, expected = h, expected + 1
    return None


def install_audit_chains(conn: sqlite3.Connection, *, ts: str, reason: str) -> None:
    """Add the chain columns and anchor table, and seal the legacy chain as the anchor genesis.
    Inside the caller's write transaction; refuses a legacy chain that does not verify."""
    if has_audit_chains(conn):
        return
    bad = first_broken_legacy_seq(conn)
    if bad is not None:
        raise AuditSealError(f"the audit chain is broken at seq {bad}; refusing to seal it")
    for statement in AUDIT_STATEMENTS:
        conn.execute(statement)
    count, last_seq, last_hash = conn.execute(
        "SELECT COUNT(*), MAX(seq), (SELECT entry_hash FROM audit_log ORDER BY seq DESC LIMIT 1) FROM audit_log"
    ).fetchone()
    detail = canonical_json({"legacy_entries": count, "reason": reason})
    seq, head = last_seq or 0, last_hash or GENESIS_HASH
    h = anchor_hash(GENESIS_HASH, anchor_seq=1, ts=ts, kind=SEAL_KIND, chain=None, chain_seq=seq, head_hash=head,
                    detail_json=detail)
    conn.execute("INSERT INTO audit_anchor(anchor_seq, ts, kind, chain, chain_seq, head_hash, detail_json, "
                 "prev_hash, anchor_hash) VALUES (1, ?, ?, NULL, ?, ?, ?, ?, ?)",
                 (ts, SEAL_KIND, seq, head, detail, GENESIS_HASH, h))


def _is_postgres(conn: Any) -> bool:
    return getattr(conn, "dialect", "sqlite") == "postgres"


def _has_table(conn: sqlite3.Connection, table: str) -> bool:
    if _is_postgres(conn):
        return conn.execute("SELECT to_regclass(?)", (table,)).fetchone()[0] is not None
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)).fetchone() is not None


def _has_column(conn: sqlite3.Connection, table: str, column: str) -> bool:
    if _is_postgres(conn):
        return conn.execute("SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass(?) AND attname = ? "
                            "AND NOT attisdropped", (table, column)).fetchone() is not None
    return any(r[1] == column for r in conn.execute(f"PRAGMA table_info({table})"))


# ---- appending ---------------------------------------------------------------------------
def append_chain_entry(conn: sqlite3.Connection, *, ts: str, chain: str, event_id: str, run_id: str | None,
                       actor: str, event_type: str, tool_name: str | None, tier: str | None, decision: str | None,
                       detail_json: str) -> tuple[sqlite3.Row | tuple, bool]:
    """Append to ``chain`` inside the caller's write transaction. Returns (row, appended); an
    existing ``event_id`` is returned unchanged with appended=False."""
    existing = conn.execute("SELECT * FROM audit_log WHERE event_id = ?", (event_id,)).fetchone()
    if existing is not None:
        return existing, False
    head = conn.execute("SELECT chain_seq, entry_hash FROM audit_log WHERE chain = ? ORDER BY chain_seq DESC "
                        "LIMIT 1", (chain,)).fetchone()
    chain_seq = head[0] + 1 if head else 1
    prev = head[1] if head else GENESIS_HASH
    h = chain_entry_hash(prev, chain=chain, chain_seq=chain_seq, event_id=event_id, ts=ts, run_id=run_id,
                         actor=actor, event_type=event_type, tool_name=tool_name, tier=tier, decision=decision,
                         detail_json=detail_json)
    cur = conn.execute(
        "INSERT INTO audit_log(ts, run_id, actor, event_type, tool_name, tier, decision, detail_json, prev_hash, "
        "entry_hash, chain, chain_seq, event_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (ts, run_id, actor, event_type, tool_name, tier, decision, detail_json, prev, h, chain, chain_seq, event_id))
    return conn.execute("SELECT * FROM audit_log WHERE seq = ?", (cur.lastrowid,)).fetchone(), True


def anchor_heads(conn: sqlite3.Connection, chains: Iterable[str], *, ts: str,
                 lock: Callable[[], None] | None = None) -> int:
    """Anchor the head of each chain whose run is parked or finished (system chain: always),
    unless its latest anchor already names that head. Returns the number of anchors written.
    ``lock`` is called before the first anchor, to serialize writers of the one anchor chain."""
    written = 0
    for chain in sorted(set(chains)):
        if chain != SYSTEM_CHAIN:
            row = conn.execute("SELECT status FROM runs WHERE run_id = ?", (chain,)).fetchone()
            if row is None or row[0] not in ANCHORED_STATUSES:
                continue
        head = conn.execute("SELECT chain_seq, entry_hash FROM audit_log WHERE chain = ? ORDER BY chain_seq DESC "
                            "LIMIT 1", (chain,)).fetchone()
        if head is None:
            continue
        last = conn.execute("SELECT MAX(chain_seq) FROM audit_anchor WHERE chain = ?", (chain,)).fetchone()[0]
        if last is not None and last >= head[0]:
            continue
        if lock is not None and not written:
            lock()
        prev_seq, prev_hash = conn.execute(
            "SELECT anchor_seq, anchor_hash FROM audit_anchor ORDER BY anchor_seq DESC LIMIT 1").fetchone()
        detail = canonical_json({})
        seq = prev_seq + 1
        h = anchor_hash(prev_hash, anchor_seq=seq, ts=ts, kind=HEAD_KIND, chain=chain, chain_seq=head[0],
                        head_hash=head[1], detail_json=detail)
        conn.execute("INSERT INTO audit_anchor(anchor_seq, ts, kind, chain, chain_seq, head_hash, detail_json, "
                     "prev_hash, anchor_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                     (seq, ts, HEAD_KIND, chain, head[0], head[1], detail, prev_hash, h))
        written += 1
    return written


# ---- external anchors --------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class AnchorRecord:
    anchor_seq: int
    anchor_hash: str
    exported_at: str


class AnchorSink(Protocol):
    """Somewhere outside the database to keep anchor heads (cloud: Cloud Logging, or a bucket
    with a retention policy). Only useful if the database's writers cannot rewrite it."""

    def export(self, record: AnchorRecord) -> None: ...

    def records(self) -> Iterator[AnchorRecord]: ...


class FileAnchorSink:
    """A local JSON-lines file, for tests and single-machine use. Use one file per exporter:
    appends from several processes are not atomic on every platform."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)

    def export(self, record: AnchorRecord) -> None:
        line = json.dumps({"anchor_seq": record.anchor_seq, "anchor_hash": record.anchor_hash,
                           "exported_at": record.exported_at}, sort_keys=True) + "\n"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())

    def records(self) -> Iterator[AnchorRecord]:
        if not self.path.exists():
            return
        with open(self.path, encoding="utf-8") as f:
            for n, line in enumerate(f, 1):
                if not line.strip():
                    continue
                try:
                    d = json.loads(line)
                    yield AnchorRecord(int(d["anchor_seq"]), str(d["anchor_hash"]), str(d["exported_at"]))
                except (ValueError, KeyError, TypeError) as exc:
                    raise ValueError(f"{self.path}:{n}: not an anchor record ({exc})") from None

    def last(self) -> AnchorRecord | None:
        last = None
        for last in self.records():  # noqa: B007 - keep the final record
            pass
        return last


class LogAnchorSink:
    """One ``audit.anchor`` log event per anchor head. In the cloud a log sink copies these to a log
    bucket with a long retention, which nobody who can write to the database can change. To check
    them, export the bucket to a JSON-lines file and pass that to `aegis audit verify --anchors`."""

    def export(self, record: AnchorRecord) -> None:
        log_event("audit.anchor", anchor_seq=record.anchor_seq, anchor_hash=record.anchor_hash,
                  exported_at=record.exported_at)

    def records(self) -> Iterator[AnchorRecord]:
        raise NotImplementedError("a log cannot be read back here: export it to a file first")


# ---- verification ------------------------------------------------------------------------
@dataclass
class AuditReport:
    ok: bool = True
    problems: list[str] = field(default_factory=list)
    first_bad_seq: int | None = None  # audit_log seq of the first bad row, when a row is to blame
    legacy_entries: int = 0
    chains: int = 0
    chain_entries: int = 0
    anchors: int = 0
    external_checked: int = 0
    sealed: bool = False

    MAX_PROBLEMS = 50

    def fail(self, message: str, seq: int | None = None) -> None:
        self.ok = False
        if seq is not None and (self.first_bad_seq is None or seq < self.first_bad_seq):
            self.first_bad_seq = seq
        if len(self.problems) < self.MAX_PROBLEMS:
            self.problems.append(message)


def verify(conn: sqlite3.Connection, *, sink: AnchorSink | None = None) -> AuditReport:
    """Legacy chain -> seal -> anchor chain -> per-run chains -> anchored heads -> external anchors."""
    report = AuditReport()
    legacy_last: tuple[int, str] | None = None
    prev, expected = GENESIS_HASH, 1
    sealed = has_audit_chains(conn)
    where = " WHERE chain IS NULL" if sealed else ""
    for r in conn.execute(f"SELECT * FROM audit_log{where} ORDER BY seq"):
        report.legacy_entries += 1
        if r["seq"] != expected or r["prev_hash"] != prev:
            report.fail(f"legacy chain: entry #{r['seq']} does not follow #{expected - 1}", r["seq"])
            break
        h = _audit_hash(prev, r["seq"], r["ts"], r["run_id"], r["actor"], r["event_type"], r["tool_name"],
                        r["tier"], r["decision"], r["detail_json"])
        if h != r["entry_hash"]:
            report.fail(f"legacy chain: entry #{r['seq']} does not match its hash", r["seq"])
            break
        prev, expected, legacy_last = h, expected + 1, (r["seq"], h)
    if not sealed:
        return report
    report.sealed = True

    # Anchor chain.
    anchored: dict[str, list[tuple[int, str, int]]] = {}  # chain -> [(chain_seq, head_hash, anchor_seq)]
    anchor_hashes: dict[int, str] = {}
    prev = GENESIS_HASH
    for n, a in enumerate(conn.execute("SELECT * FROM audit_anchor ORDER BY anchor_seq"), 1):
        report.anchors += 1
        if a["anchor_seq"] != n or a["prev_hash"] != prev:
            report.fail(f"anchor chain: anchor {a['anchor_seq']} does not follow anchor {n - 1}")
            break
        h = anchor_hash(prev, anchor_seq=n, ts=a["ts"], kind=a["kind"], chain=a["chain"], chain_seq=a["chain_seq"],
                        head_hash=a["head_hash"], detail_json=a["detail_json"])
        if h != a["anchor_hash"]:
            report.fail(f"anchor chain: anchor {n} does not match its hash")
            break
        if n == 1:
            want = legacy_last or (0, GENESIS_HASH)
            count = json.loads(a["detail_json"]).get("legacy_entries")
            if a["kind"] != SEAL_KIND or (a["chain_seq"], a["head_hash"]) != want or count != report.legacy_entries:
                report.fail(f"seal: anchor 1 names legacy entry #{a['chain_seq']} of {count}, but the legacy chain "
                            f"ends at #{want[0]} with {report.legacy_entries} entries")
        elif a["kind"] != HEAD_KIND or a["chain"] is None:
            report.fail(f"anchor chain: anchor {n} is not a chain head")
        else:
            history = anchored.setdefault(a["chain"], [])
            if history and a["chain_seq"] < history[-1][0]:
                report.fail(f"anchor chain: anchor {n} moves {a['chain']} back to entry {a['chain_seq']}")
            history.append((a["chain_seq"], a["head_hash"], n))
        anchor_hashes[n] = h
        prev = h

    # Per-run chains.
    heads: dict[str, tuple[int, str]] = {}
    current, prev, expected, broken = None, GENESIS_HASH, 1, False
    positions: dict[tuple[str, int], str] = {}
    wanted = {(c, s) for c, items in anchored.items() for s, _, _ in items}
    for r in conn.execute("SELECT * FROM audit_log WHERE chain IS NOT NULL ORDER BY chain, chain_seq"):
        if r["chain"] != current:
            current, prev, expected, broken = r["chain"], GENESIS_HASH, 1, False
            report.chains += 1
        report.chain_entries += 1
        if broken:
            continue
        label = f"chain {current} entry {r['chain_seq']} (#{r['seq']})"
        if r["chain_seq"] != expected or r["prev_hash"] != prev:
            report.fail(f"{label} does not follow entry {expected - 1}", r["seq"])
            broken = True
            continue
        expected_run = None if current == SYSTEM_CHAIN else current
        if r["run_id"] != expected_run or not r["event_id"]:
            report.fail(f"{label} belongs to run {r['run_id']!r} or has no event id", r["seq"])
            broken = True
            continue
        h = chain_entry_hash(prev, chain=current, chain_seq=r["chain_seq"], event_id=r["event_id"], ts=r["ts"],
                             run_id=r["run_id"], actor=r["actor"], event_type=r["event_type"],
                             tool_name=r["tool_name"], tier=r["tier"], decision=r["decision"],
                             detail_json=r["detail_json"])
        if h != r["entry_hash"]:
            report.fail(f"{label} does not match its hash", r["seq"])
            broken = True
            continue
        if legacy_last is not None and r["seq"] <= legacy_last[0]:
            report.fail(f"{label} is stored before the seal", r["seq"])
        if (current, r["chain_seq"]) in wanted:
            positions[(current, r["chain_seq"])] = h
        heads[current] = (r["chain_seq"], h)
        prev, expected = h, expected + 1

    # Every anchor names an entry that exists, unchanged.
    for chain, items in anchored.items():
        for chain_seq, head_hash, n in items:
            if positions.get((chain, chain_seq)) != head_hash:
                report.fail(f"anchor {n}: chain {chain} entry {chain_seq} is missing or changed")

    # A parked or finished run's whole chain is anchored (the same transaction anchors it).
    statuses = dict(conn.execute("SELECT run_id, status FROM runs").fetchall())
    for chain, (chain_seq, _) in heads.items():
        must = chain == SYSTEM_CHAIN or statuses.get(chain) in ANCHORED_STATUSES
        last = anchored.get(chain, [(0, "", 0)])[-1][0]
        if must and last != chain_seq:
            report.fail(f"chain {chain} ends at entry {chain_seq} but its last anchor names entry {last}")
        if chain != SYSTEM_CHAIN and chain not in statuses:
            report.fail(f"chain {chain} has no run")

    # External anchors.
    if sink is not None:
        try:
            for rec in sink.records():
                report.external_checked += 1
                if anchor_hashes.get(rec.anchor_seq) != rec.anchor_hash:
                    report.fail(f"external anchor {rec.anchor_seq} (exported {rec.exported_at}) does not match "
                                "the anchor chain")
        except ValueError as exc:
            report.fail(f"external anchors: {exc}")
    return report


def anchor_head(conn: sqlite3.Connection) -> tuple[int, str] | None:
    row = conn.execute("SELECT anchor_seq, anchor_hash FROM audit_anchor ORDER BY anchor_seq DESC LIMIT 1").fetchone()
    return (row[0], row[1]) if row else None
