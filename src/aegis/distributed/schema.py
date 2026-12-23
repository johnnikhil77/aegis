"""Schema v2: leases, fences, retry bookkeeping and worker heartbeats (docs/v2/task-state-machine.md).

Applied by aegis.distributed.migrate on top of the v1 schema (aegis.store.SCHEMA_SQL), which
stays exactly as it is: every v1 table, trigger and column keeps its meaning. v2 only adds
columns (all defaulted, so v1 rows stay valid), two tables and triggers.

As in v1, the important rules are enforced by the database, not just by Python:

* new runs start QUEUED, unleased, with fence 0;
* status changes follow V2_RUN_TRANSITIONS (v1 only checked these in Python);
* a run holds a lease if and only if it is RUNNING;
* the fence changes only on a claim, and then by exactly +1 (R2);
* a RUNNING run cannot change owner in place (stealing must go through QUEUED and a new fence);
* failure counts never decrease; worker states only move forward.
"""

from __future__ import annotations

from aegis.store import RUN_TRANSITIONS, RunStatus

SCHEMA_VERSION_V2 = 2

#: v1's transitions plus QUEUED -> FAILED (attempt budget exhausted at claim time, T2x).
V2_RUN_TRANSITIONS: dict[RunStatus, frozenset[RunStatus]] = {
    **RUN_TRANSITIONS,
    RunStatus.QUEUED: RUN_TRANSITIONS[RunStatus.QUEUED] | {RunStatus.FAILED},
}

WORKER_STATES = ("STARTING", "ACTIVE", "DRAINING", "STOPPED")
_WORKER_TRANSITIONS = {
    "STARTING": ("ACTIVE", "DRAINING", "STOPPED"),
    "ACTIVE": ("DRAINING", "STOPPED"),
    "DRAINING": ("STOPPED",),
    "STOPPED": (),
}


def _allowed_pairs_sql(transitions: dict, old: str = "OLD.status", new: str = "NEW.status") -> str:
    clauses = [
        f"({old} = '{src}' AND {new} IN ({', '.join(repr(str(d)) for d in sorted(dsts))}))"
        for src, dsts in transitions.items() if dsts
    ]
    return " OR\n    ".join(clauses)


_RUN_PAIRS = _allowed_pairs_sql({str(k): {str(v) for v in vs} for k, vs in V2_RUN_TRANSITIONS.items()})
_WORKER_PAIRS = _allowed_pairs_sql(_WORKER_TRANSITIONS, "OLD.state", "NEW.state")

#: Executed one by one inside the migration's write transaction (not executescript, which
#: would commit the open transaction first).
V2_STATEMENTS: tuple[str, ...] = (
    # ---- runs: new columns ------------------------------------------------------------
    "ALTER TABLE runs ADD COLUMN lease_owner TEXT",
    "ALTER TABLE runs ADD COLUMN lease_expires_at TEXT",
    "ALTER TABLE runs ADD COLUMN fence INTEGER NOT NULL DEFAULT 0 CHECK (fence >= 0)",
    "ALTER TABLE runs ADD COLUMN not_before TEXT",
    "ALTER TABLE runs ADD COLUMN failures INTEGER NOT NULL DEFAULT 0 CHECK (failures >= 0)",
    "ALTER TABLE runs ADD COLUMN max_failures INTEGER NOT NULL DEFAULT 3 CHECK (max_failures >= 1)",
    "ALTER TABLE runs ADD COLUMN cancel_requested_at TEXT",
    "ALTER TABLE runs ADD COLUMN cancel_requested_by TEXT",
    "ALTER TABLE runs ADD COLUMN failure_kind TEXT",
    "CREATE INDEX idx_runs_claim ON runs(status, not_before, created_at)",
    "CREATE INDEX idx_runs_lease ON runs(status, lease_expires_at)",
    # ---- workers and wake-ups ---------------------------------------------------------
    f"""CREATE TABLE workers (
  worker_id          TEXT PRIMARY KEY,
  host               TEXT NOT NULL,
  pid                INTEGER NOT NULL,
  state              TEXT NOT NULL CHECK (state IN ({', '.join(repr(s) for s in WORKER_STATES)})),
  capacity           INTEGER NOT NULL CHECK (capacity >= 1),
  active_runs        INTEGER NOT NULL DEFAULT 0 CHECK (active_runs >= 0),
  version            TEXT NOT NULL,
  started_at         TEXT NOT NULL,
  last_heartbeat_at  TEXT NOT NULL,
  CHECK (active_runs <= capacity)
) STRICT""",
    """CREATE TABLE wakeups (
  run_id             TEXT PRIMARY KEY REFERENCES runs(run_id),
  last_published_at  TEXT NOT NULL,
  publish_count      INTEGER NOT NULL DEFAULT 1 CHECK (publish_count >= 1)
) STRICT""",
    # ---- runs: rules ------------------------------------------------------------------
    """CREATE TRIGGER runs_v2_insert BEFORE INSERT ON runs
WHEN NEW.status != 'QUEUED' OR NEW.fence != 0 OR NEW.failures != 0
  OR NEW.lease_owner IS NOT NULL OR NEW.lease_expires_at IS NOT NULL
BEGIN SELECT RAISE(ABORT, 'new runs start QUEUED, unleased, with fence 0'); END""",
    f"""CREATE TRIGGER runs_v2_status_transition BEFORE UPDATE OF status ON runs
WHEN OLD.status != NEW.status AND NOT (
    {_RUN_PAIRS}
)
BEGIN SELECT RAISE(ABORT, 'illegal run status transition'); END""",
    """CREATE TRIGGER runs_v2_lease_iff_running BEFORE UPDATE ON runs
WHEN (NEW.status = 'RUNNING' AND (NEW.lease_owner IS NULL OR NEW.lease_expires_at IS NULL))
  OR (NEW.status != 'RUNNING' AND (NEW.lease_owner IS NOT NULL OR NEW.lease_expires_at IS NOT NULL))
BEGIN SELECT RAISE(ABORT, 'a run holds a lease if and only if it is RUNNING'); END""",
    """CREATE TRIGGER runs_v2_claim_advances_fence BEFORE UPDATE ON runs
WHEN OLD.status != 'RUNNING' AND NEW.status = 'RUNNING' AND NEW.fence != OLD.fence + 1
BEGIN SELECT RAISE(ABORT, 'a claim must advance the fence by exactly one'); END""",
    """CREATE TRIGGER runs_v2_fence_only_on_claim BEFORE UPDATE OF fence ON runs
WHEN NEW.fence != OLD.fence AND NOT (OLD.status != 'RUNNING' AND NEW.status = 'RUNNING')
BEGIN SELECT RAISE(ABORT, 'the fence changes only when a run is claimed'); END""",
    """CREATE TRIGGER runs_v2_owner_fixed_while_running BEFORE UPDATE OF lease_owner ON runs
WHEN OLD.status = 'RUNNING' AND NEW.status = 'RUNNING' AND NEW.lease_owner IS NOT OLD.lease_owner
BEGIN SELECT RAISE(ABORT, 'a running run cannot change owner without a new claim'); END""",
    """CREATE TRIGGER runs_v2_failures_monotonic BEFORE UPDATE OF failures ON runs
WHEN NEW.failures < OLD.failures
BEGIN SELECT RAISE(ABORT, 'failure count cannot decrease'); END""",
    # ---- workers: rules ---------------------------------------------------------------
    f"""CREATE TRIGGER workers_state_transition BEFORE UPDATE OF state ON workers
WHEN OLD.state != NEW.state AND NOT (
    {_WORKER_PAIRS}
)
BEGIN SELECT RAISE(ABORT, 'illegal worker state transition'); END""",
)


#: Tables added after the v2 baseline. Created IF NOT EXISTS whenever a DistributedStore opens
#: the database, so databases migrated earlier get them too; schema_version stays 2.
V2_ADDITIVE_STATEMENTS: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS rate_buckets (
  key         TEXT PRIMARY KEY,
  next_at     TEXT NOT NULL,
  interval_s  REAL NOT NULL CHECK (interval_s >= 0)
) STRICT""",
    "CREATE INDEX IF NOT EXISTS idx_wakeups_published ON wakeups(last_published_at)",
)
