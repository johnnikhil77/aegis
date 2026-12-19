"""Demo tool pack: storefront checkout operations on local synthetic data.

Re-implements (Python/SQLite, not copied) the checkout-guard rules and gated
reroute logic of
references/project-04-alloydb-lakehouse-sync/sql/05_part5_agent_ready_views.sql
(view lines 17-59, function lines 62-138), with these fixes from
docs/repository-analysis.md §5:

* D3: the intervention ledger is append-only, enforced by triggers.
* D5: preconditions (cart exists, CHECKOUT_OPEN, intervention needed) are
  checked in code, inside the same transaction as the change, not left to the
  prompt.
* Idempotency: a SENSITIVE call executes at most once per AEGIS approval
  (Store.execute_once), so a resume after a crash can't reroute twice.

Tools (tiers are declared here; policy.yaml may only raise them):

  READ       list_at_risk_carts, get_cart, get_kpis, get_intervention_log
  WRITE      add_note
  SENSITIVE  reroute_cart
"""

from __future__ import annotations

import csv
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any, Literal

from google.adk.tools.tool_context import ToolContext
from pydantic import Field

from aegis.store import ApprovalError, Store, StoreError
from aegis.tools.registry import Tier, tool

DEFAULT_SEED_DIR = Path(__file__).resolve().parents[3] / "data" / "seed"
POLICY_REFERENCE = "FIN-POL-2026-04"
STATE_RUN_ID = "aegis:run_id"  # mirrors aegis.policy.STATE_RUN_ID (no import cycle)

CartId = Annotated[str, Field(pattern=r"^CART-\d{4}-\d{4}$", description="Cart id, e.g. CART-2026-0002")]
Region = Literal["ALL", "North America", "Europe", "APAC", "LATAM"]

OPEN = "CHECKOUT_OPEN"
RESCUED = "RESCUED_PRIORITY_REROUTED"

DEMO_SCHEMA = f"""
BEGIN;
CREATE TABLE IF NOT EXISTS storefront_customers (
  customer_id            TEXT PRIMARY KEY,
  full_name              TEXT NOT NULL,
  contact_email          TEXT NOT NULL,
  cust_tier_cd           INTEGER NOT NULL CHECK (cust_tier_cd IN (1, 2, 3)),  -- 1 = Enterprise VIP (highest)
  home_region            TEXT NOT NULL,
  vip_concierge_enabled  INTEGER NOT NULL CHECK (vip_concierge_enabled IN (0, 1)),
  lifetime_value_usd     REAL NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS warehouse_inventory (
  warehouse_id        TEXT NOT NULL,
  warehouse_name      TEXT NOT NULL,
  region              TEXT NOT NULL,
  product_category    TEXT NOT NULL,
  sku_count           INTEGER NOT NULL,
  available_units     INTEGER NOT NULL,
  reserved_units      INTEGER NOT NULL,
  reorder_threshold   INTEGER NOT NULL,
  stockout_risk_flag  INTEGER NOT NULL CHECK (stockout_risk_flag IN (0, 1)),
  last_counted_ts     TEXT NOT NULL,
  PRIMARY KEY (warehouse_id, product_category)
) STRICT;

CREATE TABLE IF NOT EXISTS carrier_sla_metrics (
  carrier_id             TEXT NOT NULL,
  carrier_name           TEXT NOT NULL,
  region                 TEXT NOT NULL,
  contract_sla_days      INTEGER NOT NULL,
  on_time_rate_pct       REAL NOT NULL,
  damage_claim_rate_pct  REAL NOT NULL,
  avg_delay_hours        REAL NOT NULL,
  penalty_tier           TEXT NOT NULL,
  effective_quarter      TEXT NOT NULL,
  last_audited_at        TEXT NOT NULL,
  PRIMARY KEY (carrier_id, region)
) STRICT;

CREATE TABLE IF NOT EXISTS live_checkout_carts (
  cart_id                TEXT PRIMARY KEY,
  customer_id            TEXT NOT NULL REFERENCES storefront_customers(customer_id),
  region                 TEXT NOT NULL,
  assigned_warehouse_id  TEXT NOT NULL,
  fallback_warehouse_id  TEXT NOT NULL,
  assigned_carrier_id    TEXT NOT NULL,
  fallback_carrier_id    TEXT NOT NULL,
  product_category       TEXT NOT NULL,
  item_qty               INTEGER NOT NULL CHECK (item_qty > 0),
  cart_total_usd         REAL NOT NULL CHECK (cart_total_usd > 0),
  shipping_method        TEXT NOT NULL,
  cart_status            TEXT NOT NULL CHECK (cart_status IN ('{OPEN}', '{RESCUED}')),
  created_at             TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS cart_interventions (
  intervention_id        INTEGER PRIMARY KEY,
  cart_id                TEXT NOT NULL REFERENCES live_checkout_carts(cart_id),
  customer_id            TEXT NOT NULL,
  original_warehouse_id  TEXT NOT NULL,
  rerouted_warehouse_id  TEXT NOT NULL,
  original_carrier_id    TEXT NOT NULL,
  upgraded_carrier_id    TEXT NOT NULL,
  new_shipping_method    TEXT NOT NULL,
  revenue_protected_usd  REAL NOT NULL,
  reason_code            TEXT NOT NULL,
  policy_reference       TEXT NOT NULL,
  actor_id               TEXT NOT NULL,
  run_id                 TEXT NOT NULL,
  approval_id            TEXT NOT NULL UNIQUE,
  created_at             TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
) STRICT;
CREATE TRIGGER IF NOT EXISTS cart_interventions_no_update BEFORE UPDATE ON cart_interventions
BEGIN SELECT RAISE(ABORT, 'cart_interventions is append-only'); END;
CREATE TRIGGER IF NOT EXISTS cart_interventions_no_delete BEFORE DELETE ON cart_interventions
BEGIN SELECT RAISE(ABORT, 'cart_interventions is append-only'); END;

CREATE TABLE IF NOT EXISTS cart_notes (
  note_id     INTEGER PRIMARY KEY,
  cart_id     TEXT NOT NULL REFERENCES live_checkout_carts(cart_id),
  text        TEXT NOT NULL CHECK (length(text) BETWEEN 1 AND 500),
  author      TEXT NOT NULL,
  run_id      TEXT NOT NULL,
  created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
) STRICT;

CREATE VIEW IF NOT EXISTS v_checkout_guard AS
SELECT
  c.cart_id, c.customer_id, sc.full_name, sc.cust_tier_cd, sc.lifetime_value_usd,
  c.region, c.product_category, c.item_qty, c.cart_total_usd,
  c.assigned_warehouse_id, c.fallback_warehouse_id,
  inv.available_units, inv.reorder_threshold,
  COALESCE(inv.stockout_risk_flag, 0) AS stockout_risk_flag,
  c.assigned_carrier_id, c.fallback_carrier_id,
  sla.carrier_name, sla.on_time_rate_pct, sla.penalty_tier,
  c.shipping_method, c.cart_status,
  CASE
    WHEN sc.cust_tier_cd = 1 AND COALESCE(inv.stockout_risk_flag, 0) = 1
         AND sla.penalty_tier = 'TIER_1_BREACH_WATCH' THEN 'AUTO_REROUTE_HUB_AND_CARRIER'
    WHEN sc.cust_tier_cd = 1 AND COALESCE(inv.stockout_risk_flag, 0) = 1 THEN 'AUTO_REROUTE_HUB_ONLY'
    WHEN sc.cust_tier_cd = 1 AND sla.penalty_tier = 'TIER_1_BREACH_WATCH' THEN 'UPGRADE_CARRIER_PRIORITY'
    ELSE 'PROCEED_NORMAL'
  END AS recommended_action,
  c.created_at
FROM live_checkout_carts AS c
JOIN storefront_customers AS sc ON c.customer_id = sc.customer_id
LEFT JOIN warehouse_inventory AS inv
  ON c.assigned_warehouse_id = inv.warehouse_id AND c.product_category = inv.product_category
LEFT JOIN carrier_sla_metrics AS sla
  ON c.assigned_carrier_id = sla.carrier_id AND c.region = sla.region;
COMMIT;
"""


def open_demo_store(path: Path | str | None = None, **kwargs: Any) -> Store:
    """A Store with the demo schema attached."""
    return Store(path, extra_schema=[DEMO_SCHEMA], **kwargs)


# --------------------------------------------------------------------------
# Seed loading
# --------------------------------------------------------------------------
_INT, _REAL, _BOOL, _TEXT = int, float, "bool", str

SEED_TABLES: dict[str, dict[str, Any]] = {
    # Load order respects foreign keys.
    "storefront_customers": {
        "customer_id": _TEXT, "full_name": _TEXT, "contact_email": _TEXT, "cust_tier_cd": _INT,
        "home_region": _TEXT, "vip_concierge_enabled": _BOOL, "lifetime_value_usd": _REAL,
    },
    "warehouse_inventory": {
        "warehouse_id": _TEXT, "warehouse_name": _TEXT, "region": _TEXT, "product_category": _TEXT,
        "sku_count": _INT, "available_units": _INT, "reserved_units": _INT, "reorder_threshold": _INT,
        "stockout_risk_flag": _BOOL, "last_counted_ts": _TEXT,
    },
    "carrier_sla_metrics": {
        "carrier_id": _TEXT, "carrier_name": _TEXT, "region": _TEXT, "contract_sla_days": _INT,
        "on_time_rate_pct": _REAL, "damage_claim_rate_pct": _REAL, "avg_delay_hours": _REAL,
        "penalty_tier": _TEXT, "effective_quarter": _TEXT, "last_audited_at": _TEXT,
    },
    "live_checkout_carts": {
        "cart_id": _TEXT, "customer_id": _TEXT, "region": _TEXT, "assigned_warehouse_id": _TEXT,
        "fallback_warehouse_id": _TEXT, "assigned_carrier_id": _TEXT, "fallback_carrier_id": _TEXT,
        "product_category": _TEXT, "item_qty": _INT, "cart_total_usd": _REAL, "shipping_method": _TEXT,
        "cart_status": _TEXT, "created_at": _TEXT,
    },
}


class SeedError(StoreError):
    pass


def _convert(value: str, kind: Any, where: str) -> Any:
    if kind == "bool":
        if value.lower() in ("true", "1"):
            return 1
        if value.lower() in ("false", "0"):
            return 0
        raise SeedError(f"{where}: expected true/false, got {value!r}")
    try:
        return kind(value)
    except ValueError as exc:
        raise SeedError(f"{where}: {exc}") from None


def load_seed(store: Store, seed_dir: Path | str = DEFAULT_SEED_DIR) -> dict[str, int]:
    """Load the demo CSVs in one transaction. No-op (returns {}) if already seeded.

    Headers must match exactly, so a changed generator fails loudly instead of
    loading misaligned columns.
    """
    seed_dir = Path(seed_dir)
    with store.read() as conn:
        if conn.execute("SELECT COUNT(*) FROM live_checkout_carts").fetchone()[0]:
            return {}
    rows_by_table: dict[str, list[tuple]] = {}
    for table, columns in SEED_TABLES.items():
        path = seed_dir / f"{table}.csv"
        if not path.is_file():
            raise SeedError(f"missing seed file: {path}")
        with path.open(encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            if reader.fieldnames != list(columns):
                raise SeedError(f"{path.name}: header {reader.fieldnames} != expected {list(columns)}")
            rows_by_table[table] = [
                tuple(_convert(r[c], kind, f"{path.name}:{n + 2}:{c}") for c, kind in columns.items())
                for n, r in enumerate(reader)
            ]
    counts: dict[str, int] = {}
    with store.write() as conn:
        for table, rows in rows_by_table.items():
            cols = list(SEED_TABLES[table])
            conn.executemany(
                f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})", rows
            )
            counts[table] = len(rows)
        store._append_audit(conn, "demo.seeded", actor="aegis", detail={"counts": counts, "seed_dir": str(seed_dir)})
    return counts


# --------------------------------------------------------------------------
# Tools
# --------------------------------------------------------------------------
class PreconditionFailed(Exception):
    pass


def _rows(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    return [dict(r) for r in conn.execute(sql, params)]


def _money(x: float | None) -> float:
    return round(float(x or 0.0), 2)


def build_demo_tools(store: Store) -> list[Callable[..., Any]]:
    """Return the demo tools bound to ``store``. Register them with a ToolRegistry."""

    @tool(tier=Tier.READ)
    def list_at_risk_carts(region: Region = "ALL") -> dict:
        """List VIP checkout carts that need intervention (stockout hub and/or breach-watch carrier).

        Open carts first, then by cart value. Use region='ALL' for every region.
        """
        with store.read() as conn:
            carts = _rows(
                conn,
                "SELECT cart_id, customer_id, full_name, region, product_category, cart_total_usd, "
                "assigned_warehouse_id, fallback_warehouse_id, stockout_risk_flag, assigned_carrier_id, "
                "fallback_carrier_id, carrier_name, penalty_tier, cart_status, recommended_action "
                "FROM v_checkout_guard WHERE (? = 'ALL' OR region = ?) AND recommended_action <> 'PROCEED_NORMAL' "
                "ORDER BY CASE WHEN cart_status = ? THEN 0 ELSE 1 END, cart_total_usd DESC LIMIT 25",
                (region, region, OPEN),
            )
        for c in carts:
            c["cart_total_usd"] = _money(c["cart_total_usd"])
            c["stockout_risk_flag"] = bool(c["stockout_risk_flag"])
        return {"region": region, "count": len(carts), "carts": carts}

    @tool(tier=Tier.READ)
    def get_cart(cart_id: CartId) -> dict:
        """Get full operational, inventory and carrier details for one cart, plus its notes."""
        with store.read() as conn:
            rows = _rows(conn, "SELECT * FROM v_checkout_guard WHERE cart_id = ?", (cart_id,))
            if not rows:
                return {"error": f"cart {cart_id} not found"}
            notes = _rows(conn, "SELECT text, author, created_at FROM cart_notes WHERE cart_id = ? ORDER BY note_id",
                          (cart_id,))
        cart = rows[0]
        cart["stockout_risk_flag"] = bool(cart["stockout_risk_flag"])
        cart["notes"] = notes
        return cart

    @tool(tier=Tier.READ)
    def get_kpis() -> dict:
        """Get live KPIs: at-risk VIP carts, revenue at risk, rescued carts, and revenue protected."""
        with store.read() as conn:
            live = dict(conn.execute(
                "SELECT "
                " COUNT(*) FILTER (WHERE cart_status = ? AND recommended_action <> 'PROCEED_NORMAL') AS open_at_risk_vip_carts,"
                " COALESCE(SUM(cart_total_usd) FILTER (WHERE cart_status = ? AND recommended_action <> 'PROCEED_NORMAL'), 0)"
                "   AS vip_revenue_at_risk_usd,"
                " COUNT(*) FILTER (WHERE cart_status = ?) AS rescued_carts,"
                " COUNT(DISTINCT assigned_warehouse_id) FILTER (WHERE stockout_risk_flag = 1) AS stockout_hub_count,"
                " COUNT(DISTINCT assigned_carrier_id) FILTER (WHERE penalty_tier = 'TIER_1_BREACH_WATCH')"
                "   AS breach_watch_carrier_count "
                "FROM v_checkout_guard",
                (OPEN, OPEN, RESCUED),
            ).fetchone())
            iv = dict(conn.execute(
                "SELECT COUNT(*) AS total_interventions, COALESCE(SUM(revenue_protected_usd), 0) "
                "AS total_revenue_protected_usd FROM cart_interventions"
            ).fetchone())
        live["vip_revenue_at_risk_usd"] = _money(live["vip_revenue_at_risk_usd"])
        iv["total_revenue_protected_usd"] = _money(iv["total_revenue_protected_usd"])
        return {**live, **iv}

    @tool(tier=Tier.READ)
    def get_intervention_log(limit: Annotated[int, Field(ge=1, le=50)] = 20) -> dict:
        """List the most recent cart reroutes from the append-only intervention ledger."""
        with store.read() as conn:
            rows = _rows(conn, "SELECT * FROM cart_interventions ORDER BY intervention_id DESC LIMIT ?", (limit,))
        return {"count": len(rows), "interventions": rows}

    @tool(tier=Tier.WRITE)
    def add_note(cart_id: CartId, text: Annotated[str, Field(min_length=1, max_length=500)],
                 tool_context: ToolContext) -> dict:
        """Attach a short operational note to a cart (reversible, audited)."""
        run_id = tool_context.state.get(STATE_RUN_ID)
        if not run_id:
            return {"error": "no active AEGIS run"}

        def effect(conn: sqlite3.Connection) -> dict:
            if conn.execute("SELECT 1 FROM live_checkout_carts WHERE cart_id = ?", (cart_id,)).fetchone() is None:
                raise PreconditionFailed(f"cart {cart_id} not found")
            cur = conn.execute("INSERT INTO cart_notes(cart_id, text, author, run_id) VALUES (?, ?, ?, ?)",
                               (cart_id, text, tool_context.agent_name or "agent", run_id))
            return {"cart_id": cart_id, "note_id": cur.lastrowid, "noted": True}

        key = f"{run_id}:{tool_context.function_call_id}"
        try:
            res = store.execute_once(key, run_id=run_id, tool_name="add_note",
                                     args={"cart_id": cart_id, "text": text}, effect=effect,
                                     tier=str(Tier.WRITE), actor=tool_context.agent_name or "agent")
        except PreconditionFailed as exc:
            return {"error": str(exc)}
        return {**res.result, "replayed": res.replayed}

    @tool(tier=Tier.SENSITIVE, idempotent=True)
    def reroute_cart(cart_id: CartId, tool_context: ToolContext) -> dict:
        """Reroute an at-risk VIP cart to its fallback warehouse and/or priority carrier.

        Requires human approval. Executes at most once per approval and records an
        append-only intervention under policy FIN-POL-2026-04.
        """
        run_id = tool_context.state.get(STATE_RUN_ID)
        actor = tool_context.agent_name or "agent"
        args = {"cart_id": cart_id}
        if not run_id:
            return {"error": "no active AEGIS run"}
        confirmation = tool_context.tool_confirmation
        if confirmation is None or not confirmation.confirmed:
            return {"error": "reroute_cart requires a confirmed human approval"}
        approval = store.find_approval(run_id=run_id, function_call_id=tool_context.function_call_id)
        if approval is None:
            store.append_audit("tool.refused", actor=actor, run_id=run_id, tool_name="reroute_cart",
                               tier=str(Tier.SENSITIVE), decision="NO_APPROVAL_RECORD",
                               detail={"function_call_id": tool_context.function_call_id})
            return {"error": "no AEGIS approval record for this call"}

        def effect(conn: sqlite3.Connection) -> dict:
            row = conn.execute("SELECT * FROM v_checkout_guard WHERE cart_id = ?", (cart_id,)).fetchone()
            if row is None:
                raise PreconditionFailed(f"cart {cart_id} not found")
            if row["cart_status"] != OPEN:
                raise PreconditionFailed(f"cart {cart_id} is {row['cart_status']}, not {OPEN}")
            action = row["recommended_action"]
            if action == "PROCEED_NORMAL":
                raise PreconditionFailed(f"cart {cart_id} needs no intervention (PROCEED_NORMAL)")
            new_wh = row["fallback_warehouse_id"] if row["stockout_risk_flag"] else row["assigned_warehouse_id"]
            new_car = (row["fallback_carrier_id"] if row["penalty_tier"] == "TIER_1_BREACH_WATCH"
                       else row["assigned_carrier_id"])
            new_ship = "VIP_PRIORITY_AIR_UPGRADE"
            conn.execute(
                "UPDATE live_checkout_carts SET assigned_warehouse_id = ?, assigned_carrier_id = ?, "
                "shipping_method = ?, cart_status = ? WHERE cart_id = ? AND cart_status = ?",
                (new_wh, new_car, new_ship, RESCUED, cart_id, OPEN),
            )
            cur = conn.execute(
                "INSERT INTO cart_interventions(cart_id, customer_id, original_warehouse_id, rerouted_warehouse_id, "
                "original_carrier_id, upgraded_carrier_id, new_shipping_method, revenue_protected_usd, reason_code, "
                "policy_reference, actor_id, run_id, approval_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (cart_id, row["customer_id"], row["assigned_warehouse_id"], new_wh, row["assigned_carrier_id"],
                 new_car, new_ship, row["cart_total_usd"], action, POLICY_REFERENCE, actor, run_id,
                 approval.approval_id),
            )
            return {
                "intervention_id": cur.lastrowid, "cart_id": cart_id, "new_warehouse_id": new_wh,
                "new_carrier_id": new_car, "new_shipping_method": new_ship,
                "revenue_protected_usd": _money(row["cart_total_usd"]), "reason_code": action,
                "policy_reference": POLICY_REFERENCE,
            }

        try:
            res = store.execute_once(approval.approval_id, run_id=run_id, tool_name="reroute_cart", args=args,
                                     effect=effect, approval_id=approval.approval_id,
                                     tier=str(Tier.SENSITIVE), actor=actor)
        except (PreconditionFailed, ApprovalError) as exc:
            store.append_audit("tool.refused", actor=actor, run_id=run_id, tool_name="reroute_cart",
                               tier=str(Tier.SENSITIVE), decision=type(exc).__name__,
                               detail={"approval_id": approval.approval_id, "reason": str(exc)})
            return {"error": str(exc)}
        return {**res.result, "replayed": res.replayed}

    return [list_at_risk_carts, get_cart, get_kpis, get_intervention_log, add_note, reroute_cart]
