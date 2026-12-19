"""Demo tool pack: seed loading, checkout-guard rules, and the SENSITIVE reroute
(D5 preconditions in code, at-most-once per approval, append-only ledger)."""

from __future__ import annotations

import shutil
import sqlite3
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest
from google.adk.tools.tool_confirmation import ToolConfirmation

from aegis.policy import STATE_RUN_ID, load_policy
from aegis.store import ApprovalStatus, RunStatus, Store
from aegis.tools.demo_ops import (
    DEFAULT_SEED_DIR,
    OPEN,
    RESCUED,
    SeedError,
    load_seed,
    open_demo_store,
)
from aegis.tools.packs import build_registry
from aegis.tools.registry import ToolRegistry

ROOT = Path(__file__).resolve().parent.parent
CART = "CART-2026-0002"  # Europe / WH-EU-FRA Footwear (stockout) / CAR-EUROFAST (breach watch)


@pytest.fixture
def store(tmp_path: Path) -> Store:
    s = open_demo_store(tmp_path / "aegis.db")
    load_seed(s)
    return s


@pytest.fixture
def registry(store: Store) -> ToolRegistry:
    return build_registry(store)


@pytest.fixture
def run_id(store: Store) -> str:
    run = store.create_run("demo")
    store.transition_run(run.run_id, RunStatus.RUNNING)
    return run.run_id


def call(registry: ToolRegistry, name: str, **kwargs):
    return registry.get(name).func(**kwargs)


def ctx(run_id: str | None, fc: str = "fc-1", confirmed: bool | None = True, agent: str = "operator"):
    return SimpleNamespace(
        state={STATE_RUN_ID: run_id} if run_id else {},
        function_call_id=fc,
        agent_name=agent,
        tool_confirmation=None if confirmed is None else ToolConfirmation(confirmed=confirmed),
    )


def approve(store: Store, run_id: str, cart_id: str, fc: str = "fc-1", decide: bool | None = True) -> str:
    a = store.create_approval(run_id=run_id, tool_name="reroute_cart", args={"cart_id": cart_id},
                              function_call_id=fc, ttl_seconds=600)
    if decide is not None:
        store.decide_approval(a.approval_id, approve=decide, decided_by="human")
    return a.approval_id


def interventions(store: Store) -> list[dict]:
    with store.read() as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM cart_interventions")]


def cart_row(store: Store, cart_id: str) -> dict:
    with store.read() as conn:
        return dict(conn.execute("SELECT * FROM v_checkout_guard WHERE cart_id = ?", (cart_id,)).fetchone())


# ---------------------------------------------------------------- seed
def test_seed_counts_and_idempotence(tmp_path: Path) -> None:
    s = open_demo_store(tmp_path / "x.db")
    assert load_seed(s) == {"storefront_customers": 120, "warehouse_inventory": 48,
                            "carrier_sla_metrics": 16, "live_checkout_carts": 40}
    assert load_seed(s) == {}  # second call is a no-op
    assert any(e.event_type == "demo.seeded" for e in s.list_audit())


def test_seed_rejects_changed_header(tmp_path: Path) -> None:
    seed = tmp_path / "seed"
    shutil.copytree(DEFAULT_SEED_DIR, seed)
    f = seed / "live_checkout_carts.csv"
    f.write_text(f.read_text(encoding="utf-8").replace("cart_status", "status", 1), encoding="utf-8")
    with pytest.raises(SeedError, match="header"):
        load_seed(open_demo_store(tmp_path / "x.db"), seed)


def test_seed_is_atomic_on_bad_value(tmp_path: Path) -> None:
    seed = tmp_path / "seed"
    shutil.copytree(DEFAULT_SEED_DIR, seed)
    f = seed / "live_checkout_carts.csv"
    lines = f.read_text(encoding="utf-8").splitlines()
    lines[-1] = lines[-1].replace(",1,", ",zero,", 1)  # item_qty not an int
    f.write_text("\n".join(lines) + "\n", encoding="utf-8")
    s = open_demo_store(tmp_path / "x.db")
    with pytest.raises(SeedError, match="item_qty"):
        load_seed(s, seed)
    with s.read() as conn:
        assert conn.execute("SELECT COUNT(*) FROM storefront_customers").fetchone()[0] == 0


def test_seed_missing_file(tmp_path: Path) -> None:
    with pytest.raises(SeedError, match="missing seed file"):
        load_seed(open_demo_store(tmp_path / "x.db"), tmp_path)


# ---------------------------------------------------------------- read tools
def test_guard_rules_match_reference_logic(registry: ToolRegistry) -> None:
    kpis = call(registry, "get_kpis")
    assert kpis["open_at_risk_vip_carts"] == 17 and kpis["rescued_carts"] == 0
    assert kpis["total_interventions"] == 0 and kpis["total_revenue_protected_usd"] == 0.0
    cart = call(registry, "get_cart", cart_id=CART)
    assert cart["recommended_action"] == "AUTO_REROUTE_HUB_AND_CARRIER" and cart["cust_tier_cd"] == 1
    assert cart["stockout_risk_flag"] is True and cart["penalty_tier"] == "TIER_1_BREACH_WATCH"


def test_list_at_risk_carts(registry: ToolRegistry) -> None:
    every = call(registry, "list_at_risk_carts")
    assert every["count"] == 17
    assert all(c["recommended_action"] != "PROCEED_NORMAL" for c in every["carts"])
    totals = [c["cart_total_usd"] for c in every["carts"]]
    assert totals == sorted(totals, reverse=True)
    europe = call(registry, "list_at_risk_carts", region="Europe")
    assert 0 < europe["count"] < 17 and {c["region"] for c in europe["carts"]} == {"Europe"}


def test_get_cart_not_found(registry: ToolRegistry) -> None:
    assert "not found" in call(registry, "get_cart", cart_id="CART-9999-9999")["error"]


def test_every_tool_renders_an_adk_schema(registry: ToolRegistry) -> None:
    for name in registry.names():
        decl = registry.build_adk_tool(name)._get_declaration()
        schema = decl.parameters_json_schema or {}
        assert "tool_context" not in schema.get("properties", {}), name


def test_repo_policy_matches_registry(registry: ToolRegistry) -> None:
    policy = load_policy(ROOT / "policy.yaml", registry)
    assert policy.check_against(registry) == []  # every registered tool is exposed
    assert "reroute_cart" not in policy.agents["analyst"].tools


# ---------------------------------------------------------------- add_note (WRITE)
def test_add_note_idempotent_per_call(registry: ToolRegistry, store: Store, run_id: str) -> None:
    c = ctx(run_id, fc="fc-note", confirmed=None)
    first = call(registry, "add_note", cart_id=CART, text="customer called", tool_context=c)
    again = call(registry, "add_note", cart_id=CART, text="customer called", tool_context=c)
    assert first["noted"] and not first["replayed"] and again["replayed"]
    assert call(registry, "get_cart", cart_id=CART)["notes"][0]["text"] == "customer called"
    assert len(call(registry, "get_cart", cart_id=CART)["notes"]) == 1


def test_add_note_requires_run_and_existing_cart(registry: ToolRegistry, run_id: str) -> None:
    assert "no active AEGIS run" in call(registry, "add_note", cart_id=CART, text="x", tool_context=ctx(None))["error"]
    assert "not found" in call(registry, "add_note", cart_id="CART-9999-9999", text="x",
                               tool_context=ctx(run_id, confirmed=None))["error"]


# ---------------------------------------------------------------- reroute_cart (SENSITIVE)
def test_reroute_happy_path_and_kpis(registry: ToolRegistry, store: Store, run_id: str) -> None:
    before = cart_row(store, CART)
    apr = approve(store, run_id, CART)
    res = call(registry, "reroute_cart", cart_id=CART, tool_context=ctx(run_id))
    assert res["replayed"] is False and res["reason_code"] == "AUTO_REROUTE_HUB_AND_CARRIER"
    assert res["new_warehouse_id"] == before["fallback_warehouse_id"]
    assert res["new_carrier_id"] == before["fallback_carrier_id"]
    after = cart_row(store, CART)
    assert after["cart_status"] == RESCUED and after["shipping_method"] == "VIP_PRIORITY_AIR_UPGRADE"
    assert store.get_approval(apr).status is ApprovalStatus.CONSUMED
    [iv] = interventions(store)
    assert (iv["approval_id"], iv["run_id"], iv["actor_id"]) == (apr, run_id, "operator")
    kpis = call(registry, "get_kpis")
    assert kpis["rescued_carts"] == 1 and kpis["open_at_risk_vip_carts"] == 16
    assert kpis["total_revenue_protected_usd"] == round(before["cart_total_usd"], 2)


def test_reroute_replay_does_not_execute_twice(registry: ToolRegistry, store: Store, run_id: str) -> None:
    approve(store, run_id, CART)
    first = call(registry, "reroute_cart", cart_id=CART, tool_context=ctx(run_id))
    replay = call(registry, "reroute_cart", cart_id=CART, tool_context=ctx(run_id))  # resume after crash
    assert replay["replayed"] is True and replay["intervention_id"] == first["intervention_id"]
    assert len(interventions(store)) == 1


def test_d5_second_approval_on_rescued_cart_is_refused(registry: ToolRegistry, store: Store, run_id: str) -> None:
    approve(store, run_id, CART, fc="fc-1")
    call(registry, "reroute_cart", cart_id=CART, tool_context=ctx(run_id, fc="fc-1"))
    apr2 = approve(store, run_id, CART, fc="fc-2")  # a human approves again, by mistake
    res = call(registry, "reroute_cart", cart_id=CART, tool_context=ctx(run_id, fc="fc-2"))
    assert f"is {RESCUED}, not {OPEN}" in res["error"]
    assert len(interventions(store)) == 1
    assert store.get_approval(apr2).status is ApprovalStatus.APPROVED  # not consumed by a refused call
    refused = [e for e in store.list_audit(run_id=run_id) if e.event_type == "tool.refused"]
    assert refused and refused[-1].decision == "PreconditionFailed"


def test_d5_proceed_normal_cart_is_refused(registry: ToolRegistry, store: Store, run_id: str) -> None:
    with store.read() as conn:
        normal = conn.execute(
            "SELECT cart_id FROM v_checkout_guard WHERE recommended_action = 'PROCEED_NORMAL' LIMIT 1"
        ).fetchone()[0]
    approve(store, run_id, normal)
    res = call(registry, "reroute_cart", cart_id=normal, tool_context=ctx(run_id))
    assert "needs no intervention" in res["error"]
    assert cart_row(store, normal)["cart_status"] == OPEN and interventions(store) == []


@pytest.mark.parametrize(
    "setup, context, expect",
    [
        ("approved", dict(confirmed=None), "confirmed human approval"),
        ("approved", dict(confirmed=False), "confirmed human approval"),
        ("none", dict(), "no AEGIS approval record"),
        ("pending", dict(), "not APPROVED"),
        ("denied", dict(), "not APPROVED"),
        ("other_cart", dict(), "does not match this call"),
        ("approved", dict(no_run=True), "no active AEGIS run"),
    ],
)
def test_reroute_refusals(registry: ToolRegistry, store: Store, run_id: str, setup: str, context: dict,
                          expect: str) -> None:
    if setup == "approved":
        approve(store, run_id, CART)
    elif setup == "pending":
        approve(store, run_id, CART, decide=None)
    elif setup == "denied":
        approve(store, run_id, CART, decide=False)
    elif setup == "other_cart":
        approve(store, run_id, "CART-2026-0001")  # approval was for a different cart
    c = ctx(None if context.get("no_run") else run_id,
            confirmed=context.get("confirmed", True))
    res = call(registry, "reroute_cart", cart_id=CART, tool_context=c)
    assert expect in res["error"]
    assert interventions(store) == [] and cart_row(store, CART)["cart_status"] == OPEN


def test_intervention_ledger_is_append_only(registry: ToolRegistry, store: Store, run_id: str) -> None:
    approve(store, run_id, CART)
    call(registry, "reroute_cart", cart_id=CART, tool_context=ctx(run_id))
    with closing(sqlite3.connect(store.path, isolation_level=None)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("UPDATE cart_interventions SET revenue_protected_usd = 0")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM cart_interventions")
