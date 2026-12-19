"""Clean test tools (must pass the no-exec module scan)."""

from __future__ import annotations

from typing import Annotated

from google.adk.tools.tool_context import ToolContext
from pydantic import Field

from aegis.tools.registry import Tier, tool

CALLS: dict[str, int] = {"read_cart": 0, "add_note": 0, "reroute_cart": 0}
CartId = Annotated[str, Field(pattern=r"^CART-\d{4}-\d{4}$")]


@tool(tier=Tier.READ)
def read_cart(cart_id: CartId) -> dict:
    """Read one checkout cart by id."""
    CALLS["read_cart"] += 1
    return {"cart_id": cart_id, "status": "CHECKOUT_OPEN"}


@tool(tier=Tier.WRITE)
def add_note(cart_id: CartId, text: Annotated[str, Field(min_length=1, max_length=200)]) -> dict:
    """Attach a short note to a cart."""
    CALLS["add_note"] += 1
    return {"cart_id": cart_id, "noted": True}


@tool(tier=Tier.SENSITIVE, idempotent=True)
def reroute_cart(cart_id: CartId, tool_context: ToolContext) -> dict:
    """Reroute a cart to its fallback warehouse and carrier."""
    CALLS["reroute_cart"] += 1
    return {"cart_id": cart_id, "status": "RESCUED"}


ALL = [read_cart, add_note, reroute_cart]
