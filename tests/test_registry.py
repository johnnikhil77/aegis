"""Tool registry: tiers, hints, argument schemas, fail-closed registration."""

from __future__ import annotations

import pytest
from google.adk.tools import FunctionTool

import fixture_dirty_tools
import fixture_tools
from aegis.tools.registry import ArgsValidationError, Tier, ToolRegistrationError, ToolRegistry, tool


@pytest.fixture
def registry() -> ToolRegistry:
    r = ToolRegistry()
    r.register_all(fixture_tools.ALL)
    return r


def test_tiers_and_mcp_hints(registry: ToolRegistry) -> None:
    assert registry.names() == ["add_note", "read_cart", "reroute_cart"]
    assert registry.get("read_cart").annotations == {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True}
    assert registry.get("add_note").annotations == {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False}
    assert registry.get("reroute_cart").annotations == {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True}


def test_args_validation(registry: ToolRegistry) -> None:
    spec = registry.get("read_cart")
    assert spec.validate_args({"cart_id": "CART-2026-0002"}) == {"cart_id": "CART-2026-0002"}
    for bad in ({"cart_id": "nope"}, {}, {"cart_id": "CART-2026-0002", "extra": 1}, {"cart_id": 5}):
        with pytest.raises(ArgsValidationError, match="invalid arguments for read_cart"):
            spec.validate_args(bad)


def test_tool_context_excluded_from_schema(registry: ToolRegistry) -> None:
    spec = registry.get("reroute_cart")
    assert spec.wants_tool_context is True
    assert set(spec.args_model.model_fields) == {"cart_id"}


def test_adk_wrapping_sets_confirmation_for_sensitive(registry: ToolRegistry) -> None:
    assert registry.build_adk_tool("reroute_cart")._require_confirmation is True
    assert registry.build_adk_tool("read_cart")._require_confirmation is False
    assert registry.build_adk_tool("add_note", tier=Tier.SENSITIVE)._require_confirmation is True
    assert registry.build_adk_tool("reroute_cart", tier=Tier.READ)._require_confirmation is True  # never lowered


def test_pinned_adk_private_attribute() -> None:
    """The guard and gate read FunctionTool._require_confirmation; fail loudly if ADK renames it."""
    def f(x: str) -> str:
        """doc"""
        return x
    t = FunctionTool(f, require_confirmation=True)
    assert t._require_confirmation is True and t.func is f


def test_duplicate_and_undecorated(registry: ToolRegistry) -> None:
    with pytest.raises(ToolRegistrationError, match="already registered"):
        registry.register(fixture_tools.read_cart)

    def plain(x: str) -> str:
        """doc"""
        return x
    with pytest.raises(ToolRegistrationError, match="not decorated"):
        registry.register(plain)


def test_refuses_dirty_module() -> None:
    with pytest.raises(ToolRegistrationError, match="no-exec scan.*subprocess"):
        ToolRegistry().register(fixture_dirty_tools.innocent_looking)


def _private_tool(x: str) -> str:
    """Leading underscore: not a valid tool name."""
    return x


def shell(command: str) -> str:
    """Pretend shell."""
    return command


@pytest.mark.parametrize(
    "func, match",
    [
        (_private_tool, "must match"),
        (lambda x: x, "must match"),
        (shell, "forbidden tool name"),
    ],
)
def test_refuses_bad_names(func, match: str) -> None:
    with pytest.raises(ToolRegistrationError, match=match):
        ToolRegistry().register(tool(tier=Tier.READ)(func))


def test_refuses_missing_docstring_annotation_varargs() -> None:
    def no_doc(x: str) -> str:
        return x

    def no_annotation(x):  # type: ignore[no-untyped-def]
        """doc"""
        return x

    def var_args(*args: str) -> str:
        """doc"""
        return ""

    for func, match in ((no_doc, "docstring"), (no_annotation, "no type annotation"), (var_args, r"\*args")):
        with pytest.raises(ToolRegistrationError, match=match):
            ToolRegistry().register(tool(tier=Tier.READ)(func))


def test_read_tool_cannot_be_destructive() -> None:
    def peek(x: str) -> str:
        """doc"""
        return x
    with pytest.raises(ToolRegistrationError, match="READ tool cannot be destructive"):
        ToolRegistry().register(tool(tier=Tier.READ, destructive=True)(peek))
