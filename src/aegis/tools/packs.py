"""Assemble the tool registry from the built-in tool packs."""

from __future__ import annotations

from pathlib import Path

from aegis.store import Store
from aegis.tools.demo_ops import build_demo_tools
from aegis.tools.registry import ToolRegistry
from aegis.tools.workspace import build_workspace_tools

DEFAULT_WORKSPACE_ROOT = Path(__file__).resolve().parents[3] / "workspace"


def build_registry(store: Store, workspace_root: Path | str = DEFAULT_WORKSPACE_ROOT) -> ToolRegistry:
    registry = ToolRegistry()
    registry.register_all(build_demo_tools(store))
    registry.register_all(build_workspace_tools(workspace_root))
    return registry
