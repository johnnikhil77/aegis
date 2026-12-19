"""No-shell / no-exec guarantees (security invariant S1).

Three layers, each fail-closed:

1. ``is_forbidden_tool_name``: tool names that imply shell or code execution are
   refused, whatever their implementation.
2. ``scan_source``: AST scan of a tool's defining module for process spawning,
   dynamic code execution, and dynamic imports. If the module source can't be
   read, registration is refused.
3. ``assert_agent_tree_safe``: before a run starts, walk the ADK agent tree and
   reject code executors, raw callables, toolsets, and any tool that is not a
   ``FunctionTool`` wrapping a registered AEGIS tool. This catches ADK's own
   ``ExecuteBashTool`` (google/adk/tools/bash_tool.py) and anything else added
   around the registry.

This module itself must never import a process or exec facility. A test scans
``src/aegis`` with ``scan_source``.
"""

from __future__ import annotations

import ast
import inspect
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from aegis.tools.registry import ToolRegistry

FORBIDDEN_TOOL_NAMES = frozenset(
    {
        "bash", "bash_tool", "execute_bash", "shell", "sh", "powershell", "cmd", "terminal",
        "exec", "execute", "execute_code", "run_code", "run_command", "run_shell", "system",
        "subprocess", "popen", "spawn", "eval", "python", "python_repl", "repl", "code_executor",
    }
)

FORBIDDEN_IMPORT_ROOTS = frozenset(
    {"subprocess", "pty", "pexpect", "multiprocessing", "ctypes", "cffi", "importlib", "runpy", "code", "codeop"}
)
FORBIDDEN_IMPORT_PREFIXES = ("google.adk.tools.bash_tool", "google.adk.code_executors")
FORBIDDEN_BUILTIN_CALLS = frozenset({"eval", "exec", "compile", "__import__", "breakpoint"})
FORBIDDEN_OS_ATTRS = frozenset({"system", "popen", "startfile", "fork", "forkpty", "kill", "killpg"})
FORBIDDEN_OS_PREFIXES = ("exec", "spawn", "posix_spawn")


def is_forbidden_tool_name(name: str, extra: frozenset[str] | set[str] = frozenset()) -> bool:
    n = name.lower()
    return n in FORBIDDEN_TOOL_NAMES or n in {e.lower() for e in extra}


def _is_forbidden_os_attr(attr: str) -> bool:
    return attr in FORBIDDEN_OS_ATTRS or attr.startswith(FORBIDDEN_OS_PREFIXES)


def _dotted(node: ast.AST) -> str | None:
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
        return ".".join(reversed(parts))
    return None


def scan_source(source: str, filename: str = "<source>") -> list[str]:
    """Return human-readable violations; empty list means clean."""
    try:
        tree = ast.parse(source, filename=filename)
    except SyntaxError as exc:
        return [f"{filename}: cannot parse ({exc.msg})"]
    out: list[str] = []

    def flag(node: ast.AST, msg: str) -> None:
        out.append(f"{filename}:{getattr(node, 'lineno', '?')}: {msg}")

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.split(".")[0] in FORBIDDEN_IMPORT_ROOTS or alias.name.startswith(FORBIDDEN_IMPORT_PREFIXES):
                    flag(node, f"forbidden import {alias.name!r}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod.split(".")[0] in FORBIDDEN_IMPORT_ROOTS or mod.startswith(FORBIDDEN_IMPORT_PREFIXES):
                flag(node, f"forbidden import from {mod!r}")
            if mod == "os":
                for alias in node.names:
                    if _is_forbidden_os_attr(alias.name):
                        flag(node, f"forbidden import os.{alias.name}")
            if mod in {"builtins", ""}:
                for alias in node.names:
                    if alias.name in FORBIDDEN_BUILTIN_CALLS:
                        flag(node, f"forbidden import of builtin {alias.name}")
        elif isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name) and func.id in FORBIDDEN_BUILTIN_CALLS:
                flag(node, f"forbidden call {func.id}()")
            dotted = _dotted(func)
            if dotted:
                head, _, attr = dotted.rpartition(".")
                if head == "os" and _is_forbidden_os_attr(attr):
                    flag(node, f"forbidden call {dotted}()")
                if "subprocess" in dotted:
                    flag(node, f"forbidden call {dotted}()")
                if dotted in {"getattr", "builtins.getattr"} and node.args:
                    target = _dotted(node.args[0])
                    if target in {"os", "builtins", "__builtins__"}:
                        flag(node, f"forbidden dynamic attribute lookup on {target}")
        elif isinstance(node, ast.Attribute):
            if node.attr in {"create_subprocess_exec", "create_subprocess_shell"}:
                flag(node, f"forbidden attribute {node.attr}")
            if node.attr == "__builtins__" or (isinstance(node.value, ast.Name) and node.value.id == "__builtins__"):
                flag(node, "forbidden __builtins__ access")
    return out


def scan_file(path: Path) -> list[str]:
    return scan_source(path.read_text(encoding="utf-8"), filename=str(path))


def scan_callable_module(func: Callable[..., Any]) -> list[str]:
    """Scan the whole module that defines ``func`` (helpers included). Fails closed."""
    try:
        src_file = inspect.getsourcefile(func)
    except TypeError:
        src_file = None
    if not src_file or not Path(src_file).is_file():
        return [f"{getattr(func, '__qualname__', func)!r}: source unavailable; cannot verify no-exec"]
    return scan_file(Path(src_file))


# --------------------------------------------------------------------------
# Agent-tree scan
# --------------------------------------------------------------------------
class UnsafeAgentError(RuntimeError):
    pass


def _walk_agents(agent: Any) -> Iterator[Any]:
    yield agent
    for sub in getattr(agent, "sub_agents", None) or []:
        yield from _walk_agents(sub)


def find_agent_tree_violations(root_agent: Any, registry: ToolRegistry) -> list[str]:
    from google.adk.tools import FunctionTool  # local import: keep guard import-light

    from aegis.tools.registry import Tier

    problems: list[str] = []
    for agent in _walk_agents(root_agent):
        name = getattr(agent, "name", repr(agent))
        if getattr(agent, "code_executor", None) is not None:
            problems.append(f"agent {name!r}: code_executor is set (code execution is forbidden)")
        for t in getattr(agent, "tools", None) or []:
            if not isinstance(t, FunctionTool):
                problems.append(
                    f"agent {name!r}: tool {getattr(t, 'name', t)!r} ({type(t).__name__}) is not an "
                    "AEGIS-registered FunctionTool"
                )
                continue
            spec = registry.get(t.name)
            if spec is None or t.func is not spec.func:
                problems.append(f"agent {name!r}: FunctionTool {t.name!r} does not wrap a registered tool")
                continue
            if spec.tier is Tier.SENSITIVE and getattr(t, "_require_confirmation", False) is not True:
                problems.append(f"agent {name!r}: SENSITIVE tool {t.name!r} lacks require_confirmation=True")
    return problems


def assert_agent_tree_safe(root_agent: Any, registry: ToolRegistry) -> None:
    problems = find_agent_tree_violations(root_agent, registry)
    if problems:
        raise UnsafeAgentError("unsafe agent tree:\n  " + "\n  ".join(problems))
