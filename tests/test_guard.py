"""Security invariant S1: no tool can execute shell commands or arbitrary code."""

from __future__ import annotations

from pathlib import Path

import pytest
from google.adk.agents import LlmAgent
from google.adk.code_executors.unsafe_local_code_executor import UnsafeLocalCodeExecutor
from google.adk.tools import FunctionTool
from google.adk.tools.bash_tool import ExecuteBashTool

import fixture_tools
from aegis import guard
from aegis.policy import parse_policy
from aegis.tools.registry import ToolRegistry

SRC = Path(__file__).resolve().parent.parent / "src" / "aegis"


@pytest.mark.parametrize(
    "code",
    [
        "import subprocess",
        "from subprocess import run",
        "import multiprocessing",
        "import os\nos.system('dir')",
        "import os\nos.popen('dir')",
        "import os\nos.execv('/bin/sh', [])",
        "import os\nos.spawnl(0, 'x')",
        "from os import system",
        "eval('1+1')",
        "exec('x=1')",
        "compile('1', 'f', 'eval')",
        "__import__('subprocess')",
        "import importlib\nimportlib.import_module('subprocess')",
        "import asyncio\nasyncio.create_subprocess_exec('ls')",
        "import os\ngetattr(os, 'system')('dir')",
        "from google.adk.tools.bash_tool import ExecuteBashTool",
        "from google.adk.code_executors import BuiltInCodeExecutor",
        "import ctypes",
        "import runpy",
        "__builtins__.eval('1')",
    ],
)
def test_scan_flags_exec_patterns(code: str) -> None:
    assert guard.scan_source(code), f"not flagged: {code!r}"


def test_scan_allows_ordinary_code() -> None:
    code = "import os, json, sqlite3\nfrom pathlib import Path\nos.path.join('a', 'b')\njson.dumps({})\n"
    assert guard.scan_source(code) == []


def test_s1_entire_aegis_package_is_exec_free() -> None:
    files = sorted(SRC.rglob("*.py"))
    assert files, "no source files found"
    violations = {str(f): v for f in files if (v := guard.scan_file(f))}
    assert violations == {}


def test_forbidden_names() -> None:
    for name in ("bash", "execute_bash", "Shell", "code_executor", "python_repl"):
        assert guard.is_forbidden_tool_name(name)
    assert guard.is_forbidden_tool_name("nuke", {"nuke"})
    assert not guard.is_forbidden_tool_name("read_cart")


# ---------------------------------------------------------------- agent tree
@pytest.fixture
def registry() -> ToolRegistry:
    r = ToolRegistry()
    r.register_all(fixture_tools.ALL)
    return r


@pytest.fixture
def policy():
    return parse_policy({
        "version": 1,
        "tools": {"read_cart": {"tier": "READ"}, "reroute_cart": {"tier": "SENSITIVE"}},
        "agents": {"operator": {"tools": ["read_cart", "reroute_cart"]}},
    })


def test_policy_built_agent_is_safe(registry: ToolRegistry, policy) -> None:
    agent = LlmAgent(name="operator", model="scripted", tools=policy.tools_for_agent("operator", registry))
    assert guard.find_agent_tree_violations(agent, registry) == []


@pytest.mark.parametrize(
    "make_tools, match",
    [
        (lambda r: [ExecuteBashTool()], "ExecuteBashTool"),
        (lambda r: [fixture_tools.read_cart], "not an AEGIS-registered FunctionTool"),  # raw callable
        (lambda r: [FunctionTool(lambda cart_id: cart_id)], "does not wrap a registered tool"),
        (lambda r: [FunctionTool(fixture_tools.reroute_cart)], "lacks require_confirmation"),
    ],
)
def test_unsafe_tools_detected(registry: ToolRegistry, make_tools, match: str) -> None:
    agent = LlmAgent(name="operator", model="scripted", tools=make_tools(registry))
    with pytest.raises(guard.UnsafeAgentError, match=match):
        guard.assert_agent_tree_safe(agent, registry)


def test_code_executor_detected_in_nested_sub_agent(registry: ToolRegistry) -> None:
    child = LlmAgent(name="child", model="scripted", code_executor=UnsafeLocalCodeExecutor())
    root = LlmAgent(name="root", model="scripted", sub_agents=[child])
    with pytest.raises(guard.UnsafeAgentError, match="'child': code_executor is set"):
        guard.assert_agent_tree_safe(root, registry)
