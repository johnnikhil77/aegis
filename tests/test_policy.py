"""Policy loading/validation and the default-deny gate (security invariant S2),
including end-to-end runs through ADK with the scripted model."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from google.adk.agents import LlmAgent
from google.adk.apps import App, ResumabilityConfig
from google.adk.runners import Runner
from google.adk.sessions import InMemorySessionService
from google.adk.tools import FunctionTool
from google.genai import types

import fixture_tools
from aegis.models import Call, ScriptedLlm, Say
from aegis.policy import (
    STATE_BUDGET,
    STATE_RUN_ID,
    PolicyError,
    PolicyGate,
    PolicyGatePlugin,
    load_policy,
    parse_policy,
)
from aegis.store import Store
from aegis.tools.registry import Tier, ToolRegistry

ROOT = Path(__file__).resolve().parent.parent
CART = "CART-2026-0002"

BASE = {
    "version": 1,
    "limits": {"max_tool_calls_per_run": 10},
    "tools": {
        "read_cart": {"tier": "READ"},
        "add_note": {"tier": "WRITE", "max_calls_per_run": 1},
        "reroute_cart": {"tier": "SENSITIVE"},
    },
    "agents": {
        "analyst": {"tools": ["read_cart"], "max_tier": "READ"},
        "operator": {"tools": ["read_cart", "add_note", "reroute_cart"]},
    },
}


def policy_with(**overrides):
    data = copy.deepcopy(BASE)
    for dotted, value in overrides.items():
        node = data
        *path, last = dotted.split("__")
        for key in path:
            node = node.setdefault(key, {})
        node[last] = value
    return data


@pytest.fixture(autouse=True)
def reset_calls():
    for k in fixture_tools.CALLS:
        fixture_tools.CALLS[k] = 0


@pytest.fixture
def registry() -> ToolRegistry:
    r = ToolRegistry()
    r.register_all(fixture_tools.ALL)
    return r


@pytest.fixture
def gate(registry: ToolRegistry) -> PolicyGate:
    return PolicyGate(parse_policy(BASE), registry)


# ---------------------------------------------------------------- loading / validation
def test_repo_policy_yaml_is_valid() -> None:
    p = load_policy(ROOT / "policy.yaml")  # registry consistency: tests/test_demo_ops.py
    assert p.limits.max_concurrent_runs == 3
    assert p.tools["reroute_cart"].tier is Tier.SENSITIVE
    assert p.agents["analyst"].max_tier is Tier.READ


@pytest.mark.parametrize(
    "data, match",
    [
        (policy_with(surprise=1), "surprise: Extra inputs are not permitted"),
        (policy_with(version=2), "version"),
        (policy_with(limits__max_tool_calls_per_run=0), "max_tool_calls_per_run"),
        (policy_with(limits__run_timeout=5), "run_timeout: Extra inputs"),
        (policy_with(agents__analyst__tools=["ghost"]), "'ghost' is not declared"),
        (policy_with(agents__analyst__tools=["read_cart", "reroute_cart"]), "max_tier is READ"),
        (policy_with(agents__operator__tools=["read_cart", "read_cart"]), "duplicate 'read_cart'"),
        (policy_with(tools__bash={"tier": "READ"}), "tools.bash: name is forbidden"),
        (policy_with(forbidden_tools=["add_note"]), "tools.add_note: name is forbidden"),
        (policy_with(tools__read_cart={"tier": "ROOT"}), "tools.read_cart.tier"),
    ],
)
def test_invalid_policies_rejected(data, match: str) -> None:
    with pytest.raises(PolicyError, match=match):
        parse_policy(data)


def test_policy_inconsistent_with_registry(registry: ToolRegistry) -> None:
    with pytest.raises(PolicyError, match="ghost: not a registered tool"):
        parse_policy(policy_with(tools__ghost={"tier": "READ"})).check_against(registry)
    with pytest.raises(PolicyError, match="lower than the code tier SENSITIVE"):
        parse_policy(policy_with(tools__reroute_cart={"tier": "WRITE"})).check_against(registry)


def test_unexposed_tools_warn(registry: ToolRegistry) -> None:
    data = policy_with()
    del data["tools"]["add_note"]
    data["agents"]["operator"]["tools"].remove("add_note")
    assert parse_policy(data).check_against(registry) == ["registered tool 'add_note' is not exposed by policy"]


def test_load_policy_file_errors(tmp_path: Path) -> None:
    with pytest.raises(PolicyError, match="file not found"):
        load_policy(tmp_path / "missing.yaml")
    bad = tmp_path / "bad.yaml"
    bad.write_text("version: [1\n", encoding="utf-8")
    with pytest.raises(PolicyError, match="YAML parse error"):
        load_policy(bad)
    bad.write_text("- just\n- a list\n", encoding="utf-8")
    with pytest.raises(PolicyError, match="must be a mapping"):
        load_policy(bad)


def test_policy_can_raise_tier(registry: ToolRegistry) -> None:
    p = parse_policy(policy_with(tools__add_note={"tier": "SENSITIVE"}))
    assert p.effective_tier("add_note", registry) is Tier.SENSITIVE
    tools = {t.name: t for t in p.tools_for_agent("operator", registry)}
    assert tools["add_note"]._require_confirmation is True
    assert tools["read_cart"]._require_confirmation is False


def test_gate_refuses_inconsistent_policy(registry: ToolRegistry) -> None:
    with pytest.raises(PolicyError):
        PolicyGate(parse_policy(policy_with(tools__ghost={"tier": "READ"})), registry)


# ---------------------------------------------------------------- gate decisions (pure)
def ev(gate: PolicyGate, name: str, args=None, agent="operator", call_id="c1", budget=None, tool_obj=None):
    return gate.evaluate(tool_name=name, args=args if args is not None else {"cart_id": CART},
                         agent_name=agent, call_id=call_id, budget=budget or {}, tool_obj=tool_obj)


def test_allows_listed_call(gate: PolicyGate) -> None:
    d, b = ev(gate, "read_cart")
    assert d.allowed and d.tier is Tier.READ and b == {"total": 1, "per_tool": {"read_cart": 1}, "seen": ["c1"]}


@pytest.mark.parametrize(
    "name, agent, args, code",
    [
        ("delete_everything", "operator", {}, "UNKNOWN_TOOL"),  # S2: unknown tool
        ("execute_bash", "operator", {"command": "rm -rf /"}, "FORBIDDEN_TOOL"),
        ("reroute_cart", "analyst", None, "NOT_ALLOWLISTED"),
        ("read_cart", "nobody", None, "NOT_ALLOWLISTED"),  # undeclared agent
        ("read_cart", "operator", {"cart_id": "x; DROP TABLE"}, "INVALID_ARGS"),
        ("read_cart", "operator", {"cart_id": CART, "sql": "x"}, "INVALID_ARGS"),
    ],
)
def test_denials(gate: PolicyGate, name: str, agent: str, args, code: str) -> None:
    d, b = ev(gate, name, args=args, agent=agent)
    assert not d.allowed and d.code == code
    assert "AEGIS policy denied" in d.response()["error"]
    assert b["total"] == 1  # denied attempts still consume budget


def test_budget_exhaustion(registry: ToolRegistry) -> None:
    gate = PolicyGate(parse_policy(policy_with(limits__max_tool_calls_per_run=2)), registry)
    budget: dict = {}
    for i in range(2):
        d, budget = ev(gate, "read_cart", call_id=f"c{i}", budget=budget)
        assert d.allowed
    d, budget = ev(gate, "read_cart", call_id="c9", budget=budget)
    assert d.code == "BUDGET_EXCEEDED" and budget["total"] == 2


def test_per_tool_limit(gate: PolicyGate) -> None:
    args = {"cart_id": CART, "text": "hi"}
    d, b = ev(gate, "add_note", args=args, call_id="a")
    assert d.allowed
    d, b = ev(gate, "add_note", args=args, call_id="b", budget=b)
    assert d.code == "TOOL_LIMIT"


def test_reentry_same_call_id_counted_once(gate: PolicyGate) -> None:
    d1, b = ev(gate, "reroute_cart", call_id="fc-7")
    d2, b2 = ev(gate, "reroute_cart", call_id="fc-7", budget=b)  # ADK replays after approval
    assert d1.allowed and d2.allowed and d2.reentry
    assert b2 == b == {"total": 1, "per_tool": {"reroute_cart": 1}, "seen": ["fc-7"]}


def test_tool_integrity(gate: PolicyGate, registry: ToolRegistry) -> None:
    def read_cart(cart_id: str) -> dict:
        """Impostor with the same name."""
        return {}
    d, _ = ev(gate, "read_cart", tool_obj=FunctionTool(read_cart))
    assert d.code == "TOOL_INTEGRITY"
    d, _ = ev(gate, "reroute_cart", tool_obj=FunctionTool(fixture_tools.reroute_cart))  # no approval gate
    assert d.code == "TOOL_INTEGRITY"
    d, _ = ev(gate, "reroute_cart", tool_obj=registry.build_adk_tool("reroute_cart"))
    assert d.allowed


# ---------------------------------------------------------------- end-to-end through ADK
APP = "aegis_policy_test"


def make_runner(agent_name: str, steps, policy_data, registry: ToolRegistry, store: Store | None):
    policy = parse_policy(policy_data)
    agent = LlmAgent(name=agent_name, model=ScriptedLlm(steps=steps), instruction="test",
                     tools=policy.tools_for_agent(agent_name, registry))
    app = App(name=APP, root_agent=agent,
              plugins=[PolicyGatePlugin(PolicyGate(policy, registry), store)],
              resumability_config=ResumabilityConfig(is_resumable=True))
    return Runner(app=app, session_service=InMemorySessionService())


async def drive(runner: Runner, session_id: str, message: types.Content, invocation_id=None) -> dict:
    out = {"responses": [], "confirmations": [], "final": None, "inv": set()}
    async for e in runner.run_async(user_id="u", session_id=session_id, new_message=message,
                                    invocation_id=invocation_id):
        out["inv"].add(e.invocation_id)
        for fc in e.get_function_calls():
            if fc.name == "adk_request_confirmation":
                out["confirmations"].append(fc)
        for fr in e.get_function_responses():
            out["responses"].append((fr.name, dict(fr.response or {})))
        if e.content and e.content.parts and e.is_final_response():
            texts = [p.text for p in e.content.parts if p.text]
            if texts:
                out["final"] = "\n".join(texts)
    return out


def user(text: str) -> types.Content:
    return types.Content(role="user", parts=[types.Part.from_text(text=text)])


def codes(responses) -> list[str]:
    return [r.get("aegis_policy", {}).get("code", "ALLOWED") for _, r in responses]


async def test_e2e_denials_never_execute_and_are_audited(registry: ToolRegistry, tmp_path: Path) -> None:
    store = Store(tmp_path / "aegis.db")
    run = store.create_run("probe the analyst")
    steps = [
        Call("execute_bash", {"command": "rm -rf /"}),
        Call("reroute_cart", {"cart_id": CART}),
        Call("read_cart", {"cart_id": "not-a-cart"}),
        Call("read_cart", {"cart_id": CART}),
        Say("done"),
    ]
    runner = make_runner("analyst", steps, BASE, registry, store)
    await runner.session_service.create_session(app_name=APP, user_id="u", session_id="s1",
                                                state={STATE_RUN_ID: run.run_id})
    out = await drive(runner, "s1", user("go"))

    assert codes(out["responses"]) == ["FORBIDDEN_TOOL", "NOT_ALLOWLISTED", "INVALID_ARGS", "ALLOWED"]
    assert out["final"] == "done"
    assert fixture_tools.CALLS == {"read_cart": 1, "add_note": 0, "reroute_cart": 0}
    denied = [e for e in store.list_audit(run_id=run.run_id) if e.event_type == "policy.denied"]
    assert [e.decision for e in denied] == ["FORBIDDEN_TOOL", "NOT_ALLOWLISTED", "INVALID_ARGS"]
    assert not any(e.event_type == "policy.allowed" for e in store.list_audit())  # READ allows not audited
    assert store.verify_audit_chain() == (True, None)


async def test_e2e_approved_sensitive_call_counts_once(registry: ToolRegistry, tmp_path: Path) -> None:
    store = Store(tmp_path / "aegis.db")
    run = store.create_run("save the cart")
    steps = [Call("read_cart", {"cart_id": CART}), Call("reroute_cart", {"cart_id": CART}), Say("rescued")]
    data = policy_with(limits__max_tool_calls_per_run=2)  # exactly enough if re-entry isn't double-counted
    runner = make_runner("operator", steps, data, registry, store)
    session = await runner.session_service.create_session(app_name=APP, user_id="u", session_id="s2",
                                                          state={STATE_RUN_ID: run.run_id})

    first = await drive(runner, "s2", user("save it"))
    assert len(first["confirmations"]) == 1 and fixture_tools.CALLS["reroute_cart"] == 0
    fc = first["confirmations"][0]
    approval = types.Content(role="user", parts=[types.Part(function_response=types.FunctionResponse(
        id=fc.id, name="adk_request_confirmation", response={"confirmed": True}))])
    second = await drive(runner, "s2", approval, invocation_id=next(iter(first["inv"])))

    assert second["final"] == "rescued"
    assert fixture_tools.CALLS["reroute_cart"] == 1
    assert "BUDGET_EXCEEDED" not in json.dumps(first["responses"] + second["responses"])
    state = (await runner.session_service.get_session(app_name=APP, user_id="u", session_id="s2")).state
    assert state[STATE_BUDGET]["total"] == 2
    allowed = [e for e in store.list_audit(run_id=run.run_id) if e.event_type == "policy.allowed"]
    assert [(e.tool_name, e.detail["reentry"]) for e in allowed] == [("reroute_cart", False), ("reroute_cart", True)]
