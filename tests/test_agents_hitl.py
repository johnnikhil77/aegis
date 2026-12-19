"""Hour 5:30: agents + human-in-the-loop, end to end through ADK with scripted models.

Exit criterion (docs/12-hour-implementation-plan.md): a SENSITIVE call parks
the run as AWAITING_APPROVAL -> approve -> executes once -> audit row;
deny -> the tool never runs (S3).
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest
from google.adk.tools import FunctionTool
from google.adk.tools.transfer_to_agent_tool import TransferToAgentTool

from aegis import runtime as runtime_mod
from aegis.agents import build_root_agent
from aegis.models import Call, Say, ScriptedLlm
from aegis.policy import PolicyGate, parse_policy
from aegis.store import ApprovalStatus, IllegalTransition, RunStatus
from aegis.tools.demo_ops import OPEN, RESCUED, open_demo_store
from aegis.tools.packs import build_registry
from harness import CART, POLICY_DATA, FakeClock, Harness, rescue_scripts



@pytest.fixture
def h(tmp_path: Path) -> Harness:
    return Harness(tmp_path, rescue_scripts())


# ---------------------------------------------------------------- agent tree
def test_agent_tree_is_scoped_by_policy(h: Harness) -> None:
    root = h.rt.app.root_agent
    agents = {a.name: a for a in [root, *root.sub_agents]}
    names = {n: sorted(t.name for t in a.tools) for n, a in agents.items()}
    assert names == {
        "coordinator": ["get_kpis"],
        "analyst": ["get_cart", "get_intervention_log", "get_kpis", "list_at_risk_carts",
                    "list_workspace_files", "read_workspace_file"],
        "operator": ["add_note", "get_cart", "get_kpis", "read_workspace_file", "reroute_cart"],
    }
    reroute = next(t for t in agents["operator"].tools if t.name == "reroute_cart")
    assert reroute._require_confirmation is True
    assert all(a.code_executor is None for a in agents.values())
    assert agents["analyst"].disallow_transfer_to_peers and agents["operator"].disallow_transfer_to_peers
    assert [p.name for p in h.rt.app.plugins] == ["aegis_policy_gate", "aegis_audit"]
    assert h.rt.app.resumability_config.is_resumable


def test_policy_must_declare_all_agents(tmp_path: Path) -> None:
    data = copy.deepcopy(POLICY_DATA)
    del data["agents"]["operator"]
    registry = build_registry(open_demo_store(tmp_path / "x.db"))
    with pytest.raises(ValueError, match="operator"):
        build_root_agent(parse_policy(data), registry, ScriptedLlm())


# ---------------------------------------------------------------- approve / deny (exit criterion)
async def test_approve_executes_once_and_audits(h: Harness) -> None:
    run = h.rt.submit(f"Rescue {CART}")
    parked = await h.rt.advance(run.run_id)

    assert parked.status is RunStatus.AWAITING_APPROVAL
    [apr] = h.store.list_approvals(run_id=run.run_id)
    assert (apr.tool_name, apr.args, apr.status) == ("reroute_cart", {"cart_id": CART}, ApprovalStatus.PENDING)
    assert apr.confirmation_call_id and apr.function_call_id
    assert h.cart_status() == OPEN and h.interventions() == []  # nothing happened while paused
    assert h.rt.release_if_ready(run.run_id) is False  # still pending

    h.rt.decide(apr.approval_id, approve=True, decided_by="alice", reason="VIP at risk")
    assert h.store.get_run(run.run_id).status is RunStatus.QUEUED
    done = await h.rt.advance(run.run_id)

    assert done.status is RunStatus.SUCCEEDED and done.result_text == "Coordinator: cart rescued."
    assert h.cart_status() == RESCUED
    [iv] = h.interventions()
    assert (iv["approval_id"], iv["run_id"], iv["actor_id"]) == (apr.approval_id, run.run_id, "operator")
    assert h.store.get_approval(apr.approval_id).status is ApprovalStatus.CONSUMED
    ev = h.events(run.run_id)
    assert ev.count(("tool.executed", "reroute_cart", "EXECUTED")) == 1
    assert ("approval.requested", "reroute_cart", None) in ev
    assert ("approval.approved", "reroute_cart", "APPROVED") in ev
    assert not any(e[0] in ("tool.error_result", "tool.exception") for e in ev)
    assert [e[0] for e in ev if e[0] == "agent.transfer"] == ["agent.transfer"] * 2
    assert h.store.verify_audit_chain() == (True, None)
    with pytest.raises(IllegalTransition):
        await h.rt.advance(run.run_id)  # finished runs stay finished


async def test_deny_tool_never_runs(tmp_path: Path) -> None:
    h = Harness(tmp_path, rescue_scripts(after_decision=[Say("Operator: reroute was rejected; cart unchanged.")]))
    run = h.rt.submit(f"Rescue {CART}")
    await h.rt.advance(run.run_id)
    [apr] = h.store.list_approvals(run_id=run.run_id)

    h.rt.decide(apr.approval_id, approve=False, decided_by="alice", reason="not today")
    done = await h.rt.advance(run.run_id)

    assert done.status is RunStatus.SUCCEEDED and "rejected" in done.result_text
    assert h.cart_status() == OPEN and h.interventions() == []
    assert h.store.get_approval(apr.approval_id).status is ApprovalStatus.DENIED
    ev = h.events(run.run_id)
    assert ("tool.rejected", "reroute_cart", "NOT_CONFIRMED") in ev
    assert not any(e[0] == "tool.executed" for e in ev)


async def test_expired_approval_counts_as_no(tmp_path: Path) -> None:
    clock = FakeClock()
    h = Harness(tmp_path, rescue_scripts(after_decision=[Say("Operator: approval expired.")]), clock=clock)
    run = h.rt.submit(f"Rescue {CART}")
    await h.rt.advance(run.run_id)
    [apr] = h.store.list_approvals(run_id=run.run_id)
    assert h.rt.sweep_expired() == 0

    clock.advance(seconds=POLICY_DATA["limits"]["approval_ttl_seconds"] + 1)
    with pytest.raises(runtime_mod.ApprovalExpired):
        h.rt.decide(apr.approval_id, approve=True, decided_by="late-bob")  # too late
    assert h.store.get_run(run.run_id).status is RunStatus.QUEUED  # released anyway, as a "no"
    done = await h.rt.advance(run.run_id)

    assert done.status is RunStatus.SUCCEEDED
    assert h.store.get_approval(apr.approval_id).status is ApprovalStatus.EXPIRED
    assert h.cart_status() == OPEN and h.interventions() == []


async def test_sweep_releases_runs_with_only_expired_approvals(tmp_path: Path) -> None:
    clock = FakeClock()
    h = Harness(tmp_path, rescue_scripts(after_decision=[Say("expired")]), clock=clock)
    run = h.rt.submit(f"Rescue {CART}")
    await h.rt.advance(run.run_id)
    clock.advance(hours=2)
    assert h.rt.sweep_expired() == 1
    assert (await h.rt.advance(run.run_id)).status is RunStatus.SUCCEEDED
    assert h.interventions() == []


# ---------------------------------------------------------------- policy inside the agent tree
async def test_analyst_cannot_reroute_even_if_it_tries(tmp_path: Path) -> None:
    scripts = {
        "coordinator": [Call("transfer_to_agent", {"agent_name": "analyst"})],
        "analyst": [Call("reroute_cart", {"cart_id": CART}), Call("add_note", {"cart_id": CART, "text": "x"}),
                    Call("list_at_risk_carts", {"region": "Europe"}), Say("Analyst: 6 carts at risk in Europe.")],
    }
    h = Harness(tmp_path, scripts)
    run = h.rt.submit("What is at risk in Europe?")
    done = await h.rt.advance(run.run_id)

    assert done.status is RunStatus.SUCCEEDED and done.result_text.startswith("Analyst:")
    assert h.store.list_approvals(run_id=run.run_id) == []  # never even reached the approval gate
    denied = [(t, d) for e, t, d in h.events(run.run_id) if e == "policy.denied"]
    assert denied == [("reroute_cart", "NOT_ALLOWLISTED"), ("add_note", "NOT_ALLOWLISTED")]
    assert h.interventions() == []


async def test_coordinator_cannot_act_directly(tmp_path: Path) -> None:
    scripts = {"coordinator": [Call("reroute_cart", {"cart_id": CART}), Say("Coordinator: I can't do that.")]}
    h = Harness(tmp_path, scripts)
    run = h.rt.submit("reroute it yourself")
    done = await h.rt.advance(run.run_id)
    assert done.status is RunStatus.SUCCEEDED
    assert ("policy.denied", "reroute_cart", "NOT_ALLOWLISTED") in h.events(run.run_id)
    assert h.interventions() == []


def test_transfer_gate_rules(h: Harness) -> None:
    gate = PolicyGate(h.rt.policy, build_registry(h.store))

    def ev(agent: str, args: dict, tool_obj: Any = None) -> str:
        return gate.evaluate(tool_name="transfer_to_agent", args=args, agent_name=agent, call_id=None,
                             budget={}, tool_obj=tool_obj)[0].code

    good = TransferToAgentTool(agent_names=["operator"])
    assert ev("coordinator", {"agent_name": "operator"}, good) == "ALLOWED"
    assert ev("operator", {"agent_name": "coordinator"}) == "ALLOWED"
    assert ev("coordinator", {"agent_name": "coordinator"}) == "NOT_ALLOWLISTED"  # to itself
    assert ev("coordinator", {"agent_name": "root_shell"}) == "NOT_ALLOWLISTED"  # unknown agent
    assert ev("intruder", {"agent_name": "operator"}) == "NOT_ALLOWLISTED"  # undeclared caller
    assert ev("coordinator", {"agent_name": "operator", "x": 1}) == "INVALID_ARGS"
    assert ev("coordinator", {}) == "INVALID_ARGS"
    fake = FunctionTool(lambda agent_name: None)
    assert ev("coordinator", {"agent_name": "operator"}, fake) == "TOOL_INTEGRITY"


# ---------------------------------------------------------------- restarts
async def test_decide_and_resume_from_a_fresh_process(h: Harness) -> None:
    run = h.rt.submit(f"Rescue {CART}")
    await h.rt.advance(run.run_id)
    [apr] = h.store.list_approvals(run_id=run.run_id)

    rt2 = h.fresh_process()  # e.g. the CLI approves while the server restarted
    rt2.decide(apr.approval_id, approve=True, decided_by="alice")
    done = await h.fresh_process().advance(run.run_id)

    assert done.status is RunStatus.SUCCEEDED and len(h.interventions()) == 1


async def test_crash_before_approval_recorded_is_recovered(h: Harness, monkeypatch) -> None:
    run = h.rt.submit(f"Rescue {CART}")

    def die(*a, **k):
        raise KeyboardInterrupt("process killed")  # BaseException: escapes advance() like a real kill

    monkeypatch.setattr(h.rt, "_ensure_approvals", die)
    with pytest.raises(KeyboardInterrupt):
        await h.rt.advance(run.run_id)
    assert h.store.get_run(run.run_id).status is RunStatus.RUNNING
    assert h.store.list_approvals(run_id=run.run_id) == []

    rt2 = h.fresh_process()
    assert rt2.recover() == [run.run_id]
    parked = await rt2.advance(run.run_id)  # finds the unanswered confirmation, records the approval
    assert parked.status is RunStatus.AWAITING_APPROVAL
    [apr] = rt2.store.list_approvals(run_id=run.run_id)
    rt2.decide(apr.approval_id, approve=True, decided_by="alice")
    assert (await rt2.advance(run.run_id)).status is RunStatus.SUCCEEDED
    assert len(h.interventions()) == 1
    assert h.model_calls["operator"] == 3  # get_cart, reroute_cart, hand back: no step repeated


async def test_crash_after_final_answer_does_not_rerun(h: Harness, monkeypatch) -> None:
    run = h.rt.submit(f"Rescue {CART}")
    await h.rt.advance(run.run_id)
    [apr] = h.store.list_approvals(run_id=run.run_id)
    h.rt.decide(apr.approval_id, approve=True, decided_by="alice")

    real_drive = h.rt._drive

    async def drive_then_die(*a, **k):
        await real_drive(*a, **k)
        raise KeyboardInterrupt("killed before SUCCEEDED was recorded")

    monkeypatch.setattr(h.rt, "_drive", drive_then_die)
    with pytest.raises(KeyboardInterrupt):
        await h.rt.advance(run.run_id)
    calls_before = dict(h.model_calls)

    rt2 = h.fresh_process()
    rt2.recover()
    done = await rt2.advance(run.run_id)
    assert done.status is RunStatus.SUCCEEDED and done.result_text == "Coordinator: cart rescued."
    assert h.model_calls == calls_before  # no model call, no tool call on recovery
    assert len(h.interventions()) == 1


async def test_tool_exception_becomes_error_result(tmp_path: Path, monkeypatch) -> None:
    scripts = {"coordinator": [Call("transfer_to_agent", {"agent_name": "operator"})],
               "operator": [Call("add_note", {"cart_id": CART, "text": "hi"}), Say("Operator: note failed.")]}
    h = Harness(tmp_path, scripts)

    def boom(*a, **k):
        raise OSError("disk full")

    monkeypatch.setattr(h.store, "execute_once", boom)
    run = h.rt.submit("note it")
    done = await h.rt.advance(run.run_id)
    assert done.status is RunStatus.SUCCEEDED and done.result_text == "Operator: note failed."
    assert ("tool.exception", "add_note", None) in h.events(run.run_id)


def test_build_refuses_unsafe_tool_from_policy(tmp_path: Path, monkeypatch) -> None:
    """Defence in depth: even if tool selection were wrong, the tree guard refuses the build."""
    from aegis import guard
    from aegis.policy import Policy

    registry = build_registry(open_demo_store(tmp_path / "x.db"))
    real = Policy.tools_for_agent

    def leaky(self, name, reg):
        tools = real(self, name, reg)
        if name == "operator":  # strip the approval gate from reroute_cart
            tools = [FunctionTool(t.func) if t.name == "reroute_cart" else t for t in tools]
        return tools

    monkeypatch.setattr(Policy, "tools_for_agent", leaky)
    with pytest.raises(guard.UnsafeAgentError, match="reroute_cart"):
        build_root_agent(parse_policy(POLICY_DATA), registry, ScriptedLlm())
