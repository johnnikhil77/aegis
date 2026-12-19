"""Build the AEGIS ADK App: coordinator + analyst (READ) + operator (READ/WRITE/SENSITIVE).

Shape follows references/project-05-adk-mcp-app/auraretail_agent/agent.py:56-189
(a root router with scoped specialists), with what that project left to the
prompt moved into code:

* each agent gets only the tools policy.yaml lists for it (``Policy.tools_for_agent``);
* every tool call of every agent passes the app-wide ``PolicyGatePlugin``;
* SENSITIVE tools carry ADK's ``require_confirmation`` gate, and the AEGIS runtime
  binds each confirmation to a stored approval (args hash + expiry), see aegis.runtime;
* ``guard.assert_agent_tree_safe`` refuses the tree if anything slipped past
  (code executors, unregistered tools, a SENSITIVE tool without its gate);
* the App is resumable, so a run parked for approval, or killed, continues
  from its checkpoint in the session store.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Callable
from typing import Any

from google.adk.agents import LlmAgent
from google.adk.apps import App, ResumabilityConfig
from google.adk.models.base_llm import BaseLlm
from google.adk.plugins import BasePlugin

from aegis import guard
from aegis.models import DEFAULT_MODEL
from aegis.policy import STATE_RUN_ID, TRANSFER_TOOL, Policy, PolicyGate, PolicyGatePlugin
from aegis.store import Store
from aegis.tools.registry import Tier, ToolRegistry

APP_NAME = "aegis"
AGENT_NAMES = ("coordinator", "analyst", "operator")

ModelSpec = BaseLlm | str
ModelFactory = Callable[[str], ModelSpec]

INSTRUCTIONS: dict[str, str] = {
    "coordinator": """\
You are the AEGIS coordinator for AuraRetail checkout operations.
Route each request to the right specialist and then report the outcome:
- analyst: finding, explaining or summarising at-risk VIP carts, KPIs, the
  intervention log, or the policy documents in the workspace. Read-only.
- operator: acting on a specific cart (rerouting it, or adding a note).
You may call get_kpis yourself for a quick status. You cannot change anything.
When the specialist hands back, give the user a short, factual summary.
Never invent cart ids, numbers or outcomes; use only what tools returned.""",
    "analyst": """\
You are the AEGIS analyst. You investigate; you never change data.
Use list_at_risk_carts, get_cart, get_kpis and get_intervention_log for live
data, and list_workspace_files / read_workspace_file for policy documents
(for example policies/vip-protection-policy.md).
Report concrete cart ids, values and the recommended_action for each.
If the user wants a cart rerouted, say which carts qualify and hand back to
the coordinator so the operator can act.""",
    "operator": """\
You are the AEGIS operator. You act on one cart at a time.
Before rerouting, call get_cart and check that cart_status is CHECKOUT_OPEN and
recommended_action is not PROCEED_NORMAL; otherwise do not reroute and explain why.
reroute_cart needs explicit human approval; the request will pause until a
person decides. If it is rejected or refused, do not retry the same cart:
report the reason. add_note records a short note on a cart.
Report the tool results exactly, then hand back to the coordinator.""",
}


class AuditPlugin(BasePlugin):
    """Audits what the policy gate and the tools don't: agent hand-offs and tool errors."""

    def __init__(self, store: Store, registry: ToolRegistry, name: str = "aegis_audit") -> None:
        super().__init__(name=name)
        self.store = store
        self.registry = registry

    async def _append(self, event_type: str, tool_context: Any, **kw: Any) -> None:
        await asyncio.to_thread(
            self.store.append_audit, event_type,
            actor=tool_context.agent_name or "unknown-agent",
            run_id=tool_context.state.get(STATE_RUN_ID), **kw,
        )

    async def after_tool_callback(self, *, tool: Any, tool_args: dict[str, Any], tool_context: Any,
                                  result: dict[str, Any]) -> dict[str, Any] | None:
        if tool.name == TRANSFER_TOOL:
            await self._append("agent.transfer", tool_context, tool_name=tool.name,
                               detail={"to": tool_args.get("agent_name")})
            return None
        spec = self.registry.get(tool.name)
        if tool_context.function_call_id in tool_context.actions.requested_tool_confirmations:
            return None  # paused for approval, not a result (the runtime audits approval.requested)
        confirmation = tool_context.tool_confirmation
        if confirmation is not None and not confirmation.confirmed:
            await self._append("tool.rejected", tool_context, tool_name=tool.name,
                               tier=str(spec.tier) if spec else None, decision="NOT_CONFIRMED",
                               detail={"call_id": tool_context.function_call_id})
            return None
        if spec is not None and spec.tier is not Tier.READ and isinstance(result, dict) and "error" in result:
            await self._append("tool.error_result", tool_context, tool_name=tool.name, tier=str(spec.tier),
                               detail={"call_id": tool_context.function_call_id, "error": str(result["error"])[:500]})
        return None

    async def on_tool_error_callback(self, *, tool: Any, tool_args: dict[str, Any], tool_context: Any,
                                     error: Exception) -> dict[str, Any] | None:
        if isinstance(error, asyncio.CancelledError):
            return None
        spec = self.registry.get(tool.name)
        await self._append("tool.exception", tool_context, tool_name=tool.name,
                           tier=str(spec.tier) if spec else None,
                           detail={"call_id": tool_context.function_call_id, "error": type(error).__name__})
        # Return the failure to the model as data instead of failing the whole run.
        return {"error": f"{tool.name} failed ({type(error).__name__}); no change was made unless reported"}


def default_model_factory(name: str) -> ModelSpec:
    return os.environ.get("AEGIS_MODEL", DEFAULT_MODEL)


def build_root_agent(policy: Policy, registry: ToolRegistry,
                     model: ModelSpec | ModelFactory = default_model_factory) -> LlmAgent:
    missing = [n for n in AGENT_NAMES if n not in policy.agents]
    if missing:
        raise ValueError(f"policy.yaml must declare agents {missing}")
    factory: ModelFactory = model if callable(model) and not isinstance(model, BaseLlm) else (lambda _n: model)

    def make(name: str, **kw: Any) -> LlmAgent:
        return LlmAgent(
            name=name,
            model=factory(name),
            instruction=INSTRUCTIONS[name],
            description=INSTRUCTIONS[name].splitlines()[0],
            tools=policy.tools_for_agent(name, registry),
            **kw,
        )

    # Specialists hand back to the coordinator only; no peer-to-peer hand-offs.
    analyst = make("analyst", disallow_transfer_to_peers=True)
    operator = make("operator", disallow_transfer_to_peers=True)
    root = make("coordinator", sub_agents=[analyst, operator])
    guard.assert_agent_tree_safe(root, registry)
    return root


def build_app(policy: Policy, registry: ToolRegistry, store: Store,
              model: ModelSpec | ModelFactory = default_model_factory) -> App:
    root = build_root_agent(policy, registry, model)
    return App(
        name=APP_NAME,
        root_agent=root,
        plugins=[PolicyGatePlugin(PolicyGate(policy, registry), store), AuditPlugin(store, registry)],
        resumability_config=ResumabilityConfig(is_resumable=True),
    )
