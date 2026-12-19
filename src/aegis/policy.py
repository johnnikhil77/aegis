"""Tool policy: ``policy.yaml`` loading/validation and the runtime policy gate.

Default-deny (security invariant S2). A tool call runs only if ALL hold:

1. its name is not forbidden (hard-coded list + ``forbidden_tools``);
2. it is registered in code AND listed under ``tools:`` in policy.yaml;
3. the calling agent lists it under ``agents.<name>.tools``;
4. the ADK tool object really wraps the registered function, and a SENSITIVE
   tool really has ``require_confirmation=True`` (no name spoofing);
5. its arguments validate against the tool's schema;
6. the run's tool-call budget and the tool's per-run limit allow it.

The gate is an ADK plugin. Plugins run before agent callbacks and before
ADK's confirmation gate (google/adk/flows/llm_flows/tools/_caller.py), so a
denied call never reaches a human approval prompt. ADK replays an approved
SENSITIVE call through the same pipeline under the same function_call_id;
the budget counts each call id once.

Policy may RAISE a tool's tier (e.g. WRITE -> SENSITIVE) but never lower it below
what the code declares.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml
from google.adk.plugins import BasePlugin
from google.adk.tools import FunctionTool
from google.adk.tools.transfer_to_agent_tool import TransferToAgentTool
from pydantic import BaseModel, ConfigDict, Field, PositiveInt, ValidationError, model_validator

from aegis import guard
from aegis.store import Store
from aegis.tools.registry import ArgsValidationError, Tier, ToolRegistry

STATE_RUN_ID = "aegis:run_id"
STATE_BUDGET = "aegis:budget"
TRANSFER_TOOL = "transfer_to_agent"  # ADK's built-in agent hand-off; the only non-registry tool allowed


class PolicyError(ValueError):
    """policy.yaml is malformed or inconsistent with the registered tools."""

    def __init__(self, problems: list[str], source: str = "policy.yaml") -> None:
        self.problems = problems
        super().__init__(f"{source}: invalid policy\n  - " + "\n  - ".join(problems))


# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------
class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Limits(_Strict):
    max_concurrent_runs: PositiveInt = 3
    run_timeout_seconds: PositiveInt = 300
    max_tool_calls_per_run: PositiveInt = 25
    approval_ttl_seconds: PositiveInt = 3600


class ToolPolicy(_Strict):
    tier: Tier
    max_calls_per_run: PositiveInt | None = None


class AgentPolicy(_Strict):
    tools: list[str] = Field(default_factory=list)
    max_tier: Tier = Tier.SENSITIVE


class Policy(_Strict):
    version: Literal[1]
    limits: Limits = Field(default_factory=Limits)
    forbidden_tools: list[str] = Field(default_factory=list)
    tools: dict[str, ToolPolicy] = Field(default_factory=dict)
    agents: dict[str, AgentPolicy] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _cross_check(self) -> Policy:
        problems: list[str] = []
        forbidden = {f.lower() for f in self.forbidden_tools}
        for name in self.tools:
            if guard.is_forbidden_tool_name(name, forbidden):
                problems.append(f"tools.{name}: name is forbidden (no shell/exec tools)")
        for agent, ap in self.agents.items():
            seen: set[str] = set()
            for t in ap.tools:
                if t in seen:
                    problems.append(f"agents.{agent}.tools: duplicate {t!r}")
                seen.add(t)
                tp = self.tools.get(t)
                if tp is None:
                    problems.append(f"agents.{agent}.tools: {t!r} is not declared under tools:")
                elif tp.tier.rank > ap.max_tier.rank:
                    problems.append(
                        f"agents.{agent}.tools: {t!r} is {tp.tier} but the agent's max_tier is {ap.max_tier}"
                    )
        if problems:
            raise ValueError("\n".join(problems))
        return self

    # ---- registry consistency ------------------------------------------
    def check_against(self, registry: ToolRegistry) -> list[str]:
        """Raise PolicyError on inconsistencies; return warnings (unexposed tools)."""
        problems: list[str] = []
        for name, tp in self.tools.items():
            spec = registry.get(name)
            if spec is None:
                problems.append(f"tools.{name}: not a registered tool")
            elif tp.tier.rank < spec.tier.rank:
                problems.append(f"tools.{name}: policy tier {tp.tier} is lower than the code tier {spec.tier}")
        if problems:
            raise PolicyError(problems)
        return [f"registered tool {n!r} is not exposed by policy" for n in registry.names() if n not in self.tools]

    def effective_tier(self, name: str, registry: ToolRegistry) -> Tier:
        spec = registry.get(name)
        tp = self.tools.get(name)
        if spec is None or tp is None:
            raise KeyError(name)
        return Tier.max(spec.tier, tp.tier)

    def tools_for_agent(self, agent_name: str, registry: ToolRegistry) -> list[FunctionTool]:
        ap = self.agents.get(agent_name)
        if ap is None:
            raise KeyError(f"agent {agent_name!r} is not declared in policy")
        return [registry.build_adk_tool(t, tier=self.effective_tier(t, registry)) for t in ap.tools]


def parse_policy(data: Any, *, source: str = "policy.yaml") -> Policy:
    if not isinstance(data, dict):
        raise PolicyError(["top level must be a mapping"], source)
    try:
        return Policy.model_validate(data)
    except ValidationError as exc:
        problems = []
        for e in exc.errors():
            loc = ".".join(str(p) for p in e["loc"]) or "<root>"
            msg = e["msg"].removeprefix("Value error, ")
            problems.extend(f"{loc}: {line}" if loc != "<root>" else line for line in msg.splitlines())
        raise PolicyError(problems, source) from None


def load_policy(path: Path | str, registry: ToolRegistry | None = None) -> Policy:
    """Load and validate policy.yaml; with a registry, also check consistency."""
    path = Path(path)
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise PolicyError([f"file not found: {path}"], str(path)) from None
    except yaml.YAMLError as exc:
        raise PolicyError([f"YAML parse error: {exc}"], str(path)) from None
    policy = parse_policy(data, source=str(path))
    if registry is not None:
        policy.check_against(registry)
    return policy


# --------------------------------------------------------------------------
# Gate
# --------------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class Decision:
    allowed: bool
    code: str  # ALLOWED | FORBIDDEN_TOOL | UNKNOWN_TOOL | NOT_ALLOWLISTED | TOOL_INTEGRITY | INVALID_ARGS | BUDGET_EXCEEDED | TOOL_LIMIT
    message: str
    tier: Tier | None = None
    reentry: bool = False

    def response(self) -> dict[str, Any]:
        return {
            "error": f"AEGIS policy denied this call ({self.code}): {self.message}",
            "aegis_policy": {"decision": "DENIED", "code": self.code},
        }


class PolicyGate:
    """Pure decision logic, independent of ADK, so it is easy to unit-test."""

    def __init__(self, policy: Policy, registry: ToolRegistry) -> None:
        policy.check_against(registry)
        self.policy = policy
        self.registry = registry
        self._forbidden = frozenset(f.lower() for f in policy.forbidden_tools)

    def evaluate(
        self,
        *,
        tool_name: str,
        args: dict[str, Any] | None,
        agent_name: str,
        call_id: str | None,
        budget: dict[str, Any],
        tool_obj: Any = None,
    ) -> tuple[Decision, dict[str, Any]]:
        """Return (decision, new_budget). ``budget`` is not mutated."""
        seen: list[str] = list(budget.get("seen", []))
        total: int = int(budget.get("total", 0))
        per_tool: dict[str, int] = dict(budget.get("per_tool", {}))
        reentry = bool(call_id) and call_id in seen

        def deny(code: str, msg: str, tier: Tier | None = None) -> tuple[Decision, dict[str, Any]]:
            return Decision(False, code, msg, tier, reentry), {"total": total, "per_tool": per_tool, "seen": seen}

        # Every new attempt, allowed or denied, counts against the run budget,
        # so a model looping on denied calls still stops.
        if not reentry:
            if total + 1 > self.policy.limits.max_tool_calls_per_run:
                return deny("BUDGET_EXCEEDED",
                            f"run tool-call budget of {self.policy.limits.max_tool_calls_per_run} is exhausted")
            total += 1
            if call_id:
                seen.append(call_id)

        if guard.is_forbidden_tool_name(tool_name, self._forbidden):
            return deny("FORBIDDEN_TOOL", f"{tool_name!r} is forbidden (no shell/exec tools)")
        if tool_name == TRANSFER_TOOL:
            return self._evaluate_transfer(args, agent_name, tool_obj, deny, total, per_tool, seen, reentry)
        spec = self.registry.get(tool_name)
        tp = self.policy.tools.get(tool_name)
        if spec is None or tp is None:
            return deny("UNKNOWN_TOOL", f"{tool_name!r} is not an allowed tool")
        tier = Tier.max(spec.tier, tp.tier)
        ap = self.policy.agents.get(agent_name)
        if ap is None or tool_name not in ap.tools:
            return deny("NOT_ALLOWLISTED", f"agent {agent_name!r} may not call {tool_name!r}", tier)
        if tool_obj is not None:
            if not isinstance(tool_obj, FunctionTool) or tool_obj.func is not spec.func:
                return deny("TOOL_INTEGRITY", f"{tool_name!r} does not wrap the registered function", tier)
            if tier is Tier.SENSITIVE and getattr(tool_obj, "_require_confirmation", False) is not True:
                return deny("TOOL_INTEGRITY", f"SENSITIVE tool {tool_name!r} is missing its approval gate", tier)
        try:
            spec.validate_args(args)
        except ArgsValidationError as exc:
            return deny("INVALID_ARGS", str(exc), tier)
        if not reentry:
            if tp.max_calls_per_run is not None and per_tool.get(tool_name, 0) + 1 > tp.max_calls_per_run:
                return deny("TOOL_LIMIT", f"{tool_name!r} may be called at most {tp.max_calls_per_run}x per run", tier)
            per_tool[tool_name] = per_tool.get(tool_name, 0) + 1
        return (Decision(True, "ALLOWED", "ok", tier, reentry),
                {"total": total, "per_tool": per_tool, "seen": seen})


    def _evaluate_transfer(self, args, agent_name, tool_obj, deny, total, per_tool, seen, reentry):
        """Agent hand-off: ADK's own tool, between two different agents declared in policy.yaml.

        It grants nothing by itself: the target agent is still limited to its own allowlist.
        """
        if tool_obj is not None and not isinstance(tool_obj, TransferToAgentTool):
            return deny("TOOL_INTEGRITY", f"{TRANSFER_TOOL!r} is not ADK's TransferToAgentTool", Tier.READ)
        if agent_name not in self.policy.agents:
            return deny("NOT_ALLOWLISTED", f"agent {agent_name!r} is not declared in policy", Tier.READ)
        target = (args or {}).get("agent_name")
        if set(args or {}) - {"agent_name"} or not isinstance(target, str):
            return deny("INVALID_ARGS", f"{TRANSFER_TOOL} takes exactly one string argument 'agent_name'", Tier.READ)
        if target == agent_name or target not in self.policy.agents:
            return deny("NOT_ALLOWLISTED", f"agent {agent_name!r} may not hand off to {target!r}", Tier.READ)
        return (Decision(True, "ALLOWED", "ok", Tier.READ, reentry),
                {"total": total, "per_tool": per_tool, "seen": seen})


class PolicyGatePlugin(BasePlugin):
    """ADK plugin enforcing ``PolicyGate`` for every tool call of every agent in the App."""

    def __init__(self, gate: PolicyGate, store: Store | None = None, name: str = "aegis_policy_gate") -> None:
        super().__init__(name=name)
        self.gate = gate
        self.store = store

    async def before_tool_callback(self, *, tool: Any, tool_args: dict[str, Any], tool_context: Any) -> dict | None:
        state = tool_context.state
        decision, new_budget = self.gate.evaluate(
            tool_name=tool.name,
            args=tool_args,
            agent_name=tool_context.agent_name,
            call_id=tool_context.function_call_id,
            budget=state.get(STATE_BUDGET) or {},
            tool_obj=tool,
        )
        state[STATE_BUDGET] = new_budget  # persisted in the session via the event's state delta
        await self._audit(decision, tool.name, tool_context)
        return None if decision.allowed else decision.response()

    async def _audit(self, decision: Decision, tool_name: str, tool_context: Any) -> None:
        if self.store is None:
            return
        if decision.allowed and decision.tier is Tier.READ:
            return  # READ calls are visible in session events; audit side effects and denials
        await asyncio.to_thread(
            self.store.append_audit,
            "policy.allowed" if decision.allowed else "policy.denied",
            actor=tool_context.agent_name or "unknown-agent",
            run_id=tool_context.state.get(STATE_RUN_ID),
            tool_name=tool_name,
            tier=str(decision.tier) if decision.tier else None,
            decision=decision.code,
            detail={"call_id": tool_context.function_call_id, "message": decision.message,
                    "reentry": decision.reentry},
        )
