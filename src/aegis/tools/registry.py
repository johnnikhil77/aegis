"""Tool registry: the only way a Python function becomes an AEGIS tool.

A tool is a plain (sync or async) function decorated with ``@tool(tier=...)``.
Registration fails closed:

* every parameter must have a type annotation (no ``*args`` / ``**kwargs``);
* the function must have a docstring (it becomes the model-facing description);
* the name must be a safe identifier and not on the forbidden list;
* the defining module must pass the no-exec source scan (``aegis.guard``).

Each tool gets a pydantic model, built from its signature, that validates
arguments before execution. The parameter ``tool_context`` (ADK injects it)
is excluded from the schema.

Risk tiers use MCP annotation vocabulary
(``readOnlyHint`` / ``destructiveHint`` / ``idempotentHint``; see
references/project-05-adk-mcp-app/toolbox/tools.template.yaml:99-101, 362-365).
"""

from __future__ import annotations

import inspect
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, get_type_hints

from google.adk.tools import FunctionTool
from pydantic import BaseModel, ConfigDict, ValidationError, create_model

from aegis import guard

TOOL_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{1,63}$")
ADK_INJECTED_PARAMS = frozenset({"tool_context"})


class Tier(StrEnum):
    READ = "READ"  # no side effects
    WRITE = "WRITE"  # reversible side effects, audited
    SENSITIVE = "SENSITIVE"  # human approval required, audited, idempotent

    @property
    def rank(self) -> int:
        return _TIER_RANK[self]

    @classmethod
    def max(cls, *tiers: Tier) -> Tier:
        return max(tiers, key=lambda t: t.rank)


_TIER_RANK = {Tier.READ: 0, Tier.WRITE: 1, Tier.SENSITIVE: 2}


class ToolRegistrationError(ValueError):
    pass


class ArgsValidationError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class ToolMeta:
    tier: Tier
    idempotent: bool
    destructive: bool | None


def tool(*, tier: Tier | str, idempotent: bool = False, destructive: bool | None = None) -> Callable:
    """Mark a function as an AEGIS tool. Registration happens in ``ToolRegistry.register``."""
    meta = ToolMeta(tier=Tier(tier), idempotent=idempotent, destructive=destructive)

    def decorate(func: Callable) -> Callable:
        func.__aegis_tool__ = meta  # type: ignore[attr-defined]
        return func

    return decorate


@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    func: Callable[..., Any]
    tier: Tier
    description: str
    args_model: type[BaseModel]
    read_only_hint: bool
    destructive_hint: bool
    idempotent_hint: bool
    wants_tool_context: bool

    def validate_args(self, args: dict[str, Any] | None) -> dict[str, Any]:
        try:
            model = self.args_model.model_validate(args or {})
        except ValidationError as exc:
            problems = "; ".join(
                f"{'.'.join(str(p) for p in e['loc']) or '<args>'}: {e['msg']}" for e in exc.errors()
            )
            raise ArgsValidationError(f"invalid arguments for {self.name}: {problems}") from None
        return model.model_dump()

    @property
    def annotations(self) -> dict[str, bool]:
        return {
            "readOnlyHint": self.read_only_hint,
            "destructiveHint": self.destructive_hint,
            "idempotentHint": self.idempotent_hint,
        }


def _build_args_model(func: Callable, name: str) -> tuple[type[BaseModel], bool]:
    sig = inspect.signature(func)
    try:
        hints = get_type_hints(func, include_extras=True)
    except Exception as exc:  # unresolved forward refs etc.
        raise ToolRegistrationError(f"{name}: cannot resolve type hints ({exc})") from exc
    fields: dict[str, Any] = {}
    wants_ctx = False
    for pname, param in sig.parameters.items():
        if pname in ADK_INJECTED_PARAMS:
            wants_ctx = True
            continue
        if param.kind in (param.VAR_POSITIONAL, param.VAR_KEYWORD):
            raise ToolRegistrationError(f"{name}: *args/**kwargs are not allowed (parameter {pname!r})")
        if param.kind is param.POSITIONAL_ONLY:
            raise ToolRegistrationError(f"{name}: positional-only parameter {pname!r} is not allowed")
        if pname not in hints:
            raise ToolRegistrationError(f"{name}: parameter {pname!r} has no type annotation")
        default = ... if param.default is param.empty else param.default
        fields[pname] = (hints[pname], default)
    model = create_model(  # type: ignore[call-overload]
        f"{name}_args",
        __config__=ConfigDict(extra="forbid", strict=False),
        **fields,
    )
    return model, wants_ctx


class ToolRegistry:
    def __init__(self) -> None:
        self._specs: dict[str, ToolSpec] = {}

    def register(self, func: Callable[..., Any]) -> ToolSpec:
        meta: ToolMeta | None = getattr(func, "__aegis_tool__", None)
        if meta is None:
            raise ToolRegistrationError(f"{func!r} is not decorated with @tool(tier=...)")
        if not inspect.isfunction(func):
            raise ToolRegistrationError(f"{func!r}: only plain functions can be tools")
        name = func.__name__
        if not TOOL_NAME_RE.match(name):
            raise ToolRegistrationError(f"{name!r}: tool names must match {TOOL_NAME_RE.pattern}")
        if guard.is_forbidden_tool_name(name):
            raise ToolRegistrationError(f"{name!r} is a forbidden tool name (no shell/exec tools)")
        if name in self._specs:
            raise ToolRegistrationError(f"{name!r} is already registered")
        doc = inspect.getdoc(func)
        if not doc:
            raise ToolRegistrationError(f"{name}: a docstring is required (it is the model-facing description)")
        violations = guard.scan_callable_module(func)
        if violations:
            raise ToolRegistrationError(f"{name}: defining module fails the no-exec scan: {violations}")
        args_model, wants_ctx = _build_args_model(func, name)

        read_only = meta.tier is Tier.READ
        destructive = meta.destructive if meta.destructive is not None else meta.tier is Tier.SENSITIVE
        if read_only and destructive:
            raise ToolRegistrationError(f"{name}: a READ tool cannot be destructive")
        spec = ToolSpec(
            name=name,
            func=func,
            tier=meta.tier,
            description=doc,
            args_model=args_model,
            read_only_hint=read_only,
            destructive_hint=destructive,
            idempotent_hint=meta.idempotent or read_only,
            wants_tool_context=wants_ctx,
        )
        self._specs[name] = spec
        return spec

    def register_all(self, funcs: Iterable[Callable[..., Any]]) -> list[ToolSpec]:
        return [self.register(f) for f in funcs]

    def get(self, name: str) -> ToolSpec | None:
        return self._specs.get(name)

    def __contains__(self, name: object) -> bool:
        return name in self._specs

    def names(self) -> list[str]:
        return sorted(self._specs)

    def specs(self) -> list[ToolSpec]:
        return [self._specs[n] for n in self.names()]

    def build_adk_tool(self, name: str, *, tier: Tier | None = None) -> FunctionTool:
        """Wrap a registered tool for ADK. SENSITIVE (effective tier) => require_confirmation."""
        spec = self._specs.get(name)
        if spec is None:
            raise KeyError(f"tool {name!r} is not registered")
        effective = Tier.max(spec.tier, tier) if tier else spec.tier
        return FunctionTool(spec.func, require_confirmation=effective is Tier.SENSITIVE)
