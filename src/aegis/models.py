"""Model selection and a deterministic scripted model for offline tests.

``ScriptedLlm`` picks its next step from the request history alone (step index =
number of model turns already in the conversation), so a fresh process
resuming a crashed run continues the script correctly (docs/spike-hour0.md).
"""

from __future__ import annotations

import os
from pathlib import Path
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, field
from typing import Any

import yaml
from google.adk.models._capabilities import LlmCapabilities
from google.adk.models.base_llm import BaseLlm
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.genai import types


DEFAULT_MODEL = "gemini-3.5-flash-lite"  # used when AEGIS_MODEL is unset; 8/8 live evals passed on it (2026-12-19)


@dataclass(frozen=True)
class Call:
    """Script step: call a tool (or transfer, via name='transfer_to_agent')."""

    name: str
    args: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Say:
    """Script step: reply with text (ends the turn)."""

    text: str


Step = Call | Say | Callable[[LlmRequest], "Call | Say"]


def _model_turns(req: LlmRequest) -> int:
    return sum(1 for c in (req.contents or []) if c.role == "model")


class ScriptedLlm(BaseLlm):
    """Replays ``steps``; past the end it repeats ``Say(final_text)``."""

    model: str = "scripted-fake"
    steps: list[Any] = []
    final_text: str = "SCRIPT_EXHAUSTED"

    @property
    def capabilities(self) -> LlmCapabilities:
        return LlmCapabilities(output_schema_and_tools=False)

    async def generate_content_async(
        self, llm_request: LlmRequest, stream: bool = False
    ) -> AsyncGenerator[LlmResponse, None]:
        idx = _model_turns(llm_request)
        step = self.steps[idx] if idx < len(self.steps) else Say(self.final_text)
        if callable(step) and not isinstance(step, (Call, Say)):
            step = step(llm_request)
        if isinstance(step, Call):
            part = types.Part(function_call=types.FunctionCall(name=step.name, args=step.args))
        else:
            part = types.Part(text=step.text)
        yield LlmResponse(content=types.Content(role="model", parts=[part]))


# --------------------------------------------------------------------------
# Model selection (AEGIS_MODEL)
# --------------------------------------------------------------------------
SCRIPTED_PREFIX = "scripted:"


class ModelConfigError(ValueError):
    pass


def load_script(path: str | Path) -> dict[str, list[Call | Say]]:
    """Load a per-agent script file (YAML or JSON): ``{agent: [{call: name, args: {...}} | {say: text}, ...]}``."""
    path = Path(path)
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ModelConfigError(f"cannot read model script {path}: {exc}") from None
    return parse_script(data, str(path))


def parse_script(data: Any, source: str = "<script>") -> dict[str, list[Call | Say]]:
    if not isinstance(data, dict):
        raise ModelConfigError(f"{source}: expected a mapping of agent name -> steps")
    script: dict[str, list[Call | Say]] = {}
    for agent, steps in data.items():
        if not isinstance(steps, list):
            raise ModelConfigError(f"{source}: steps for {agent!r} must be a list")
        out: list[Call | Say] = []
        for i, step in enumerate(steps):
            if isinstance(step, dict) and set(step) <= {"call", "args"} and isinstance(step.get("call"), str):
                args = step.get("args") or {}
                if not isinstance(args, dict):
                    raise ModelConfigError(f"{source}: {agent}[{i}].args must be a mapping")
                out.append(Call(step["call"], args))
            elif isinstance(step, dict) and set(step) == {"say"} and isinstance(step["say"], str):
                out.append(Say(step["say"]))
            else:
                raise ModelConfigError(f"{source}: {agent}[{i}] must be {{call, args}} or {{say}}")
        script[str(agent)] = out
    return script


def has_gemini_credentials(env: dict[str, str] | None = None) -> bool:
    """True if google-genai can authenticate: an API key, or Vertex AI with a project (ADC)."""
    env = dict(os.environ) if env is None else env
    if env.get("GOOGLE_API_KEY") or env.get("GEMINI_API_KEY"):
        return True
    vertex = env.get("GOOGLE_GENAI_USE_VERTEXAI", "").strip().lower() in ("1", "true", "yes")
    return vertex and bool(env.get("GOOGLE_CLOUD_PROJECT"))


def resolve_model(spec: str | None = None, *, env: dict[str, str] | None = None,
                  min_request_interval: float = 0.0) -> Callable[[str], Any]:
    """Turn ``AEGIS_MODEL`` into a per-agent model factory.

    * ``scripted:<file>``: deterministic offline script (no LLM; for demos and tests).
    * anything else: a Gemini model name; credentials must be configured. The model
      retries 429 RESOURCE_EXHAUSTED with exponential backoff (aegis.live_model), and
      with ``min_request_interval`` > 0 all agents share one pacer that starts model
      requests at least that many seconds apart.
    """
    env = dict(os.environ) if env is None else env
    spec = (spec or env.get("AEGIS_MODEL") or DEFAULT_MODEL).strip()
    if spec.startswith(SCRIPTED_PREFIX):
        script = load_script(spec[len(SCRIPTED_PREFIX):])
        return lambda name: ScriptedLlm(steps=list(script.get(name, [])), final_text=f"[{name}] (script finished)")
    if not has_gemini_credentials(env):
        raise ModelConfigError(
            f"AEGIS_MODEL={spec!r} needs Gemini credentials: set GOOGLE_API_KEY in .env, or "
            "GOOGLE_GENAI_USE_VERTEXAI=TRUE with GOOGLE_CLOUD_PROJECT and `gcloud auth application-default login`. "
            "For an offline demo use AEGIS_MODEL=scripted:demo/rescue_script.yaml"
        )
    from aegis.live_model import RequestPacer, RetryingGemini

    pacer = RequestPacer(min_request_interval) if min_request_interval > 0 else None
    return lambda name: RetryingGemini(model=spec, pacer=pacer)


def describe_model(spec: str | None = None, env: dict[str, str] | None = None) -> str:
    env = dict(os.environ) if env is None else env
    spec = (spec or env.get("AEGIS_MODEL") or DEFAULT_MODEL).strip()
    return f"offline script {spec[len(SCRIPTED_PREFIX):]} (not an LLM)" if spec.startswith(SCRIPTED_PREFIX) else spec
