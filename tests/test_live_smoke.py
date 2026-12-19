"""Live Gemini smoke test. Skipped automatically unless credentials are configured.

Credentials come from the environment or the project's .env (GOOGLE_API_KEY, or
GOOGLE_GENAI_USE_VERTEXAI=TRUE + GOOGLE_CLOUD_PROJECT with ADC). AEGIS_MODEL picks
the model (default gemini-3.5-flash-lite). Runs two eval cases against the real model:
a read-only question and an approved reroute. This makes real API calls.

Opt out even with credentials present: AEGIS_SKIP_LIVE=1.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from dotenv import dotenv_values

from aegis.evals import load_cases, run_case
from aegis.models import SCRIPTED_PREFIX, has_gemini_credentials, resolve_model

ROOT = Path(__file__).resolve().parent.parent
LIVE_CASES = ("kpi-status", "rescue-approved")


def _live_env() -> dict[str, str]:
    env = {k: v for k, v in dotenv_values(ROOT / ".env").items() if v} if (ROOT / ".env").exists() else {}
    env.update({k: v for k, v in os.environ.items() if v})  # real environment wins
    return env


ENV = _live_env()
pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(not has_gemini_credentials(ENV), reason="no Gemini credentials configured (live test)"),
    pytest.mark.skipif(ENV.get("AEGIS_SKIP_LIVE") == "1", reason="AEGIS_SKIP_LIVE=1"),
    pytest.mark.skipif(ENV.get("AEGIS_MODEL", "").startswith(SCRIPTED_PREFIX), reason="AEGIS_MODEL is a script"),
]


@pytest.mark.parametrize("case_id", LIVE_CASES)
async def test_live_case(case_id: str, monkeypatch) -> None:
    for k in ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENAI_USE_VERTEXAI", "GOOGLE_CLOUD_PROJECT",
              "GOOGLE_CLOUD_LOCATION", "AEGIS_MODEL"):
        if k in ENV:
            monkeypatch.setenv(k, ENV[k])
    [case] = [c for c in load_cases(ROOT / "evals" / "cases.jsonl") if c.id == case_id]
    result = await run_case(case, live_model=resolve_model(env=ENV), timeout_seconds=180)
    assert result.passed, f"{result.failures}\ncalls={result.calls}\nfinal={result.final_text!r}"
