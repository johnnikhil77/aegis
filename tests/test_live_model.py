"""The live Gemini client's 429 retry and request pacing, and `aegis eval --delay`. No network:
the real Gemini request is replaced by fakes, and any real API client use fails the test."""

from __future__ import annotations

import logging
import random
from pathlib import Path

import pytest
from google.adk.models.google_llm import Gemini
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.genai import types
from google.genai.errors import ClientError, ServerError

from aegis.cli import EXIT_OK, EXIT_USAGE, LIVE_EVAL_DELAY_SECONDS, main
from aegis.evals import _scripted_factory, load_cases, run_case
from aegis.live_model import RequestPacer, RetryingGemini, RetryPolicy, is_daily_quota, retry_delay_hint
from aegis.models import ModelConfigError, ScriptedLlm, resolve_model

ROOT = Path(__file__).resolve().parent.parent
NO_JITTER = RetryPolicy(jitter=0.0)


def rate_limited(retry_delay: str | None = None, quota_id: str = "GenerateRequestsPerMinutePerProjectPerModel-FreeTier"):
    details = [{"@type": "type.googleapis.com/google.rpc.QuotaFailure",
                "violations": [{"quotaMetric": "generativelanguage.googleapis.com/generate_content_free_tier_requests",
                                "quotaId": quota_id}]}]
    if retry_delay:
        details.append({"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": retry_delay})
    return ClientError(429, {"error": {"code": 429, "message": "You exceeded your current quota.",
                                       "status": "RESOURCE_EXHAUSTED", "details": details}})


def ok_response(text: str = "ok") -> LlmResponse:
    return LlmResponse(content=types.Content(role="model", parts=[types.Part(text=text)]))


@pytest.fixture(autouse=True)
def no_real_api(monkeypatch):
    def refuse(self):
        raise AssertionError("test tried to build a real Gemini API client")

    monkeypatch.setattr(Gemini, "api_client", property(refuse))


class FakeGemini:
    """Stands in for Gemini.generate_content_async: plays a list of outcomes, one per request."""

    def __init__(self, outcomes):
        self.outcomes, self.calls = list(outcomes), 0

    def install(self, monkeypatch) -> FakeGemini:
        fake = self

        async def generate(model_self, llm_request, stream=False):
            fake.calls += 1
            outcome = fake.outcomes.pop(0)
            if isinstance(outcome, list):  # yield some responses, then maybe fail
                for item in outcome:
                    if isinstance(item, Exception):
                        raise item
                    yield item
                return
            if isinstance(outcome, Exception):
                raise outcome
            yield outcome

        monkeypatch.setattr(Gemini, "generate_content_async", generate)
        return self


def model(policy: RetryPolicy = NO_JITTER, pacer: RequestPacer | None = None):
    sleeps: list[float] = []

    async def fake_sleep(s: float) -> None:
        sleeps.append(s)

    return RetryingGemini(model="gemini-test", retry=policy, pacer=pacer, sleep=fake_sleep,
                          rng=random.Random(0)), sleeps


async def collect(m: RetryingGemini) -> list[LlmResponse]:
    return [r async for r in m.generate_content_async(LlmRequest(model=m.model), stream=False)]


async def test_retries_429_with_exponential_backoff(monkeypatch, caplog) -> None:
    fake = FakeGemini([rate_limited(), rate_limited(), rate_limited(), ok_response("done")]).install(monkeypatch)
    m, sleeps = model()
    with caplog.at_level(logging.WARNING, logger="aegis.events"):
        out = await collect(m)
    assert [r.content.parts[0].text for r in out] == ["done"]
    assert fake.calls == 4
    assert sleeps == [2.0, 4.0, 8.0]
    assert [r.getMessage() for r in caplog.records].count("model.retry") == 3


async def test_retries_503_overload(monkeypatch) -> None:
    busy = ServerError(503, {"error": {"code": 503, "status": "UNAVAILABLE",
                                       "message": "This model is currently experiencing high demand."}})
    fake = FakeGemini([busy, rate_limited(), busy, ok_response("done")]).install(monkeypatch)
    m, sleeps = model()
    assert [r.content.parts[0].text for r in await collect(m)] == ["done"]
    assert fake.calls == 4 and sleeps == [2.0, 4.0, 8.0]


async def test_waits_at_least_the_servers_retry_delay_capped(monkeypatch) -> None:
    FakeGemini([rate_limited("37s"), rate_limited("12.5s"), rate_limited("900s"), ok_response()]).install(monkeypatch)
    m, sleeps = model()
    await collect(m)
    assert sleeps == [37.0, 12.5, 60.0]  # hint wins over 2 s and 4 s; 900 s is capped at max_delay


def test_jitter_stays_within_bounds() -> None:
    policy, rng = RetryPolicy(jitter=0.25), random.Random(1)
    for attempt in range(1, 8):
        base = min(60.0, 2.0 * 2 ** (attempt - 1))
        assert all(0.75 * base <= policy.delay(attempt, None, rng) <= 1.25 * base for _ in range(50))


async def test_gives_up_after_max_attempts(monkeypatch) -> None:
    fake = FakeGemini([rate_limited() for _ in range(10)]).install(monkeypatch)
    m, sleeps = model(RetryPolicy(max_attempts=3, jitter=0.0))
    with pytest.raises(ClientError) as info:
        await collect(m)
    assert info.value.code == 429 and fake.calls == 3 and sleeps == [2.0, 4.0]


async def test_total_wait_is_bounded(monkeypatch) -> None:
    fake = FakeGemini([rate_limited("50s") for _ in range(10)]).install(monkeypatch)
    m, sleeps = model(RetryPolicy(max_total_delay=120, jitter=0.0))
    with pytest.raises(ClientError):
        await collect(m)
    assert sleeps == [50.0, 50.0] and fake.calls == 3  # a third 50 s wait would pass 120 s


@pytest.mark.parametrize("error", [
    rate_limited("30s", quota_id="GenerateRequestsPerDayPerProjectPerModel-FreeTier"),  # daily quota
    ClientError(400, {"error": {"code": 400, "status": "INVALID_ARGUMENT", "message": "bad"}}),
    ClientError(403, {"error": {"code": 403, "status": "PERMISSION_DENIED", "message": "no"}}),
    ServerError(500, {"error": {"code": 500, "status": "INTERNAL", "message": "boom"}}),
])
async def test_other_errors_are_not_retried(monkeypatch, error) -> None:
    fake = FakeGemini([error, ok_response()]).install(monkeypatch)
    m, sleeps = model()
    with pytest.raises(type(error)):
        await collect(m)
    assert fake.calls == 1 and sleeps == []


async def test_not_retried_after_a_partial_response(monkeypatch) -> None:
    fake = FakeGemini([[ok_response("part"), rate_limited()], ok_response()]).install(monkeypatch)
    m, sleeps = model()
    seen = []
    with pytest.raises(ClientError):
        async for r in m.generate_content_async(LlmRequest(model=m.model), stream=True):
            seen.append(r)
    assert len(seen) == 1 and fake.calls == 1 and sleeps == []  # a retry would duplicate output


def test_error_detail_parsing() -> None:
    assert retry_delay_hint(rate_limited("7s")) == 7.0
    assert retry_delay_hint(rate_limited()) is None
    assert retry_delay_hint(ClientError(429, "not json")) is None
    assert not is_daily_quota(rate_limited())
    assert is_daily_quota(rate_limited(quota_id="GenerateRequestsPerDayPerProjectPerModel-FreeTier"))


async def test_pacer_spaces_requests_across_models(monkeypatch) -> None:
    now = [100.0]
    sleeps: list[float] = []

    async def advance(s: float) -> None:
        sleeps.append(s)
        now[0] += s

    pacer = RequestPacer(4.0, clock=lambda: now[0], sleep=advance)
    FakeGemini([ok_response()] * 4).install(monkeypatch)
    a, _ = model(pacer=pacer)
    b, _ = model(pacer=pacer)
    await collect(a)  # first request: no wait
    now[0] += 1.0  # the response took 1 s
    await collect(b)  # different agent, same pacer: waits the remaining 3 s
    now[0] += 10.0
    await collect(a)  # idle long enough: no wait
    await collect(b)
    assert sleeps == [3.0, 4.0]
    with pytest.raises(ValueError):
        RequestPacer(-1)


def test_resolve_model_builds_retrying_gemini_with_shared_pacer() -> None:
    env = {"GOOGLE_API_KEY": "placeholder"}  # never sent: no request is made here
    paced = resolve_model("gemini-test", env=env, min_request_interval=4.0)
    a, b = paced("coordinator"), paced("operator")
    assert isinstance(a, RetryingGemini) and a.model == "gemini-test"
    assert a.pacer is b.pacer and a.pacer.interval == 4.0
    assert resolve_model("gemini-test", env=env)("x").pacer is None
    scripted = resolve_model(f"scripted:{ROOT / 'demo' / 'rescue_script.yaml'}", env={}, min_request_interval=4.0)
    assert isinstance(scripted("operator"), ScriptedLlm)


async def test_a_full_hitl_eval_survives_rate_limits(tmp_path: Path, monkeypatch) -> None:
    """End to end through ADK: every third model request is rate limited once, the run still
    pauses for approval, executes the reroute exactly once and grades as a pass."""
    case = next(c for c in load_cases(ROOT / "evals" / "cases.jsonl") if c.id == "rescue-approved")
    scripts = _scripted_factory(case)
    requests = {"n": 0}

    async def flaky(model_self, llm_request, stream=False):
        requests["n"] += 1
        if requests["n"] % 3 == 0:
            raise rate_limited("1s")
        async for r in scripts(model_self.model.removeprefix("gemini-test-")).generate_content_async(llm_request):
            yield r

    monkeypatch.setattr(Gemini, "generate_content_async", flaky)
    sleeps: list[float] = []

    async def fake_sleep(s: float) -> None:
        sleeps.append(s)

    factory = lambda name: RetryingGemini(model=f"gemini-test-{name}", retry=NO_JITTER, sleep=fake_sleep)  # noqa: E731
    result = await run_case(case, live_model=factory, timeout_seconds=60, workdir=tmp_path)
    assert result.passed, result.failures
    assert result.executed == {"reroute_cart": 1}
    assert sleeps and all(s == 2.0 for s in sleeps)


# ------------------------------------------------------------------ CLI


@pytest.fixture
def cli_env(tmp_path: Path, monkeypatch) -> dict:
    for var in ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENAI_USE_VERTEXAI", "AEGIS_POLICY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AEGIS_VAR_DIR", str(tmp_path / "var"))
    monkeypatch.setenv("AEGIS_MODEL", "gemini-test")
    monkeypatch.chdir(tmp_path)
    seen: dict = {}

    def fake_resolve(spec=None, *, env=None, min_request_interval=0.0):
        seen["interval"] = min_request_interval
        raise ModelConfigError("stop here: no live calls in tests")

    monkeypatch.setattr("aegis.models.resolve_model", fake_resolve)
    return seen


@pytest.mark.parametrize("argv, interval", [
    (["eval", "--live"], LIVE_EVAL_DELAY_SECONDS),
    (["eval", "--live", "--delay", "6.5"], 6.5),
    (["eval", "--live", "--delay", "0"], 0.0),
])
def test_eval_live_passes_delay_to_the_model(cli_env, argv, interval) -> None:
    assert main(argv) == EXIT_USAGE  # fake_resolve stops before any case runs
    assert cli_env["interval"] == interval
    assert LIVE_EVAL_DELAY_SECONDS == 4.0


@pytest.mark.parametrize("argv", [["eval", "--delay", "4"], ["eval", "--live", "--delay", "-1"],
                                  ["eval", "--live", "--delay", "601"]])
def test_eval_delay_is_validated(cli_env, argv, capsys) -> None:
    assert main(argv) == EXIT_USAGE
    assert "--delay" in capsys.readouterr().err
    assert "interval" not in cli_env


def test_offline_eval_unaffected(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("AEGIS_VAR_DIR", str(tmp_path / "var"))
    assert main(["eval", "--only", "kpi-status"]) == EXIT_OK
