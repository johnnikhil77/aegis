"""The live Gemini client: retries rate limits (429) and overload (503) and can pace requests.

Free-tier Gemini keys are limited per minute (for example 15 requests per minute). A
multi-agent run makes several model calls in a few seconds, so bursts can hit the
limit, and a busy model answers 503 UNAVAILABLE ("high demand, try again later").
``RetryingGemini`` retries those two with exponential backoff and jitter, and waits
at least as long as the server's ``RetryInfo.retryDelay`` hint (capped). It does not
retry a per-day quota (waiting minutes cannot help) or any other error.

``RequestPacer`` spaces requests at least ``interval`` seconds apart across every
agent that shares it: ``aegis eval --live --delay 4`` keeps a run to at most 15 requests
per minute, so the retry is a backstop and not the plan.

Backoff sleeps happen inside the run, so they count towards the run timeout (S8)
and a cancelled run stops waiting at once.
"""

from __future__ import annotations

import asyncio
import logging
import random
import re
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from google.adk.models.google_llm import Gemini
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.genai.errors import APIError
from pydantic import Field

from aegis.logs import log_event

log = logging.getLogger(__name__)

RATE_LIMITED = 429  # RESOURCE_EXHAUSTED
OVERLOADED = 503  # UNAVAILABLE
RETRYABLE = frozenset({RATE_LIMITED, OVERLOADED})


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 6  # including the first request
    initial_delay: float = 2.0
    multiplier: float = 2.0
    max_delay: float = 60.0  # per wait; also caps the server's hint
    max_total_delay: float = 150.0  # all waits of one request together; well inside the 300 s run timeout
    jitter: float = 0.25  # +/- fraction of each wait, so parallel runs do not retry in lockstep

    def delay(self, attempt: int, server_hint: float | None, rng: random.Random) -> float:
        """Wait before retry number ``attempt`` (1 = the first retry)."""
        backoff = min(self.max_delay, self.initial_delay * self.multiplier ** (attempt - 1))
        backoff *= 1 + rng.uniform(-self.jitter, self.jitter)
        if server_hint is not None:
            backoff = max(backoff, min(server_hint, self.max_delay))
        return max(0.0, backoff)


class RequestPacer:
    """Starts requests at least ``interval`` seconds apart, across all agents that share it."""

    def __init__(self, interval: float, *, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
        if interval < 0:
            raise ValueError("interval must be >= 0")
        self.interval = interval
        self._clock, self._sleep = clock, sleep
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        if self.interval <= 0:
            return
        async with self._lock:
            pause = self._next - self._clock()
            if pause > 0:
                await self._sleep(pause)
            self._next = self._clock() + self.interval


def _error_details(exc: APIError) -> list[dict[str, Any]]:
    body = exc.details
    if isinstance(body, dict):
        body = body.get("error", body)
    details = body.get("details") if isinstance(body, dict) else None
    return [d for d in details if isinstance(d, dict)] if isinstance(details, list) else []


def retry_delay_hint(exc: APIError) -> float | None:
    """The server's ``google.rpc.RetryInfo.retryDelay`` in seconds, if it sent one."""
    for d in _error_details(exc):
        if str(d.get("@type", "")).endswith("RetryInfo"):
            m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)s\s*", str(d.get("retryDelay", "")))
            if m:
                return float(m.group(1))
    return None


def is_daily_quota(exc: APIError) -> bool:
    """True if the 429 is a per-day quota: retrying within this run cannot succeed."""
    for d in _error_details(exc):
        if str(d.get("@type", "")).endswith("QuotaFailure"):
            for v in d.get("violations") or []:
                if isinstance(v, dict) and "perday" in str(v.get("quotaId", "")).lower():
                    return True
    return False


class RetryingGemini(Gemini):
    """ADK's Gemini model with 429/503 retry (exponential backoff) and optional request pacing."""

    retry: RetryPolicy = Field(default_factory=RetryPolicy)
    pacer: RequestPacer | None = None
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep
    rng: random.Random = Field(default_factory=random.Random)

    async def generate_content_async(
        self, llm_request: LlmRequest, stream: bool = False
    ) -> AsyncGenerator[LlmResponse, None]:
        waited = 0.0
        attempt = 0
        while True:
            attempt += 1
            if self.pacer is not None:
                await self.pacer.wait()
            yielded = False
            try:
                async for response in super().generate_content_async(llm_request, stream):
                    yielded = True
                    yield response
                return
            except APIError as exc:
                if exc.code not in RETRYABLE or yielded or is_daily_quota(exc):
                    raise
                hint = retry_delay_hint(exc)
                pause = self.retry.delay(attempt, hint, self.rng)
                if attempt >= self.retry.max_attempts or waited + pause > self.retry.max_total_delay:
                    log_event("model.gave_up", logging.WARNING, model=self.model, code=exc.code, attempts=attempt,
                              waited_s=round(waited, 1))
                    raise
                log_event("model.retry", logging.WARNING, model=self.model, code=exc.code, attempt=attempt,
                          delay_s=round(pause, 2), server_hint_s=hint)
                waited += pause
                await self.sleep(pause)
