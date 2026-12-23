"""Model request pacing shared by every worker on one store (limitation L9).

v1's ``RequestPacer`` spaces one process's model requests. With N workers that becomes N times
the rate a free-tier key allows. ``SharedRequestPacer`` keeps the same interface but reserves each
start time in the store (``DistributedStore.reserve_request_slot``, one short write transaction),
so all workers together start at most one request per ``interval`` per model.

The pacer is the plan and the client's 429 retry (aegis.live_model) is the backstop: if the store
cannot be reached the request goes ahead unpaced rather than failing the run.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from aegis.live_model import RequestPacer
from aegis.secret_scan import redact

if TYPE_CHECKING:
    from aegis.distributed.store import DistributedStore

log = logging.getLogger(__name__)
INTERVAL_ENV = "AEGIS_MIN_REQUEST_INTERVAL"


class SharedRequestPacer(RequestPacer):
    def __init__(self, store: DistributedStore, key: str, interval: float) -> None:
        super().__init__(interval)
        self.store, self.key = store, key

    async def wait(self) -> None:
        if self.interval <= 0:
            return
        try:
            pause = await asyncio.to_thread(self.store.reserve_request_slot, self.key, interval=self.interval)
        except Exception as exc:
            log.warning("shared pacing unavailable (%s); sending unpaced", redact(str(exc)))
            return
        if pause > 0:
            await asyncio.sleep(pause)


def interval_from_env(env: dict[str, str] | None = None) -> float:
    raw = (os.environ if env is None else env).get(INTERVAL_ENV, "").strip()
    if not raw:
        return 0.0
    value = float(raw)
    if value < 0:
        raise ValueError(f"{INTERVAL_ENV} must be >= 0")
    return value


def resolve_shared_model(store: DistributedStore, *, spec: str | None = None, env: dict[str, str] | None = None,
                         min_request_interval: float = 0.0) -> Callable[[str], Any]:
    """aegis.models.resolve_model, with live models paced through the store instead of per process."""
    from aegis.models import DEFAULT_MODEL, SCRIPTED_PREFIX, resolve_model

    env = dict(os.environ) if env is None else env
    factory = resolve_model(spec, env=env)  # validates credentials; scripted models need no pacing
    name = (spec or env.get("AEGIS_MODEL") or DEFAULT_MODEL).strip()
    if name.startswith(SCRIPTED_PREFIX) or min_request_interval <= 0:
        return factory
    from aegis.live_model import RetryingGemini

    pacer = SharedRequestPacer(store, f"model:{name}", min_request_interval)
    return lambda agent: RetryingGemini(model=name, pacer=pacer)
