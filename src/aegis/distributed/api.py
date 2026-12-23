"""The v1 localhost API over a schema v2 database, plus ``GET /api/workers`` and
``POST /api/runs/{run_id}/cancel``.

``aegis.api.create_app`` is used unchanged (same hardening: loopback only, Host check, CSRF
header, no CORS). A ``Worker`` takes the place of v1's ``RunManager``; it has the same
``wake()`` and ``serve(stop, poll_seconds=...)`` methods.
"""

from __future__ import annotations

from dataclasses import asdict
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from aegis.api import check_bind_host, create_app
from aegis.distributed.runtime import DistributedRuntime
from aegis.distributed.worker import Worker

DEFAULT_STALE_AFTER = 15.0  # 3 x the default heartbeat interval


class CancelIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    cancelled_by: str = Field(default="local", min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_.@-]+$")


def worker_rows(runtime: DistributedRuntime, *, stale_after: float = DEFAULT_STALE_AFTER) -> list[dict[str, Any]]:
    live = {w.worker_id for w in runtime.store.live_workers(stale_after=stale_after)}
    return [{**asdict(w), "live": w.worker_id in live} for w in runtime.store.list_workers()]


def create_distributed_app(runtime: DistributedRuntime, worker: Worker | None = None, *, port: int | None = None,
                           run_worker_in_background: bool = True) -> FastAPI:
    app = create_app(runtime, worker, port=port, run_manager_in_background=run_worker_in_background)  # type: ignore[arg-type]

    @app.get("/api/workers")
    async def list_workers() -> list[dict[str, Any]]:
        return worker_rows(runtime)

    @app.post("/api/runs/{run_id}/cancel")
    async def cancel_run(run_id: str, body: CancelIn) -> dict[str, Any]:
        """QUEUED/AWAITING_APPROVAL: cancelled now. RUNNING: requested; the owner stops it at its
        next renewal (``cancel_requested`` is true until then). Terminal: 409."""
        from aegis.store import IllegalTransition, NotFound

        try:
            run = runtime.store.request_cancel(run_id, by=f"api:{body.cancelled_by}")
        except NotFound as exc:
            raise HTTPException(404, str(exc)) from None
        except IllegalTransition as exc:
            raise HTTPException(409, str(exc)) from None
        return {"run_id": run.run_id, "status": run.status, "cancel_requested": run.status == "RUNNING"}

    return app


async def serve_distributed(runtime: DistributedRuntime, worker: Worker, *, host: str = "127.0.0.1",
                            port: int = 8765) -> None:
    import uvicorn

    check_bind_host(host)
    app = create_distributed_app(runtime, worker, port=port)
    config = uvicorn.Config(app, host=host, port=port, log_level="info", proxy_headers=False,
                            server_header=False, date_header=False)
    await uvicorn.Server(config).serve()
