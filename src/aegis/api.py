"""Localhost HTTP API (security invariant S9). Same operations as the CLI.

Hardening (the opposite of references/project-05-adk-mcp-app/entrypoint.sh:41-42, D7):

* binds to a loopback address only; ``serve`` refuses anything else;
* Host header must name a loopback host (and the served port), against DNS rebinding;
* state-changing requests (POST) must: send ``X-AEGIS-Request: 1`` and a JSON body,
  come from the same origin if the browser says where they come from (Origin,
  Sec-Fetch-Site), so a web page in the user's browser can't drive the API;
* no CORS headers at all, no interactive docs or OpenAPI page;
* request bodies are small, strict pydantic models.

There is no login: anyone who can open a loopback connection on this machine can
use the API, exactly as they could run the CLI. Don't expose it with a proxy.
"""

from __future__ import annotations

import asyncio
import ipaddress
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from aegis import __version__
from aegis.runner import RunManager
from aegis.runtime import AegisRuntime
from aegis.store import ApprovalError, ApprovalStatus, NotFound, RunStatus

CSRF_HEADER = "x-aegis-request"
MAX_BODY_BYTES = 16 * 1024
UNSAFE_METHODS = {"POST", "PUT", "PATCH", "DELETE"}


def is_loopback_host(host: str) -> bool:
    host = host.strip("[]").lower()
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _split_host(value: str) -> tuple[str, int | None]:
    parts = urlsplit(f"//{value}")
    try:
        return (parts.hostname or ""), parts.port
    except ValueError:
        return "", None


class TaskIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task: str = Field(min_length=1, max_length=2000)


class DecisionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: str | None = Field(default=None, max_length=500)
    decided_by: str = Field(default="local-api-user", min_length=1, max_length=64, pattern=r"^[\w.@:-]+$")


def create_app(runtime: AegisRuntime, manager: RunManager | None = None, *, port: int | None = None,
               run_manager_in_background: bool = True) -> FastAPI:
    """``port``: if given, Host/Origin must use it too. ``manager``: processes runs in the background."""
    store = runtime.store

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        stop = asyncio.Event()
        task = None
        if manager is not None and run_manager_in_background:
            task = asyncio.create_task(manager.serve(stop, poll_seconds=1.0))
        try:
            yield
        finally:
            stop.set()
            if task is not None:
                await task

    app = FastAPI(title="AEGIS", version=__version__, docs_url=None, redoc_url=None, openapi_url=None,
                  lifespan=lifespan)

    def deny(status: int, msg: str) -> JSONResponse:
        return JSONResponse({"detail": msg}, status_code=status)

    @app.middleware("http")
    async def localhost_guard(request: Request, call_next):
        host, host_port = _split_host(request.headers.get("host", ""))
        if not is_loopback_host(host) or (port is not None and host_port not in (port, None)):
            return deny(421, "Host header must name this machine's loopback address")
        if request.method in UNSAFE_METHODS:
            if request.headers.get(CSRF_HEADER) != "1":
                return deny(403, f"missing {CSRF_HEADER}: 1 header")
            if request.headers.get("sec-fetch-site", "same-origin") not in ("same-origin", "none"):
                return deny(403, "cross-site request refused")
            origin = request.headers.get("origin")
            if origin is not None:
                o = urlsplit(origin)
                try:
                    o_port = o.port
                except ValueError:
                    o_port = -1
                if o.scheme not in ("http", "https") or not is_loopback_host(o.hostname or "") or \
                        (port is not None and o_port != port):
                    return deny(403, "cross-origin request refused")
            ctype = request.headers.get("content-type", "").split(";")[0].strip().lower()
            if ctype != "application/json":
                return deny(415, "send a JSON body (Content-Type: application/json)")
            length = request.headers.get("content-length")
            if length is None or not length.isdigit() or int(length) > MAX_BODY_BYTES:
                return deny(413, f"body must declare a Content-Length of at most {MAX_BODY_BYTES} bytes")
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Cache-Control"] = "no-store"
        return response

    def wake() -> None:
        if manager is not None:
            manager.wake()

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        return {"ok": True, "version": __version__}

    @app.get("/api/runs")
    async def list_runs(status: RunStatus | None = None, limit: int = 50) -> list[dict[str, Any]]:
        from dataclasses import asdict

        return [asdict(r) for r in store.list_runs(status, limit=max(1, min(limit, 500)))]

    @app.post("/api/runs", status_code=202)
    async def submit(body: TaskIn) -> dict[str, Any]:
        run = runtime.submit(body.task, user_id="api:local")
        wake()
        return {"run_id": run.run_id, "status": run.status}

    @app.get("/api/runs/{run_id}")
    async def show_run(run_id: str) -> dict[str, Any]:
        from aegis.cli import run_detail

        try:
            return run_detail(store, run_id)
        except NotFound as exc:
            raise HTTPException(404, str(exc)) from None

    @app.get("/api/approvals")
    async def list_approvals(status: ApprovalStatus | None = ApprovalStatus.PENDING) -> list[dict[str, Any]]:
        from dataclasses import asdict

        store.expire_stale_approvals()
        return [asdict(a) for a in store.list_approvals(status=status)]

    async def _decide(approval_id: str, body: DecisionIn, approve: bool) -> dict[str, Any]:
        try:
            a = runtime.decide(approval_id, approve=approve, decided_by=f"api:{body.decided_by}", reason=body.reason)
        except NotFound as exc:
            raise HTTPException(404, str(exc)) from None
        except ApprovalError as exc:
            wake()  # an expired approval still releases its run (as a "no")
            raise HTTPException(409, str(exc)) from None
        wake()
        return {"approval_id": a.approval_id, "status": a.status, "run_id": a.run_id}

    @app.post("/api/approvals/{approval_id}/approve")
    async def approve(approval_id: str, body: DecisionIn) -> dict[str, Any]:
        return await _decide(approval_id, body, True)

    @app.post("/api/approvals/{approval_id}/deny")
    async def deny_approval(approval_id: str, body: DecisionIn) -> dict[str, Any]:
        return await _decide(approval_id, body, False)

    @app.get("/api/audit/verify")
    async def verify() -> dict[str, Any]:
        ok, bad = store.verify_audit_chain()
        return {"ok": ok, "first_bad_seq": bad}

    return app


def check_bind_host(host: str) -> None:
    if not is_loopback_host(host):
        raise ValueError(f"refusing to bind to {host!r}: the AEGIS API serves loopback addresses only")


async def serve(runtime: AegisRuntime, manager: RunManager, *, host: str = "127.0.0.1", port: int = 8765) -> None:
    import uvicorn

    check_bind_host(host)
    app = create_app(runtime, manager, port=port)
    config = uvicorn.Config(app, host=host, port=port, log_level="info", proxy_headers=False,
                            server_header=False, date_header=False)
    await uvicorn.Server(config).serve()
