"""The API for Google Cloud, behind Identity-Aware Proxy (docs/v2/security-model.md, S9, S3, S12).

The localhost API (``aegis.api``) has no login and serves loopback only. This one is the opposite:
it listens on every interface and trusts nobody without proof. IAP signs who is calling in the
``x-goog-iap-jwt-assertion`` header; **every** request, also for the page and the health check, must
carry a valid signature for this service. So a mistake in the IAP or ingress settings locks people
out instead of letting them in.

* The recorded user is always the verified email address, never something from the request body.
* Only ``AEGIS_APPROVERS`` may decide approvals, and not for runs they submitted themselves unless
  ``AEGIS_SELF_APPROVAL=allow`` (for a one-person staging project).
* The process runs no worker, has no model key, and needs only the ``aegis_api`` database role.

    AEGIS_IAP_AUDIENCE   /projects/NUMBER/locations/REGION/services/NAME
    AEGIS_APPROVERS      comma-separated email addresses
"""

from __future__ import annotations

import asyncio
import json
import re
import secrets
import sqlite3
import threading
import time
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from typing import Any
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from aegis import __version__
from aegis.api import CSRF_HEADER, MAX_BODY_BYTES, UNSAFE_METHODS, TaskIn
from aegis.distributed.api import worker_rows
from aegis.distributed.runtime import DistributedRuntime
from aegis.logs import log_event
from aegis.store import ApprovalError, ApprovalStatus, IllegalTransition, NotFound, RunStatus

AUDIENCE_ENV, APPROVERS_ENV, SELF_APPROVAL_ENV = "AEGIS_IAP_AUDIENCE", "AEGIS_APPROVERS", "AEGIS_SELF_APPROVAL"
IAP_HEADER = "x-goog-iap-jwt-assertion"
IAP_ISSUER = "https://cloud.google.com/iap"
IAP_KEYS_URL = "https://www.gstatic.com/iap/verify/public_key"  # {key id: PEM}
KEYS_TTL = 12 * 3600.0
KEYS_RETRY = 60.0        # an unknown key id reloads the keys at most this often
SKEW = 30                # seconds, as Google recommends
MAX_LIFETIME = 600 + 2 * SKEW
FLUSH_TIMEOUT = 2.0      # Cloud Run may stop the CPU after the response: send wake-ups before it

_AUDIENCE = re.compile(r"/projects/\d+/locations/[a-z0-9-]+/services/[a-z][a-z0-9-]*")
_EMAIL = re.compile(r"[^\s@,:]{1,64}@[^\s@,:]{1,185}")


# ---- configuration -----------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class CloudApiConfig:
    audience: str
    approvers: frozenset[str]
    self_approval: bool = False


def cloud_api_config(env: Mapping[str, str]) -> CloudApiConfig:
    audience = env.get(AUDIENCE_ENV, "").strip()
    if not _AUDIENCE.fullmatch(audience):
        raise ValueError(f"set {AUDIENCE_ENV} to /projects/PROJECT_NUMBER/locations/REGION/services/SERVICE")
    approvers = frozenset(a.strip().lower() for a in env.get(APPROVERS_ENV, "").split(",") if a.strip())
    if not approvers or not all(_EMAIL.fullmatch(a) for a in approvers):
        raise ValueError(f"set {APPROVERS_ENV} to one or more email addresses, separated by commas")
    own = env.get(SELF_APPROVAL_ENV, "").strip().lower()
    if own not in ("", "refuse", "allow"):
        raise ValueError(f"{SELF_APPROVAL_ENV} must be 'allow' or 'refuse'")
    return CloudApiConfig(audience, approvers, own == "allow")


# ---- who is calling ----------------------------------------------------------------------
class IapError(Exception):
    """No valid proof of identity."""


class IapKeysUnavailable(Exception):
    """Google's public keys cannot be loaded, so nobody can be verified now."""


def fetch_iap_keys() -> dict[str, str]:
    with urllib.request.urlopen(IAP_KEYS_URL, timeout=10) as response:  # noqa: S310 - a constant https URL
        return dict(json.loads(response.read(1_000_000)))


class IapVerifier:
    def __init__(self, audience: str, *, fetch: Callable[[], Mapping[str, str]] = fetch_iap_keys,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.audience = audience
        self._fetch, self._clock = fetch, clock
        self._keys: dict[str, str] = {}
        self._loaded = self._tried = float("-inf")
        self._lock = threading.Lock()

    def email(self, token: str | None) -> str:
        """The caller's verified email address, in lower case."""
        from google.auth import exceptions, jwt

        if not token:
            raise IapError("no identity")
        try:
            header = jwt.decode_header(token)
            # Checked here: the library would take the algorithm from the token.
            if header.get("alg") != "ES256" or not isinstance(header.get("kid"), str):
                raise IapError("unexpected signature type")
            key = self._key(header["kid"])
            claims = jwt.decode(token, certs={header["kid"]: key}, audience=self.audience, clock_skew_in_seconds=SKEW)
        except (ValueError, TypeError, KeyError, AttributeError, exceptions.GoogleAuthError):
            raise IapError("invalid identity token") from None
        email = claims.get("email")
        if claims.get("iss") != IAP_ISSUER or claims["exp"] - claims["iat"] > MAX_LIFETIME:
            raise IapError("invalid identity token")
        if not isinstance(email, str) or not _EMAIL.fullmatch(email):
            raise IapError("the identity has no plain email address")
        return email.lower()

    def _key(self, kid: str) -> str:
        with self._lock:
            now = self._clock()
            stale = now - self._loaded > KEYS_TTL
            if (stale or kid not in self._keys) and now - self._tried > KEYS_RETRY:
                self._tried = now
                try:
                    self._keys, self._loaded = dict(self._fetch()), now
                except Exception as exc:  # noqa: BLE001 - keep using the keys we have
                    log_event("iap.keys_unavailable", 30, error=type(exc).__name__)
            if not self._keys:
                raise IapKeysUnavailable
            if kid not in self._keys:
                raise IapError("unknown signing key")
            return self._keys[kid]


# ---- the app -----------------------------------------------------------------------------
class ReasonIn(BaseModel):
    model_config = ConfigDict(extra="forbid")  # so a "decided_by" is refused, not silently ignored
    reason: str | None = Field(default=None, max_length=500)


class EmptyIn(BaseModel):
    model_config = ConfigDict(extra="forbid")


def create_cloud_app(runtime: DistributedRuntime, config: CloudApiConfig, verifier: IapVerifier) -> FastAPI:
    store = runtime.store
    app = FastAPI(title="AEGIS", version=__version__, docs_url=None, redoc_url=None, openapi_url=None)

    def deny(status: int, msg: str) -> JSONResponse:
        return JSONResponse({"detail": msg}, status_code=status)

    def refuse_unsafe(request: Request) -> JSONResponse | None:
        """A web page in the user's browser must not be able to use the user's IAP session."""
        if request.headers.get(CSRF_HEADER) != "1":
            return deny(403, f"missing {CSRF_HEADER}: 1 header")
        if request.headers.get("sec-fetch-site", "same-origin") not in ("same-origin", "none"):
            return deny(403, "cross-site request refused")
        origin = request.headers.get("origin")
        if origin is not None:
            o = urlsplit(origin)
            if o.scheme != "https" or not o.netloc or o.netloc.lower() != request.headers.get("host", "").lower():
                return deny(403, "cross-origin request refused")
        if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json":
            return deny(415, "send a JSON body (Content-Type: application/json)")
        length = request.headers.get("content-length")
        if length is None or not length.isdigit() or int(length) > MAX_BODY_BYTES:
            return deny(413, f"body must declare a Content-Length of at most {MAX_BODY_BYTES} bytes")
        return None

    @app.middleware("http")
    async def guard(request: Request, call_next):
        try:
            request.state.email = await asyncio.to_thread(verifier.email, request.headers.get(IAP_HEADER))
        except IapError as exc:
            log_event("api.unauthenticated", 30, reason=str(exc))
            return deny(401, "not authenticated")
        except IapKeysUnavailable:
            return deny(503, "cannot verify identities at the moment")
        response = refuse_unsafe(request) if request.method in UNSAFE_METHODS else None
        if response is None:
            response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers.setdefault("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
        return response

    @app.exception_handler(sqlite3.OperationalError)  # also PostgreSQL's (aegis.distributed.pgsql)
    async def database_down(request: Request, exc: sqlite3.OperationalError) -> JSONResponse:
        log_event("api.database_unavailable", 40, error=type(exc).__name__)
        return deny(503, "the database is not available")

    def actor(request: Request) -> str:
        return f"iap:{request.state.email}"

    def sent() -> None:
        store.wakeups.flush(FLUSH_TIMEOUT)

    # Plain functions: FastAPI runs them in threads, so a slow query does not block other requests.
    @app.get("/", response_class=HTMLResponse)
    def page() -> HTMLResponse:
        nonce = secrets.token_urlsafe(16)
        csp = (f"default-src 'none'; script-src 'nonce-{nonce}'; style-src 'nonce-{nonce}'; connect-src 'self'; "
               "base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
        return HTMLResponse(PAGE.replace("{{nonce}}", nonce), headers={"Content-Security-Policy": csp})

    @app.get("/api/health")
    def health() -> dict[str, Any]:
        return {"ok": True, "version": __version__, "schema": store.schema_version()}

    @app.get("/api/me")
    def me(request: Request) -> dict[str, Any]:
        return {"email": request.state.email, "approver": request.state.email in config.approvers}

    @app.get("/api/runs")
    def list_runs(status: RunStatus | None = None, limit: int = 50) -> list[dict[str, Any]]:
        return [asdict(r) for r in store.list_runs(status, limit=max(1, min(limit, 500)))]

    @app.post("/api/runs", status_code=202)
    def submit(body: TaskIn, request: Request) -> dict[str, Any]:
        run = runtime.submit(body.task, user_id=actor(request))
        sent()
        return {"run_id": run.run_id, "status": run.status}

    @app.get("/api/runs/{run_id}")
    def show_run(run_id: str) -> dict[str, Any]:
        from aegis.cli import run_detail

        try:
            return run_detail(store, run_id)
        except NotFound as exc:
            raise HTTPException(404, str(exc)) from None

    @app.post("/api/runs/{run_id}/cancel")
    def cancel_run(run_id: str, body: EmptyIn, request: Request) -> dict[str, Any]:
        try:
            run = store.request_cancel(run_id, by=actor(request))
        except NotFound as exc:
            raise HTTPException(404, str(exc)) from None
        except IllegalTransition as exc:
            raise HTTPException(409, str(exc)) from None
        return {"run_id": run.run_id, "status": run.status, "cancel_requested": run.status == "RUNNING"}

    @app.get("/api/approvals")
    def list_approvals(status: ApprovalStatus | None = ApprovalStatus.PENDING) -> list[dict[str, Any]]:
        store.expire_stale_approvals()
        return [asdict(a) for a in store.list_approvals(status=status)]

    def decide(approval_id: str, body: ReasonIn, request: Request, approve: bool) -> dict[str, Any]:
        def refuse(why: str) -> HTTPException:
            log_event("approval.refused", 30, approval_id=approval_id, by=actor(request), reason=why)
            return HTTPException(403, why)

        if request.state.email not in config.approvers:
            raise refuse("you are not an approver")
        try:
            run = store.get_run(store.get_approval(approval_id).run_id)
            # Refusing one's own run is harmless; approving it defeats the second pair of eyes.
            if approve and not config.self_approval and run.user_id == actor(request):
                raise refuse("someone else must approve a run you submitted")
            a = runtime.decide(approval_id, approve=approve, decided_by=actor(request), reason=body.reason)
        except NotFound as exc:
            raise HTTPException(404, str(exc)) from None
        except ApprovalError as exc:
            sent()  # an expired approval still releases its run (as a "no")
            raise HTTPException(409, str(exc)) from None
        sent()
        return {"approval_id": a.approval_id, "status": a.status, "run_id": a.run_id}

    @app.post("/api/approvals/{approval_id}/approve")
    def approve(approval_id: str, body: ReasonIn, request: Request) -> dict[str, Any]:
        return decide(approval_id, body, request, True)

    @app.post("/api/approvals/{approval_id}/deny")
    def deny_approval(approval_id: str, body: ReasonIn, request: Request) -> dict[str, Any]:
        return decide(approval_id, body, request, False)

    @app.get("/api/workers")
    def list_workers() -> list[dict[str, Any]]:
        return worker_rows(runtime)

    return app


def open_api_runtime(**kwargs: Any) -> DistributedRuntime:
    """A runtime for a process that never runs an agent: it needs no model credentials."""
    from aegis.distributed.runtime import open_distributed_runtime
    from aegis.models import ScriptedLlm

    return open_distributed_runtime(model=lambda name: ScriptedLlm(steps=[], final_text=""), **kwargs)


async def serve_cloud(runtime: DistributedRuntime, config: CloudApiConfig, *, port: int) -> None:
    import uvicorn

    app = create_cloud_app(runtime, config, IapVerifier(config.audience))
    # log_config=None: uvicorn's messages go through AEGIS's logging. Cloud Run logs requests itself.
    await uvicorn.Server(uvicorn.Config(
        app, host="0.0.0.0", port=port, proxy_headers=False, server_header=False, log_config=None,  # noqa: S104
        access_log=False, timeout_graceful_shutdown=5)).serve()


# Everything from the server is inserted with textContent, never as HTML: task texts, tool arguments
# and results are untrusted.
PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>AEGIS</title>
<style nonce="{{nonce}}">
:root { color-scheme: light dark; }
body { font: 15px/1.5 system-ui, sans-serif; max-width: 62rem; margin: 2rem auto; padding: 0 1rem; }
h2 { font-size: 1.1rem; margin-top: 2rem; }
textarea, input { width: 100%; box-sizing: border-box; font: inherit; padding: .5rem; }
button { font: inherit; padding: .4rem .9rem; margin: .5rem .5rem 0 0; cursor: pointer; }
.item { border: 1px solid #8886; border-radius: 6px; padding: .8rem 1rem; margin: .6rem 0; }
.muted { opacity: .7; }
pre { white-space: pre-wrap; overflow-wrap: anywhere; margin: .4rem 0; }
#message { min-height: 1.5rem; font-weight: 600; }
</style></head><body>
<h1>AEGIS</h1><p id="who" class="muted"></p><p id="message" role="status"></p>
<h2>Waiting for a decision</h2><div id="approvals"></div>
<h2>New task</h2><label for="task">What should be done?</label>
<textarea id="task" rows="3" maxlength="2000"></textarea><button id="submit">Submit</button>
<h2>Recent runs</h2><div id="runs"></div>
<script nonce="{{nonce}}">
const $ = id => document.getElementById(id);
const el = (tag, text, cls) => { const e = document.createElement(tag); e.textContent = text ?? "";
  if (cls) e.className = cls; return e; };
const say = text => { $("message").textContent = text; };
async function call(path, body) {
  const options = body === undefined ? {} : { method: "POST", body: JSON.stringify(body),
    headers: { "Content-Type": "application/json", "X-AEGIS-Request": "1" } };
  let r;
  try { r = await fetch(path, options); } catch { throw new Error("No answer. Reload the page to sign in again."); }
  if (r.status === 401) throw new Error("Your session ended. Reload the page to sign in again.");
  const data = await r.json();
  if (!r.ok) throw new Error(typeof data.detail === "string" ? data.detail : "The request was refused.");
  return data;
}
let approver = false;
async function decide(a, verb, reason) {
  try { await call(`/api/approvals/${encodeURIComponent(a.approval_id)}/${verb}`, { reason: reason || null });
    say(verb === "approve" ? "Approved." : "Denied."); await refresh(); } catch (e) { say(e.message); }
}
function approvalItem(a, run) {
  const box = el("div", "", "item");
  box.append(el("strong", a.tool_name), el("pre", JSON.stringify(a.args, null, 2)));
  if (run) box.append(el("div", `For this task, submitted by ${run.user_id}:`), el("pre", run.task));
  box.append(el("div", `Run ${a.run_id}. Expires ${new Date(a.expires_at).toLocaleString()}.`, "muted"));
  if (approver) {
    const reason = el("input"); reason.placeholder = "Reason (optional)"; reason.maxLength = 500;
    reason.setAttribute("aria-label", "Reason (optional)");
    const yes = el("button", "Approve"), no = el("button", "Deny");
    yes.onclick = () => decide(a, "approve", reason.value);
    no.onclick = () => decide(a, "deny", reason.value);
    box.append(reason, yes, no);
  }
  return box;
}
function runItem(r) {
  const box = el("div", "", "item");
  box.append(el("strong", r.status), el("pre", r.task), el("div", `${r.run_id}, ${r.user_id}`, "muted"));
  if (r.result_text) box.append(el("pre", r.result_text));
  if (r.error) box.append(el("pre", r.error));
  return box;
}
let shown = null;
async function refresh() {
  const [approvals, parked, runs] = await Promise.all([
    call("/api/approvals"), call("/api/runs?status=AWAITING_APPROVAL&limit=500"), call("/api/runs?limit=20")]);
  const ids = approvals.map(a => a.approval_id).join();
  if (ids !== shown) {  // otherwise leave the buttons alone: someone may be about to click one
    shown = ids;
    const byId = new Map(parked.map(r => [r.run_id, r]));
    $("approvals").replaceChildren(...(approvals.length ? approvals.map(a => approvalItem(a, byId.get(a.run_id)))
                                                        : [el("p", "Nothing is waiting.", "muted")]));
  }
  $("runs").replaceChildren(...(runs.length ? runs.map(runItem) : [el("p", "No runs yet.", "muted")]));
}
$("submit").onclick = async () => {
  const task = $("task").value.trim();
  if (!task) { say("Describe the task first."); return; }
  try { const r = await call("/api/runs", { task }); $("task").value = ""; say(`Submitted ${r.run_id}.`); await refresh(); }
  catch (e) { say(e.message); }
};
(async () => {
  try { const me = await call("/api/me"); approver = me.approver;
    $("who").textContent = `Signed in as ${me.email}${approver ? ", an approver" : ""}.`; await refresh(); }
  catch (e) { say(e.message); }
  setInterval(() => { const a = document.activeElement;  // not while someone is typing a reason
    if (!(a && a.tagName === "INPUT")) refresh().catch(e => say(e.message)); }, 10000);
})();
</script></body></html>
"""
