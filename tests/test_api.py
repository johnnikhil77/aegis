"""Hour 8:30: localhost API (S9): loopback only, DNS-rebinding and CSRF defences, same operations as the CLI."""

from __future__ import annotations

import asyncio
import socket
import time
from pathlib import Path

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

from aegis import api as api_mod
from aegis.api import check_bind_host, create_app
from aegis.runner import RunManager, RunnerLimits
from aegis.tools.demo_ops import OPEN, RESCUED
from harness import CART, Harness, rescue_scripts

PORT = 8765
BASE = f"http://127.0.0.1:{PORT}"
OK_HEADERS = {"X-AEGIS-Request": "1"}


@pytest.fixture
def h(tmp_path: Path) -> Harness:
    return Harness(tmp_path, rescue_scripts())


@pytest.fixture
def client(h: Harness):
    mgr = RunManager(h.rt, RunnerLimits(2, 60))
    with TestClient(create_app(h.rt, mgr, port=PORT), base_url=BASE) as c:
        yield c


def wait_for(client: TestClient, run_id: str, status: str, timeout: float = 20) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        detail = client.get(f"/api/runs/{run_id}").json()
        if detail["run"]["status"] == status:
            return detail
        time.sleep(0.05)
    raise AssertionError(f"{run_id} never reached {status}: {detail['run']['status']}")


# ---------------------------------------------------------------- operations
def test_approve_flow_over_http(client: TestClient, h: Harness) -> None:
    r = client.post("/api/runs", json={"task": f"Rescue {CART}"}, headers=OK_HEADERS)
    assert r.status_code == 202
    run_id = r.json()["run_id"]
    wait_for(client, run_id, "AWAITING_APPROVAL")

    [apr] = client.get("/api/approvals").json()
    assert (apr["tool_name"], apr["args"], apr["run_id"]) == ("reroute_cart", {"cart_id": CART}, run_id)
    assert h.cart_status() == OPEN

    r = client.post(f"/api/approvals/{apr['approval_id']}/approve", json={"reason": "ok", "decided_by": "alice"},
                    headers=OK_HEADERS)
    assert r.status_code == 200 and r.json()["status"] == "APPROVED"
    detail = wait_for(client, run_id, "SUCCEEDED")
    assert detail["run"]["result_text"] == "Coordinator: cart rescued."
    assert h.cart_status() == RESCUED and len(h.interventions()) == 1
    assert any(e["event_type"] == "approval.approved" and e["actor"] == "api:alice" for e in detail["audit"])

    again = client.post(f"/api/approvals/{apr['approval_id']}/approve", json={}, headers=OK_HEADERS)
    assert again.status_code == 409
    assert client.get("/api/audit/verify").json() == {"ok": True, "first_bad_seq": None}
    assert [r["run_id"] for r in client.get("/api/runs").json()] == [run_id]


def test_deny_over_http(client: TestClient, h: Harness) -> None:
    run_id = client.post("/api/runs", json={"task": "Rescue"}, headers=OK_HEADERS).json()["run_id"]
    wait_for(client, run_id, "AWAITING_APPROVAL")
    [apr] = client.get("/api/approvals").json()
    assert client.post(f"/api/approvals/{apr['approval_id']}/deny", json={}, headers=OK_HEADERS).status_code == 200
    wait_for(client, run_id, "SUCCEEDED")
    assert h.cart_status() == OPEN and h.interventions() == []


def test_not_found_and_validation(client: TestClient) -> None:
    assert client.get("/api/runs/run-nope").status_code == 404
    assert client.post("/api/approvals/apr-nope/approve", json={}, headers=OK_HEADERS).status_code == 404
    assert client.post("/api/runs", json={"task": ""}, headers=OK_HEADERS).status_code == 422
    assert client.post("/api/runs", json={"task": "x" * 2001}, headers=OK_HEADERS).status_code == 422
    assert client.post("/api/runs", json={"task": "x", "admin": True}, headers=OK_HEADERS).status_code == 422
    r = client.post("/api/approvals/apr-x/approve", json={"decided_by": "bob; rm -rf /"}, headers=OK_HEADERS)
    assert r.status_code == 422


# ---------------------------------------------------------------- S9 defences
@pytest.mark.parametrize("host", ["evil.example", "192.168.1.20", f"127.0.0.1:{PORT + 1}", "localhost.evil.example",
                                  "127.0.0.1.nip.io", ""])
def test_rebinding_hosts_refused(client: TestClient, host: str) -> None:
    assert client.get("/api/health", headers={"Host": host}).status_code == 421


@pytest.mark.parametrize("host", [f"127.0.0.1:{PORT}", f"localhost:{PORT}", f"[::1]:{PORT}", "127.0.0.1"])
def test_loopback_hosts_accepted(client: TestClient, host: str) -> None:
    assert client.get("/api/health", headers={"Host": host}).json()["ok"] is True


@pytest.mark.parametrize(
    "headers, expected",
    [
        ({}, 403),  # no custom header: a plain HTML form or simple fetch can't add it
        ({**OK_HEADERS, "Origin": "https://evil.example"}, 403),
        ({**OK_HEADERS, "Origin": f"http://127.0.0.1:{PORT + 1}"}, 403),  # another local app
        ({**OK_HEADERS, "Origin": "null"}, 403),
        ({**OK_HEADERS, "Sec-Fetch-Site": "cross-site"}, 403),
        ({**OK_HEADERS, "Sec-Fetch-Site": "same-site"}, 403),
        ({**OK_HEADERS, "Origin": f"http://localhost:{PORT}", "Sec-Fetch-Site": "same-origin"}, 202),
    ],
)
def test_csrf_and_origin(client: TestClient, h: Harness, headers: dict, expected: int) -> None:
    r = client.post("/api/runs", json={"task": "status"}, headers=headers)
    assert r.status_code == expected, r.text
    if expected != 202:
        assert h.store.list_runs() == []  # nothing was created


def test_form_posts_and_huge_bodies_refused(client: TestClient, h: Harness) -> None:
    r = client.post("/api/runs", data={"task": "x"}, headers=OK_HEADERS)
    assert r.status_code == 415
    r = client.post("/api/runs", content=b'{"task": "' + b"x" * 20000 + b'"}',
                    headers={**OK_HEADERS, "Content-Type": "application/json"})
    assert r.status_code == 413
    assert h.store.list_runs() == []


def test_no_cors_and_no_docs(client: TestClient) -> None:
    pre = client.options("/api/runs", headers={"Origin": "https://evil.example",
                                               "Access-Control-Request-Method": "POST",
                                               "Access-Control-Request-Headers": "x-aegis-request,content-type"})
    assert "access-control-allow-origin" not in pre.headers
    get = client.get("/api/runs", headers={"Origin": "https://evil.example"})
    assert "access-control-allow-origin" not in get.headers
    assert get.headers["x-content-type-options"] == "nosniff" and get.headers["cache-control"] == "no-store"
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(path).status_code == 404


@pytest.mark.parametrize("host", ["0.0.0.0", "::", "192.168.1.5", "example.com", "127.0.0.1.nip.io"])
def test_bind_refuses_non_loopback(host: str) -> None:
    with pytest.raises(ValueError, match="loopback"):
        check_bind_host(host)


@pytest.mark.parametrize("host", ["127.0.0.1", "127.0.0.2", "::1", "localhost"])
def test_bind_accepts_loopback(host: str) -> None:
    check_bind_host(host)


async def test_serve_passes_safe_settings_to_uvicorn(h: Harness, monkeypatch) -> None:
    seen = {}

    async def fake_serve(self, sockets=None):
        seen["config"] = self.config

    monkeypatch.setattr(uvicorn.Server, "serve", fake_serve)
    await api_mod.serve(h.rt, RunManager(h.rt, RunnerLimits(1, 10)), host="127.0.0.1", port=PORT)
    cfg = seen["config"]
    assert (cfg.host, cfg.port, cfg.proxy_headers) == ("127.0.0.1", PORT, False)
    with pytest.raises(ValueError):
        await api_mod.serve(h.rt, RunManager(h.rt, RunnerLimits(1, 10)), host="0.0.0.0", port=PORT)


async def test_real_socket_is_loopback_only(h: Harness) -> None:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(create_app(h.rt, None, port=port), host="127.0.0.1", port=port,
                                           log_level="warning"))
    task = asyncio.create_task(server.serve())
    try:
        for _ in range(100):
            if server.started:
                break
            await asyncio.sleep(0.05)
        bound = [sock.getsockname()[0] for srv in server.servers for sock in srv.sockets]
        assert bound and all(addr.startswith("127.") for addr in bound)
        async with httpx.AsyncClient() as c:
            assert (await c.get(f"http://127.0.0.1:{port}/api/health")).status_code == 200
            assert (await c.get(f"http://127.0.0.1:{port}/api/health", headers={"Host": "evil.example"})).status_code == 421
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 10)
