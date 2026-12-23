"""Phase 7, local part: what the cloud deployment needs from the code. No test contacts Google."""

from __future__ import annotations

import json
import logging
import re
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pgtest
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi.testclient import TestClient
from google.auth import crypt, jwt
from harness_v2 import V2Harness, note_scripts, rescue_scripts

from aegis.cli import EXIT_OK, EXIT_USAGE, main
from aegis.distributed import cloud_api as ca
from aegis.distributed.audit import FileAnchorSink, LogAnchorSink
from aegis.logs import close_jsonl_logging
from aegis.secret_scan import redact
from aegis.store import ApprovalStatus, RunStatus

AUDIENCE = "/projects/123456789/locations/us-central1/services/aegis-api"
DEPLOY = Path(__file__).resolve().parents[2] / "deploy"


# ---- signing like IAP --------------------------------------------------------------------
class Iap:
    def __init__(self, kid: str = "k1") -> None:
        self.kid, self.key = kid, ec.generate_private_key(ec.SECP256R1())

    def pem(self) -> str:
        return self.key.public_key().public_bytes(serialization.Encoding.PEM,
                                                  serialization.PublicFormat.SubjectPublicKeyInfo).decode()

    def private_pem(self) -> str:
        return self.key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                      serialization.NoEncryption()).decode()

    def token(self, email: Any = "ana@example.com", **claims: Any) -> str:
        now = int(time.time())
        payload = {"iss": ca.IAP_ISSUER, "aud": AUDIENCE, "iat": now, "exp": now + 600, "sub": "s1", "email": email,
                   **claims}
        signer = crypt.EsSigner.from_string(self.private_pem(), self.kid)
        return jwt.encode(signer, {k: v for k, v in payload.items() if v is not None}).decode()


@pytest.fixture(scope="module")
def iap() -> Iap:
    return Iap()


def verifier(iap: Iap) -> ca.IapVerifier:
    return ca.IapVerifier(AUDIENCE, fetch=lambda: {iap.kid: iap.pem()})


# ---- identity ----------------------------------------------------------------------------
@pytest.mark.sqlite_only(reason="no database")
def test_a_signed_identity_is_accepted(iap: Iap) -> None:
    assert verifier(iap).email(iap.token("Ana@Example.com")) == "ana@example.com"


@pytest.mark.sqlite_only(reason="no database")
@pytest.mark.parametrize("claims", [
    {"aud": AUDIENCE.replace("aegis-api", "other")}, {"aud": None}, {"iss": "https://accounts.google.com"}, {"iss": None},
    {"exp": int(time.time()) - 60, "iat": int(time.time()) - 600}, {"iat": int(time.time()) + 300},
    {"exp": int(time.time()) + 86400}, {"exp": None}, {"email": None}, {"email": ""}, {"email": 7},
    {"email": "accounts.google.com:ana@example.com"}, {"email": "a@b.c,boss@example.com"}])
def test_other_claims_are_refused(iap: Iap, claims: dict[str, Any]) -> None:
    email = claims.pop("email", "ana@example.com")
    with pytest.raises(ca.IapError):
        verifier(iap).email(iap.token(email, **claims))


@pytest.mark.sqlite_only(reason="no database")
def test_forged_tokens_are_refused(iap: Iap) -> None:
    v, good = verifier(iap), iap.token()
    head, body, signature = good.split(".")
    other_body = iap.token("boss@example.com").split(".")[1]
    forged = [None, "", "x", "a.b.c", f"{head}.{other_body}.{signature}", f"{head}.{body}.", Iap().token()]  # same kid, other key
    import base64
    import hmac

    def b64(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

    for alg in ("none", "HS256", "RS256", None):  # the token must not choose how it is checked
        header = b64(json.dumps({"alg": alg, "kid": iap.kid, "typ": "JWT"}).encode())
        mac = hmac.new(iap.pem().encode(), f"{header}.{body}".encode(), "sha256").digest()
        forged += [f"{header}.{body}.{b64(mac)}", f"{header}.{body}."]
    for token in forged:
        with pytest.raises(ca.IapError):
            v.email(token)
    assert v.email(good) == "ana@example.com"


@pytest.mark.sqlite_only(reason="no database")
def test_only_iaps_signature_type_is_accepted() -> None:
    """A correct RS256 signature, by a key we trust: refused all the same."""
    from cryptography.hazmat.primitives.asymmetric import rsa

    signer = Iap()
    signer.key = rsa.generate_private_key(65537, 2048)  # type: ignore[assignment]
    now = int(time.time())
    token = jwt.encode(crypt.RSASigner.from_string(signer.private_pem(), "k1"),
                       {"iss": ca.IAP_ISSUER, "aud": AUDIENCE, "iat": now, "exp": now + 600, "email": "ana@example.com"}).decode()
    assert jwt.decode(token, certs={"k1": signer.pem()}, audience=AUDIENCE)["email"] == "ana@example.com"
    with pytest.raises(ca.IapError, match="signature type"):
        verifier(signer).email(token)


@pytest.mark.sqlite_only(reason="no database")
def test_keys_are_cached_and_rotate(iap: Iap) -> None:
    now, new, calls = [0.0], Iap("k2"), []
    served: dict[str, Any] = {"keys": {iap.kid: iap.pem()}}

    def fetch() -> dict[str, str]:
        calls.append(now[0])
        if isinstance(served["keys"], Exception):
            raise served["keys"]
        return served["keys"]

    v = ca.IapVerifier(AUDIENCE, fetch=fetch, clock=lambda: now[0])
    for _ in range(3):
        v.email(iap.token())
    assert calls == [0.0]
    for _ in range(3):  # tokens with made-up key ids must not make us hammer Google
        with pytest.raises(ca.IapError):
            v.email(new.token())
    assert calls == [0.0]
    served["keys"], now[0] = {iap.kid: iap.pem(), "k2": new.pem()}, 61.0
    assert v.email(new.token()) == "ana@example.com" and calls == [0.0, 61.0]
    served["keys"], now[0] = OSError("down"), 61.0 + ca.KEYS_TTL + 1  # stale: reload fails, the old keys still work
    assert v.email(new.token()) == "ana@example.com" and len(calls) == 3
    with pytest.raises(ca.IapKeysUnavailable):
        ca.IapVerifier(AUDIENCE, fetch=fetch, clock=lambda: 0.0).email(iap.token())


@pytest.mark.sqlite_only(reason="no database")
def test_cloud_api_configuration() -> None:
    env = {ca.AUDIENCE_ENV: AUDIENCE, ca.APPROVERS_ENV: " Boss@example.com, cfo@example.com "}
    assert ca.cloud_api_config(env) == ca.CloudApiConfig(AUDIENCE, frozenset({"boss@example.com", "cfo@example.com"}))
    assert ca.cloud_api_config({**env, ca.SELF_APPROVAL_ENV: "allow"}).self_approval
    for bad in ({ca.AUDIENCE_ENV: ""}, {ca.AUDIENCE_ENV: "https://aegis.example.com"}, {ca.APPROVERS_ENV: ""},
                {ca.APPROVERS_ENV: "everyone"}, {ca.APPROVERS_ENV: "*@example.com, x"}, {ca.SELF_APPROVAL_ENV: "yes"}):
        with pytest.raises(ValueError):
            ca.cloud_api_config({**env, **bad})


# ---- the API -----------------------------------------------------------------------------
class Api:
    def __init__(self, h: V2Harness, iap: Iap, **config: Any) -> None:
        self.h, self.iap = h, iap
        cfg = ca.CloudApiConfig(AUDIENCE, frozenset({"boss@example.com"}), **config)
        self.client = TestClient(ca.create_cloud_app(h.fresh_process(), cfg, verifier(iap)),
                                 base_url="https://aegis.example.run.app", raise_server_exceptions=False)

    def get(self, path: str, email: str = "ana@example.com", **kw: Any) -> Any:
        return self.client.get(path, headers={ca.IAP_HEADER: self.iap.token(email)}, **kw)

    def post(self, path: str, body: Any, email: str = "ana@example.com", **headers: str) -> Any:
        return self.client.post(path, json=body, headers={ca.IAP_HEADER: self.iap.token(email), "x-aegis-request": "1", **headers})


@pytest.fixture
def api(tmp_path: Path, iap: Iap) -> Api:
    return Api(V2Harness(tmp_path, note_scripts()), iap)


def test_nothing_is_served_without_an_identity(api: Api, iap: Iap) -> None:
    routes = [(m, r.path) for r in api.client.app.routes for m in r.methods]  # type: ignore[attr-defined]
    assert len(routes) == 11
    bad = Iap().token("boss@example.com")
    plain = {"x-goog-authenticated-user-email": "accounts.google.com:boss@example.com"}  # unsigned: never trusted
    for method, path in routes + [("GET", "/nope"), ("OPTIONS", "/api/runs")]:
        for headers in ({}, plain, {ca.IAP_HEADER: bad}, {"authorization": f"Bearer {iap.token()}"}):
            r = api.client.request(method, path.replace("{", "").replace("}", ""), headers=headers)
            assert r.status_code == 401, (method, path)
            assert method == "HEAD" or r.json() == {"detail": "not authenticated"}
    assert api.h.store.list_runs() == []


def test_the_recorded_user_is_the_verified_one(api: Api) -> None:
    r = api.post("/api/runs", {"task": "note"}, email="Ana@example.com")
    assert r.status_code == 202
    run = api.h.store.get_run(r.json()["run_id"])
    assert run.user_id == "iap:ana@example.com" and run.status is RunStatus.QUEUED
    assert api.post("/api/runs", {"task": "note", "user_id": "x"}).status_code == 422
    assert api.post(f"/api/runs/{run.run_id}/cancel", {"cancelled_by": "x"}).status_code == 422
    assert api.post(f"/api/runs/{run.run_id}/cancel", {}, email="bo@example.com").json()["status"] == "CANCELLED"
    actors = {e.actor for e in api.h.store.list_audit(run_id=run.run_id) if e.event_type.startswith("run.cancel")}
    assert actors == {"iap:bo@example.com"}
    assert api.post(f"/api/runs/{run.run_id}/cancel", {}).status_code == 409
    assert api.post("/api/runs/run-none/cancel", {}).status_code == 404 and api.get("/api/runs/run-none").status_code == 404
    assert api.get("/api/me").json() == {"email": "ana@example.com", "approver": False}


@pytest.mark.parametrize(("headers", "status"), [
    ({"x-aegis-request": "0"}, 403), ({"sec-fetch-site": "cross-site"}, 403), ({"origin": "https://evil.example"}, 403),
    ({"origin": "http://aegis.example.run.app"}, 403), ({"origin": "null"}, 403), ({"content-type": "text/plain"}, 415),
    ({"content-length": "99999"}, 413), ({"origin": "https://aegis.example.run.app", "sec-fetch-site": "same-origin"}, 202)])
def test_other_sites_cannot_use_a_session(api: Api, headers: dict[str, str], status: int) -> None:
    assert api.post("/api/runs", {"task": "note"}, **headers).status_code == status
    assert len(api.h.store.list_runs()) == (status == 202)


def park(api: Api, user: str) -> tuple[str, str]:
    """A run submitted by ``user`` that waits for an approval."""
    store = api.h.store
    run = store.create_run("intervene", user_id=user).run_id
    api.h.drain()
    assert store.get_run(run).status is RunStatus.AWAITING_APPROVAL
    return run, store.list_approvals(status=ApprovalStatus.PENDING, run_id=run)[0].approval_id


@pytest.fixture
def approval_api(tmp_path: Path, iap: Iap):
    def make(**config: Any) -> Api:
        return Api(V2Harness(tmp_path, rescue_scripts()), iap, **config)
    return make


def test_only_another_approver_can_approve(approval_api) -> None:
    api = approval_api()
    run, approval = park(api, "iap:ana@example.com")
    path = f"/api/approvals/{approval}/approve"
    for verb in ("approve", "deny"):  # bo did not submit the run, so only the list of approvers stops them
        refused = api.post(f"/api/approvals/{approval}/{verb}", {}, email="bo@example.com")
        assert refused.status_code == 403 and "not an approver" in refused.json()["detail"]
    assert api.post(path, {"decided_by": "boss@example.com"}, email="boss@example.com").status_code == 422
    assert api.h.store.get_approval(approval).status is ApprovalStatus.PENDING
    assert [a["approval_id"] for a in api.get("/api/approvals").json()] == [approval]
    r = api.post(path, {"reason": "fine"}, email="Boss@example.com")
    assert r.status_code == 200 and r.json()["run_id"] == run
    decided = api.h.store.get_approval(approval)
    assert (decided.status, decided.decided_by, decided.reason) == (ApprovalStatus.APPROVED, "iap:boss@example.com", "fine")
    assert api.post(path, {}, email="boss@example.com").status_code == 409
    assert api.h.store.get_run(run).status is RunStatus.QUEUED  # released for the workers


def test_nobody_approves_their_own_run(approval_api) -> None:
    api = approval_api()
    run, approval = park(api, "iap:boss@example.com")
    r = api.post(f"/api/approvals/{approval}/approve", {}, email="boss@example.com")
    assert r.status_code == 403 and "someone else" in r.json()["detail"]
    assert api.h.store.get_approval(approval).status is ApprovalStatus.PENDING
    assert api.post(f"/api/approvals/{approval}/deny", {}, email="boss@example.com").json()["status"] == "DENIED"


def test_self_approval_can_be_allowed(approval_api) -> None:
    api = approval_api(self_approval=True)
    run, approval = park(api, "iap:boss@example.com")
    assert api.post(f"/api/approvals/{approval}/approve", {}, email="boss@example.com").status_code == 200


def test_wakeups_are_sent_before_the_answer(api: Api, monkeypatch) -> None:
    """Cloud Run may stop the CPU once the response is out."""
    order: list[str] = []
    from aegis.distributed import wakeups

    monkeypatch.setattr(wakeups.StoreWakeupBus, "publish", lambda self, run_id: order.append("publish"))
    monkeypatch.setattr(wakeups.StoreWakeupBus, "flush", lambda self, timeout=5.0: order.append(f"flush {timeout}") or True)
    assert api.post("/api/runs", {"task": "note"}).status_code == 202
    assert order == ["publish", f"flush {ca.FLUSH_TIMEOUT}"]


def test_the_page_allows_no_foreign_code(api: Api) -> None:
    first, second = api.get("/"), api.get("/")
    nonces = [re.search(r"script-src 'nonce-([^']+)'", r.headers["content-security-policy"]).group(1) for r in (first, second)]
    assert nonces[0] != nonces[1] and first.text.count(nonces[0]) == 2 and "{{nonce}}" not in first.text
    assert "default-src 'none'" in first.headers["content-security-policy"]
    assert "unsafe" not in first.headers["content-security-policy"]
    assert not re.search(r"innerHTML|outerHTML|insertAdjacentHTML|document\.write|\son\w+=\"|https?://", first.text)


def test_a_database_failure_is_a_plain_503(api: Api, monkeypatch) -> None:
    import sqlite3

    from aegis.distributed.store import DistributedStore

    def broken(self: Any, *a: Any, **kw: Any) -> None:
        raise sqlite3.OperationalError("connection to server at 10.0.0.1 failed")

    monkeypatch.setattr(DistributedStore, "list_runs", broken)
    r = api.get("/api/runs")
    assert r.status_code == 503 and "10.0.0.1" not in r.text


def test_the_api_needs_no_model_key(tmp_path: Path, monkeypatch) -> None:
    h = V2Harness(tmp_path, note_scripts())
    for name in ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENAI_USE_VERTEXAI", "AEGIS_MODEL"):
        monkeypatch.delenv(name, raising=False)
    rt = ca.open_api_runtime(var_dir=tmp_path, store=h.store)
    assert rt.submit("note").status is RunStatus.QUEUED


# ---- roles and logins --------------------------------------------------------------------
@pytest.fixture
def owner(tmp_path: Path, monkeypatch):
    """The database owner's CLI, and the environment variables that hold the other logins' URLs."""
    h = V2Harness(tmp_path, note_scripts())
    base, tag, urls = pgtest.url_for(tmp_path / "aegis.db"), uuid.uuid4().hex[:8], {}
    host = base.rsplit("@", 1)[1]
    for kind in ("api", "worker", "readonly"):
        password = f"p@ss/{uuid.uuid4().hex}"  # needs quoting in a URL
        urls[kind] = f"postgresql://aegis_t_{kind}_{tag}:{quote(password, safe='')}@{host}"
        monkeypatch.setenv(f"T_{kind.upper()}_URL", urls[kind])
    monkeypatch.setenv("AEGIS_DATABASE_URL", base)
    yield h, urls, ["db", "init", "--roles", *(a for k in urls for a in ("--login", f"{k}=T_{k.upper()}_URL"))]
    for kind in urls:
        name = f"aegis_t_{kind}_{tag}"
        pgtest.admin_execute(f"DO $$ BEGIN IF EXISTS (SELECT FROM pg_roles WHERE rolname = '{name}') THEN "
                             f"DROP ROLE {name}; END IF; END $$")


@pytest.mark.postgres_only
def test_logins_come_from_their_urls(owner, capsys, monkeypatch) -> None:
    from aegis.distributed.pgsql import PgPermissionError
    from aegis.distributed.pgstore import PostgresStore

    h, urls, init = owner
    for _ in range(2):  # safe to repeat
        assert main(init) == EXIT_OK
    out = capsys.readouterr().out
    assert "aegis_t_api_" in out and not any(u.split(":")[2].split("@")[0] in out for u in urls.values())
    stores = {k: PostgresStore(u, create=False) for k, u in urls.items()}
    try:
        run = stores["api"].create_run("note").run_id
        with pytest.raises(PgPermissionError):
            stores["readonly"].create_run("note")
        with pytest.raises(PgPermissionError):
            stores["api"].claim(run, "w", lease_ttl=30)
        assert stores["worker"].claim(run, "w", lease_ttl=30) is not None
    finally:
        for s in stores.values():
            s.close()


@pytest.fixture
def cloud_sql_owner(owner, monkeypatch):
    """Cloud SQL gives nobody a superuser: `postgres` there may only create roles and databases, and
    the database belongs to a group (cloudsqlsuperuser) that it is a member of."""
    h, urls, init = owner
    tag, database = uuid.uuid4().hex[:8], f"aegis_test_csql_{uuid.uuid4().hex[:8]}"
    group, login = f"aegis_t_csu_{tag}", f"aegis_t_owner_{tag}"
    pgtest.admin_execute(f"CREATE ROLE {group} NOLOGIN CREATEROLE CREATEDB")
    pgtest.admin_execute(f"CREATE ROLE {login} LOGIN CREATEROLE CREATEDB PASSWORD '{tag}' IN ROLE {group}")
    pgtest.admin_execute(f"CREATE DATABASE {database} OWNER {group}")
    # On a new server the owner creates the group roles itself. Here they exist: let it administer them.
    for role in ("aegis_api", "aegis_worker", "aegis_readonly"):
        pgtest.admin_execute(f"DO $$ BEGIN CREATE ROLE {role} NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        pgtest.admin_execute(f"GRANT {role} TO {login} WITH ADMIN OPTION, INHERIT FALSE, SET FALSE")
    host = urls["api"].rsplit("@", 1)[1].rsplit("/", 1)[0]
    monkeypatch.setenv("AEGIS_DATABASE_URL", f"postgresql://{login}:{tag}@{host}/{database}")
    logins = {k: f"{u.rsplit('/', 1)[0]}/{database}" for k, u in urls.items()}
    for kind, url in logins.items():
        monkeypatch.setenv(f"T_{kind.upper()}_URL", url)
    yield logins, init
    pgtest.admin_execute(f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
    for url in logins.values():  # made by this owner, which cannot be dropped before them
        pgtest.admin_execute(f"DROP ROLE IF EXISTS {url.split('//')[1].split(':')[0]}")
    pgtest.admin_execute(f"DROP ROLE {login}")
    pgtest.admin_execute(f"DROP ROLE {group}")


@pytest.mark.postgres_only
def test_set_up_without_a_superuser(cloud_sql_owner, capsys, monkeypatch) -> None:
    from aegis.distributed.pgsql import PgPermissionError
    from aegis.distributed.pgstore import PostgresStore

    logins, init = cloud_sql_owner
    for _ in range(2):  # the second time the logins exist and are altered
        assert main(init) == EXIT_OK, capsys.readouterr().err
    assert main(["seed"]) == EXIT_OK
    stores = {k: PostgresStore(u, create=False) for k, u in logins.items()}
    try:
        run = stores["api"].create_run("note").run_id
        with pytest.raises(PgPermissionError):
            stores["readonly"].create_run("note")
        assert stores["worker"].claim(run, "w", lease_ttl=30) is not None
    finally:
        for s in stores.values():
            s.close()


@pytest.mark.postgres_only
def test_a_login_can_change_its_role_and_password(owner, monkeypatch) -> None:
    from aegis.distributed.pgroles import install_login
    from aegis.distributed.pgstore import PostgresStore

    h, urls, init = owner
    assert main(init) == EXIT_OK
    new = re.sub(r":[^:@]+@", ":a-new-password-123456@", urls["worker"])
    install_login(h.store, "readonly", new)
    with h.store.read() as conn:
        name = new.split("//")[1].split(":")[0]
        roles = {r[0] for r in conn.execute("SELECT r.rolname FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid "
                                            "JOIN pg_roles u ON u.oid = m.member WHERE u.rolname = ?", (name,))}
    assert roles == {"aegis_readonly"}
    PostgresStore(new, create=False).close()
    with pytest.raises(Exception, match="password"):
        PostgresStore(urls["worker"], create=False)


@pytest.mark.postgres_only
@pytest.mark.parametrize("bad", ["postgresql://Admin:0123456789abcdef@h/d", "postgresql://aegis_worker:0123456789abcdef@h/d",
                                 "postgresql://worker1:short@h/d", "postgresql://:0123456789abcdef@h/d", "OWNER"])
def test_bad_logins_are_refused(owner, bad: str) -> None:
    from aegis.distributed.pgroles import install_login

    h, _, init = owner
    with pytest.raises(ValueError, match="owner's login" if bad == "OWNER" else "needs a"):
        install_login(h.store, "worker", h.store.url if bad == "OWNER" else bad)


@pytest.mark.postgres_only
@pytest.mark.parametrize("right", ["SUPERUSER", "CREATEROLE", "CREATEDB", "BYPASSRLS"])
def test_an_administrator_does_not_become_a_worker(owner, right: str) -> None:
    from aegis.distributed.pgroles import install_login

    h, urls, init = owner
    assert main(init) == EXIT_OK
    pgtest.admin_execute(f"ALTER ROLE {urls['worker'].split('//')[1].split(':')[0]} {right}")
    with pytest.raises(ValueError, match="administrator rights"):
        install_login(h.store, "worker", urls["worker"])


@pytest.mark.postgres_only
def test_login_options_are_checked(owner, capsys, monkeypatch) -> None:
    assert main(["db", "init", "--login", "api=T_API_URL"]) == EXIT_USAGE
    assert main(["db", "init", "--roles", "--login", "admin=T_API_URL"]) == EXIT_USAGE
    assert main(["db", "init", "--roles", "--login", "api=T_MISSING"]) == EXIT_USAGE
    assert "T_MISSING is not set" in capsys.readouterr().err


@pytest.mark.postgres_only
def test_the_api_works_with_only_the_api_role(owner, iap: Iap) -> None:
    from aegis.distributed.pgstore import PostgresStore
    from aegis.tools.demo_ops import DEMO_SCHEMA

    h, urls, init = owner
    assert main(init) == EXIT_OK
    store = PostgresStore(urls["api"], extra_schema=[DEMO_SCHEMA])
    try:
        rt = ca.open_api_runtime(var_dir=h.var, store=store)
        app = ca.create_cloud_app(rt, ca.CloudApiConfig(AUDIENCE, frozenset({"boss@example.com"})), verifier(iap))
        client = TestClient(app, base_url="https://aegis.example.run.app")
        client.headers.update({ca.IAP_HEADER: iap.token(), "x-aegis-request": "1"})
        run = client.post("/api/runs", json={"task": "note"}).json()["run_id"]
        for path in ("/api/health", "/api/runs", f"/api/runs/{run}", "/api/approvals", "/api/workers"):
            assert client.get(path).status_code == 200, path
        assert client.post(f"/api/runs/{run}/cancel", json={}).json()["status"] == "CANCELLED"
    finally:
        store.close()


# ---- Unix sockets (Cloud SQL on Cloud Run) -----------------------------------------------
@pytest.mark.postgres_only
def test_socket_urls() -> None:
    from aegis.distributed.pgsql import check_url, describe_url

    url = "postgresql://worker:s3cret-s3cret@/aegis?host=/cloudsql/proj:us-central1:aegis"
    assert check_url(url) == url
    assert describe_url(url) == "postgresql:/cloudsql/proj:us-central1:aegis/aegis"
    for bad in ("postgresql://u:p@/aegis", "postgresql://u:p@/aegis?host=relative", "postgresql://u:p@/?host=/x"):
        with pytest.raises(ValueError):
            check_url(bad)


# ---- logs --------------------------------------------------------------------------------
@pytest.mark.sqlite_only(reason="no database")
def test_database_passwords_are_masked() -> None:
    env = {"AEGIS_DATABASE_URL": "postgresql://u:s3cret%2Fvalue@h/d"}
    out = redact("tried s3cret%2Fvalue and s3cret/value", env)
    assert out == "tried [REDACTED:AEGIS_DATABASE_URL] and [REDACTED:AEGIS_DATABASE_URL]"
    assert redact("a short x", {"AEGIS_DATABASE_URL": "postgresql://u:x@h/d"}) == "a short x"
    assert redact("same", {"AEGIS_DATABASE_URL": "postgresql://[bad"}) == "same"


@pytest.fixture
def clean_logging():
    root, aegis = logging.getLogger(), logging.getLogger("aegis")
    before = root.handlers[:], root.level, aegis.level
    yield
    close_jsonl_logging()
    root.handlers[:], level, aegis_level = before
    root.setLevel(level)
    aegis.setLevel(aegis_level)


@pytest.mark.sqlite_only(reason="no database")
def test_cloud_logs_are_one_json_object_per_line(tmp_path: Path, monkeypatch, capsys, clean_logging) -> None:
    from aegis.logs import configure_cloud_logging, log_event

    monkeypatch.setenv("GOOGLE_API_KEY", "not-a-real-key-123")
    configure_cloud_logging()
    log_event("run.started", run_id="run-1")
    logging.getLogger("aegis.x").warning("line one\nline two not-a-real-key-123")
    logging.getLogger("some.library").error("boom")
    logging.getLogger("some.library").info("not shown")
    lines = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert [(x["severity"], x["message"]) for x in lines] == [
        ("INFO", "run.started"), ("WARNING", "line one\nline two [REDACTED:GOOGLE_API_KEY]"), ("ERROR", "boom")]
    assert lines[0]["run_id"] == "run-1" and datetime.fromisoformat(lines[0]["time"]).tzinfo is not None


@pytest.mark.sqlite_only(reason="no database")
def test_the_cli_writes_no_log_file_in_the_cloud(tmp_path: Path, monkeypatch, capsys, clean_logging) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("AEGIS_LOG_FORMAT", "cloud")
    assert main(["--var-dir", str(tmp_path / "var"), "seed"]) == EXIT_OK
    assert not (tmp_path / "var" / "logs").exists()


def test_anchors_can_be_checked_from_the_log(tmp_path: Path, monkeypatch, capsys, clean_logging) -> None:
    from aegis.logs import configure_cloud_logging

    configure_cloud_logging()
    h = V2Harness(tmp_path, note_scripts())
    h.store.create_run("note")
    h.drain(anchor_sink=LogAnchorSink())
    events = [json.loads(line) for line in capsys.readouterr().err.splitlines() if '"audit.anchor"' in line]
    assert events
    exported = tmp_path / "anchors.jsonl"  # as `gcloud logging read` and jq would write it
    exported.write_text("\n".join(json.dumps(e) for e in events), encoding="utf-8")
    report = h.store.verify_audit(sink=FileAnchorSink(exported))
    assert report.ok and report.external_checked == len(events)
    exported.write_text(json.dumps({**events[-1], "anchor_hash": "0" * 64}), encoding="utf-8")
    assert not h.store.verify_audit(sink=FileAnchorSink(exported)).ok


# ---- the deployment files (S12, S13, S16) ------------------------------------------------
@pytest.fixture(scope="module")
def terraform() -> str:
    text = "\n".join(p.read_text(encoding="utf-8") for p in sorted((DEPLOY / "terraform").glob("*.tf")))
    return re.sub(r"(?m)^\s*#.*$|\s#\s.*$", "", text)


@pytest.mark.sqlite_only(reason="no database")
def test_the_deployment_has_no_keys_or_public_access(terraform: str) -> None:
    code = re.sub(r'error_message\s*=.*', "", terraform)
    for forbidden in ("allUsers", "allAuthenticatedUsers", "google_service_account_key", "secret_data", "root_password",
                      "google_sql_user", "authorized_networks", "invoker_iam_disabled", "local-exec", "private_key"):
        assert forbidden not in code, forbidden
    roles = set(re.findall(r'"(roles/[^"]+)"', code))
    assert roles == {"roles/cloudsql.client", "roles/secretmanager.secretAccessor", "roles/pubsub.publisher",
                     "roles/pubsub.subscriber", "roles/run.invoker", "roles/iap.httpsResourceAccessor"}
    assert re.search(r"iap_enabled\s*=\s*true", code)
    assert re.search(r'connector_enforcement\s*=\s*"REQUIRED"', code)


@pytest.mark.sqlite_only(reason="no database")
def test_the_deployment_gives_each_secret_to_who_needs_it(terraform: str) -> None:
    readers = {s: set(re.findall(r'"(\w+)"', who)) for s, who in re.findall(r'"(aegis-[\w-]+)"\s*=\s*\[([^\]]*)\]', terraform)}
    assert readers == {"aegis-db-owner-url": {"admin"}, "aegis-db-api-url": {"admin", "api"},
                       "aegis-db-worker-url": {"admin", "worker"}, "aegis-db-readonly-url": {"admin", "worker"},
                       "aegis-gemini-api-key": {"worker"}}
    used = {b.split('"')[0]: set(re.findall(r'"(aegis-(?:db|gemini)[\w-]+)"', re.split(r"\n(?:resource|locals) ", b)[0])) for b in
            re.split(r'resource "google_cloud_run_v2_(?=worker_pool"|service"|job")', terraform)[1:]}
    for process, who in (("worker_pool", "worker"), ("service", "api"), ("job", "admin")):
        assert used[process] and all(who in readers[s] for s in used[process]), process


@pytest.mark.sqlite_only(reason="no database")
def test_the_deployment_uses_commands_and_settings_that_exist(terraform: str) -> None:
    from aegis.cli import build_parser

    commands = re.findall(r"\bargs\s*=\s*\[(.*?)\]\s*\n", terraform, re.S)
    assert len(commands) == 3
    for c in commands:
        args = re.findall(r'"([^"]*)"', re.sub(r"tostring\([^)]*\)", '"4"', c))
        assert build_parser().parse_args(args).func
    source = "\n".join(p.read_text(encoding="utf-8") for p in (DEPLOY.parent / "src").rglob("*.py"))
    from aegis.models import DEFAULT_MODEL

    assert re.search(rf'variable "model" {{[^}}]*default = "{re.escape(DEFAULT_MODEL)}"', terraform)  # the one the live evals passed on
    for name in set(re.findall(r"\bAEGIS_[A-Z_]+", terraform)) - {"AEGIS_API_DATABASE_URL", "AEGIS_WORKER_DATABASE_URL",
                                                                 "AEGIS_READONLY_DATABASE_URL"}:
        assert f'"{name}"' in source, name


@pytest.mark.sqlite_only(reason="no database")
def test_pubsub_in_the_cloud_is_set_up_like_the_emulator(terraform: str) -> None:
    import inspect

    from aegis.distributed import pubsub as ps

    p = {k: v.default for k, v in inspect.signature(ps.create_resources).parameters.items()}
    workers = terraform.split('"google_pubsub_subscription" "workers"')[1].split("\nresource ")[0]
    for name, value in (("ack_deadline_seconds", p["ack_deadline"]), ("max_delivery_attempts", p["max_delivery_attempts"]),
                        ("minimum_backoff", f'"{p["min_backoff"]:g}s"'), ("maximum_backoff", f'"{p["max_backoff"]:g}s"')):
        assert re.search(rf"{name}\s*=\s*{re.escape(str(value))}\s*\n", workers), name
    config = ps.PubSubConfig("projects/some-project/topics/aegis-run-wakeups", "projects/some-project/subscriptions/aegis-workers")
    assert f'"{config.dead_letter_topic.rsplit("/", 1)[1]}"' in terraform


@pytest.mark.sqlite_only(reason="no database")
def test_the_image_is_pinned_and_unprivileged() -> None:
    text = (DEPLOY / "Dockerfile").read_text(encoding="utf-8")
    bases = re.findall(r"(?m)^FROM (\S+)", text)
    assert len(bases) == 3 and all(re.search(r"@sha256:[0-9a-f]{64}$", b) for b in bases)
    assert re.search(r"(?m)^USER [1-9]\d+:[1-9]\d+$", text) and "--locked" in text and not re.search(r"(?i)(KEY|PASSWORD|TOKEN)\s*=", text)
    ignore = (DEPLOY / "Dockerfile.dockerignore").read_text(encoding="utf-8").splitlines()
    rules = [line for line in ignore if line and not line.startswith("#")]
    assert rules[0] == "*" and "**/.env*" in rules
