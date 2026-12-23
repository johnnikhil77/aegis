"""Run the container image the way Cloud Run will, on this computer only.

    docker build -f deploy/Dockerfile -t aegis:local .
    python deploy/local_check.py [IMAGE]

It starts throwaway containers on a Docker network without internet access: PostgreSQL reached
through a Unix socket (as Cloud SQL is), the Pub/Sub emulator, and a fake model server that never
answers. Then it sets up the database, does a run, stops a busy worker with Cloud Run's 10 seconds,
and checks that the API refuses everyone it cannot identify. Everything it creates is named
``aegis-check-*`` and removed at the end. Standard library only.
"""

from __future__ import annotations

import json
import os
import secrets
import subprocess
import sys
import time

IMAGE = sys.argv[1] if len(sys.argv) > 1 else "aegis:local"
POSTGRES = "postgres:17-alpine"
EMULATOR = "gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators"
TAG = f"aegis-check-{secrets.token_hex(3)}"
SOCKET = "/cloudsql/aegis-test:us-central1:aegis"
STOP_LIMIT = 10  # seconds between Cloud Run's SIGTERM and SIGKILL

names: list[str] = []
passwords = {k: secrets.token_urlsafe(24) for k in ("postgres", "aegis_api_login", "aegis_worker_login", "aegis_reader_login")}


def url(login: str) -> str:
    return f"postgresql://{login}:{passwords[login]}@/aegis?host={SOCKET}"


ENV = {
    "AEGIS_PUBSUB_TOPIC": "projects/aegis-test/topics/aegis-run-wakeups",
    "AEGIS_PUBSUB_SUBSCRIPTION": "projects/aegis-test/subscriptions/aegis-workers",
    "PUBSUB_EMULATOR_HOST": f"{TAG}-pubsub:8085",
}


def docker(*args: str, env: dict[str, str] | None = None, check: bool = True, timeout: float = 120) -> subprocess.CompletedProcess[str]:
    r = subprocess.run(["docker", *args], capture_output=True, text=True, encoding="utf-8", errors="replace",
                       env={**os.environ, "MSYS_NO_PATHCONV": "1", **(env or {})}, timeout=timeout)
    if check and r.returncode:
        raise SystemExit(f"docker {args[0]} failed ({r.returncode}):\n{r.stdout[-2000:]}\n{r.stderr[-3000:]}")
    return r


def aegis(*command: str, login: str, name: str | None = None, model: str = "scripted:/check/script.yaml",
          extra: dict[str, str] | None = None, check: bool = True) -> subprocess.CompletedProcess[str]:
    """`aegis COMMAND` in the image. With ``name``, in the background."""
    env = {**ENV, "AEGIS_DATABASE_URL": url(login), "AEGIS_MODEL": model, **(extra or {})}
    where = ["-d", "--name", f"{TAG}-{name}"] if name else ["--rm"]
    if name:
        names.append(f"{TAG}-{name}")
    # -e NAME without a value: Docker reads it from the environment, so no password is on a command line.
    return docker("run", *where, "--network", TAG, "--read-only", "--tmpfs", "/tmp:size=64m", "--cap-drop", "ALL",
                  "--security-opt", "no-new-privileges", "--memory", "1g", "--cpus", "1",
                  "--mount", f"type=volume,src={TAG}-sql,dst={SOCKET}", "--mount", f"type=volume,src={TAG}-files,dst=/check,readonly",
                  *(a for k in env for a in ("-e", k)), IMAGE, *command, env=env, check=check)


def python_in(container: str, code: str) -> str:
    return docker("exec", container, "python", "-c", code).stdout.strip()


def wait(what: str, ready, seconds: float = 60) -> None:
    end = time.monotonic() + seconds
    def answered() -> bool:
        try:
            return ready()
        except subprocess.TimeoutExpired:  # Docker itself can stall for a while on a busy computer
            return False

    while not answered():
        if time.monotonic() > end:
            raise SystemExit(f"timed out: {what}")
        time.sleep(0.3)


def expect(what: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {what}{f' ({detail})' if detail else ''}", flush=True)
    if not ok:
        raise SystemExit(1)


def logs(name: str) -> list[dict]:
    r = docker("logs", f"{TAG}-{name}")
    out = []
    for line in r.stderr.splitlines():
        try:
            entry = json.loads(line)
        except ValueError:
            entry = None
        expect_json = isinstance(entry, dict) and "severity" in entry and "message" in entry
        if not expect_json:
            expect(f"{name} logs JSON only", False, line[:200])
        out.append(entry)
    text = r.stdout + r.stderr
    expect(f"{name}: no password in the log", not any(p in text for p in passwords.values()))
    return out


def status(run_id: str) -> str:
    out = aegis("runs", "show", run_id, "--json", login="postgres").stdout
    return json.loads(out)["run"]["status"]


def submit() -> str:
    out = aegis("run", "add a note", "--queue-only", login="postgres").stdout
    return next(w for w in out.replace(":", " ").split() if w.startswith("run-"))


SCRIPT = """coordinator:
  - say: "Nothing needs doing."
"""
TARPIT = ("import socket,time\\ns=socket.create_server(('',80))\\nkeep=[]\\nwhile True: keep.append(s.accept())\\n"
          "").replace("\\n", "\n")


def main() -> None:
    docker("network", "create", "--internal", TAG)
    for v in ("sql", "files"):
        docker("volume", "create", f"{TAG}-{v}")
    names.extend([f"{TAG}-postgres", f"{TAG}-pubsub", f"{TAG}-model"])
    docker("run", "-d", "--name", names[0], "--network", "none", "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=aegis",
           "-e", "POSTGRES_INITDB_ARGS=--auth-local=scram-sha-256 --auth-host=scram-sha-256",
           "--mount", f"type=volume,src={TAG}-sql,dst=/var/run/postgresql", POSTGRES,
           env={"POSTGRES_PASSWORD": passwords["postgres"]})
    docker("run", "-d", "--name", names[1], "--network", TAG, EMULATOR, "gcloud", "beta", "emulators", "pubsub", "start",
           "--project=aegis-test", "--host-port=0.0.0.0:8085")
    docker("run", "-d", "--name", names[2], "--network", TAG, "--user", "0", "--entrypoint", "python", IMAGE, "-c", TARPIT)
    docker("run", "--rm", "--network", "none", "--user", "0", "--mount", f"type=volume,src={TAG}-files,dst=/check",
           "--entrypoint", "python", IMAGE, "-c", f"open('/check/script.yaml','w').write({SCRIPT!r})")
    # The image restarts its server once after creating the database: only then does it listen on TCP.
    wait("PostgreSQL", lambda: docker("exec", names[0], "pg_isready", "-h", "127.0.0.1", check=False, timeout=10).returncode == 0)
    wait("Pub/Sub emulator", lambda: "Server started" in (lambda r: r.stdout + r.stderr)(docker("logs", names[1], timeout=10)))

    logins = {"AEGIS_API_DATABASE_URL": url("aegis_api_login"), "AEGIS_WORKER_DATABASE_URL": url("aegis_worker_login"),
              "AEGIS_READONLY_DATABASE_URL": url("aegis_reader_login")}
    aegis("pubsub", "init", login="postgres")
    for _ in range(2):  # repeating a deployment step must be harmless
        aegis("db", "init", "--roles", "--login", "api=AEGIS_API_DATABASE_URL", "--login", "worker=AEGIS_WORKER_DATABASE_URL",
              "--login", "readonly=AEGIS_READONLY_DATABASE_URL", login="postgres", extra=logins)
    aegis("seed", login="postgres")
    expect("database set up through the Unix socket, twice", True)

    worker = ["worker", "--drain-budget", "2", "--anchor-log"]
    read = {"AEGIS_DATABASE_READ_URL": url("aegis_reader_login")}
    started = time.monotonic()
    aegis(*worker, login="aegis_worker_login", name="worker1", extra=read)
    first = submit()
    wait("the run to finish", lambda: status(first) == "SUCCEEDED")
    expect("a worker with its own login did a run", True, f"{time.monotonic() - started:.0f} s from its start")

    t = time.monotonic()
    docker("stop", "-t", str(STOP_LIMIT), f"{TAG}-worker1")
    code = docker("inspect", "-f", "{{.State.ExitCode}}", f"{TAG}-worker1").stdout.strip()
    expect("an idle worker stops in time", code == "0", f"exit {code} after {time.monotonic() - t:.1f} s")
    entries = logs("worker1")
    expect("the audit anchor is in the log", any(e["message"] == "audit.anchor" and len(e["anchor_hash"]) == 64 for e in entries))

    live = {**read, "GOOGLE_API_KEY": "not-a-real-key", "GOOGLE_GEMINI_BASE_URL": f"http://{TAG}-model"}
    aegis(*worker, login="aegis_worker_login", name="worker2", model="gemini-3.5-flash-lite", extra=live)
    second = submit()
    wait("the run to start", lambda: status(second) == "RUNNING")
    time.sleep(3)  # until it waits for the model
    t = time.monotonic()
    docker("stop", "-t", str(STOP_LIMIT), f"{TAG}-worker2")
    code = docker("inspect", "-f", "{{.State.ExitCode}}", f"{TAG}-worker2").stdout.strip()
    expect("a busy worker stops in time", code == "0", f"exit {code} after {time.monotonic() - t:.1f} s")
    expect("its run is back in the queue", status(second) == "QUEUED")
    logs("worker2")

    api = {"AEGIS_IAP_AUDIENCE": "/projects/123456789/locations/us-central1/services/aegis-api",
           "AEGIS_APPROVERS": "boss@example.com", "PORT": "8080"}
    aegis("serve-cloud", login="aegis_api_login", name="api", extra=api)
    ask = ("import urllib.request as u,urllib.error as e\n"
           "def ask(p,h):\n"
           "    try: return u.urlopen(u.Request('http://127.0.0.1:8080'+p,headers=h),timeout=20).status\n"
           "    except e.HTTPError as x: return x.code\n"
           "    except OSError: return 0\n")
    wait("the API", lambda: python_in(f"{TAG}-api", ask + "print(ask('/',{}))") != "0")
    jwt = "eyJhbGciOiJFUzI1NiIsImtpZCI6ImsxIn0.eyJlbWFpbCI6ImJvc3NAZXhhbXBsZS5jb20ifQ.AAAA"
    codes = python_in(f"{TAG}-api", ask + "print(*[ask(p,h) for p in ('/','/api/runs','/api/health') for h in "
                      f"({{}},{{'x-goog-authenticated-user-email':'accounts.google.com:boss@example.com'}},"
                      f"{{'x-goog-iap-jwt-assertion':'{jwt}'}})])")
    # 401 without a token. With a token, but no internet to load Google's keys from: 503, not a way in.
    expect("the API lets in nobody it cannot identify", codes == " ".join(["401 401 503"] * 3), codes)
    t = time.monotonic()
    docker("stop", "-t", str(STOP_LIMIT), f"{TAG}-api")
    code = docker("inspect", "-f", "{{.State.ExitCode}}", f"{TAG}-api").stdout.strip()
    expect("the API stops in time", code == "0", f"exit {code} after {time.monotonic() - t:.1f} s")
    logs("api")

    out = aegis("audit", "verify", login="postgres").stdout.strip().splitlines()
    expect("the audit log verifies", True, out[-1] if out else "")


if __name__ == "__main__":
    try:
        main()
        print("All checks passed.")
    finally:
        for n in names:
            docker("rm", "-f", "-v", n, check=False)
        for v in ("sql", "files"):
            docker("volume", "rm", "-f", f"{TAG}-{v}", check=False)
        docker("network", "rm", TAG, check=False)
