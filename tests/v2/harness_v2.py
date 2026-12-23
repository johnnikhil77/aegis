"""v2 test harness: the real AEGIS stack over a schema v2 store, with scripted models and workers."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml

from aegis.agents import build_app
from aegis.distributed.faults import FaultPlan
from aegis.distributed.runtime import DistributedRuntime
from aegis.distributed.store import DistributedStore, RunRetryPolicy
from aegis.distributed.worker import Worker, WorkerConfig
from aegis.models import Call, Say, ScriptedLlm
from aegis.policy import parse_policy
from aegis.tools.demo_ops import DEMO_SCHEMA, load_seed
from aegis.tools.packs import build_registry
from harness import CART, POLICY_DATA
import pgtest

ROOT = Path(__file__).resolve().parents[2]

#: Fast timings for tests (real time): a dead worker's run is reclaimable after ~3.5-4 s.
#: Separate worker processes get a 6 s lease (PROCESS_LEASE): a fresh Python process under load
#: can stall its event loop for seconds while ADK initialises, and an expired lease is lost.
FAST = {"lease_ttl": 3.0, "renew_interval": 0.5, "renew_margin": 0.5, "skew": 0.5, "heartbeat_interval": 0.5,
        "reap_interval": 0.5, "poll_interval": 0.05}
PROCESS_LEASE = 6.0


class SlowLlm(ScriptedLlm):
    """A scripted model that takes ``delay`` seconds per reply without blocking the event loop."""

    delay: float = 0.0

    async def generate_content_async(self, llm_request, stream: bool = False):
        if self.delay:
            await asyncio.sleep(self.delay)
        async for response in super().generate_content_async(llm_request, stream):
            yield response


def note_scripts(text: str = "v2 note") -> dict[str, list]:
    """coordinator -> operator: add_note (a WRITE tool, idempotent per call) -> back -> final answer."""
    return {
        "coordinator": [Call("transfer_to_agent", {"agent_name": "operator"}), Say("Coordinator: note added.")],
        "operator": [Call("add_note", {"cart_id": CART, "text": text}),
                     Call("transfer_to_agent", {"agent_name": "coordinator"})],
    }


def rescue_scripts() -> dict[str, list]:
    """coordinator -> operator: get_cart, reroute_cart (SENSITIVE: parks for approval) -> back."""
    return {
        "coordinator": [Call("transfer_to_agent", {"agent_name": "operator"}), Say("Coordinator: cart rescued.")],
        "operator": [Call("get_cart", {"cart_id": CART}), Call("reroute_cart", {"cart_id": CART}),
                     Call("transfer_to_agent", {"agent_name": "coordinator"})],
    }


def to_yaml_script(scripts: dict[str, list]) -> str:
    out: dict[str, list] = {}
    for agent, steps in scripts.items():
        out[agent] = [{"call": s.name, "args": s.args} if isinstance(s, Call) else {"say": s.text} for s in steps]
    return yaml.safe_dump(out, sort_keys=False)


_warm: set[bool] = set()


def warm_up() -> None:
    """One run with a long lease, once per process and backend. A process's first ADK run spends
    seconds importing modules, which would cost whichever test comes first its 3 s lease."""
    if pgtest.active() in _warm:
        return
    _warm.add(pgtest.active())
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        h = V2Harness(Path(tmp), note_scripts())
        h.store.create_run("warm-up")
        assert h.drain(lease_ttl=60.0).outcomes == {"SUCCEEDED": 1}


class V2Harness:
    def __init__(self, var: Path, scripts: dict[str, list] | None = None, *, seed: bool = True,
                 model: Callable[[str], Any] | None = None, max_failures: int = 3, pubsub: Any = None) -> None:
        warm_up()
        self.pubsub = pubsub  # a PubSubConfig: wake-ups go through the emulator (test_pubsub.py)
        self.var = var
        self.scripts = scripts or note_scripts()
        self.custom_model = model
        self.retry = RunRetryPolicy(max_failures=max_failures, base_delay=0.05, max_delay=0.2, jitter=0.0)
        var.mkdir(parents=True, exist_ok=True)
        self.rt = self.fresh_process()
        if seed:
            load_seed(self.rt.store)

    @property
    def store(self) -> DistributedStore:
        return self.rt.store

    def fresh_process(self, model: Callable[[str], Any] | None = None, *,
                      store: DistributedStore | None = None) -> DistributedRuntime:
        store = store or pgtest.make_store(self.var / "aegis.db", extra_schema=[DEMO_SCHEMA], retry=self.retry)
        if self.pubsub is not None:
            from aegis.distributed.pubsub import PubSubWakeupBus

            store.wakeups = PubSubWakeupBus(store, self.pubsub)
        registry = build_registry(store)
        policy = parse_policy(POLICY_DATA)
        policy.check_against(registry)

        def default_model(name: str) -> ScriptedLlm:
            return ScriptedLlm(steps=list(self.scripts.get(name, [])), final_text=f"{name}: nothing more to do")

        app = build_app(policy, registry, store, model or self.custom_model or default_model)
        return DistributedRuntime(store=store, app=app, policy=policy,
                                  session_service=pgtest.make_sessions(self.var, store))

    def worker(self, worker_id: str, *, fault_plan: FaultPlan | None = None,
               model: Callable[[str], Any] | None = None, **overrides: Any) -> Worker:
        # 120 s: no scripted test run needs that long; several in-process workers share one event loop.
        cfg = WorkerConfig(**{"worker_id": worker_id, "capacity": 2, "run_timeout": 120.0, **FAST, **overrides})
        return Worker(self.fresh_process(model), cfg, fault_plan=fault_plan)

    def slow_model(self, delay: float, agent: str = "coordinator") -> Callable[[str], Any]:
        """Scripted models where ``agent`` waits ``delay`` seconds (asynchronously) before every reply."""
        def factory(name: str) -> ScriptedLlm:
            return SlowLlm(steps=list(self.scripts.get(name, [])), final_text=f"{name}: nothing more to do",
                           delay=delay if name == agent else 0.0)
        return factory

    def drain(self, worker_id: str = "w-drain", **kw: Any):
        return asyncio.run(self.worker(worker_id, **kw).drain())

    # ---- inspection
    def notes(self, run_id: str | None = None) -> list[dict]:
        with self.store.read() as conn:
            sql, args = "SELECT * FROM cart_notes", ()
            if run_id:
                sql, args = sql + " WHERE run_id = ?", (run_id,)
            return [dict(r) for r in conn.execute(sql, args)]

    def interventions(self) -> list[dict]:
        with self.store.read() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM cart_interventions")]

    def executions(self, run_id: str) -> list[dict]:
        with self.store.read() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM tool_executions WHERE run_id = ?", (run_id,))]

    def events(self, run_id: str) -> list[str]:
        return [e.event_type for e in self.store.list_audit(run_id=run_id, limit=10_000)]

    def claims(self, run_id: str) -> list[tuple[str, int]]:
        return [(e.detail["worker"], e.detail["fence"]) for e in self.store.list_audit(run_id=run_id, limit=10_000)
                if e.event_type == "run.claimed"]

    def session_function_calls(self, run_id: str) -> list[str]:
        async def go() -> list[str]:
            run = self.store.get_run(run_id)
            s = await self.rt.session_service.get_session(app_name=self.rt.app.name, user_id=run.user_id,
                                                          session_id=run.session_id or run_id)
            return [fc.name for ev in s.events for fc in ev.get_function_calls()] if s else []
        return asyncio.run(go())

    # ---- subprocess workers (`aegis worker`)
    def write_script(self, scripts: dict[str, list] | None = None) -> Path:
        path = self.var / "script.yaml"
        path.write_text(to_yaml_script(scripts or self.scripts), encoding="utf-8")
        return path

    def worker_cmd(self, worker_id: str, *, fault_plan: dict | None = None, idle_exit: float | None = 3.0,
                   **timings: Any) -> tuple[list[str], dict[str, str]]:
        t = {**FAST, "lease_ttl": PROCESS_LEASE, **timings}
        entry = [str(ROOT / "tests" / "v2" / "pg_worker.py")] if pgtest.active() else ["-m", "aegis.cli"]
        cmd = [sys.executable, *entry, "--var-dir", str(self.var), "worker", "--worker-id", worker_id,
               "--capacity", str(t.pop("capacity", 2)), "--json-summary", "--retry-base-delay", "0.2",
               "--retry-max-delay", "1"]
        for key, val in t.items():
            cmd += [f"--{key.replace('_', '-')}", str(val)]
        if idle_exit is not None:
            cmd += ["--idle-exit", str(idle_exit)]
        env = {k: v for k, v in os.environ.items()
               if k not in ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENAI_USE_VERTEXAI", "AEGIS_POLICY",
                            "PYTHONDONTWRITEBYTECODE")}  # or each worker recompiles every library: seconds
        env.update({"AEGIS_MODEL": f"scripted:{self.write_script()}", "PYTHONIOENCODING": "utf-8",
                    **pgtest.child_env(self.var / "aegis.db")})
        if self.pubsub is not None:
            env.update({"AEGIS_PUBSUB_TOPIC": self.pubsub.topic, "AEGIS_PUBSUB_SUBSCRIPTION": self.pubsub.subscription})
        if fault_plan is not None:
            plan = self.var / f"faults-{worker_id}.json"
            plan.write_text(json.dumps(fault_plan), encoding="utf-8")
            cmd += ["--fault-plan", str(plan)]
            env["AEGIS_ALLOW_FAULT_INJECTION"] = "1"
        return cmd, env

    def spawn_worker(self, worker_id: str, *, log_dir: Path | None = None, **kw: Any) -> subprocess.Popen:
        cmd, env = self.worker_cmd(worker_id, **kw)
        # Its own process group, so graceful_stop() can signal it alone (CTRL_BREAK_EVENT on Windows).
        flags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        stderr: Any = subprocess.PIPE
        if log_dir is not None:  # long-lived workers: a file never fills up like an unread pipe
            log_dir.mkdir(parents=True, exist_ok=True)
            stderr = open(log_dir / f"{worker_id}.log", "w", encoding="utf-8")  # noqa: SIM115 - closed with the process
        try:
            return subprocess.Popen(cmd, env=env, cwd=self.var, stdout=subprocess.PIPE, stderr=stderr,
                                    text=True, encoding="utf-8", creationflags=flags)
        finally:
            if log_dir is not None:
                stderr.close()  # the child has its own handle


def graceful_stop(proc: subprocess.Popen) -> None:
    """What a supervisor sends to stop a worker cleanly: SIGTERM, or CTRL_BREAK_EVENT on Windows."""
    import signal

    proc.send_signal(signal.CTRL_BREAK_EVENT if sys.platform == "win32" else signal.SIGTERM)


def finish(proc: subprocess.Popen, timeout: float = 120) -> tuple[int, dict | None, str]:
    """Wait for a worker process. Returns (exit code, its --json-summary or None, stderr)."""
    out, err = proc.communicate(timeout=timeout)
    summary = None
    for line in reversed(out.splitlines()):
        if line.startswith("{"):
            summary = json.loads(line)
            break
    return proc.returncode, summary, err
