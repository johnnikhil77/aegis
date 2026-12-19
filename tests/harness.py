"""Shared test harness: the real AEGIS stack with scripted (or custom) models."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml
from google.adk.sessions.sqlite_session_service import SqliteSessionService

from aegis.agents import build_app
from aegis.models import Call, Say, ScriptedLlm
from aegis.policy import parse_policy
from aegis.runtime import AegisRuntime
from aegis.tools.demo_ops import load_seed, open_demo_store
from aegis.tools.packs import build_registry

ROOT = Path(__file__).resolve().parent.parent
CART = "CART-2026-0002"  # VIP, stockout hub + breach-watch carrier
POLICY_DATA = yaml.safe_load((ROOT / "policy.yaml").read_text(encoding="utf-8"))


class FakeClock:
    def __init__(self) -> None:
        self.t = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.t

    def advance(self, **kw: float) -> None:
        self.t += timedelta(**kw)


class Harness:
    """The real stack (store, registry, policy, agents, SQLite sessions) with scripted models."""

    def __init__(self, var: Path, scripts: dict[str, list], *, clock: FakeClock | None = None,
                 policy_data: dict | None = None, model: Callable[[str], Any] | None = None) -> None:
        self.var, self.scripts, self.clock = var, scripts, clock
        self.policy_data = policy_data or POLICY_DATA
        self.model_calls: dict[str, int] = {}
        self.custom_model = model
        self.rt = self.fresh_process()
        load_seed(self.rt.store)

    def fresh_process(self) -> AegisRuntime:
        """New objects over the same files, as a restarted process would build them."""
        store = open_demo_store(self.var / "aegis.db", **({"clock": self.clock} if self.clock else {}))
        registry = build_registry(store)
        policy = parse_policy(self.policy_data)
        policy.check_against(registry)

        def model(name: str) -> ScriptedLlm:
            def counted(step):
                def run(req):
                    self.model_calls[name] = self.model_calls.get(name, 0) + 1
                    return step if isinstance(step, (Call, Say)) else step(req)
                return run
            return ScriptedLlm(steps=[counted(s) for s in self.scripts.get(name, [])],
                               final_text=f"{name}: nothing more to do")

        app = build_app(policy, registry, store, self.custom_model or model)
        return AegisRuntime(store=store, app=app, policy=policy,
                            session_service=SqliteSessionService(db_path=str(self.var / "sessions.db")))

    @property
    def store(self):
        return self.rt.store

    def interventions(self) -> list[dict]:
        with self.store.read() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM cart_interventions")]

    def cart_status(self, cart_id: str = CART) -> str:
        with self.store.read() as conn:
            return conn.execute("SELECT cart_status FROM live_checkout_carts WHERE cart_id = ?",
                                (cart_id,)).fetchone()[0]

    def events(self, run_id: str) -> list[tuple[str, str | None, str | None]]:
        return [(e.event_type, e.tool_name, e.decision) for e in self.store.list_audit(run_id=run_id)]


def rescue_scripts(after_decision: list | None = None) -> dict[str, list]:
    return {
        "coordinator": [Call("transfer_to_agent", {"agent_name": "operator"}), Say("Coordinator: cart rescued.")],
        "operator": [Call("get_cart", {"cart_id": CART}), Call("reroute_cart", {"cart_id": CART}),
                     *(after_decision or [Call("transfer_to_agent", {"agent_name": "coordinator"})])],
    }


