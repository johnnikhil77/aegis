"""Hour-0 throwaway spike: prove google-adk 2.17.1 supports what AEGIS needs.

Checks (all offline, scripted fake model, no network):
  (a) SqliteSessionService persists events across service instances.
  (b) A FunctionTool(require_confirmation=True) pauses the invocation and the
      sensitive tool does NOT execute.
  (c) Approve -> resume via invocation_id executes the tool exactly once;
      Deny -> the tool never executes.
  (d) Hard-kill a child process mid-invocation -> a fresh process resumes the
      same invocation_id without re-running already-completed tools.

Usage:
  uv run python spikes/hour0_adk_spike.py            # run all checks
  uv run python spikes/hour0_adk_spike.py child-crash <workdir>   # internal
"""

from __future__ import annotations

import asyncio
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from typing import AsyncGenerator

from google.adk.agents import LlmAgent
from google.adk.apps import App, ResumabilityConfig
from google.adk.models._capabilities import LlmCapabilities
from google.adk.models.base_llm import BaseLlm
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.adk.runners import Runner
from google.adk.sessions.sqlite_session_service import SqliteSessionService
from google.adk.tools import FunctionTool
from google.genai import types

APP = "aegis_spike"
USER = "spike-user"
CONFIRM_FC = "adk_request_confirmation"

# --------------------------------------------------------------------------
# Side-effect ledger (separate SQLite file) so we can count real executions.
# --------------------------------------------------------------------------
EFFECTS_DB: Path = Path("unset")


def _effects():
    # NB: `with sqlite3.connect()` commits but does NOT close -> file locks on Windows.
    con = sqlite3.connect(EFFECTS_DB, isolation_level=None)
    con.execute("CREATE TABLE IF NOT EXISTS effects (tool TEXT, arg TEXT)")
    return closing(con)


def count_effects(tool: str) -> int:
    with _effects() as con:
        return con.execute("SELECT COUNT(*) FROM effects WHERE tool=?", (tool,)).fetchone()[0]


def read_cart(cart_id: str) -> dict:
    """Read a cart (READ tier)."""
    with _effects() as con:
        con.execute("INSERT INTO effects VALUES ('read_cart', ?)", (cart_id,))
    return {"cart_id": cart_id, "status": "CHECKOUT_OPEN", "total_usd": 2499}


def reroute_cart(cart_id: str) -> dict:
    """Reroute a cart (SENSITIVE tier)."""
    with _effects() as con:
        con.execute("INSERT INTO effects VALUES ('reroute_cart', ?)", (cart_id,))
    return {"cart_id": cart_id, "status": "RESCUED"}


# --------------------------------------------------------------------------
# Scripted fake model: next step is a pure function of the request history,
# so a brand-new process (fresh model instance) continues correctly.
# --------------------------------------------------------------------------
class ScriptedLlm(BaseLlm):
    model: str = "scripted-fake"
    crash_on_call: int = 0  # 1-based model-call index to hard-crash on (0 = never)
    calls: int = 0

    @property
    def capabilities(self) -> LlmCapabilities:
        return LlmCapabilities(output_schema_and_tools=False)

    async def generate_content_async(
        self, llm_request: LlmRequest, stream: bool = False
    ) -> AsyncGenerator[LlmResponse, None]:
        self.calls += 1
        if self.crash_on_call and self.calls == self.crash_on_call:
            print(f"[child] simulating hard crash on model call #{self.calls}", flush=True)
            os._exit(17)

        responses: dict[str, dict] = {}
        for content in llm_request.contents or []:
            for part in content.parts or []:
                if part.function_response:
                    responses[part.function_response.name] = dict(part.function_response.response or {})

        def call(name: str, **args) -> LlmResponse:
            return LlmResponse(
                content=types.Content(
                    role="model",
                    parts=[types.Part(function_call=types.FunctionCall(name=name, args=args))],
                )
            )

        if "read_cart" not in responses:
            yield call("read_cart", cart_id="CART-2026-0002")
        elif "reroute_cart" not in responses or "error" in responses["reroute_cart"]:
            rr = responses.get("reroute_cart", {})
            if "rejected" in str(rr.get("error", "")):
                yield LlmResponse(content=types.Content(role="model", parts=[types.Part(text="DONE: rejected by human")]))
            else:
                yield call("reroute_cart", cart_id="CART-2026-0002")
        else:
            yield LlmResponse(
                content=types.Content(role="model", parts=[types.Part(text=f"DONE: {responses['reroute_cart']}")])
            )


def build_runner(db_path: Path, crash_on_call: int = 0) -> Runner:
    agent = LlmAgent(
        name="operator",
        model=ScriptedLlm(crash_on_call=crash_on_call),
        instruction="Spike operator.",
        tools=[read_cart, FunctionTool(reroute_cart, require_confirmation=True)],
    )
    app = App(name=APP, root_agent=agent, resumability_config=ResumabilityConfig(is_resumable=True))
    return Runner(app=app, session_service=SqliteSessionService(db_path=str(db_path)))


def user_msg(text: str) -> types.Content:
    return types.Content(role="user", parts=[types.Part.from_text(text=text)])


async def drive(runner: Runner, session_id: str, *, new_message=None, invocation_id=None) -> dict:
    """Run until the generator ends; summarize what happened."""
    out = {"invocation_ids": set(), "confirmation_calls": [], "final_text": None, "events": 0}
    async for ev in runner.run_async(
        user_id=USER, session_id=session_id, new_message=new_message, invocation_id=invocation_id
    ):
        out["events"] += 1
        out["invocation_ids"].add(ev.invocation_id)
        for fc in ev.get_function_calls():
            if fc.name == CONFIRM_FC:
                out["confirmation_calls"].append(fc)
        if ev.content and ev.content.parts:
            texts = [p.text for p in ev.content.parts if p.text]
            if texts and ev.is_final_response():
                out["final_text"] = "\n".join(texts)
    return out


def confirmation_reply(fc: types.FunctionCall, confirmed: bool) -> types.Content:
    return types.Content(
        role="user",
        parts=[types.Part(function_response=types.FunctionResponse(id=fc.id, name=CONFIRM_FC, response={"confirmed": confirmed}))],
    )


async def new_session(runner: Runner, session_id: str) -> None:
    await runner.session_service.create_session(app_name=APP, user_id=USER, session_id=session_id)


RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, ok, detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name} {('- ' + detail) if detail else ''}", flush=True)


# --------------------------------------------------------------------------
async def scenario_approve(work: Path) -> None:
    print("\n== Scenario 1: pause -> approve -> resume")
    db = work / "sessions.db"
    runner = build_runner(db)
    await new_session(runner, "s-approve")

    r1 = await drive(runner, "s-approve", new_message=user_msg("Save CART-2026-0002"))
    inv = next(iter(r1["invocation_ids"]))
    check("(b) confirmation requested", len(r1["confirmation_calls"]) == 1, f"inv={inv}")
    check("(b) sensitive tool not executed while paused", count_effects("reroute_cart") == 0)
    check("(b) read tool executed once", count_effects("read_cart") == 1)

    # (a) persistence: a brand-new service instance sees the events.
    fresh = SqliteSessionService(db_path=str(db))
    sess = await fresh.get_session(app_name=APP, user_id=USER, session_id="s-approve")
    check("(a) events persisted in SQLite", sess is not None and len(sess.events) >= 3, f"events={len(sess.events) if sess else 0}")

    fc = r1["confirmation_calls"][0]
    r2 = await drive(build_runner(db), "s-approve", new_message=confirmation_reply(fc, True), invocation_id=inv)
    check("(c) resumed same invocation", r2["invocation_ids"] <= {inv}, f"ids={r2['invocation_ids']}")
    check("(c) sensitive tool executed exactly once", count_effects("reroute_cart") == 1)
    check("(c) read tool not re-executed", count_effects("read_cart") == 1)
    check("(c) final answer produced", bool(r2["final_text"]) and "RESCUED" in r2["final_text"], repr(r2["final_text"]))


async def scenario_deny(work: Path) -> None:
    print("\n== Scenario 2: pause -> deny")
    db = work / "sessions.db"
    runner = build_runner(db)
    await new_session(runner, "s-deny")
    before = count_effects("reroute_cart")
    r1 = await drive(runner, "s-deny", new_message=user_msg("Save CART-2026-0002"))
    inv = next(iter(r1["invocation_ids"]))
    fc = r1["confirmation_calls"][0]
    r2 = await drive(build_runner(db), "s-deny", new_message=confirmation_reply(fc, False), invocation_id=inv)
    check("(c) denied tool never executed", count_effects("reroute_cart") == before)
    check("(c) model told of rejection", bool(r2["final_text"]) and "rejected" in r2["final_text"], repr(r2["final_text"]))


async def child_crash(work: Path) -> None:
    """Runs in a subprocess: starts an invocation then hard-crashes on model call #2."""
    runner = build_runner(work / "sessions.db", crash_on_call=2)
    await new_session(runner, "s-crash")
    await drive(runner, "s-crash", new_message=user_msg("Save CART-2026-0002"))
    print("[child] ERROR: did not crash", flush=True)


async def scenario_crash(work: Path) -> None:
    print("\n== Scenario 3: hard crash mid-invocation -> resume in fresh process")
    reads_before = count_effects("read_cart")
    rr_before = count_effects("reroute_cart")
    proc = subprocess.run(
        [sys.executable, __file__, "child-crash", str(work)], capture_output=True, text=True, timeout=120
    )
    print("   child stdout:", proc.stdout.strip().replace("\n", " | "))
    check("(d) child died abnormally", proc.returncode == 17, f"rc={proc.returncode}")
    check("(d) read tool ran once before crash", count_effects("read_cart") == reads_before + 1)

    db = work / "sessions.db"
    svc = SqliteSessionService(db_path=str(db))
    sess = await svc.get_session(app_name=APP, user_id=USER, session_id="s-crash")
    inv = sess.events[-1].invocation_id
    check("(d) crashed invocation recoverable from SQLite", bool(inv), f"inv={inv}, events={len(sess.events)}")

    runner = build_runner(db)
    r1 = await drive(runner, "s-crash", invocation_id=inv)  # resume, no new message
    check("(d) resume continued same invocation", r1["invocation_ids"] <= {inv}, f"ids={r1['invocation_ids']}")
    check("(d) read tool NOT re-executed on resume", count_effects("read_cart") == reads_before + 1)
    check("(d) resumed run reached approval gate", len(r1["confirmation_calls"]) == 1)
    fc = r1["confirmation_calls"][0]
    r2 = await drive(build_runner(db), "s-crash", new_message=confirmation_reply(fc, True), invocation_id=inv)
    check("(d) completed after approval", count_effects("reroute_cart") == rr_before + 1 and bool(r2["final_text"]), repr(r2["final_text"]))


async def main() -> int:
    global EFFECTS_DB
    with tempfile.TemporaryDirectory(prefix="aegis-spike-", ignore_cleanup_errors=True) as tmp:
        work = Path(tmp)
        EFFECTS_DB = work / "effects.db"
        await scenario_approve(work)
        await scenario_deny(work)
        await scenario_crash(work)
    failed = [r for r in RESULTS if not r[1]]
    print(f"\nSUMMARY: {len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "child-crash":
        EFFECTS_DB = Path(sys.argv[2]) / "effects.db"
        asyncio.run(child_crash(Path(sys.argv[2])))
        sys.exit(0)
    sys.exit(asyncio.run(main()))
