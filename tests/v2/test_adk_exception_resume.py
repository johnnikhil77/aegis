"""Phase 1 precondition (docs/v2/distributed-architecture.md §10.1).

v2 retries a run after a *retryable error* by resuming its ADK invocation on any worker.
v1 only proved resume after a process kill (docs/spike-hour0.md (d)). This checks that an
exception raised out of ADK mid-invocation leaves a session that a fresh process can resume:
completed tools are not re-run and the invocation finishes.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from aegis.models import Call, Say
from aegis.store import RunStatus
from harness import CART, Harness

pytestmark = pytest.mark.sqlite_only("about ADK, driven by v1's harness")


class TransientModelError(RuntimeError):
    pass


def scripts(state: dict) -> dict[str, list]:
    def flaky(_req):
        state["calls"] += 1
        if state["calls"] == 1:
            raise TransientModelError("simulated 503 after the client's retries")
        return Call("transfer_to_agent", {"agent_name": "coordinator"})

    return {
        "coordinator": [Call("transfer_to_agent", {"agent_name": "operator"}), Say("Coordinator: note added.")],
        "operator": [Call("add_note", {"cart_id": CART, "text": "customer called"}), flaky],
    }


def executions(h: Harness, tool: str) -> int:
    with h.store.read() as conn:
        return conn.execute("SELECT COUNT(*) FROM tool_executions WHERE tool_name = ?", (tool,)).fetchone()[0]


async def test_exception_mid_invocation_is_resumable_from_a_fresh_process(tmp_path: Path) -> None:
    state = {"calls": 0}
    h = Harness(tmp_path, scripts(state))
    run = h.rt.submit(f"Add a note to {CART}")
    run = h.store.transition_run(run.run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)

    # First attempt: drive the invocation directly so the exception escapes (v1's advance()
    # would catch it and mark the run FAILED, which is what v2 changes for retryable errors).
    session = await h.rt._ensure_session(run)
    message, invocation_id = await h.rt._next_input(run, session)
    try:
        await h.rt._drive(run, message, invocation_id, None)
        raise AssertionError("expected the model error to escape ADK")
    except TransientModelError:
        pass
    assert executions(h, "add_note") == 1
    run = h.store.get_run(run.run_id)
    assert run.invocation_id, "the invocation id must be bound before the failure"

    # Second attempt, as another worker would do it: new objects over the same files.
    rt2 = h.fresh_process()
    session = await rt2._get_session(run)
    message, resume_id = await rt2._next_input(run, session)
    assert message is None and resume_id == run.invocation_id  # resume, not restart
    result = await rt2._drive(run, message, resume_id, None)

    assert result.invocation_ids == [run.invocation_id]  # same invocation continued
    assert result.final_text == "Coordinator: note added."
    assert executions(h, "add_note") == 1  # the completed tool was not re-run
    assert state["calls"] == 2  # only the failed model step was retried
    session = await rt2._get_session(run)
    calls = [fc.name for ev in session.events for fc in ev.get_function_calls()]
    assert calls.count("add_note") == 1
