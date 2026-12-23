"""The database fails once, at each write of a run in turn. The run must recover and do its work once.

An exception is not a crash: ADK sees it, and what ADK records about it decides how the invocation
resumes (aegis.distributed.session, "Crash reports are not stored"). A run once reported success
without having run its tool, because of the event ADK adds after an exception.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest

from aegis.distributed import session as session_module
from aegis.distributed.runtime import DistributedRuntime
from aegis.store import ApprovalStatus, RunStatus
from harness_v2 import V2Harness, note_scripts, rescue_scripts

WRITES = ("append_audit", "execute_once", "bind_session", "create_approval", "transition_run")


class Outage(ConnectionError):
    pass


def cut(rt: DistributedRuntime, at: int, seen: list[str]) -> None:
    """Make the ``at``-th write (from 1) made through ``rt`` fail before it reaches the database."""
    def count(name: str) -> None:
        seen.append(name)
        if len(seen) == at:
            raise Outage("connection lost")

    def wrap(name: str, write: Any) -> Any:
        def call(*args: Any, **kw: Any) -> Any:
            count(name)
            return write(*args, **kw)
        return call

    for name in WRITES:
        setattr(rt.store, name, wrap(name, getattr(rt.store, name)))
    append = rt.session_service.append_event

    async def append_event(session: Any, event: Any) -> Any:
        if not event.partial:
            count("append_event")
        return await append(session=session, event=event)

    rt.session_service.append_event = append_event  # type: ignore[method-assign]


def run_with_outage(path: Path, flow: str, at: int) -> tuple[list[str], dict[str, Any], list[str]]:
    h = V2Harness(path, note_scripts() if flow == "note" else rescue_scripts())
    run_id, seen, fresh = h.store.create_run("x").run_id, [], h.fresh_process

    def fresh_process(*args: Any, **kw: Any) -> DistributedRuntime:
        rt = fresh(*args, **kw)
        cut(rt, at, seen)
        return rt

    h.fresh_process = fresh_process  # type: ignore[method-assign]
    deadline = time.monotonic() + 30
    while (status := h.store.get_run(run_id).status) in (RunStatus.QUEUED, RunStatus.AWAITING_APPROVAL):
        assert time.monotonic() < deadline, f"still {status} (write {at}: {seen[at - 1:at]})"
        if status is RunStatus.AWAITING_APPROVAL:
            for a in h.store.list_approvals(status=ApprovalStatus.PENDING, run_id=run_id):
                h.rt.decide(a.approval_id, approve=True, decided_by="op")
        else:
            h.drain()
            time.sleep(0.02)  # the retry backs off
    run = h.store.get_run(run_id)
    done = {"status": run.status, "result": run.result_text, "calls": h.session_function_calls(run_id),
            "effects": len(h.notes(run_id)) if flow == "note" else len(h.interventions()),
            "audit": h.store.verify_audit().ok}
    return seen, done, h.events(run_id)


@pytest.mark.parametrize("flow", ["note", "rescue"])
def test_an_outage_at_any_write_loses_and_repeats_nothing(tmp_path: Path, flow: str) -> None:
    writes, normal, _ = run_with_outage(tmp_path / "0", flow, 0)
    assert normal["status"] is RunStatus.SUCCEEDED and normal["effects"] == 1 and normal["audit"]
    assert {"append_event", "append_audit", "execute_once", "transition_run"} <= set(writes)
    for at in range(1, len(writes) + 1):
        seen, done, events = run_with_outage(tmp_path / str(at), flow, at)
        assert len(seen) >= at
        if seen[at - 1] == "execute_once":  # inside the tool: v1 tells the model that the tool failed
            assert done == {**normal, "effects": 0} and "tool.exception" in events
        else:
            assert done == normal, f"write {at}: {seen[at - 1]}"


def test_a_run_that_owes_a_tool_call_is_not_a_success(tmp_path: Path, monkeypatch) -> None:
    """The second line of defence, with the first one off: ADK's event is stored, and ADK stops."""
    import importlib

    for name in ("session", "pgsession"):
        try:
            module = importlib.import_module(f"aegis.distributed.{name}")
        except ImportError:  # the postgres extra is optional
            continue
        monkeypatch.setattr(module, "is_crash_report", lambda _event: False)
    assert session_module.is_crash_report(None) is False
    writes, _, _ = run_with_outage(tmp_path / "0", "note", 0)
    at = next(i for i, w in enumerate(writes, 1) if w == "execute_once") - 1  # the policy gate's audit entry
    assert writes[at - 1] == "append_audit"
    _, done, _ = run_with_outage(tmp_path / "1", "note", at)
    assert done["status"] is RunStatus.FAILED and done["effects"] == 0
