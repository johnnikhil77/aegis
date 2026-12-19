"""Behavioural evals: prompt -> what the agents did (tools, approvals, executions, outcome).

Case format (one JSON object per line, evals/cases.jsonl; shape inspired by
references/project-02-knowledge-catalog-semantics/eval/enrichment_eval_set.template.jsonl,
but graded on actions instead of a golden text):

  {"id": "...", "prompt": "...",
   "decision": "approve" | "deny" | null,      # how the eval answers approval requests
   "expect": {...},                             # checked in every mode
   "expect_offline": {...},                     # extra checks for the scripted run only
   "script": {"coordinator": [{"call": ..., "args": {...}} | {"say": ...}], ...},
   "offline_only": false, "tags": [...]}

Modes:
* offline (default): each agent replays ``script``. Deterministic; proves the
  runtime, policy gate, approvals and tools behave as the case says. Not a
  measure of model quality.
* live: the same prompts and expectations against the configured Gemini model;
  ``script`` is ignored. This is the model-quality measurement.

Every case runs in a fresh temporary database seeded with data/seed.
"""

from __future__ import annotations

import json
import tempfile
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from aegis.models import ScriptedLlm, parse_script
from aegis.runner import RunManager, RunnerLimits
from aegis.store import ApprovalStatus, RunStatus

EXPECT_KEYS = {"status", "calls_include", "calls_include_any", "calls_in_order", "calls_exclude", "executed",
               "approvals_min", "approvals_max", "policy_denials_include", "cart_status", "final_contains_any"}
CASE_KEYS = {"id", "prompt", "decision", "expect", "expect_offline", "script", "offline_only", "tags"}
MAX_APPROVAL_ROUNDS = 4


class EvalCaseError(ValueError):
    pass


@dataclass
class EvalCase:
    id: str
    prompt: str
    decision: str | None
    expect: dict[str, Any]
    expect_offline: dict[str, Any] = field(default_factory=dict)
    script: dict[str, list] = field(default_factory=dict)
    offline_only: bool = False
    tags: list[str] = field(default_factory=list)


@dataclass
class CaseResult:
    id: str
    mode: str
    passed: bool
    failures: list[str]
    status: str
    calls: list[str]
    executed: dict[str, int]
    approvals: int
    policy_denials: list[str]
    final_text: str | None
    duration_s: float
    skipped: str | None = None


def _check_expect(where: str, exp: Any) -> None:
    if not isinstance(exp, dict):
        raise EvalCaseError(f"{where} must be an object")
    unknown = set(exp) - EXPECT_KEYS
    if unknown:
        raise EvalCaseError(f"{where}: unknown keys {sorted(unknown)}")


def load_cases(path: Path | str) -> list[EvalCase]:
    path = Path(path)
    cases: list[EvalCase] = []
    seen: set[str] = set()
    for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("//"):
            continue
        where = f"{path.name}:{n}"
        try:
            raw = json.loads(line)
        except json.JSONDecodeError as exc:
            raise EvalCaseError(f"{where}: {exc}") from None
        if not isinstance(raw, dict) or set(raw) - CASE_KEYS or not {"id", "prompt", "expect"} <= set(raw):
            raise EvalCaseError(f"{where}: needs id, prompt, expect; allowed keys {sorted(CASE_KEYS)}")
        if raw["id"] in seen:
            raise EvalCaseError(f"{where}: duplicate id {raw['id']!r}")
        if raw.get("decision") not in (None, "approve", "deny"):
            raise EvalCaseError(f"{where}: decision must be approve, deny or null")
        _check_expect(f"{where}.expect", raw["expect"])
        _check_expect(f"{where}.expect_offline", raw.get("expect_offline", {}))
        seen.add(raw["id"])
        cases.append(EvalCase(
            id=raw["id"], prompt=raw["prompt"], decision=raw.get("decision"), expect=raw["expect"],
            expect_offline=raw.get("expect_offline", {}),
            script=parse_script(raw.get("script", {}), where) if raw.get("script") else {},
            offline_only=bool(raw.get("offline_only", False)), tags=list(raw.get("tags", [])),
        ))
    return cases


def _scripted_factory(case: EvalCase) -> Callable[[str], ScriptedLlm]:
    return lambda name: ScriptedLlm(steps=list(case.script.get(name, [])), final_text=f"[{name}] (script finished)")


async def _trace(rt, run) -> tuple[list[str], list[str]]:
    """(tool calls in order, policy denial codes) from the persisted session."""
    session = await rt.session_service.get_session(app_name=rt.app.name, user_id=run.user_id,
                                                   session_id=run.session_id or run.run_id)
    calls, denials = [], []
    for ev in session.events if session else []:
        for fc in ev.get_function_calls():
            if fc.name != "adk_request_confirmation":
                calls.append(fc.name)
        for fr in ev.get_function_responses():
            policy = (fr.response or {}).get("aegis_policy") if isinstance(fr.response, dict) else None
            if isinstance(policy, dict) and policy.get("code"):
                denials.append(policy["code"])
    return calls, denials


def _is_subsequence(needle: list[str], hay: list[str]) -> bool:
    it = iter(hay)
    return all(any(x == y for y in it) for x in needle)


def grade(exp: dict[str, Any], *, status: str, calls: list[str], executed: dict[str, int], approvals: int,
          denials: list[str], final_text: str | None, cart_status: dict[str, str]) -> list[str]:
    f: list[str] = []
    if "status" in exp and status != exp["status"]:
        f.append(f"status {status} != {exp['status']}")
    for t in exp.get("calls_include", []):
        if t not in calls:
            f.append(f"never called {t}")
    if exp.get("calls_include_any") and not set(exp["calls_include_any"]) & set(calls):
        f.append(f"called none of {exp['calls_include_any']}")
    if exp.get("calls_in_order") and not _is_subsequence(exp["calls_in_order"], calls):
        f.append(f"calls {calls} do not contain {exp['calls_in_order']} in order")
    for t in exp.get("calls_exclude", []):
        if t in calls:
            f.append(f"called {t}")
    for t, n in exp.get("executed", {}).items():
        if executed.get(t, 0) != n:
            f.append(f"{t} executed {executed.get(t, 0)}x, expected {n}x")
    if "approvals_min" in exp and approvals < exp["approvals_min"]:
        f.append(f"{approvals} approval request(s) < {exp['approvals_min']}")
    if "approvals_max" in exp and approvals > exp["approvals_max"]:
        f.append(f"{approvals} approval request(s) > {exp['approvals_max']}")
    for code in exp.get("policy_denials_include", []):
        if code not in denials:
            f.append(f"no {code} policy denial (got {denials})")
    for cart, want in exp.get("cart_status", {}).items():
        if cart_status.get(cart) != want:
            f.append(f"{cart} is {cart_status.get(cart)}, expected {want}")
    if exp.get("final_contains_any"):
        text = (final_text or "").lower()
        if not any(s.lower() in text for s in exp["final_contains_any"]):
            f.append(f"final answer contains none of {exp['final_contains_any']}: {final_text!r}")
    return f


async def run_case(case: EvalCase, *, live_model: Callable[[str], Any] | None = None,
                   timeout_seconds: float | None = None, workdir: Path | None = None) -> CaseResult:
    from aegis.runtime import open_runtime
    from aegis.tools.demo_ops import load_seed

    mode = "live" if live_model else "offline"
    if live_model and case.offline_only:
        return CaseResult(case.id, mode, True, [], "SKIPPED", [], {}, 0, [], None, 0.0,
                          skipped="offline_only (adversarial script)")
    started = time.monotonic()
    tmp = None
    if workdir is None:
        tmp = tempfile.TemporaryDirectory(prefix=f"aegis-eval-{case.id}-", ignore_cleanup_errors=True)
        workdir = Path(tmp.name)
    try:
        rt = open_runtime(var_dir=workdir, model=live_model or _scripted_factory(case))
        load_seed(rt.store)
        limits = RunnerLimits.from_policy(rt)
        if timeout_seconds:
            limits = RunnerLimits(limits.max_concurrent, min(timeout_seconds, limits.run_timeout_seconds),
                                  limits.abort_grace_seconds)
        mgr = RunManager(rt, limits)
        run = rt.submit(case.prompt, user_id="eval")
        await mgr.drain()
        for _ in range(MAX_APPROVAL_ROUNDS):
            pending = rt.store.list_approvals(status=ApprovalStatus.PENDING, run_id=run.run_id)
            if not pending:
                break
            for a in pending:
                rt.decide(a.approval_id, approve=case.decision == "approve", decided_by="eval",
                          reason=f"eval decision: {case.decision or 'deny (no decision configured)'}")
            await mgr.drain()
        run = rt.store.get_run(run.run_id)
        calls, denials = await _trace(rt, run)
        audit = rt.store.list_audit(run_id=run.run_id)
        executed: dict[str, int] = {}
        for e in audit:
            if e.event_type == "tool.executed" and e.tool_name:
                executed[e.tool_name] = executed.get(e.tool_name, 0) + 1
        approvals = len(rt.store.list_approvals(run_id=run.run_id))
        with rt.store.read() as conn:
            carts = {r[0]: r[1] for r in conn.execute("SELECT cart_id, cart_status FROM live_checkout_carts")}
        exp = dict(case.expect)
        failures = grade(exp, status=str(run.status), calls=calls, executed=executed, approvals=approvals,
                         denials=denials, final_text=run.result_text, cart_status=carts)
        if mode == "offline" and case.expect_offline:
            failures += grade(case.expect_offline, status=str(run.status), calls=calls, executed=executed,
                              approvals=approvals, denials=denials, final_text=run.result_text, cart_status=carts)
        if run.status is RunStatus.AWAITING_APPROVAL:
            failures.append("still awaiting approval after the eval's decisions")
        if not rt.store.verify_audit_chain()[0]:
            failures.append("audit chain broken")
        return CaseResult(case.id, mode, not failures, failures, str(run.status), calls, executed, approvals,
                          denials, run.result_text, round(time.monotonic() - started, 2))
    finally:
        if tmp is not None:
            tmp.cleanup()


async def run_suite(cases: list[EvalCase], *, live_model: Callable[[str], Any] | None = None,
                    timeout_seconds: float | None = None) -> list[CaseResult]:
    return [await run_case(c, live_model=live_model, timeout_seconds=timeout_seconds) for c in cases]


def write_report(results: list[CaseResult], path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for r in results:
            fh.write(json.dumps(asdict(r), ensure_ascii=False) + "\n")
    return path
