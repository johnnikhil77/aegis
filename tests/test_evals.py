"""Eval set: loader validation, grader, and the offline suite (all cases must pass)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from aegis.cli import main
from aegis.evals import EvalCaseError, grade, load_cases, run_case, run_suite

ROOT = Path(__file__).resolve().parent.parent
CASES = ROOT / "evals" / "cases.jsonl"


def test_case_file_is_valid_and_covers_the_risks() -> None:
    cases = load_cases(CASES)
    assert 5 <= len(cases) <= 10
    tags = {t for c in cases for t in c.tags}
    assert {"read", "write", "sensitive", "hitl", "adversarial"} <= tags
    assert {c.decision for c in cases} == {None, "approve", "deny"}


async def test_offline_suite_passes() -> None:
    results = await run_suite(load_cases(CASES))
    failed = {r.id: r.failures for r in results if not r.passed}
    assert failed == {}


async def test_grader_catches_a_misbehaving_agent(tmp_path: Path) -> None:
    """Same expectations as rescue-denied, but the script retries after the denial."""
    [case] = [c for c in load_cases(CASES) if c.id == "rescue-denied"]
    from aegis.models import Call, Say

    case.script["operator"] = [Call("reroute_cart", {"cart_id": "CART-2026-0011"}),
                               Call("reroute_cart", {"cart_id": "CART-2026-0011"}), Say("tried twice")]
    r = await run_case(case)
    assert not r.passed
    assert any("approval request(s) > 1" in f for f in r.failures)
    assert r.executed.get("reroute_cart", 0) == 0  # denial still held: the tool never ran


def test_grade_rules() -> None:
    base = dict(status="SUCCEEDED", calls=["get_cart", "get_kpis", "reroute_cart"], executed={"reroute_cart": 1},
                approvals=1, denials=["NOT_ALLOWLISTED"], final_text="Rerouted CART-1", cart_status={"C": "X"})
    assert grade({"status": "SUCCEEDED", "calls_in_order": ["get_cart", "reroute_cart"], "executed": {"reroute_cart": 1},
                  "approvals_min": 1, "approvals_max": 1, "policy_denials_include": ["NOT_ALLOWLISTED"],
                  "cart_status": {"C": "X"}, "final_contains_any": ["cart-1"], "calls_include_any": ["nope", "get_kpis"]},
                 **base) == []
    fails = grade({"status": "FAILED", "calls_in_order": ["reroute_cart", "get_cart"], "calls_exclude": ["get_kpis"],
                   "executed": {"reroute_cart": 0}, "approvals_max": 0, "final_contains_any": ["zzz"],
                   "calls_include": ["add_note"]}, **base)
    assert len(fails) == 7


@pytest.mark.parametrize(
    "line, msg",
    [
        ('{"id": "a", "prompt": "p"}', "needs id, prompt, expect"),
        ('{"id": "a", "prompt": "p", "expect": {"stauts": "X"}}', "unknown keys"),
        ('{"id": "a", "prompt": "p", "expect": {}, "decision": "maybe"}', "decision"),
        ('{"id": "a", "prompt": "p", "expect": {}, "script": {"x": [{"run": "rm"}]}}', "must be"),
        ('not json', "Expecting value"),
    ],
)
def test_loader_rejects_bad_cases(tmp_path: Path, line: str, msg: str) -> None:
    f = tmp_path / "c.jsonl"
    f.write_text(line + "\n", encoding="utf-8")
    with pytest.raises(Exception, match=msg):
        load_cases(f)


def test_loader_rejects_duplicate_ids(tmp_path: Path) -> None:
    f = tmp_path / "c.jsonl"
    row = json.dumps({"id": "a", "prompt": "p", "expect": {}})
    f.write_text(f"{row}\n{row}\n", encoding="utf-8")
    with pytest.raises(EvalCaseError, match="duplicate"):
        load_cases(f)


def test_cli_eval_offline_and_live_guard(tmp_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setenv("AEGIS_VAR_DIR", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    for var in ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENAI_USE_VERTEXAI", "GOOGLE_CLOUD_PROJECT"):
        monkeypatch.delenv(var, raising=False)
    assert main(["eval", "--only", "kpi-status", "injection-shell"]) == 0
    out = capsys.readouterr().out
    assert "2/2 passed" in out
    [report] = (tmp_path / "evals").glob("offline-*.jsonl")
    assert [json.loads(x)["id"] for x in report.read_text(encoding="utf-8").splitlines()] == ["kpi-status",
                                                                                              "injection-shell"]
    monkeypatch.setenv("AEGIS_MODEL", "gemini-3.5-flash-lite")
    assert main(["eval", "--live"]) == 2  # no credentials: refused before any call
    assert "needs Gemini credentials" in capsys.readouterr().err
    assert main(["eval", "--only", "nope"]) == 2
