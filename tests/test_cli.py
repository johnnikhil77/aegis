"""Hour 8:30: CLI end to end with the offline scripted model."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from aegis.cli import EXIT_AWAITING, EXIT_OK, EXIT_RUN_FAILED, EXIT_USAGE, main
from aegis.tools.demo_ops import OPEN, RESCUED, open_demo_store

ROOT = Path(__file__).resolve().parent.parent
DEMO_SCRIPT = ROOT / "demo" / "rescue_script.yaml"
CART = "CART-2026-0002"


@pytest.fixture
def env(tmp_path: Path, monkeypatch) -> Path:
    for var in ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENAI_USE_VERTEXAI", "GOOGLE_CLOUD_PROJECT",
                "AEGIS_POLICY", "AEGIS_MAX_CONCURRENT_RUNS", "AEGIS_RUN_TIMEOUT_SECONDS"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AEGIS_VAR_DIR", str(tmp_path / "var"))
    monkeypatch.setenv("AEGIS_MODEL", f"scripted:{DEMO_SCRIPT}")
    monkeypatch.chdir(tmp_path)  # no stray .env from the repo
    return tmp_path / "var"


def cli(capsys, *argv: str) -> tuple[int, str, str]:
    code = main(list(argv))
    out, err = capsys.readouterr()
    return code, out, err


def cart_status(var: Path) -> str:
    with open_demo_store(var / "aegis.db").read() as conn:
        return conn.execute("SELECT cart_status FROM live_checkout_carts WHERE cart_id = ?", (CART,)).fetchone()[0]


def approval_id(out: str) -> str:
    m = re.search(r"Approval needed (apr-[0-9a-f]{12})", out)
    assert m, out
    return m.group(1)


def test_full_flow_approve(env: Path, capsys) -> None:
    assert cli(capsys, "seed")[0] == EXIT_OK
    code, out, _ = cli(capsys, "run", "Rescue the most valuable at-risk VIP cart")
    assert code == EXIT_AWAITING, out
    assert "offline script" in out and "AWAITING_APPROVAL" in out and f'"cart_id": "{CART}"' in out
    apr = approval_id(out)
    run_id = re.search(r"Submitted (run-[0-9a-f]{12})", out).group(1)
    assert cart_status(env) == OPEN

    code, out, _ = cli(capsys, "approvals", "list")
    assert code == EXIT_OK and apr in out and "reroute_cart" in out

    code, out, _ = cli(capsys, "approve", apr, "--reason", "VIP at risk")
    assert code == EXIT_OK, out
    assert f"Approved {apr}" in out and "SUCCEEDED" in out and "Coordinator:" in out
    assert cart_status(env) == RESCUED

    code, out, _ = cli(capsys, "runs", "show", run_id)
    assert code == EXIT_OK
    for needle in ("tool.executed", "approval.approved", "agent.transfer", "CONSUMED", "cli:"):
        assert needle in out, needle
    code, out, _ = cli(capsys, "runs", "show", run_id, "--json")
    detail = json.loads(out)
    assert detail["run"]["status"] == "SUCCEEDED" and detail["approvals"][0]["status"] == "CONSUMED"

    assert cli(capsys, "runs", "list")[1].count(run_id) == 1
    assert cli(capsys, "approvals", "list")[1].strip() == "No pending approvals."
    assert cli(capsys, "audit", "verify") == (EXIT_OK, "Audit chain OK.\n", "")

    code, out, _ = cli(capsys, "approve", apr)  # second decision on the same approval
    assert code == EXIT_USAGE and "Not recorded" in out
    assert cart_status(env) == RESCUED


def test_deny_leaves_cart_untouched(env: Path, capsys) -> None:
    cli(capsys, "seed")
    code, out, _ = cli(capsys, "run", "Rescue it")
    code, out, _ = cli(capsys, "deny", approval_id(out), "--reason", "no")
    assert code == EXIT_OK and "Denied" in out
    assert cart_status(env) == OPEN
    assert "tool.rejected" in cli(capsys, "runs", "show", re.search(r"for run (run-\w+)", out).group(1))[1]


def test_queue_only_then_approve_no_resume(env: Path, capsys) -> None:
    cli(capsys, "seed")
    code, out, _ = cli(capsys, "run", "--queue-only", "Rescue it")
    assert code == EXIT_OK and "QUEUED" in out
    run_id = re.search(r"Submitted (run-\w+)", out).group(1)
    assert run_id in cli(capsys, "runs", "list", "--status", "queued")[1]


def test_errors_are_clear_and_exit_2(env: Path, capsys, monkeypatch) -> None:
    code, _, err = cli(capsys, "run", "anything")
    assert code == EXIT_USAGE and "aegis seed" in err  # not seeded yet

    cli(capsys, "seed")
    monkeypatch.setenv("AEGIS_MODEL", "gemini-3.5-flash-lite")
    code, _, err = cli(capsys, "run", "anything")
    assert code == EXIT_USAGE and "needs Gemini credentials" in err

    monkeypatch.setenv("AEGIS_MODEL", f"scripted:{DEMO_SCRIPT}")
    assert cli(capsys, "approve", "apr-000000000000")[0] == EXIT_USAGE
    assert cli(capsys, "runs", "show", "run-nope")[0] == EXIT_USAGE
    assert cli(capsys, "run", "x" * 2001)[0] == EXIT_USAGE
    code, _, err = cli(capsys, "serve", "--host", "0.0.0.0")
    assert code == EXIT_USAGE and "loopback" in err

    bad = env.parent / "bad_policy.yaml"
    bad.write_text("version: 1\nagents: {}\nsurprise: true\n", encoding="utf-8")
    code, _, err = cli(capsys, "--policy", str(bad), "run", "x")
    assert code == EXIT_USAGE and "policy" in err.lower()


def test_failed_run_exit_code(env: Path, capsys, monkeypatch) -> None:
    cli(capsys, "seed")
    monkeypatch.setenv("AEGIS_RUN_TIMEOUT_SECONDS", "0.001")  # lowers the policy limit: run times out
    code, out, _ = cli(capsys, "run", "anything")
    assert code == EXIT_RUN_FAILED and "TIMED_OUT" in out


def test_console_script_end_to_end(tmp_path: Path) -> None:
    """The installed `aegis` entry point, in real processes."""
    exe = Path(sys.executable).with_name("aegis.exe" if os.name == "nt" else "aegis")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GOOGLE_", "GEMINI_", "AEGIS_"))}
    env.update(AEGIS_VAR_DIR=str(tmp_path / "var"), AEGIS_MODEL=f"scripted:{DEMO_SCRIPT}")

    def run(*a: str) -> subprocess.CompletedProcess:
        return subprocess.run([str(exe), *a], capture_output=True, text=True, env=env, cwd=tmp_path, timeout=120)

    assert run("seed").returncode == 0
    r = run("run", "Rescue the top cart")
    assert r.returncode == EXIT_AWAITING, r.stdout + r.stderr
    r = run("approve", approval_id(r.stdout))
    assert r.returncode == EXIT_OK and "SUCCEEDED" in r.stdout, r.stdout + r.stderr


def test_dotenv_is_found_from_the_working_folder_only(tmp_path: Path, monkeypatch) -> None:
    """Regression: .env was located from the package's own path, so the project's real
    GOOGLE_API_KEY leaked into runs (and tests) started from any other folder."""
    import dotenv

    seen = []
    monkeypatch.setattr(dotenv, "load_dotenv", lambda path=None, **kw: seen.append(path) or False)
    work = tmp_path / "proj" / "sub"
    work.mkdir(parents=True)
    monkeypatch.chdir(work)
    main(["--var-dir", str(tmp_path / "var"), "runs", "list"])
    assert seen == [""]  # nothing found above the working folder: not the repo's .env

    (tmp_path / "proj" / ".env").write_text("AEGIS_TEST_MARKER=1\n", encoding="utf-8")
    main(["--var-dir", str(tmp_path / "var"), "runs", "list"])
    assert Path(seen[-1]) == tmp_path / "proj" / ".env"
