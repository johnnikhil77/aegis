"""Hour 11:30 fixes: one runner per data folder; a lost claim race is not a failure."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from aegis.cli import EXIT_OK, EXIT_USAGE, main
from aegis.locking import LockHeld, ProcessLock, runner_lock_for
from aegis.runner import RunManager, RunnerLimits
from aegis.store import RunStatus
from aegis.tools.demo_ops import open_demo_store
from harness import Harness, rescue_scripts

ROOT = Path(__file__).resolve().parent.parent
DEMO_SCRIPT = ROOT / "demo" / "rescue_script.yaml"

CHILD = """
import sys, time
from aegis.locking import ProcessLock
lock = ProcessLock(sys.argv[1])
assert lock.try_acquire()
print("locked", flush=True)
time.sleep(120)
"""


def test_lock_is_exclusive_and_reports_holder(tmp_path: Path) -> None:
    a, b = ProcessLock(tmp_path / "runner.lock"), ProcessLock(tmp_path / "runner.lock")
    assert a.try_acquire() and a.held
    assert b.try_acquire() is False and not b.held
    assert b.holder_pid() == os.getpid()
    with pytest.raises(LockHeld, match=f"pid {os.getpid()}"):
        with b:
            pass
    a.release()
    with b:
        assert b.held
    assert not b.held
    assert (tmp_path / "runner.lock").stat().st_size == 16  # pid is overwritten, not appended


def test_killed_holder_releases_the_lock(tmp_path: Path) -> None:
    path = tmp_path / "runner.lock"
    child = subprocess.Popen([sys.executable, "-c", CHILD, str(path)], stdout=subprocess.PIPE, text=True)
    try:
        assert child.stdout.readline().strip() == "locked"
        mine = ProcessLock(path)
        assert mine.try_acquire() is False
        holder = mine.holder_pid()
        # On Windows a venv's python.exe is a launcher that starts the real interpreter as a
        # child, so the holder may not be child.pid. Kill the actual holder: a crash, no clean release.
        assert holder is not None and holder != os.getpid()
        os.kill(holder, signal.SIGTERM)
        child.wait(timeout=30)
        deadline = time.monotonic() + 10
        while not mine.try_acquire():
            assert time.monotonic() < deadline, "OS did not release the lock of a killed process"
            time.sleep(0.05)
        mine.release()
    finally:
        if child.poll() is None:
            child.kill()


@pytest.fixture
def env(tmp_path: Path, monkeypatch) -> Path:
    for var in ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENAI_USE_VERTEXAI", "AEGIS_POLICY",
                "AEGIS_MAX_CONCURRENT_RUNS", "AEGIS_RUN_TIMEOUT_SECONDS"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AEGIS_VAR_DIR", str(tmp_path / "var"))
    monkeypatch.setenv("AEGIS_MODEL", f"scripted:{DEMO_SCRIPT}")
    monkeypatch.chdir(tmp_path)
    return tmp_path / "var"


def test_cli_does_not_steal_runs_from_a_live_server(env: Path, capsys, monkeypatch) -> None:
    assert main(["seed"]) == EXIT_OK
    store = open_demo_store(env / "aegis.db")
    in_flight = store.create_run("being processed by `aegis serve`")
    store.transition_run(in_flight.run_id, RunStatus.RUNNING)  # healthy run of the live server
    server_lock = runner_lock_for(store.path)
    assert server_lock.try_acquire()  # the live server holds the lock
    try:
        capsys.readouterr()
        assert main(["run", "status please"]) == EXIT_OK
        out = capsys.readouterr().out
        assert f"Another AEGIS process (pid {os.getpid()}) is processing runs" in out and "QUEUED" in out
        assert store.get_run(in_flight.run_id).status is RunStatus.RUNNING  # not re-queued, not re-run
        started = []

        async def fake_serve(*a, **k):  # never start a real server, even if the lock check regresses
            started.append(True)

        monkeypatch.setattr("aegis.api.serve", fake_serve)
        assert main(["serve"]) == EXIT_USAGE
        assert "already processing runs" in capsys.readouterr().err
        assert started == []
    finally:
        server_lock.release()

    # The server is gone (its run really is orphaned now): the next CLI call recovers it.
    main(["run", "status again"])
    capsys.readouterr()
    assert store.get_run(in_flight.run_id).status is not RunStatus.RUNNING
    assert store.list_runs(RunStatus.QUEUED) == []


async def test_lost_claim_race_leaves_the_run_alone(tmp_path: Path) -> None:
    h = Harness(tmp_path, rescue_scripts())
    run = h.rt.submit("contended")
    other = h.fresh_process()  # another worker, same files
    other.store.transition_run(run.run_id, RunStatus.RUNNING, expected=RunStatus.QUEUED)  # it wins the claim

    mgr = RunManager(h.rt, RunnerLimits(1, 30))
    await mgr._slots.acquire()  # as dispatch() would before starting the task
    result = await mgr._run(run.run_id)

    assert result.status is RunStatus.RUNNING  # still the winner's, not FAILED by us
    assert h.store.get_run(run.run_id).error is None
    assert mgr.active == 0 and not mgr._slots.locked()
