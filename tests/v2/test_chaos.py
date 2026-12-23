"""Chaos harness (docs/v2/failure-recovery-design.md §6.3); Phase 3 edition.

K worker processes (`aegis worker`) work through M scripted runs while the harness:

* injects crashes (``os._exit``) at random fault points, with a seeded probability per hit,
  including right after a claim commits (F10) and right after a run's final transition commits;
* every few seconds either kills a random worker with the OS (SIGKILL / TerminateProcess) or
  stops one gracefully (SIGTERM / CTRL_BREAK_EVENT: drain, release, exit 0);
* cancels about 10 % of the runs at random moments (whatever state they are in);
* restarts every dead or stopped worker under a new id;
* samples invariants while it runs and checks I1-I12 (docs/v2/task-state-machine.md §7) at the end.

Workers poll the queue only every 2 s, so most claims come from wake-up hints, and re-published
hints (reaper) are what pick up retries whose backoff ended.

Every run calls one WRITE tool (add_note), so "exactly one note per run" checks that at-least-once
execution with crashes anywhere still yields exactly-once effects. A cancelled run has at most one.

With AEGIS_CHAOS_PUBSUB=1 the hints travel through the Pub/Sub emulator at AEGIS_TEST_PUBSUB_HOST
(see test_pubsub.py) instead of the database.

Size: AEGIS_CHAOS_RUNS (default 40) runs, AEGIS_CHAOS_WORKERS (default 4) workers, AEGIS_CHAOS_SEED.
The Phase 2 exit gate is 4 workers x 200 runs: AEGIS_CHAOS_RUNS=200.
"""

from __future__ import annotations

import json
import os
import random
import subprocess
import time
from collections import Counter
from pathlib import Path

from aegis.distributed.audit import FileAnchorSink
from aegis.store import IllegalTransition, RunStatus
from aegis.tools.demo_ops import DEMO_SCHEMA
import pgtest
from harness_v2 import V2Harness, graceful_stop, note_scripts

NOTE_CALLS = ["transfer_to_agent", "add_note", "transfer_to_agent"]
RUNS = int(os.environ.get("AEGIS_CHAOS_RUNS", "40"))
WORKERS = int(os.environ.get("AEGIS_CHAOS_WORKERS", "4"))
SEED = int(os.environ.get("AEGIS_CHAOS_SEED", "20261220"))
CAPACITY = 2
MAX_FAILURES = 25  # generous: the point is to finish every run despite the chaos, not to dead-letter


def fault_plan(seed: int) -> dict:
    crash = [("after_claim", 0.02), ("before_effect_commit", 0.03), ("after_effect_commit", 0.04),
             ("after_session_append", 0.006), ("before_session_append", 0.004),
             ("after_claim_commit", 0.02), ("after_transition_commit", 0.03)]
    return {"seed": seed, "faults": [{"point": p, "action": "crash", "probability": prob, "times": None}
                                     for p, prob in crash]}


def sample_invariants(h: V2Harness, max_running_seen: list[int]) -> int:
    with h.store.read() as conn:
        bad_lease = conn.execute(
            "SELECT COUNT(*) FROM runs WHERE (status = 'RUNNING') != (lease_owner IS NOT NULL) "
            "OR (status = 'RUNNING') != (lease_expires_at IS NOT NULL)").fetchone()[0]
        assert bad_lease == 0, "I7: lease columns out of step with status"
        over = conn.execute("SELECT COUNT(*) FROM workers WHERE active_runs > capacity").fetchone()[0]
        assert over == 0, "I12: a worker reports more runs than its capacity"
        # I12: no worker holds more leases than its capacity. (The global RUNNING count may exceed
        # workers x capacity for a while: runs of killed workers stay RUNNING until their leases expire.)
        per_owner = conn.execute("SELECT COALESCE(MAX(n), 0) FROM (SELECT COUNT(*) AS n FROM runs "
                                 "WHERE status = 'RUNNING' GROUP BY lease_owner)").fetchone()[0]
        if per_owner > CAPACITY:
            owner = conn.execute("SELECT lease_owner FROM runs WHERE status = 'RUNNING' GROUP BY lease_owner "
                                 "ORDER BY COUNT(*) DESC LIMIT 1").fetchone()[0]
            held = [r[0] for r in conn.execute("SELECT run_id FROM runs WHERE status = 'RUNNING' AND lease_owner = ?",
                                                (owner,))]
            trail = {r: [(e.event_type, e.actor, e.detail.get("fence"), e.detail.get("reason"))
                         for e in h.store.list_audit(run_id=r, limit=10_000)
                         if e.event_type.startswith("run.")] for r in held}
            log = h.var / "logs" / f"{owner}.log"
            tail = log.read_text(encoding="utf-8", errors="replace")[-8000:] if log.exists() else "(no log)"
            raise AssertionError(f"I12: {owner} holds {per_owner} leases (capacity {CAPACITY}): {trail}\n"
                                 f"--- {owner} log ---\n{tail}")
        max_running_seen.append(per_owner)
        unfinished = conn.execute("SELECT COUNT(*) FROM runs WHERE status NOT IN "
                                  "('SUCCEEDED', 'FAILED', 'CANCELLED', 'TIMED_OUT')").fetchone()[0]
    return unfinished


def emulator_config(monkeypatch):
    """A new topic and subscription with the settings the cloud will use, or None."""
    if os.environ.get("AEGIS_CHAOS_PUBSUB") != "1":
        return None
    from aegis.distributed.pubsub import EMULATOR_ENV, PubSubConfig, create_resources

    monkeypatch.setenv(EMULATOR_ENV, os.environ["AEGIS_TEST_PUBSUB_HOST"])
    tag = f"chaos-{int(time.time())}-{os.getpid()}"
    config = PubSubConfig(f"projects/aegis-test/topics/{tag}", f"projects/aegis-test/subscriptions/{tag}")
    create_resources(config)
    return config


def test_chaos_workers_with_random_crashes_and_kills(tmp_path: Path, monkeypatch) -> None:
    rng = random.Random(SEED)
    pubsub = emulator_config(monkeypatch)
    h = V2Harness(tmp_path, note_scripts(), max_failures=MAX_FAILURES, pubsub=pubsub)
    run_ids = [h.store.create_run(f"chaos {i}", max_failures=MAX_FAILURES).run_id for i in range(RUNS)]
    procs: dict[int, subprocess.Popen] = {}
    generation = Counter()
    stats = Counter()
    claims = Counter()  # of the workers that stopped gracefully

    def start(slot: int) -> None:
        generation[slot] += 1
        procs[slot] = h.spawn_worker(f"w{slot}-{generation[slot]}", fault_plan=fault_plan(rng.randrange(1 << 30)),
                                     idle_exit=None, capacity=CAPACITY, lease_ttl=3.0, poll_interval=2.0, republish_after=1.0,
                                     drain_budget=rng.choice([0, 0.5, 2]), log_dir=tmp_path / "logs",
                                     anchor_file=tmp_path / "anchors" / f"w{slot}-{generation[slot]}.jsonl",
                                     anchor_interval=2.0)
        stats["starts"] += 1

    for slot in range(WORKERS):
        start(slot)
    deadline = time.monotonic() + max(300, RUNS * 4)
    next_kill = time.monotonic() + rng.uniform(2, 5)
    running_seen: list[int] = []
    canceller = pgtest.make_store(tmp_path / "aegis.db", extra_schema=[DEMO_SCHEMA])  # e.g. the API process
    to_cancel = set(rng.sample(run_ids, max(1, RUNS // 10)))
    cancelled: set[str] = set()
    try:
        while True:
            unfinished = sample_invariants(h, running_seen)
            if unfinished == 0:
                break
            assert time.monotonic() < deadline, f"I9: {unfinished} runs unfinished at the deadline ({dict(stats)})"
            for slot, p in list(procs.items()):
                if p.poll() is not None:  # crashed at a fault point (exit 137) or killed
                    stats["crashed" if p.returncode == 137 else "exited"] += 1
                    p.communicate()
                    start(slot)
            if time.monotonic() >= next_kill:
                slot = rng.randrange(WORKERS)
                if rng.random() < 0.5:
                    procs[slot].kill()
                    procs[slot].communicate()
                    stats["killed"] += 1
                else:
                    graceful_stop(procs[slot])
                    try:
                        out, _ = procs[slot].communicate(timeout=60)  # reads its pipes while waiting (wait() could deadlock)
                    except subprocess.TimeoutExpired:
                        procs[slot].kill()
                        out, _ = procs[slot].communicate()
                        log = h.var / "logs" / f"w{slot}-{generation[slot]}.log"
                        raise AssertionError(f"worker did not stop: stdout={(out or '')[-3000:]!r}\n"
                                             f"{log.name}: {log.read_text(encoding='utf-8')[-6000:]}")
                    code = procs[slot].returncode
                    # 137: a fault point fired first. Windows, signal before the new process was ready:
                    # 0xC000013A (no handler installed yet) or 0xC0000142 (still loading its DLLs). Either
                    # way it died as if killed (safe, just not graceful).
                    assert code in (0, 137, 0xC000013A, 0xC0000142), f"graceful stop exited {code}"
                    stats["stopped" if code == 0 else "stopped_early"] += 1
                    if code == 0 and out.strip():  # killed and crashed workers leave no summary
                        summary = json.loads(out.strip().splitlines()[-1])
                        claims["all"] += summary["claimed"]
                        claims["hinted"] += summary["hinted_claims"]
                start(slot)
                next_kill = time.monotonic() + rng.uniform(2, 5)
            for run_id in list(to_cancel):
                if rng.random() < 0.02:
                    to_cancel.discard(run_id)
                    try:
                        canceller.request_cancel(run_id, by="chaos")
                        cancelled.add(run_id)
                    except IllegalTransition:
                        pass  # already finished
                    stats["cancel_requests"] += 1
            time.sleep(0.25)
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
            p.communicate()

    print(f"\nchaos: {RUNS} runs, {WORKERS} workers, seed {SEED}: {dict(stats)}")
    print(f"chaos: hints through {'Pub/Sub' if pubsub else 'the database'}; of {claims['all']} claims by workers that "
          f"stopped gracefully, {claims['hinted']} came from a hint")
    store = h.store
    # I9 and I8: every run finished; none needed its whole failure budget.
    statuses = Counter(store.get_run(r).status for r in run_ids)
    assert set(statuses) <= {RunStatus.SUCCEEDED, RunStatus.CANCELLED}, statuses
    for run_id in run_ids:
        if store.get_run(run_id).status is RunStatus.CANCELLED:
            assert run_id in cancelled, run_id  # only runs someone cancelled
    stats["cancelled"] = statuses[RunStatus.CANCELLED]
    total_failures = 0
    for run_id in run_ids:
        info = store.lease_info(run_id)
        assert info.failures < info.max_failures  # I8
        total_failures += info.failures
        # I1/I7 at rest: no lease left behind.
        assert info.lease_owner is None and info.lease_expires_at is None
        events = store.list_audit(run_id=run_id, limit=10_000)
        # I2: fences 1..k, one per claim, in order.
        fences = [e.detail["fence"] for e in events if e.event_type == "run.claimed"]
        assert fences == list(range(1, len(fences) + 1)), (run_id, fences)
        # I3: every effect committed under the fence current at the time.
        current = 0
        for e in events:
            if e.event_type == "run.claimed":
                current = e.detail["fence"]
            elif e.event_type == "tool.fenced":
                assert e.detail["fence"] == current, (run_id, e.seq)
        # I4 + exactly-once effect: one execution record and one note per finished run, at most
        # one for a cancelled one.
        if store.get_run(run_id).status is RunStatus.SUCCEEDED:
            assert len(h.executions(run_id)) == 1, run_id
            assert len(h.notes(run_id)) == 1, run_id
            # The session holds one consistent history (no interleaved zombie events).
            assert h.session_function_calls(run_id) == NOTE_CALLS, run_id
        else:
            assert len(h.executions(run_id)) == len(h.notes(run_id)) <= 1, run_id
            calls = h.session_function_calls(run_id)
            assert calls == NOTE_CALLS[:len(calls)], run_id
    assert max(running_seen) <= CAPACITY  # I12, per worker
    report = store.verify_audit()  # I10: sealed v1 chain, every run chain, the anchor chain
    assert report.ok, report.problems
    exports = sorted((tmp_path / "anchors").glob("*.jsonl"))
    for path in exports:  # every anchor any worker exported, killed ones included, still matches
        external = store.verify_audit(sink=FileAnchorSink(path))
        assert external.ok, (path.name, external.problems)
    print(f"chaos: audit has {report.chains} run chains, {report.anchors} anchors; {len(exports)} anchor files checked")
    print(f"chaos: {total_failures} counted failures recovered; most leases held by one worker: "
          f"{max(running_seen)}")
    assert stats["killed"] + stats["crashed"] > 0  # the harness really injected failures
    assert stats["stopped"] > 0 and stats["cancel_requests"] > 0
