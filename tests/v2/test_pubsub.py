"""Phase 6: wake-up hints over Pub/Sub. The message rules and the worker's side need no server; the
rest runs against Google's emulator when AEGIS_TEST_PUBSUB_HOST names one, on this machine only:

    docker run -d --name aegis-pubsub-test -p 127.0.0.1:8085:8085 \\
        gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators \\
        gcloud beta emulators pubsub start --project=aegis-test --host-port=0.0.0.0:8085
    AEGIS_TEST_PUBSUB_HOST=127.0.0.1:8085

Workers here poll the queue only every 60 s, so a run that starts sooner was started by a hint.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import sys
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import pgtest
from aegis.cli import EXIT_OK, EXIT_USAGE, main
from aegis.distributed import pubsub as ps
from aegis.distributed.backend import open_store
from aegis.distributed.wakeups import StoreWakeupBus
from aegis.store import RunStatus
from harness_v2 import V2Harness, finish, note_scripts

HOST = os.environ.get("AEGIS_TEST_PUBSUB_HOST")
TOPIC, SUBSCRIPTION = "projects/aegis-test/topics/wakeups", "projects/aegis-test/subscriptions/workers"
SLOW_POLL = {"poll_interval": 60.0, "republish_after": 60.0}

emulator = pytest.mark.skipif(not HOST, reason="AEGIS_TEST_PUBSUB_HOST is not set")
needs_library = pytest.mark.skipif(importlib.util.find_spec("google.cloud.pubsub_v1") is None,
                                   reason="the pubsub extra is not installed")


def until(check: Callable[[], Any], timeout: float = 20.0) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if out := check():
            return out
        time.sleep(0.02)
    raise AssertionError("timed out")


# ---- the message (S11) -------------------------------------------------------------------
def test_a_wakeup_carries_only_a_run_id() -> None:
    assert json.loads(ps.encode_wakeup("run-0a1b")) == {"v": 1, "run_id": "run-0a1b"}
    assert ps.decode_wakeup(ps.encode_wakeup("run-0a1b")) == "run-0a1b"
    assert ps.decode_wakeup(b'{"v":1,"run_id":"run-1","task":"rm","status":"SUCCEEDED"}') == "run-1"  # ignored
    with pytest.raises(ps.MalformedWakeup):
        ps.encode_wakeup("run-1\n; DROP TABLE runs")


@pytest.mark.parametrize("data", [
    b"", b"run-1", b"\xff\xfe", b"[]", b"null", b'"run-1"', b"{}", b'{"v":1}', b'{"run_id":"run-1"}',
    b'{"v":2,"run_id":"run-1"}', b'{"v":true,"run_id":"run-1"}', b'{"v":"1","run_id":"run-1"}',
    b'{"v":1,"run_id":7}', b'{"v":1,"run_id":["run-1"]}', b'{"v":1,"run_id":"apr-1"}', b'{"v":1,"run_id":"run-"}',
    b'{"v":1,"run_id":"run-1\\n"}', b'{"v":1,"run_id":"run-1 OR 1=1"}', b'{"v":1,"run_id":"run-' + b"a" * 65 + b'"}',
    b'{"v":1,"run_id":"run-1","pad":"' + b"x" * 600 + b'"}', b"[" * 500,
])
def test_malformed_messages_are_refused_without_quoting_them(data: bytes) -> None:
    with pytest.raises(ps.MalformedWakeup) as err:
        ps.decode_wakeup(data)
    assert "run-1" not in str(err.value) and "OR 1=1" not in str(err.value)


class FakeMessage:
    def __init__(self, data: bytes, attempt: int | None) -> None:
        self.data, self.delivery_attempt, self.message_id = data, attempt, "m1"
        self.answers: list[str] = []

    def ack(self) -> None:
        self.answers.append("ack")

    def nack(self) -> None:
        self.answers.append("nack")


def quiet_subscription() -> ps.PubSubWakeupSubscription:
    """A subscription whose stream never opened: the tests deliver messages by hand."""
    def refuse() -> None:
        raise RuntimeError("no stream in this test")
    return ps.PubSubWakeupSubscription(SimpleNamespace(SubscriberClient=refuse), SUBSCRIPTION, limit=5)


@pytest.mark.parametrize(("attempt", "answer"), [(1, "nack"), (3, "nack"), (4, "ack"), (9, "ack"), (None, "ack")])
def test_good_hints_are_given_back_but_never_reach_the_dead_letter_topic(attempt: int | None, answer: str) -> None:
    sub = quiet_subscription()
    m = FakeMessage(ps.encode_wakeup("run-1"), attempt)
    sub._on_message(m)
    assert sub.poll() == ["run-1"] and m.answers == []
    sub.settle("run-1", done=False)
    assert m.answers == [answer]


@pytest.mark.parametrize(("attempt", "answer"), [(1, "nack"), (5, "nack"), (None, "ack")])
def test_malformed_messages_go_to_the_dead_letter_topic_if_there_is_one(attempt: int | None, answer: str) -> None:
    sub = quiet_subscription()
    m = FakeMessage(b"garbage", attempt)
    sub._on_message(m)
    assert m.answers == [answer] and sub.poll() == []


def test_every_copy_of_a_hint_is_answered_once() -> None:
    sub = quiet_subscription()
    copies = [FakeMessage(ps.encode_wakeup("run-1"), 1) for _ in range(3)]
    for m in copies[:2]:
        sub._on_message(m)
    assert sub.poll() == ["run-1"]
    sub._on_message(copies[2])  # arrives while the first two are being acted on
    sub.settle("run-1", done=True)
    assert [m.answers for m in copies] == [["ack"], ["ack"], []]
    sub.close()
    assert copies[2].answers == ["nack"]
    late = FakeMessage(ps.encode_wakeup("run-2"), 1)
    sub._on_message(late)
    assert late.answers == ["nack"] and sub.poll() == []


# ---- configuration -----------------------------------------------------------------------
def test_configuration_is_all_or_nothing_and_needs_the_emulator() -> None:
    both = {ps.TOPIC_ENV: TOPIC, ps.SUBSCRIPTION_ENV: SUBSCRIPTION}
    assert ps.pubsub_config({}) is None
    assert ps.pubsub_config({**both, ps.EMULATOR_ENV: "127.0.0.1:1"}) == ps.PubSubConfig(TOPIC, SUBSCRIPTION)
    for env, message in [({ps.TOPIC_ENV: TOPIC}, "both"), ({ps.SUBSCRIPTION_ENV: SUBSCRIPTION}, "both"),
                         ({**both, ps.TOPIC_ENV: "wakeups"}, "projects/PROJECT/topics"),
                         ({**both, ps.SUBSCRIPTION_ENV: TOPIC}, "projects/PROJECT/subscriptions"),
                         ({**both, ps.CLOUD_PROJECT_ENV: "other-project"}, "not both"),
                         (both, "only if AEGIS_CLOUD_PROJECT names")]:
        with pytest.raises(ps.PubSubConfigError, match=message):
            ps.pubsub_config({ps.EMULATOR_ENV: "127.0.0.1:1", **env} if env is not both else env)


def test_google_cloud_needs_the_projects_name() -> None:
    project = TOPIC.split("/")[1]
    both = {ps.TOPIC_ENV: TOPIC, ps.SUBSCRIPTION_ENV: SUBSCRIPTION}
    assert ps.pubsub_config({**both, ps.CLOUD_PROJECT_ENV: project}) == ps.PubSubConfig(TOPIC, SUBSCRIPTION)
    elsewhere = SUBSCRIPTION.replace(project, "other-project")
    for env in ({**both, ps.CLOUD_PROJECT_ENV: "other-project"}, {**both, ps.CLOUD_PROJECT_ENV: "1"},
                {**both, ps.SUBSCRIPTION_ENV: elsewhere, ps.CLOUD_PROJECT_ENV: project}):
        with pytest.raises(ps.PubSubConfigError, match="must belong"):
            ps.pubsub_config(env)


def test_google_cloud_is_never_contacted_by_mistake(tmp_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setenv(ps.TOPIC_ENV, TOPIC)
    monkeypatch.setenv(ps.SUBSCRIPTION_ENV, SUBSCRIPTION)
    monkeypatch.setattr(ps, "_library", lambda: pytest.fail("the client library was loaded"))
    with pytest.raises(ps.PubSubConfigError, match="only if"):
        open_store(tmp_path / "aegis.db")
    assert not (tmp_path / "aegis.db").exists()
    with pytest.raises(ps.PubSubConfigError, match="emulator only"):
        ps.create_resources(ps.PubSubConfig(TOPIC, SUBSCRIPTION))
    assert main(["--var-dir", str(tmp_path), "pubsub", "init"]) == EXIT_USAGE
    assert "only if" in capsys.readouterr().err
    monkeypatch.setenv(ps.CLOUD_PROJECT_ENV, TOPIC.split("/")[1])  # resources there come from Terraform
    with pytest.raises(ps.PubSubConfigError, match="emulator only"):
        ps.create_resources(ps.PubSubConfig(TOPIC, SUBSCRIPTION))


def test_a_missing_package_is_explained(tmp_path: Path, monkeypatch) -> None:
    for name, value in ((ps.TOPIC_ENV, TOPIC), (ps.SUBSCRIPTION_ENV, SUBSCRIPTION), (ps.EMULATOR_ENV, "127.0.0.1:1")):
        monkeypatch.setenv(name, value)
    monkeypatch.setitem(sys.modules, "google.cloud.pubsub_v1", None)
    monkeypatch.delattr("google.cloud.pubsub_v1", raising=False)
    with pytest.raises(ps.PubSubConfigError, match="--extra pubsub"):
        open_store(tmp_path / "aegis.db")


def test_without_configuration_hints_stay_in_the_database(tmp_path: Path) -> None:
    with pgtest.cli_env(tmp_path / "aegis.db"):
        assert isinstance(open_store(tmp_path / "aegis.db").wakeups, StoreWakeupBus)


# ---- the worker's side -------------------------------------------------------------------
class ScriptedSubscription:
    def __init__(self, hints: list[str]) -> None:
        self.hints, self.settled, self.closed = hints, [], 0

    def poll(self) -> list[str]:
        out, self.hints = self.hints, []
        return out

    def settle(self, run_id: str, *, done: bool) -> None:
        self.settled.append((run_id, done))

    def close(self) -> None:
        self.closed += 1


def test_a_worker_answers_every_hint(tmp_path: Path, monkeypatch) -> None:
    """Claimed or not claimable: done. No free slot, or the store failed: offered to others."""
    h = V2Harness(tmp_path, note_scripts())
    done = h.store.create_run("done").run_id
    assert h.drain().outcomes == {"SUCCEEDED": 1}
    runs = [h.store.create_run(f"note {i}").run_id for i in range(3)]
    worker = h.worker("A", capacity=1, **SLOW_POLL)
    sub = ScriptedSubscription([runs[0], done, "run-unknown", runs[1], runs[2]])
    monkeypatch.setattr(worker.store.wakeups, "subscribe", lambda **kw: sub)
    real, broken = worker.store.claim, [runs[0]]

    def claim(run_id: str, *args: Any, **kw: Any) -> Any:
        if run_id in broken:
            broken.remove(run_id)
            raise OSError("store down")
        return real(run_id, *args, **kw)

    monkeypatch.setattr(worker.store, "claim", claim)
    monkeypatch.setattr(worker, "_fill", lambda: 0)  # hints only
    stats = asyncio.run(worker.run(idle_exit=0.3))
    assert sub.settled == [(runs[0], False), (done, True), ("run-unknown", True), (runs[1], True), (runs[2], False)]
    assert stats.outcomes == {"SUCCEEDED": 1} and stats.hinted_claims == 1 and sub.closed == 1


def test_a_stopping_worker_tells_others_of_the_runs_it_handed_back(tmp_path: Path, monkeypatch) -> None:
    """In this order: stop listening (or it would take its own hints), hand back, wait until sent."""
    h = V2Harness(tmp_path, note_scripts())
    run = h.store.create_run("note").run_id
    worker = h.worker("A", model=h.slow_model(30), drain_budget=0)
    order: list[str] = []
    sub = ScriptedSubscription([])
    monkeypatch.setattr(sub, "close", lambda: order.append("close"))
    monkeypatch.setattr(worker.store.wakeups, "subscribe", lambda **kw: sub)
    monkeypatch.setattr(worker.store.wakeups, "publish", lambda run_id: order.append(f"publish {run_id}"))
    monkeypatch.setattr(worker.store.wakeups, "flush", lambda timeout=5.0: order.append("flush") or True)

    async def go() -> None:
        stop = asyncio.Event()
        task = asyncio.create_task(worker.run(stop))
        while h.store.get_run(run).status is not RunStatus.RUNNING:
            await asyncio.sleep(0.05)
        stop.set()
        await task

    asyncio.run(go())
    assert order == ["close", f"publish {run}", "flush"]
    assert h.store.get_run(run).status is RunStatus.QUEUED


@needs_library
def test_publishing_never_blocks_or_fails_a_run_when_pubsub_is_down(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv(ps.EMULATOR_ENV, "127.0.0.1:1")
    h = V2Harness(tmp_path, note_scripts(), pubsub=ps.PubSubConfig(TOPIC, SUBSCRIPTION))
    started = time.monotonic()
    runs = [h.store.create_run(f"note {i}").run_id for i in range(3)]
    assert time.monotonic() - started < 5
    assert h.store.due_for_wakeup(stale_after=60) == []  # recorded as announced, so the reaper waits its turn
    assert h.store.wakeups.flush(0.1) is False
    stats = asyncio.run(h.worker("A").run(idle_exit=0.5))
    assert stats.outcomes == {"SUCCEEDED": 3} and stats.hinted_claims == 0
    assert all(h.store.get_run(r).status is RunStatus.SUCCEEDED for r in runs)


def test_a_broken_client_does_not_stop_runs_from_being_created(tmp_path: Path, monkeypatch, caplog) -> None:
    def broken(**kw: Any) -> None:
        raise OSError("no credentials")

    h = V2Harness(tmp_path, note_scripts())
    monkeypatch.setattr(ps, "_library", lambda: SimpleNamespace(PublisherClient=broken, types=SimpleNamespace(
        PublisherOptions=broken, PublishFlowControl=broken, LimitExceededBehavior=SimpleNamespace(ERROR=None))))
    monkeypatch.setattr(ps, "_publish_retry", lambda: None)
    h.store.wakeups = ps.PubSubWakeupBus(h.store, ps.PubSubConfig(TOPIC, SUBSCRIPTION))
    run = h.store.create_run("note").run_id
    h.store.wakeups.publish_many(["not a run id"])
    assert h.store.get_run(run).status is RunStatus.QUEUED and "could not publish wake-ups" in caplog.text
    assert h.store.wakeups.flush(0) is True


@needs_library
def test_unsent_hints_are_bounded(monkeypatch, caplog) -> None:
    monkeypatch.setenv(ps.EMULATOR_ENV, "127.0.0.1:1")
    monkeypatch.setattr(ps, "MAX_UNSENT", 5)
    bus = ps.PubSubWakeupBus(SimpleNamespace(record_wakeups=lambda r: None), ps.PubSubConfig(TOPIC, SUBSCRIPTION))
    bus.publish_many([f"run-{i}" for i in range(50)])
    assert len(bus._unsent) <= 5
    assert caplog.text.count("could not publish wake-ups") == 1  # not once per hint


# ---- the emulator ------------------------------------------------------------------------
def new_config(**settings: Any) -> ps.PubSubConfig:
    tag = uuid.uuid4().hex[:10]
    c = ps.PubSubConfig(f"projects/aegis-test/topics/t-{tag}", f"projects/aegis-test/subscriptions/s-{tag}")
    assert len(ps.create_resources(c, min_backoff=0.5, max_backoff=1, **settings)) == 4
    return c


@pytest.fixture
def config(monkeypatch) -> ps.PubSubConfig:
    """A new topic, subscription and dead-letter pair, with short retries."""
    monkeypatch.setenv(ps.EMULATOR_ENV, HOST or "")
    return new_config()


def publish(config: ps.PubSubConfig, *messages: bytes) -> None:
    """As anyone allowed to publish to the topic could."""
    from google.cloud import pubsub_v1

    client = pubsub_v1.PublisherClient()
    for future in [client.publish(config.topic, m) for m in messages]:
        future.result(timeout=10)


def pull(subscription: str, *, count: int = 1, timeout: float = 20.0) -> list[bytes]:
    from google.api_core.exceptions import DeadlineExceeded
    from google.cloud import pubsub_v1

    out: list[bytes] = []
    deadline = time.monotonic() + timeout
    with pubsub_v1.SubscriberClient() as client:
        while len(out) < count and time.monotonic() < deadline:
            try:
                got = client.pull(request={"subscription": subscription, "max_messages": 10}, timeout=1, retry=None)
            except DeadlineExceeded:
                continue
            for m in got.received_messages:
                out.append(m.message.data)
                client.acknowledge(request={"subscription": subscription, "ack_ids": [m.ack_id]})
    return out


def run_workers(*workers: Any, until_done: Callable[[], bool], timeout: float = 40.0) -> list[Any]:
    """Run in-process workers until ``until_done``; then stop them."""
    async def go() -> list[Any]:
        stop = asyncio.Event()
        tasks = [asyncio.create_task(w.run(stop)) for w in workers]
        deadline = time.monotonic() + timeout
        while not until_done() and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        stop.set()
        return await asyncio.gather(*tasks)
    return asyncio.run(go())


def finished(h: V2Harness, *runs: str) -> Callable[[], bool]:
    return lambda: all(h.store.get_run(r).status is RunStatus.SUCCEEDED for r in runs)


@emulator
def test_a_hint_starts_a_run(tmp_path: Path, config) -> None:
    h = V2Harness(tmp_path, note_scripts(), pubsub=config)
    created: list[str] = []

    def once_active() -> bool:
        if not created and any(w.state == "ACTIVE" for w in h.store.list_workers()):
            time.sleep(0.3)  # past the first poll of the queue
            created.append(h.store.create_run("note").run_id)
        return bool(created) and finished(h, *created)()

    [stats] = run_workers(h.worker("A", **SLOW_POLL), until_done=once_active)
    assert stats.outcomes == {"SUCCEEDED": 1} and stats.hinted_claims == 1
    assert len(h.notes(created[0])) == 1


@emulator
def test_only_run_ids_are_sent(tmp_path: Path, config) -> None:
    h = V2Harness(tmp_path, note_scripts(), pubsub=config)
    run = h.store.create_run("the customer's phone number is 555-0100", user_id="alice")
    assert pull(config.subscription) == [b'{"v":1,"run_id":"' + run.run_id.encode() + b'"}']


@emulator
def test_malformed_wakeup_is_dropped(tmp_path: Path, config) -> None:
    """S11: garbage changes nothing, does not disturb the worker, and ends in the dead-letter topic."""
    h = V2Harness(tmp_path, note_scripts(), pubsub=config)
    before = len(h.store.list_audit(limit=10_000))
    bad = [b"garbage", b'{"v":1,"run_id":"run-1; DROP TABLE runs"}', b'{"v":9,"run_id":"run-1"}']
    publish(config, *bad)
    dead: list[bytes] = []
    watcher = threading.Thread(target=lambda: dead.extend(pull(config.dead_letter_subscription, count=3)))
    watcher.start()
    [stats] = run_workers(h.worker("A", **SLOW_POLL), until_done=lambda: not watcher.is_alive())
    watcher.join()
    assert sorted(dead) == sorted(bad)
    assert stats.claimed == 0 and len(h.store.list_audit(limit=10_000)) == before
    run = h.store.create_run("note").run_id  # and the queue still works
    run_workers(h.worker("B", **SLOW_POLL), until_done=finished(h, run))
    assert finished(h, run)()


@emulator
def test_forged_wakeup_for_terminal_run_is_noop(tmp_path: Path, config) -> None:
    """S11: a late, repeated or forged hint for a finished, parked or unknown run does nothing."""
    h = V2Harness(tmp_path, note_scripts(), pubsub=config)
    done = h.store.create_run("note").run_id
    assert h.drain().outcomes == {"SUCCEEDED": 1}
    cancelled = h.store.create_run("cancelled").run_id
    h.store.request_cancel(cancelled, by="someone")
    before = [(e.event_type, e.run_id) for e in h.store.list_audit(limit=10_000)]
    publish(config, *[ps.encode_wakeup(r) for r in (done, cancelled, "run-doesnotexist") for _ in range(5)])
    end = time.monotonic() + 3
    [stats] = run_workers(h.worker("A", **SLOW_POLL), until_done=lambda: time.monotonic() > end)
    assert stats.claimed == 0
    assert [(e.event_type, e.run_id) for e in h.store.list_audit(limit=10_000)] == before
    assert len(h.notes(done)) == 1
    assert pull(config.dead_letter_subscription, timeout=2) == []


@emulator
def test_duplicated_hints_claim_once(tmp_path: Path, config) -> None:
    """F6 over Pub/Sub: 50 copies of each hint, shared by four workers."""
    h = V2Harness(tmp_path, note_scripts(), pubsub=config)
    runs = [h.store.create_run(f"note {i}").run_id for i in range(4)]
    publish(config, *[ps.encode_wakeup(r) for r in runs for _ in range(50)])
    run_workers(*(h.worker(f"w{i}", lease_ttl=20.0) for i in range(4)), until_done=finished(h, *runs))
    for r in runs:
        assert [fence for _, fence in h.claims(r)] == [1] and len(h.notes(r)) == 1


@emulator
def test_a_dropped_hint_is_announced_again(tmp_path: Path, config, monkeypatch) -> None:
    """F7: the only hint is lost. No worker polls, so the run can only start through the reaper."""
    h = V2Harness(tmp_path, note_scripts(), pubsub=config)
    worker = h.worker("A", poll_interval=60.0, republish_after=1.0)
    monkeypatch.setattr(worker, "_fill", lambda: 0)
    monkeypatch.setattr(h.store.wakeups, "_send", lambda data: None)  # dropped on the way
    run = h.store.create_run("note").run_id
    [stats] = run_workers(worker, until_done=finished(h, run))
    assert stats.outcomes == {"SUCCEEDED": 1} and stats.hinted_claims == 1


@emulator
def test_lost_wakeups_still_complete(tmp_path: Path, config, monkeypatch) -> None:
    """F7: every message is lost, always. Polling alone finishes every run."""
    monkeypatch.setattr(ps.PubSubWakeupBus, "_send", lambda self, data: None)
    h = V2Harness(tmp_path, note_scripts(), pubsub=config)
    runs = [h.store.create_run(f"note {i}").run_id for i in range(3)]
    [stats] = run_workers(h.worker("A", poll_interval=0.5), until_done=finished(h, *runs))
    assert stats.outcomes == {"SUCCEEDED": 3} and stats.hinted_claims == 0


@emulator
def test_a_full_worker_passes_hints_on(tmp_path: Path, config, monkeypatch) -> None:
    """Each hint reaches one worker. If that one has no free slot, another must still hear of the run.
    (More deliveries than usual: a hint may well come back to the full worker several times.)"""
    monkeypatch.setattr(ps, "GIVE_UP_AFTER", 90)
    h = V2Harness(tmp_path, note_scripts(), pubsub=new_config(max_delivery_attempts=100))
    busy, idle = h.worker("busy", capacity=1, **SLOW_POLL), h.worker("idle", capacity=4, **SLOW_POLL)
    monkeypatch.setattr(busy, "_free_slots", lambda: 0)
    monkeypatch.setattr(idle, "_fill", lambda: 0)
    runs = [h.store.create_run(f"note {i}").run_id for i in range(4)]
    stats = run_workers(busy, idle, until_done=finished(h, *runs))
    assert stats[0].claimed == 0 and stats[1].hinted_claims == 4


@emulator
def test_unanswered_hints_are_given_back_on_close(config) -> None:
    bus = ps.PubSubWakeupBus(SimpleNamespace(record_wakeups=lambda r: None), config)
    first = bus.subscribe()
    bus.publish("run-1")
    assert until(first.poll) == ["run-1"]
    first.close()
    second = bus.subscribe()
    started = time.monotonic()
    assert until(second.poll) == ["run-1"] and time.monotonic() - started < 6  # not after its 10 s deadline
    second.close()


@emulator
def test_a_lost_subscription_is_opened_again(config, monkeypatch, caplog) -> None:
    from google.cloud import pubsub_v1

    monkeypatch.setattr(ps, "REOPEN_DELAYS", (0.2,))
    bus = ps.PubSubWakeupBus(SimpleNamespace(record_wakeups=lambda r: None), config)
    with pubsub_v1.SubscriberClient() as client:
        client.delete_subscription(request={"subscription": config.subscription})
    sub = bus.subscribe()
    until(lambda: sub.poll() or "not receiving wake-ups" in caplog.text)
    assert ps.create_resources(config) == [config.subscription]

    def heard() -> list[str]:
        bus.publish("run-1")  # hints sent while there was no subscription are gone
        time.sleep(0.2)
        return sub.poll()

    assert "run-1" in until(heard)
    sub.close()


@emulator
def test_cli_with_pubsub(tmp_path: Path, config, monkeypatch, capsys) -> None:
    """`aegis pubsub init`, then a worker process that hears of a run from another process."""
    monkeypatch.setenv(ps.TOPIC_ENV, config.topic)
    monkeypatch.setenv(ps.SUBSCRIPTION_ENV, config.subscription)
    assert main(["--var-dir", str(tmp_path), "pubsub", "init"]) == EXIT_OK
    assert "0 created, 4 already there" in capsys.readouterr().out
    h = V2Harness(tmp_path, note_scripts(), pubsub=config)
    proc = h.spawn_worker("A", idle_exit=6, poll_interval=60, republish_after=60)
    until(lambda: any(w.state == "ACTIVE" for w in h.store.list_workers()), timeout=60)
    time.sleep(0.5)
    run = h.store.create_run("note").run_id
    code, summary, err = finish(proc)
    assert code == 0 and summary["hinted_claims"] == 1 and summary["outcomes"] == {"SUCCEEDED": 1}, err
    assert finished(h, run)()
