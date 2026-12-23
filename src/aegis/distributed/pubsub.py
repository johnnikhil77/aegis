"""Wake-up hints over Google Cloud Pub/Sub (docs/v2/distributed-architecture.md §8.1).

    AEGIS_PUBSUB_TOPIC         projects/P/topics/aegis-run-wakeups
    AEGIS_PUBSUB_SUBSCRIPTION  projects/P/subscriptions/aegis-workers
    PUBSUB_EMULATOR_HOST       127.0.0.1:8085

Without ``PUBSUB_EMULATOR_HOST`` the bus refuses to start unless ``AEGIS_CLOUD_PROJECT`` names the
Google Cloud project that the topic and subscription belong to. Only the deployment (``deploy/``) sets
that, so a forgotten emulator variable cannot reach, or bill, a project.

A message is ``{"v": 1, "run_id": "run-..."}`` and can do nothing by itself (S11): it names a run that
a worker then tries to claim, and the store decides. Pub/Sub may drop, repeat, delay or reorder
messages; see ``aegis.distributed.wakeups`` for why that only costs latency.

All workers share one subscription, so each hint reaches **one** of them (the local bus shows every
hint to every worker). Hence:

* a worker that cannot act on a hint, because it is full or the store failed, gives it back (nack)
  for another worker or a later try;
* after ``GIVE_UP_AFTER`` deliveries it drops the hint instead. The dead-letter topic takes messages
  after 5 or more, so that topic collects malformed messages and not good hints from a busy hour;
* a malformed message is always given back, and so ends in the dead-letter topic with its content
  intact. Without a dead-letter topic it would return forever, so then it is dropped.
"""

from __future__ import annotations

import atexit
import json
import logging
import os
import re
import threading
import time
from collections.abc import Mapping
from concurrent.futures import Future, wait
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from aegis.logs import log_event
from aegis.secret_scan import redact

if TYPE_CHECKING:
    from aegis.distributed.store import DistributedStore

log = logging.getLogger(__name__)

TOPIC_ENV = "AEGIS_PUBSUB_TOPIC"
SUBSCRIPTION_ENV = "AEGIS_PUBSUB_SUBSCRIPTION"
EMULATOR_ENV = "PUBSUB_EMULATOR_HOST"
CLOUD_PROJECT_ENV = "AEGIS_CLOUD_PROJECT"

MESSAGE_VERSION = 1
MAX_MESSAGE_BYTES = 512
RUN_ID = re.compile(r"run-[A-Za-z0-9_-]{1,64}")
GIVE_UP_AFTER = 4            # deliveries; Pub/Sub's smallest max_delivery_attempts is 5
PUBLISH_TIMEOUT = 20.0       # a hint older than the reaper's republish_after (30 s) is replaced anyway
MAX_UNSENT = 1000            # hints held in memory while Pub/Sub is unreachable; more are dropped
REOPEN_DELAYS = (1.0, 5.0, 15.0, 60.0)

_NAME = r"[A-Za-z][A-Za-z0-9._~+%-]{2,254}"
_TOPIC = re.compile(rf"projects/([a-z][a-z0-9-]{{4,28}}[a-z0-9])/topics/({_NAME})")
_SUBSCRIPTION = re.compile(rf"projects/([a-z][a-z0-9-]{{4,28}}[a-z0-9])/subscriptions/({_NAME})")


class PubSubConfigError(ValueError):
    pass


class MalformedWakeup(ValueError):
    pass


# ---- configuration -----------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class PubSubConfig:
    topic: str
    subscription: str

    def __post_init__(self) -> None:
        if not _TOPIC.fullmatch(self.topic):
            raise PubSubConfigError(f"{TOPIC_ENV} must look like projects/PROJECT/topics/NAME")
        if not _SUBSCRIPTION.fullmatch(self.subscription):
            raise PubSubConfigError(f"{SUBSCRIPTION_ENV} must look like projects/PROJECT/subscriptions/NAME")

    @property
    def dead_letter_topic(self) -> str:
        return f"{self.topic}-dlq"

    @property
    def dead_letter_subscription(self) -> str:
        project = self.topic.split("/")[1]
        return f"projects/{project}/subscriptions/{self.topic.rsplit('/', 1)[1]}-dlq"


def pubsub_config(env: Mapping[str, str] | None = None) -> PubSubConfig | None:
    """The configured topic and subscription, or None when Pub/Sub is not used."""
    env = os.environ if env is None else env
    topic, subscription = env.get(TOPIC_ENV), env.get(SUBSCRIPTION_ENV)
    if not topic and not subscription:
        return None
    if not topic or not subscription:
        raise PubSubConfigError(f"set both {TOPIC_ENV} and {SUBSCRIPTION_ENV}, or neither")
    config = PubSubConfig(topic, subscription)
    project = env.get(CLOUD_PROJECT_ENV)
    if env.get(EMULATOR_ENV):
        if project:
            raise PubSubConfigError(f"set {EMULATOR_ENV} or {CLOUD_PROJECT_ENV}, not both")
        return config
    if not project:
        raise PubSubConfigError(f"set {EMULATOR_ENV} to use the Pub/Sub emulator. Google Cloud is used only if "
                                f"{CLOUD_PROJECT_ENV} names the project")
    if {topic.split("/")[1], subscription.split("/")[1]} != {project}:
        raise PubSubConfigError(f"the topic and subscription must belong to the project in {CLOUD_PROJECT_ENV}")
    return config


def _library() -> Any:
    try:
        from google.cloud import pubsub_v1
    except ImportError as exc:
        raise PubSubConfigError("Pub/Sub needs the optional packages: uv sync --extra pubsub") from exc
    return pubsub_v1


# ---- the message (S11) -------------------------------------------------------------------
def encode_wakeup(run_id: str) -> bytes:
    if not RUN_ID.fullmatch(run_id):
        raise MalformedWakeup("not a run id that a wake-up may carry")
    return json.dumps({"v": MESSAGE_VERSION, "run_id": run_id}, separators=(",", ":")).encode()


def decode_wakeup(data: bytes) -> str:
    """The run id in a message. Anyone who can publish controls ``data``: errors never quote it."""
    if len(data) > MAX_MESSAGE_BYTES:
        raise MalformedWakeup(f"longer than {MAX_MESSAGE_BYTES} bytes")
    try:
        body = json.loads(data.decode("utf-8"))
    except (ValueError, RecursionError):
        raise MalformedWakeup("not UTF-8 JSON") from None
    if not isinstance(body, dict):
        raise MalformedWakeup("not a JSON object")
    version, run_id = body.get("v"), body.get("run_id")
    if type(version) is not int or version != MESSAGE_VERSION:
        raise MalformedWakeup("unknown message version")
    if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id):
        raise MalformedWakeup("run_id missing or invalid")
    return run_id


# ---- the bus -----------------------------------------------------------------------------
class PubSubWakeupBus:
    def __init__(self, store: DistributedStore, config: PubSubConfig) -> None:
        self.store = store
        self.config = config
        self._pubsub = _library()
        self._publisher: Any = None
        self._lock = threading.Lock()
        self._unsent: set[Future[Any]] = set()
        self._last_warning = 0.0

    # ---- publishing
    def publish(self, run_id: str) -> None:
        self.publish_many([run_id])

    def publish_many(self, run_ids: list[str]) -> None:
        """Hand the hints to the client's background sender. Returns at once; never raises."""
        if not run_ids:
            return
        try:  # when each run was last announced: what the reaper goes by, with any transport
            self.store.record_wakeups(run_ids)
        except Exception as exc:
            log.warning("could not record %d wake-up(s): %s", len(run_ids), redact(str(exc)))
        for run_id in dict.fromkeys(run_ids):
            try:
                self._send(encode_wakeup(run_id))
            except Exception as exc:  # a hint is disposable: the reaper announces the run again
                self._warn(exc)

    def _send(self, data: bytes) -> None:
        future = self._client().publish(self.config.topic, data)
        with self._lock:
            self._unsent.add(future)
        future.add_done_callback(self._sent)

    def _sent(self, future: Future[Any]) -> None:
        with self._lock:
            self._unsent.discard(future)
        exc = future.exception()
        if exc is not None:
            self._warn(exc)

    def _warn(self, exc: BaseException) -> None:
        now = time.monotonic()
        if now - self._last_warning >= 10 or not self._last_warning:  # an outage fails every hint
            self._last_warning = now
            log.warning("could not publish wake-ups (runs still start through polling): %s: %s",
                        type(exc).__name__, redact(str(exc))[:300])

    def _client(self) -> Any:
        with self._lock:
            if self._publisher is None:
                types = self._pubsub.types
                self._publisher = self._pubsub.PublisherClient(publisher_options=types.PublisherOptions(
                    timeout=PUBLISH_TIMEOUT, retry=_publish_retry(),
                    flow_control=types.PublishFlowControl(
                        message_limit=MAX_UNSENT, byte_limit=MAX_UNSENT * MAX_MESSAGE_BYTES,
                        limit_exceeded_behavior=types.LimitExceededBehavior.ERROR)))
                atexit.register(self.flush, 2.0)  # e.g. `aegis run`: create a run, exit at once
            return self._publisher

    def flush(self, timeout: float = 5.0) -> bool:
        """Wait until the hints published so far are sent. False if some still are not."""
        with self._lock:
            unsent = set(self._unsent)
        return not unsent or not wait(unsent, timeout).not_done

    # ---- receiving
    def subscribe(self, *, limit: int = 10) -> PubSubWakeupSubscription:
        return PubSubWakeupSubscription(self._pubsub, self.config.subscription, limit=limit)


def _publish_retry() -> Any:
    from google.api_core import exceptions, retry

    return retry.Retry(predicate=retry.if_exception_type(
        exceptions.Aborted, exceptions.DeadlineExceeded, exceptions.InternalServerError,
        exceptions.ResourceExhausted, exceptions.ServiceUnavailable, exceptions.Unknown),
        initial=0.1, maximum=5.0, multiplier=2.0, timeout=PUBLISH_TIMEOUT)


class PubSubWakeupSubscription:
    """A streaming pull. The client's threads validate and queue messages; the worker's loop takes them
    with ``poll()`` and answers each with ``settle()``. ``limit`` is the most messages held at once."""

    def __init__(self, pubsub: Any, subscription: str, *, limit: int) -> None:
        self._pubsub = pubsub
        self._name = subscription
        self._limit = max(1, limit)
        self._lock = threading.Lock()
        self._arrived: dict[str, list[Any]] = {}   # run id -> its messages, not yet given to the worker
        self._held: dict[str, list[Any]] = {}      # given to the worker, not yet settled
        self._closed = False
        self._client: Any = None
        self._stream: Any = None
        self._failures = 0
        self._opened_at = self._reopen_at = 0.0
        self._open()

    # ---- the client's threads
    def _on_message(self, message: Any) -> None:
        try:
            run_id = decode_wakeup(message.data)
        except MalformedWakeup as exc:
            to_dead_letter = message.delivery_attempt is not None
            log_event("wakeup.malformed", logging.WARNING, message_id=str(message.message_id)[:64], reason=str(exc),
                      attempt=message.delivery_attempt, action="returned" if to_dead_letter else "dropped")
            message.nack() if to_dead_letter else message.ack()
            return
        with self._lock:
            if not self._closed:
                self._arrived.setdefault(run_id, []).append(message)
                return
        _give_back(message)

    # ---- the worker's loop
    def poll(self) -> list[str]:
        self._keep_open()
        with self._lock:
            arrived, self._arrived = self._arrived, {}
            for run_id, messages in arrived.items():
                self._held.setdefault(run_id, []).extend(messages)
        return list(arrived)

    def settle(self, run_id: str, *, done: bool) -> None:
        with self._lock:
            messages = self._held.pop(run_id, [])
        for m in messages:
            m.ack() if done else _give_back(m)

    def close(self, timeout: float = 5.0) -> None:
        """Stop receiving, and give back what was not acted on, so another worker gets it soon."""
        with self._lock:
            self._closed = True
            left = [m for group in (*self._arrived.values(), *self._held.values()) for m in group]
            self._arrived, self._held = {}, {}
        for m in left:
            _give_back(m)
        self._shut(timeout)

    # ---- the stream
    def _open(self) -> None:
        """Never raises: without a stream the worker still polls the queue."""
        try:
            self._client = self._pubsub.SubscriberClient()
            self._stream = self._client.subscribe(
                self._name, callback=self._on_message,
                # A hint is settled within a second or so. If this process hangs, let go of it soon.
                flow_control=self._pubsub.types.FlowControl(max_messages=self._limit, max_lease_duration=60))
            self._opened_at = time.monotonic()
        except Exception as exc:
            self._failed(exc)

    def _keep_open(self) -> None:
        """The client retries network errors itself; it gives up on others (e.g. no such subscription)."""
        if self._closed:
            return
        now = time.monotonic()
        if self._stream is not None:
            if not self._stream.done():
                if self._failures and now - self._opened_at > 60:
                    self._failures = 0
                return
            exc = None if self._stream.cancelled() else self._stream.exception()
            self._shut(0)
            self._failed(exc)
        elif now >= self._reopen_at:
            self._open()

    def _failed(self, exc: BaseException | None) -> None:
        delay = REOPEN_DELAYS[min(self._failures, len(REOPEN_DELAYS) - 1)]
        self._failures += 1
        self._reopen_at = time.monotonic() + delay
        log.warning("not receiving wake-ups from %s (polling the queue meanwhile), trying again in %.0f s: %s: %s",
                    self._name, delay, type(exc).__name__, redact(str(exc))[:300])

    def _shut(self, timeout: float) -> None:
        stream, client, self._stream, self._client = self._stream, self._client, None, None
        try:
            if stream is not None:
                stream.cancel()
                if timeout:
                    stream.result(timeout=timeout)
        except Exception as exc:  # noqa: BLE001 - it is going away either way
            log.debug("closing the wake-up stream: %s", exc)
        try:
            if client is not None:
                client.close()
        except Exception as exc:  # noqa: BLE001
            log.debug("closing the Pub/Sub client: %s", exc)


def _give_back(message: Any) -> None:
    """For a good hint: offer it again unless it has been around often enough."""
    attempt = message.delivery_attempt  # None without a dead-letter topic: then nothing would end the loop
    if attempt is not None and attempt < GIVE_UP_AFTER:
        message.nack()
    else:
        message.ack()


# ---- set-up on the emulator --------------------------------------------------------------
def create_resources(config: PubSubConfig, *, ack_deadline: int = 10, min_backoff: float = 10.0,
                     max_backoff: float = 600.0, max_delivery_attempts: int = 5) -> list[str]:
    """Create the topic, the workers' subscription and the dead-letter pair, on the emulator. In the
    cloud, Terraform creates the same (Phase 7). Returns what was new."""
    if not os.environ.get(EMULATOR_ENV):
        raise PubSubConfigError(f"set {EMULATOR_ENV}: resources are created on the emulator only")
    pubsub = _library()
    from google.api_core.exceptions import AlreadyExists
    from google.protobuf.duration_pb2 import Duration

    def seconds(s: float) -> Any:
        return Duration(seconds=int(s), nanos=int((s % 1) * 1e9))

    created = []
    with pubsub.PublisherClient() as publisher, pubsub.SubscriberClient() as subscriber:
        steps = [(config.dead_letter_topic, publisher.create_topic, {"name": config.dead_letter_topic}),
                 (config.topic, publisher.create_topic, {"name": config.topic}),
                 (config.dead_letter_subscription, subscriber.create_subscription,
                  {"name": config.dead_letter_subscription, "topic": config.dead_letter_topic}),
                 (config.subscription, subscriber.create_subscription, {
                     "name": config.subscription, "topic": config.topic, "ack_deadline_seconds": ack_deadline,
                     "retry_policy": {"minimum_backoff": seconds(min_backoff), "maximum_backoff": seconds(max_backoff)},
                     "dead_letter_policy": {"dead_letter_topic": config.dead_letter_topic,
                                            "max_delivery_attempts": max_delivery_attempts}})]
        for name, create, request in steps:
            try:
                create(request=request, timeout=15, retry=None)
                created.append(name)
            except AlreadyExists:
                pass
    return created
