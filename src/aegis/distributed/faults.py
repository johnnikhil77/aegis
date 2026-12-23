"""Fault injection for tests (docs/v2/failure-recovery-design.md §6.1, security S15).

Named fault points are compiled into the worker, the store and the session service.
They do nothing unless a ``FaultPlan`` is active in the current context, which happens
only in two ways:

* a test passes a plan object to an in-process ``Worker``;
* ``aegis worker --fault-plan FILE``, which ``load_fault_plan`` refuses unless
  ``AEGIS_ALLOW_FAULT_INJECTION=1`` is set AND the store is a local SQLite file.

Actions:

* ``crash``: the process dies at once (``os._exit(137)``, like SIGKILL: no cleanup, no writes).
  In-process plans may use ``crash_mode="raise"`` instead, which raises ``SimulatedCrash``
  (a BaseException) so the worker abandons everything without writing.
* ``hang``: ``time.sleep(seconds)`` on the calling thread. Worker code runs on the event
  loop (ADK calls synchronous tools there), so this freezes the whole worker, lease
  renewal and heartbeats included: a stop-the-world pause, the classic zombie.
* ``raise``: ``InjectedFault`` (an ordinary exception).
* ``store_error``: ``sqlite3.OperationalError``, as if the database were unreachable.
"""

from __future__ import annotations

import json
import os
import random
import sqlite3
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

FAULT_POINTS = frozenset({
    "after_claim", "before_effect_commit", "after_effect_commit", "before_session_append",
    "after_session_append", "before_park", "during_renew", "before_release",
    "after_claim_commit", "after_transition_commit",
})
ACTIONS = frozenset({"crash", "hang", "raise", "store_error"})
OPT_IN_ENV = "AEGIS_ALLOW_FAULT_INJECTION"
CRASH_EXIT_CODE = 137


class FaultInjectionRefused(RuntimeError):
    pass


class InjectedFault(RuntimeError):
    pass


class SimulatedCrash(BaseException):  # noqa: N818 - it is a crash, not an error to handle
    """In-process stand-in for SIGKILL: not an Exception, so no handler writes anything."""


@dataclass
class FaultRule:
    point: str
    action: str
    seconds: float = 0.0
    times: int | None = 1          # how many times it fires (None: unlimited)
    skip: int = 0                  # let this many hits pass first
    probability: float = 1.0       # chaos: fire with this probability per hit
    tool: str | None = None        # only for calls of this tool (effect points)
    hits: int = field(default=0, compare=False)
    fired: int = field(default=0, compare=False)

    def __post_init__(self) -> None:
        if self.point not in FAULT_POINTS:
            raise ValueError(f"unknown fault point {self.point!r}; known: {sorted(FAULT_POINTS)}")
        if self.action not in ACTIONS:
            raise ValueError(f"unknown fault action {self.action!r}; known: {sorted(ACTIONS)}")
        if not 0 < self.probability <= 1:
            raise ValueError("probability must be in (0, 1]")


@dataclass
class FaultPlan:
    rules: list[FaultRule]
    crash_mode: str = "exit"       # "exit" (subprocess workers) or "raise" (in-process tests)
    seed: int | None = None
    log: list[tuple[str, str, str | None]] = field(default_factory=list)  # (point, action, run_id)

    def __post_init__(self) -> None:
        if self.crash_mode not in ("exit", "raise"):
            raise ValueError("crash_mode must be 'exit' or 'raise'")
        self._rng = random.Random(self.seed)
        self._lock = threading.Lock()

    @classmethod
    def from_dict(cls, data: dict[str, Any], *, crash_mode: str = "exit") -> FaultPlan:
        if not isinstance(data, dict) or not isinstance(data.get("faults"), list):
            raise ValueError('a fault plan is {"faults": [{"point": ..., "action": ...}, ...]}')
        allowed = {"point", "action", "seconds", "times", "skip", "probability", "tool"}
        rules = []
        for i, raw in enumerate(data["faults"]):
            if not isinstance(raw, dict) or set(raw) - allowed:
                raise ValueError(f"fault #{i}: expected keys among {sorted(allowed)}")
            rules.append(FaultRule(**raw))
        return cls(rules, crash_mode=crash_mode, seed=data.get("seed"))

    def trigger(self, point: str, run_id: str | None, tool: str | None) -> None:
        with self._lock:
            chosen = None
            for rule in self.rules:
                if rule.point != point or (rule.tool is not None and rule.tool != tool):
                    continue
                rule.hits += 1
                if rule.hits <= rule.skip or (rule.times is not None and rule.fired >= rule.times):
                    continue
                if rule.probability < 1 and self._rng.random() >= rule.probability:
                    continue
                rule.fired += 1
                chosen = rule
                break
            if chosen is None:
                return
            self.log.append((point, chosen.action, run_id))
        if chosen.action == "crash":
            if self.crash_mode == "exit":
                os._exit(CRASH_EXIT_CODE)
            raise SimulatedCrash(f"simulated crash at {point}")
        if chosen.action == "hang":
            time.sleep(chosen.seconds)
        elif chosen.action == "raise":
            raise InjectedFault(f"injected fault at {point}")
        elif chosen.action == "store_error":
            raise sqlite3.OperationalError(f"injected store error at {point}")


_PLAN: ContextVar[FaultPlan | None] = ContextVar("aegis_fault_plan", default=None)


def hit(point: str, run_id: str | None = None, *, tool: str | None = None) -> None:
    """A fault point. Free when no plan is active."""
    plan = _PLAN.get()
    if plan is not None:
        plan.trigger(point, run_id, tool)


@contextmanager
def active(plan: FaultPlan | None) -> Iterator[None]:
    token = _PLAN.set(plan)
    try:
        yield
    finally:
        _PLAN.reset(token)


def load_fault_plan(path: Path | str, *, store: Any, env: dict[str, str] | None = None) -> FaultPlan:
    """The only way to build a plan from outside a test (S15). Refuses unless opted in on local SQLite."""
    env = dict(os.environ) if env is None else env
    if env.get(OPT_IN_ENV) != "1":
        raise FaultInjectionRefused(f"fault injection is disabled; set {OPT_IN_ENV}=1 (local testing only)")
    from aegis.distributed.store import DistributedStore

    db = getattr(store, "path", None)
    if not isinstance(store, DistributedStore) or not isinstance(db, Path) or not db.is_file():
        raise FaultInjectionRefused("fault injection is allowed only against a local SQLite database file")
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise FaultInjectionRefused(f"cannot read fault plan {path}: {exc}") from None
    return FaultPlan.from_dict(data, crash_mode="exit")
