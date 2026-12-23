"""A v2 worker: claims runs from the shared store and drives them under leases.

One worker per process (``aegis worker``); any number of workers per database. A worker:

* **claims** only while it has a free slot (``capacity``), so it never holds more runs than it
  can drive (I12), oldest claimable run first (``DistributedStore.claim_next``);
* runs a **lease keeper** per run that renews every ``renew_interval``. If renewal reports the
  lease lost, or the store stays unreachable until ``lease_expires_at - renew_margin``, the run
  is stopped **without writing anything** (R4): the next owner continues it;
* writes a **heartbeat** row (observational only: leases decide ownership);
* runs an **embedded reaper** every ``reap_interval``: reclaims leases that expired more than
  ``skew`` ago (CAS, so any number of reapers is safe, F19) and expires stale approvals;
* applies v1's per-stretch **timeout** (abort signal, then a fenced TIMED_OUT);
* learns of **cancel requests** on renewal and stops the run with ADK's abort signal; the store
  turns the run's end into CANCELLED (T8);
* claims on **wake-up hints** (aegis.distributed.wakeups) and polls at a low rate as a backstop;
  its reaper re-publishes hints nobody acted on and **adopts** runs leased to it whose claim it
  never learned of (F10);
* on stop: DRAINING, gives in-flight runs ``drain_budget`` seconds to park or finish, then
  cancels the rest **without** the abort signal and **releases** their leases (fenced, no
  failure counted), then STOPPED. ``force_stop()`` skips the budget.

The v1 API needs only ``wake()`` and ``serve(stop, poll_seconds=...)``, so ``aegis serve`` can
use a Worker where v1 used a RunManager.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import secrets
import socket
import time
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from aegis.distributed import faults
from aegis.distributed.runtime import DistributedRuntime
from aegis.distributed.store import Lease, LeaseLost, holding
from aegis.logs import log_event
from aegis.secret_scan import redact
from aegis.store import RunStatus

log = logging.getLogger(__name__)


def default_worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}-{secrets.token_hex(2)}"


@dataclass(frozen=True)
class WorkerConfig:
    worker_id: str = field(default_factory=default_worker_id)
    capacity: int = 2
    lease_ttl: float = 30.0
    renew_interval: float = 10.0
    renew_margin: float = 5.0
    skew: float = 5.0
    heartbeat_interval: float = 5.0
    reap_interval: float = 5.0
    poll_interval: float = 1.0
    run_timeout: float = 300.0
    abort_grace: float = 5.0
    max_running: int | None = None
    drain_budget: float = 5.0          # graceful stop: time for in-flight runs to park or finish
    wakeup_check_interval: float = 0.25  # how often to read new wake-up hints (a cheap read)
    republish_after: float = 30.0      # reaper re-publishes hints for runs unclaimed this long
    anchor_sink: Any = None            # AnchorSink: export the audit anchor head outside the database
    anchor_interval: float = 300.0     # ...at most this often (and once when the worker stops)

    def __post_init__(self) -> None:
        if not self.worker_id or len(self.worker_id) > 128:
            raise ValueError("worker_id must be 1-128 characters")
        if self.capacity < 1:
            raise ValueError("capacity must be at least 1")
        for name in ("lease_ttl", "renew_interval", "heartbeat_interval", "reap_interval", "poll_interval",
                     "run_timeout", "abort_grace", "wakeup_check_interval", "republish_after", "anchor_interval"):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
        if self.renew_margin < 0 or self.skew < 0 or self.drain_budget < 0:
            raise ValueError("renew_margin, skew and drain_budget must be >= 0")
        if self.renew_interval + self.renew_margin >= self.lease_ttl:
            raise ValueError("renew_interval + renew_margin must be less than lease_ttl, or leases lapse "
                             "between renewals")
        if self.max_running is not None and self.max_running < 1:
            raise ValueError("max_running must be at least 1")

    @classmethod
    def from_policy(cls, runtime: DistributedRuntime, *, env: dict[str, str] | None = None,
                    **overrides: Any) -> WorkerConfig:
        """Capacity and run timeout default to policy.yaml's limits (lowered by AEGIS_* variables, as in v1)."""
        from aegis.runner import RunnerLimits

        limits = RunnerLimits.from_policy(runtime, env=env)
        values: dict[str, Any] = {"capacity": limits.max_concurrent, "run_timeout": limits.run_timeout_seconds}
        values.update({k: v for k, v in overrides.items() if v is not None})
        return cls(**values)


@dataclass
class WorkerStats:
    claimed: int = 0
    outcomes: dict[str, int] = field(default_factory=dict)
    runs: list[tuple[str, int, str]] = field(default_factory=list)  # (run_id, fence, outcome)
    reclaimed: int = 0
    max_active: int = 0
    adopted: int = 0
    hinted_claims: int = 0

    def record(self, run_id: str, fence: int, outcome: str) -> None:
        self.runs.append((run_id, fence, outcome))
        self.outcomes[outcome] = self.outcomes.get(outcome, 0) + 1


class Worker:
    def __init__(self, runtime: DistributedRuntime, config: WorkerConfig | None = None, *,
                 fault_plan: faults.FaultPlan | None = None) -> None:
        self.runtime = runtime
        self.store = runtime.store
        self.config = config or WorkerConfig()
        self.fault_plan = fault_plan
        self.state = "STOPPED"
        self.stats = WorkerStats()
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._driving: dict[str, asyncio.Task[Any]] = {}  # run -> the task doing its work (see _keep_lease)
        self._leases: dict[str, Lease] = {}
        self._lost: set[str] = set()
        # Runs stopped without writing (R4) whose lease may still name us in the store: they keep
        # their slot until the store no longer does, so a worker never holds more than ``capacity``
        # leases (I12), not even stale ones.
        self._stale: dict[str, Lease] = {}
        self._aborts: dict[str, asyncio.Event] = {}
        self._cancels: dict[str, asyncio.Event] = {}
        self._wake = asyncio.Event()
        self._crash_event = asyncio.Event()
        self._force = asyncio.Event()
        self._slot_freed = False
        self._subscription: Any = None
        self._last_anchor: Any = None  # the last AnchorRecord this worker exported
        self._anchor_due = 0.0          # loop time of the next anchor export
        self.crashed = False

    @property
    def worker_id(self) -> str:
        return self.config.worker_id

    # ---------------------------------------------------------------- control
    def wake(self) -> None:
        """New work may be claimable (a submit or a decision). Safe to call any time."""
        self._wake.set()

    def force_stop(self) -> None:
        """Skip the drain budget of a stop in progress (a second Ctrl+C)."""
        self._force.set()

    async def serve(self, stop: asyncio.Event, *, poll_seconds: float | None = None) -> None:
        """Run until ``stop`` is set (the v1 RunManager.serve signature, for the API)."""
        await self.run(stop)

    async def drain(self) -> WorkerStats:
        """Process what is claimable now, then stop (the embedded worker of `aegis run`)."""
        return await self.run(idle_exit=0.0)

    async def run(self, stop: asyncio.Event | None = None, *, idle_exit: float | None = None) -> WorkerStats:
        """Work until ``stop`` is set, or until idle for ``idle_exit`` seconds (no runs in hand and
        nothing claimable)."""
        stop = stop or asyncio.Event()
        cfg = self.config
        self.store.register_worker(cfg.worker_id, capacity=cfg.capacity)
        self.state = "STARTING"
        log_event("worker.started", worker=cfg.worker_id, capacity=cfg.capacity, lease_ttl=cfg.lease_ttl)
        heartbeat = asyncio.create_task(self._heartbeat_loop(), name=f"aegis-heartbeat-{cfg.worker_id}")
        try:
            with faults.active(self.fault_plan):
                await self._warm_up()
                # Not earlier: a shared subscription would give this worker hints it cannot act on yet.
                # Runs announced before this are found by the first poll of the queue.
                self._subscription = self.store.wakeups.subscribe(limit=cfg.capacity)
                self._set_state("ACTIVE")
                await self._loop(stop, idle_exit)
        except faults.SimulatedCrash:
            self.crashed = True
        finally:
            if self.crashed:
                await self._abandon()
            else:
                await self._shutdown()
            heartbeat.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat
            log_event("worker.stopped", worker=cfg.worker_id, crashed=self.crashed, **self.stats.outcomes)
        return self.stats

    async def _warm_up(self) -> None:
        """Let the session service connect and load before the first claim, not under its lease."""
        warm_up = getattr(self.runtime.session_service, "warm_up", None)
        if warm_up is None:
            return
        try:
            await warm_up()
        except Exception as exc:  # e.g. the database is down: the loop retries, as for any outage
            log.warning("worker %s could not warm up its session store: %s", self.worker_id, redact(str(exc)))

    # ---------------------------------------------------------------- main loop
    async def _loop(self, stop: asyncio.Event, idle_exit: float | None) -> None:
        cfg = self.config
        next_reap = 0.0
        next_poll = 0.0
        idle_since: float | None = None
        while not stop.is_set():
            if self.crashed:
                raise faults.SimulatedCrash("worker crashed")
            now = time.monotonic()
            if now >= next_reap:
                self._reap()
                next_reap = now + cfg.reap_interval
            elif self._stale:  # a given-up lease holds a slot: hand it back as soon as possible
                try:
                    self._settle_leases()
                except Exception as exc:
                    log.warning("worker %s could not settle leases: %s", self.worker_id, redact(str(exc)))
            hints = self._subscription.poll() if self._subscription is not None else []
            claimed = self._claim_hinted(hints)
            # Poll the queue when hinted or told (wake), when a slot just freed, or at the backstop rate.
            if hints or self._wake.is_set() or now >= next_poll or self._slot_freed:
                self._slot_freed = False
                claimed += self._fill()
                next_poll = now + cfg.poll_interval
            if idle_exit is not None:
                # Stale leases do not count: they are settled every tick, and if the store keeps
                # refusing the hand-back the lease expires anyway (waiting would never end).
                if self._tasks or claimed:
                    idle_since = None
                else:
                    idle_since = idle_since if idle_since is not None else now
                    if now - idle_since >= idle_exit:
                        return
            self._wake.clear()
            helpers = [asyncio.create_task(stop.wait()), asyncio.create_task(self._wake.wait()),
                       asyncio.create_task(self._crash_event.wait())]
            timeout = min(cfg.poll_interval, cfg.wakeup_check_interval)
            if idle_exit is not None:
                timeout = min(timeout, max(idle_exit, 0.05))
            await asyncio.wait([*helpers, *self._tasks.values()], timeout=timeout,
                               return_when=asyncio.FIRST_COMPLETED)
            for h in helpers:
                h.cancel()

    def _free_slots(self) -> int:
        busy = len(self._tasks) + sum(1 for r in self._stale if r not in self._tasks)
        return self.config.capacity - busy

    def _claim_hinted(self, hints: list[str]) -> int:
        """Try the runs that wake-up hints named (duplicates and stale hints just fail to claim)."""
        claimed = 0
        settle = self._subscription.settle if self._subscription is not None else lambda run_id, *, done: None
        for run_id in dict.fromkeys(hints):
            if self.crashed:
                break
            if run_id in self._tasks or run_id in self._stale:
                settle(run_id, done=True)
                continue
            if self._free_slots() <= 0:
                settle(run_id, done=False)  # another worker may have a slot
                continue
            try:
                lease = self.store.claim(run_id, self.worker_id, lease_ttl=self.config.lease_ttl,
                                         max_running=self.config.max_running)
            except Exception as exc:
                log.warning("worker %s could not claim hinted %s: %s", self.worker_id, run_id, redact(str(exc)))
                settle(run_id, done=False)
                continue
            settle(run_id, done=True)
            if lease is not None:
                claimed += 1
                self.stats.hinted_claims += 1
                self._start(lease)
        return claimed

    def _start(self, lease: Lease) -> None:
        # One task per run: a run is never claimed while an earlier attempt's task is winding down
        # (claim_next excludes it, hinted claims and adoption skip it), so this cannot replace one.
        assert lease.run_id not in self._tasks, f"{lease.run_id} already has a task"
        self.stats.claimed += 1
        self._leases[lease.run_id] = lease
        self._tasks[lease.run_id] = asyncio.create_task(self._run(lease), name=f"aegis-run-{lease.run_id}")
        self.stats.max_active = max(self.stats.max_active, len(self._tasks))

    def _fill(self) -> int:
        """Claim while there are free slots. Returns how many runs were claimed."""
        cfg = self.config
        claimed = 0
        while self._free_slots() > 0 and not self.crashed:
            try:
                lease = self.store.claim_next(cfg.worker_id, lease_ttl=cfg.lease_ttl, max_running=cfg.max_running,
                                              exclude=[*self._tasks, *self._stale])
            except Exception as exc:  # store trouble: try again on the next tick
                log.warning("worker %s could not claim: %s", cfg.worker_id, redact(str(exc)))
                return claimed
            if lease is None:
                return claimed
            claimed += 1
            self._start(lease)
        return claimed

    def _reap(self) -> None:
        try:
            reclaimed = self.store.reclaim_expired(skew=self.config.skew)
            if reclaimed:
                self.stats.reclaimed += len(reclaimed)
                for r in reclaimed:
                    log_event("run.reclaimed", logging.WARNING, run_id=r.run_id, previous_owner=r.previous_owner,
                              fence=r.fence, status=str(r.status), worker=self.worker_id)
            self.runtime.sweep_expired()
            self.store.republish_due_wakeups(stale_after=self.config.republish_after)
            self._settle_leases()
        except Exception as exc:
            log.warning("worker %s reaper pass failed: %s", self.worker_id, redact(str(exc)))
        now = asyncio.get_running_loop().time()
        if self.config.anchor_sink is not None and now >= self._anchor_due:
            self._anchor_due = now + self.config.anchor_interval
            self._export_anchor()

    def _export_anchor(self) -> None:
        """Copy the audit anchor head outside the database (S14). Failures are logged, not fatal:
        the next export covers everything this one would have."""
        try:
            record = self.store.export_anchor(self.config.anchor_sink, last=self._last_anchor)
        except Exception as exc:
            log.warning("worker %s anchor export failed: %s", self.worker_id, redact(str(exc)))
            return
        if record is not None:
            self._last_anchor = record
            log_event("audit.anchor_exported", run_id=None, anchor_seq=record.anchor_seq, worker=self.worker_id)

    def _settle_leases(self) -> None:
        """Leases the store says this worker holds but no task of its own drives:

        * stopped without writing (``_stale``: renewal failed or found the lease expired): hand
          the run back now with a counted failure, as the reaper would after ``skew``;
        * a claim that committed but whose result never reached us (F10), lease still valid:
          drive it if a slot is free, else hand it back without counting a failure.

        All are fenced CAS writes: if someone else took the run meanwhile they change nothing."""
        held = {lease.run_id: lease for lease in self.store.leases_held_by(self.worker_id)}
        now = self.store.now()
        for run_id, lease in held.items():
            if run_id in self._tasks:
                continue
            try:
                if run_id in self._stale or lease.expires_at <= now:
                    self.store.release(lease, reason=f"lease lapsed in worker {self.worker_id}", failed=True)
                elif self._free_slots() > 0 and not self.crashed:
                    log_event("worker.adopted", logging.WARNING, run_id=run_id, worker=self.worker_id,
                              fence=lease.fence)
                    self.stats.adopted += 1
                    self._start(lease)
                    continue
                else:
                    self.store.release(lease, reason=f"orphaned claim returned by {self.worker_id}", failed=False)
            except LeaseLost:
                pass
        still_held = {lease.run_id for lease in self.store.leases_held_by(self.worker_id)} if self._stale else set()
        for run_id in list(self._stale):
            if run_id not in still_held and run_id not in self._tasks:
                del self._stale[run_id]

    # ---------------------------------------------------------------- one run
    async def _run(self, lease: Lease) -> None:
        run_id = lease.run_id
        outcome = "UNKNOWN"
        keeper: asyncio.Task[None] | None = None
        me = asyncio.current_task()
        try:
            with holding(lease):
                faults.hit("after_claim", run_id)
                keeper = asyncio.create_task(self._keep_lease(lease, me), name=f"aegis-lease-{run_id}")
                out = await self._advance_with_deadline(lease)
                outcome = str(out.status)
        except LeaseLost as exc:
            outcome = "LEASE_LOST"
            self._log_lease_lost(lease, str(exc))
            # The store may still name us (an expired or given-up lease): keep the slot and hand
            # the run back from the reaper pass (_settle_leases), writing nothing more under it.
            current = self._leases.get(run_id, lease)
            self._stale[run_id] = current
            self.store.revoke(current)
        except asyncio.CancelledError:
            if self.crashed:
                outcome = "ABANDONED"
                raise
            if run_id in self._lost:  # the keeper stopped us: write nothing, the next owner continues
                outcome = "LEASE_LOST"
                if me is not None:
                    me.uncancel()
                return
            outcome = "RELEASED"  # shutdown: hand the run back without counting a failure
            self._release(run_id)
            raise
        except faults.SimulatedCrash:
            outcome = "CRASHED"
            self._crash()
        except Exception as exc:  # a bug or infrastructure failure: fail (or retry) the run if still ours
            log.exception("run %s crashed in worker %s", run_id, self.worker_id)
            outcome = "ERROR"
            with contextlib.suppress(Exception):
                self.store.fail(self._leases.get(run_id, lease), exc=exc,
                                error=redact(f"internal error: {type(exc).__name__}: {exc}")[:2000])
        finally:
            if keeper is not None:
                keeper.cancel()
            if self._tasks.get(run_id) is me:  # only ever our own entry
                self._tasks.pop(run_id, None)
                self._driving.pop(run_id, None)
                self._leases.pop(run_id, None)
                self._lost.discard(run_id)
                self._aborts.pop(run_id, None)
                self._cancels.pop(run_id, None)
            self.stats.record(run_id, lease.fence, outcome)
            self._slot_freed = True
            self._wake.set()

    async def _advance_with_deadline(self, lease: Lease) -> Any:
        """Drive the run until it parks or ends, its stretch times out, or a cancel request arrives.
        Timeout and cancel both stop ADK with the abort signal; the store records CANCELLED when a
        cancel was requested (finish() lets a cancel request win), else TIMED_OUT."""
        cfg = self.config
        run_id = lease.run_id
        abort = self._aborts.setdefault(run_id, asyncio.Event())
        cancel = self._cancels.setdefault(run_id, asyncio.Event())
        task = asyncio.create_task(self.runtime.advance_claimed(lease, abort_signal=abort,
                                                                on_abort=RunStatus.TIMED_OUT))
        self._driving[run_id] = task
        cancel_wait = asyncio.create_task(cancel.wait())
        try:
            await asyncio.wait({task, cancel_wait}, timeout=cfg.run_timeout, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            # Cancel without the abort signal, which would seal the ADK invocation: the next
            # owner resumes from the checkpoint (as v1's RunManager does on shutdown).
            task.cancel()
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await task
            raise
        finally:
            cancel_wait.cancel()
        if task.done():
            return task.result()
        why = "cancel" if cancel.is_set() else "timeout"
        if why == "timeout":
            log_event("run.timeout", logging.WARNING, run_id=run_id, timeout_seconds=cfg.run_timeout,
                      worker=self.worker_id)
        abort.set()
        try:
            return await asyncio.wait_for(task, cfg.abort_grace)
        except TimeoutError:
            log_event("run.force_cancelled", logging.WARNING, run_id=run_id, worker=self.worker_id, reason=why)
            to = RunStatus.CANCELLED if why == "cancel" else RunStatus.TIMED_OUT
            return self.store.finish(self._leases.get(run_id, lease), to,
                                     error=f"did not stop within {cfg.abort_grace}s of its {why}")

    async def _keep_lease(self, lease: Lease, run_task: asyncio.Task[Any] | None) -> None:
        cfg = self.config
        current = lease
        try:
            while True:
                await asyncio.sleep(cfg.renew_interval)
                driving = self._driving.get(lease.run_id)
                if driving is not None and driving.done():
                    return  # its last write ended the lease; _run is about to stop us
                while True:
                    try:
                        faults.hit("during_renew", lease.run_id)
                        result = self.store.renew(current, lease_ttl=cfg.lease_ttl)
                        current = result.lease
                        self._leases[lease.run_id] = current
                        if result.cancel_requested and lease.run_id in self._cancels:
                            if not self._cancels[lease.run_id].is_set():
                                log_event("run.cancel_observed", run_id=lease.run_id, worker=self.worker_id)
                            self._cancels[lease.run_id].set()
                        break
                    except LeaseLost as exc:
                        self._lose(lease, run_task, str(exc))
                        return
                    except faults.SimulatedCrash:
                        self._crash()
                        return
                    except Exception as exc:  # store unreachable: retry until the margin (F9, R4)
                        if self.store.now() >= current.expires_at - timedelta(seconds=cfg.renew_margin):
                            self._lose(lease, run_task, f"could not renew before the lease margin: {exc}")
                            return
                        log.warning("renewing %s failed (%s); retrying", lease.run_id, redact(str(exc)))
                        await asyncio.sleep(min(1.0, cfg.renew_interval / 2))
        except asyncio.CancelledError:
            return

    def _lose(self, lease: Lease, run_task: asyncio.Task[Any] | None, reason: str) -> None:
        self._lost.add(lease.run_id)
        current = self._leases.get(lease.run_id, lease)
        self._stale[lease.run_id] = current
        self.store.revoke(current)  # write nothing more under it, not even ADK's abort seal
        self._log_lease_lost(lease, reason)
        if run_task is not None:
            run_task.cancel()

    def _log_lease_lost(self, lease: Lease, reason: str) -> None:
        log_event("worker.lease_lost", logging.WARNING, run_id=lease.run_id, worker=self.worker_id,
                  fence=lease.fence, reason=redact(reason)[:500])

    def _release(self, run_id: str) -> None:
        lease = self._leases.get(run_id)
        if lease is None:
            return
        try:
            faults.hit("before_release", run_id)
            self.store.release(lease, reason=f"released by worker {self.worker_id} (shutdown)", failed=False)
        except faults.SimulatedCrash:
            self._crash()
        except Exception as exc:  # lost already, or store down: lease expiry recovers the run
            log.warning("could not release %s: %s", run_id, redact(str(exc)))

    def _crash(self) -> None:
        self.crashed = True
        self._crash_event.set()

    # ---------------------------------------------------------------- lifecycle
    def _set_state(self, state: str) -> None:
        self.state = state
        self._write_heartbeat()

    def _write_heartbeat(self) -> None:
        try:
            self.store.heartbeat(self.worker_id, state=self.state, capacity=self.config.capacity,
                                 active_runs=min(len(self._tasks), self.config.capacity))
        except Exception as exc:
            log.warning("worker %s heartbeat failed: %s", self.worker_id, redact(str(exc)))

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.heartbeat_interval)
            if not self.crashed:
                self._write_heartbeat()

    async def _shutdown(self) -> None:
        """Stop claiming; give in-flight runs ``drain_budget`` seconds to park or finish; cancel
        the rest without the abort signal and release their leases (no failure counted)."""
        self._set_state("DRAINING")
        if self._subscription is not None:  # before handing runs back: those hints are for others
            await asyncio.to_thread(self._subscription.close)
        pending = set(self._tasks.values())
        if pending and self.config.drain_budget > 0 and not self._force.is_set():
            log_event("worker.draining", worker=self.worker_id, in_flight=len(pending),
                      budget_s=self.config.drain_budget)
            force = asyncio.create_task(self._force.wait())
            deadline = time.monotonic() + self.config.drain_budget
            with contextlib.suppress(faults.SimulatedCrash):
                while pending and not self._force.is_set() and not self.crashed:
                    left = deadline - time.monotonic()
                    if left <= 0:
                        break
                    await asyncio.wait({*pending, force}, timeout=left, return_when=asyncio.FIRST_COMPLETED)
                    pending = {t for t in pending if not t.done()}
            force.cancel()
        if self.crashed:
            await self._abandon()
            return
        tasks = [t for t in self._tasks.values() if not t.done()]
        for run_id, t in list(self._tasks.items()):
            if not t.done() and run_id in self._leases:
                # A handoff, not an abort: refuse ADK's abort-seal session write (the next owner
                # resumes from the last checkpoint, as after a crash); release() stays allowed.
                self.store.revoke(self._leases[run_id])
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self.config.anchor_sink is not None:
            self._export_anchor()
        await asyncio.to_thread(self.store.wakeups.flush)  # others should hear of the runs handed back
        self._set_state("STOPPED")

    async def _abandon(self) -> None:
        """A (simulated) crash: stop everything and write nothing; lease expiry recovers the runs."""
        if self._subscription is not None:  # a real crash ends the process, and its stream with it
            await asyncio.to_thread(self._subscription.close)
        tasks = list(self._tasks.values())
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
