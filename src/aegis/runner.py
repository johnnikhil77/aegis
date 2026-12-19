"""Run manager: a bounded worker pool over the ``runs`` table (security invariant S8).

* Queue: QUEUED runs, oldest first, straight from var/aegis.db, so the CLI, the
  API and a restarted process all see the same queue.
* Concurrency: at most ``max_concurrent`` runs are RUNNING at once
  (``asyncio.Semaphore``). A run parked for approval returns from
  ``AegisRuntime.advance`` and frees its slot; human waiting time never holds one.
* Timeout: each active stretch of a run (from QUEUED to parked or finished) gets
  ``run_timeout_seconds``. At the deadline the manager sets ADK's
  ``abort_signal``; ADK seals the invocation and the run becomes TIMED_OUT. If it
  still hasn't stopped after ``abort_grace_seconds``, the task is cancelled and
  the run is marked TIMED_OUT anyway.
* Recovery: on start, runs a dead process left RUNNING are re-queued and resume
  from their checkpoint; tools that already executed are not executed again
  (SENSITIVE ones are also protected by Store.execute_once).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from dataclasses import dataclass

from aegis.logs import log_event
from aegis.runtime import AegisRuntime, RunAlreadyClaimed
from aegis.secret_scan import redact
from aegis.store import TERMINAL_RUN_STATUSES, IllegalTransition, Run, RunStatus

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RunnerLimits:
    max_concurrent: int
    run_timeout_seconds: float
    abort_grace_seconds: float = 5.0

    @classmethod
    def from_policy(cls, runtime: AegisRuntime, *, env: dict[str, str] | None = None) -> RunnerLimits:
        """policy.yaml sets the ceiling; AEGIS_* environment variables may only lower it."""
        env = dict(os.environ) if env is None else env
        lim = runtime.policy.limits

        def lowered(var: str, ceiling: float) -> float:
            raw = env.get(var)
            if not raw:
                return ceiling
            try:
                value = float(raw)
            except ValueError:
                raise ValueError(f"{var} must be a number, got {raw!r}") from None
            if value <= 0:
                raise ValueError(f"{var} must be positive")
            return min(value, ceiling)

        return cls(
            max_concurrent=int(lowered("AEGIS_MAX_CONCURRENT_RUNS", lim.max_concurrent_runs)),
            run_timeout_seconds=lowered("AEGIS_RUN_TIMEOUT_SECONDS", lim.run_timeout_seconds),
        )


class RunManager:
    def __init__(self, runtime: AegisRuntime, limits: RunnerLimits) -> None:
        if limits.max_concurrent < 1:
            raise ValueError("max_concurrent must be at least 1")
        self.runtime = runtime
        self.store = runtime.store
        self.limits = limits
        self._slots = asyncio.Semaphore(limits.max_concurrent)
        self._tasks: dict[str, asyncio.Task[Run]] = {}
        self._wake = asyncio.Event()
        self.active = 0
        self.max_active_seen = 0

    # ---------------------------------------------------------------- control
    def wake(self) -> None:
        """Tell a serving loop there is new work (a submit or a decision)."""
        self._wake.set()

    def recover(self) -> list[str]:
        """Re-queue orphaned RUNNING runs. Call only while holding the runner lock
        (aegis.locking.runner_lock_for): otherwise a live process's runs would be stolen."""
        recovered = self.runtime.recover()
        if recovered:
            log.warning("re-queued %d run(s) left RUNNING by a previous process: %s", len(recovered), recovered)
            for run_id in recovered:
                log_event("run.recovered", logging.WARNING, run_id=run_id)
        return recovered

    async def dispatch(self) -> int:
        """Start as many QUEUED runs as there are free slots. Returns how many started."""
        started = 0
        for run in self.store.list_runs(RunStatus.QUEUED, limit=1000):
            if run.run_id in self._tasks:
                continue
            if self._slots.locked():
                break
            await self._slots.acquire()
            self._tasks[run.run_id] = asyncio.create_task(self._run(run.run_id), name=f"aegis-run-{run.run_id}")
            started += 1
        return started

    async def drain(self) -> None:
        """Process until nothing is QUEUED or running. Runs awaiting approval stay parked."""
        self.runtime.sweep_expired()
        while True:
            await self.dispatch()
            if not self._tasks:
                if not self.store.list_runs(RunStatus.QUEUED, limit=1):
                    return
                continue
            await asyncio.wait(list(self._tasks.values()), return_when=asyncio.FIRST_COMPLETED)

    async def serve(self, stop: asyncio.Event, *, poll_seconds: float = 1.0) -> None:
        """Long-running loop for `aegis serve`: recover, then dispatch until ``stop`` is set."""
        self.recover()
        try:
            while not stop.is_set():
                self.runtime.sweep_expired()
                await self.dispatch()
                self._wake.clear()
                waiters = [asyncio.create_task(stop.wait()), asyncio.create_task(self._wake.wait()),
                           *self._tasks.values()]
                done, pending = await asyncio.wait(waiters, timeout=poll_seconds, return_when=asyncio.FIRST_COMPLETED)
                for w in waiters[:2]:
                    w.cancel()
        finally:
            await self.shutdown()

    async def shutdown(self) -> None:
        """Abort in-flight runs; they are re-queued (not failed) so the next start resumes them."""
        tasks = list(self._tasks.values())
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    # ---------------------------------------------------------------- one run
    async def _run(self, run_id: str) -> Run:
        self.active += 1
        self.max_active_seen = max(self.max_active_seen, self.active)
        try:
            return await self._advance_with_deadline(run_id)
        except asyncio.CancelledError:
            self._requeue_if_running(run_id, "shutdown")
            raise
        except RunAlreadyClaimed:
            # Lost the claim race (another worker took it first). Not ours: leave it alone.
            log.info("run %s was claimed by another worker", run_id)
            return self.store.get_run(run_id)
        except Exception as exc:  # a bug or infrastructure failure: never leave the run stuck in RUNNING
            log.exception("run %s crashed in the run manager", run_id)
            log_event("run.crashed", logging.ERROR, run_id=run_id, error=type(exc).__name__)
            return self._force_status(run_id, RunStatus.FAILED, redact(f"internal error: {type(exc).__name__}: {exc}")[:2000])
        finally:
            self.active -= 1
            self._tasks.pop(run_id, None)
            self._slots.release()
            self._wake.set()

    async def _advance_with_deadline(self, run_id: str) -> Run:
        abort = asyncio.Event()
        task = asyncio.create_task(
            self.runtime.advance(run_id, abort_signal=abort, on_abort=RunStatus.TIMED_OUT)
        )
        try:
            return await asyncio.wait_for(asyncio.shield(task), self.limits.run_timeout_seconds)
        except TimeoutError:
            pass
        except asyncio.CancelledError:
            # Shutdown: cancel without the abort signal, which would seal the ADK
            # invocation; the run is re-queued and resumes from its checkpoint.
            task.cancel()
            with contextlib.suppress(BaseException):
                await task
            raise
        log.warning("run %s hit its %.1fs timeout; aborting", run_id, self.limits.run_timeout_seconds)
        log_event("run.timeout", logging.WARNING, run_id=run_id, timeout_seconds=self.limits.run_timeout_seconds)
        abort.set()
        try:
            return await asyncio.wait_for(task, self.limits.abort_grace_seconds)
        except TimeoutError:
            # wait_for has cancelled the task; the run is still RUNNING in the store.
            log_event("run.force_cancelled", logging.WARNING, run_id=run_id)
            return self._force_status(run_id, RunStatus.TIMED_OUT,
                                      f"did not stop within {self.limits.abort_grace_seconds}s of its timeout")

    def _force_status(self, run_id: str, to: RunStatus, error: str) -> Run:
        run = self.store.get_run(run_id)
        if run.status in TERMINAL_RUN_STATUSES or run.status is not RunStatus.RUNNING:
            return run
        try:
            return self.store.transition_run(run_id, to, expected=RunStatus.RUNNING, error=error)
        except IllegalTransition:
            return self.store.get_run(run_id)

    def _requeue_if_running(self, run_id: str, why: str) -> None:
        with contextlib.suppress(IllegalTransition):
            if self.store.get_run(run_id).status is RunStatus.RUNNING:
                self.store.transition_run(run_id, RunStatus.QUEUED, expected=RunStatus.RUNNING,
                                          error=f"interrupted ({why}); will resume")
                log_event("run.requeued", logging.WARNING, run_id=run_id, reason=why)
