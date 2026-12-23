# AEGIS v2 — Failure and Recovery Design

Status: **proposed, awaiting approval.** Failure model, what happens for each failure,
retry layers, shutdown and cancellation, and the failure-injection test plan.
States and transitions (T1–T14, I1–I12) are defined in [task-state-machine.md](task-state-machine.md).

---

## 1. Failure model

We design for these, and test each one:

| Class | Examples | Assumption |
|---|---|---|
| Crash-stop | `kill -9`, OOM, Cloud Run SIGKILL after the 10 s grace | Process state is lost; durable state is whatever committed |
| **Pause / zombie** | GC pause, VM freeze, laptop sleep, network partition from the store | The process later continues **believing it still owns its runs** |
| Message faults | Pub/Sub duplicates, loss, reordering, delayed redelivery | At-least-once at best; never exactly-once |
| Store faults | Transient errors, `database is locked`, connection drops, failover | Transactions are atomic; a failed commit may or may not have applied (Postgres failover) |
| Clock faults | Skew between workers, between worker and store; clock jumps | Bounded by `skew` for liveness; safety does not depend on clocks |
| Model faults | 429, 503, hung requests, non-deterministic output on retry | v1 client retries 429/503 with bounds; output may differ between attempts |
| Poison runs | A run that crashes its worker every time | Must terminate, not loop |
| Operator faults | Double approval, approval after cancel, cancel during run, v1 binary on a v2 database | Rejected or harmless |

Out of scope: Byzantine workers (a malicious worker with store credentials); see the security document for mitigations.

---

## 2. Failure handling, case by case

| # | Failure | Detection | Recovery | Why no duplicate side effect |
|---|---|---|---|---|
| F1 | Worker crashes mid model call | Lease not renewed | Reaper reclaims after `L + skew` (T10), `failures+1`; another worker claims (fence+1) and resumes from the ADK checkpoint | No tool ran after the last persisted event |
| F2 | Crash **after** `execute_once` committed, before ADK persisted the function response | Lease expiry | New owner resumes; ADK is expected to re-dispatch the persisted function call with the **same `function_call_id`**, so `execute_once` finds the key and **replays** the stored result | Idempotency key committed with the effect (v1 design; spike implication 1). **Evidence level:** v1 tests replay at the tool level (`test_demo_ops.py`), and the spike showed kill-and-resume between steps; this exact crash window is not yet tested end to end. Phase 2's `test_crash_after_effect_commit_replays_not_reexecutes` must pass before relying on it. If ADK re-samples the model instead, SENSITIVE stays safe (the approval is single-use and bound to the call) but a WRITE could repeat; the fallback is keying WRITE tools on `(run_id, tool, args_hash, model-turn index)` |
| F3 | Crash **inside** `execute_once` before commit | Lease expiry | Nothing committed; resume executes the tool once | Atomic transaction |
| F4 | **Zombie**: worker A pauses past its lease; B claims (fence f+1); A wakes and continues | A's next fenced write fails (`LeaseLost`); A's renewal fails | A stops, writing nothing (R4). B continues | Every effect, transition and approval consumption is fenced in its own transaction |
| F5 | Zombie A appends an ADK event after B took over | `FencedSessionService` pre-check, else ADK `StaleSessionError` | A stops; B (or A's failure) surfaces in audit | Session appends cannot interleave silently; tools remain fenced (architecture §6.4 states the residual window) |
| F6 | Duplicate wake-up (same `run_id` delivered to several workers) | Claim CAS: only one QUEUED → RUNNING succeeds | Losers ack and drop | CAS |
| F7 | Wake-up lost | Reaper sees a claimable QUEUED run with no recent wake-up | Re-publish; workers also poll at a low rate | — |
| F8 | Stale wake-up (run already finished / parked) | Claim finds wrong status | Ack and drop | CAS |
| F9 | Store unavailable during renewal | Renewal errors | Keep retrying until `lease_expires_at − margin`; then stop the run without writing (R4) | Fencing; the reclaimer will take over |
| F10 | Store commit outcome unknown (connection lost during COMMIT) | Exception after commit was sent | Re-read state; fenced writes are idempotent by fence + status; audit appends idempotent by `event_id`; `execute_once` re-check finds the key if it committed | Idempotency keys and CAS everywhere |
| F11 | Clock skew between workers | — | `skew` in reclaim; renew on store-visible time where available (Postgres `now()`) | Fencing (R7) |
| F12 | Model 429/503 | v1 `RetryingGemini` | Bounded backoff inside the run; if exhausted → retryable failure (T9 with backoff), counted | No tool ran |
| F13 | Model request hangs | Stretch timeout | ADK abort → TIMED_OUT (v1) | — |
| F14 | Poison run | `failures` reaches `max_failures` | Next claim → FAILED, `ATTEMPTS_EXHAUSTED` (T2x) | — |
| F15 | SIGTERM (Cloud Run scale-in, deploy) | Signal | Drain (§4): stop claiming, release leases (T9, no failure counted) within the grace window | Release is fenced |
| F16 | SIGKILL during drain | — | As F1 | As F1 |
| F17 | Approval decided twice / after cancel / after expiry | Trigger rejects illegal transition | 409 / no-op | v1 approval triggers |
| F18 | v1 binary started on a v2 database | Schema check | Refuses to start | Existing `store.py:471` check |
| F19 | Reaper runs on several workers at once | — | All CAS; at most one reclaim per (run, fence) succeeds | CAS on observed fence |
| F20 | External side effect (future tool calling a remote API) whose result cannot share the store's transaction | — | **Intent/outcome protocol**: fenced INTENT row → call with the idempotency key passed downstream → fenced OUTCOME row. On recovery with INTENT but no OUTCOME: if the remote API honours idempotency keys, retry with the same key; **otherwise do not retry automatically**: park the run for human reconciliation (a reconciliation approval) | Never auto-repeat a SENSITIVE effect whose outcome is unknown |

### 2.1 Order of operations inside a worker (why F2/F4 hold)

```
claim (fence f) ─► start lease keeper ─► advance():
    ADK persists model event with function_call(id=c)        [session store]
    policy gate (budget in session state)                    [session store]
    tool: execute_once(key=f(run, c), fence=f)               [ONE txn: fence check,
                                                               replay check, consume
                                                               approval, effect, record,
                                                               audit]
    ADK persists function_response(id=c)                     [session store]
  ...
park/finish: fenced transition (fence f)
```

The only writes outside fenced transactions are ADK session appends, protected as in F5.

---

## 3. Retry layers (no layer assumes another is exactly-once)

| Layer | What it retries | Policy | Bounded by |
|---|---|---|---|
| L1 Model client (v1) | One model request on 429/503 | Exponential, 2 s → 60 s, ±25 % jitter, honours `retryDelay`, 6 attempts, 150 s total; no retry of per-day quota | Run stretch timeout |
| L2 Run level (new) | A whole active stretch after a retryable failure or lost lease | `5 s × 2^(failures−1)`, cap 5 min, ±25 %; `max_failures = 3` | `max_failures` → FAILED |
| L3 Wake-up transport | Delivery of a hint | Pub/Sub retry policy 10 s → 600 s on nack; DLQ after 5 attempts for malformed messages only | Hints are disposable; the reaper re-publishes |
| L4 Store operations | One transaction on transient errors | 3 tries, 50 ms → 1 s, jitter; only for operations that are idempotent (all fenced writes, claims, audit with `event_id`) | Lease margin (renewal) or caller timeout |

Global rate limiting across workers uses a store-backed token bucket (architecture §6.3), so L1 is a backstop rather than the plan.

---

## 4. Graceful shutdown

Triggered by SIGTERM/SIGINT or `aegis worker stop`.

1. State → DRAINING; stop claiming; heartbeat says so.
2. Give in-flight runs `drain_budget` (default `min(grace − 3 s, 5 s)`; 7 s on Cloud Run's default 10 s) to reach a natural park/finish.
3. For runs still active: cancel the task **without** ADK's abort signal (v1 rule: abort would seal the invocation), then **release** the lease (T9, reason `shutdown`, no failure counted, `not_before = NULL`) and publish a wake-up.
4. Write the final heartbeat (STOPPED) and exit.

If the release cannot be written (store down), the lease simply expires (F1 path) and costs one counted failure. Local `aegis serve` keeps v1 behaviour: re-queue in-flight runs on shutdown.

---

## 5. Cancellation

| Run state | Action | Who completes it |
|---|---|---|
| QUEUED | T12 → CANCELLED immediately | API |
| AWAITING_APPROVAL | T12 → CANCELLED; approvals → EXPIRED | API |
| RUNNING | T13 sets `cancel_requested_at`; the owner sees it on its next renewal (≤ 10 s), sets ADK's abort signal, then T8 | Owning worker |
| RUNNING, owner dead | Reclaim (T10) → QUEUED; claim refuses runs with a cancel request; the reaper moves them to CANCELLED | Reaper |
| Terminal | 409 | — |

Cancellation never interrupts a committed `execute_once`: tool transactions are short and atomic, and abort is checked between ADK steps.

---

## 6. Failure-injection and chaos testing

### 6.1 Mechanism

* **Fault points** are named hooks compiled into the worker: `after_claim`, `before_effect_commit`, `after_effect_commit`, `before_session_append`, `after_session_append`, `before_park`, `during_renew`, `before_release`.
* Actions per point: `crash` (`os._exit(137)`), `hang(seconds)`, `raise(ExcType)`, `store_error`, `delay(seconds)`.
* Activation: a fault plan object passed by the test harness to in-process workers, or a `--fault-plan <file>` flag for subprocess workers that is **refused unless** `AEGIS_ALLOW_FAULT_INJECTION=1` **and** the store is a local SQLite file. Fault injection can never be enabled against a cloud database.
* Time: a controllable clock is injected into the store and the lease keeper (as v1's `FakeClock`), so lease expiry is tested without real waiting where possible; a small set of tests uses real time and real processes.

### 6.2 Deterministic failure-injection tests (named; each maps to §2)

| Test | Scenario | Asserts |
|---|---|---|
| `test_kill9_mid_model_call_is_resumed_by_another_worker` | 2 subprocess workers; worker A `crash` at `after_claim` + first model call | B completes the run; `failures = 1`; fences 1 then 2 (F1) |
| `test_crash_after_effect_commit_replays_not_reexecutes[WRITE,SENSITIVE]` | `crash` at `after_effect_commit` | One `tool_executions` row; one intervention; approval CONSUMED once; result `replayed=True` on resume (F2) |
| `test_crash_before_effect_commit_executes_once` | `crash` at `before_effect_commit` | Exactly one execution after resume (F3) |
| `test_zombie_cannot_commit_effect_after_losing_lease` | A `hang` past `L + skew` at `before_effect_commit`; B claims and finishes; A resumes | A gets `LeaseLost`; no second effect; A writes no transition (F4) |
| `test_zombie_cannot_transition_or_consume_approval` | As above at `before_park` and on an APPROVED approval | Rejected; approval consumed only by B |
| `test_zombie_session_append_is_rejected` | A `hang` at `before_session_append` | `StaleSessionError` or fence pre-check; no interleaved events (F5) |
| `test_duplicate_wakeups_claim_once` | 50 copies of one wake-up to 4 workers concurrently | Exactly one `run.claimed`; others dropped (F6) |
| `test_lost_wakeups_still_complete` | Bus drops 100 % of messages | All runs complete via reaper/polling within the bound (F7) |
| `test_store_outage_during_renew_stops_run_without_writes` | `store_error` on renew for > `L` | Worker stops; no writes after margin; run reclaimed (F9) |
| `test_unknown_commit_outcome_is_idempotent` | Raise after COMMIT is sent, on claim, transition, audit, `execute_once` | No duplicates; state consistent (F10) |
| `test_clock_skew_does_not_break_safety` | Workers with ±(skew + 10 s) clocks | I1–I5 hold; only latency changes (F11) |
| `test_poison_run_dead_letters_after_max_failures` | Run that crashes its worker every attempt | FAILED `ATTEMPTS_EXHAUSTED` after 3; no infinite loop (F14) |
| `test_sigterm_drain_releases_leases_without_failure` | SIGTERM mid-run | Leases released, `failures` unchanged, run resumes elsewhere, not TIMED_OUT (F15) |
| `test_sigkill_during_drain_recovers` | SIGTERM then SIGKILL at 2 s | As F1 (F16) |
| `test_cancel_running_run_via_renewal` | Cancel mid-run | CANCELLED within one renewal interval; approvals expired |
| `test_cancel_with_dead_owner` | Kill owner, then cancel | CANCELLED by reaper, never resumed |
| `test_approval_race_double_decide_and_after_cancel` | Concurrent decide ×2; decide after cancel | One decision wins; 409 otherwise (F17) |
| `test_v1_binary_refuses_v2_database` | Open a migrated DB with v1.0.0 `Store` | `StoreError` (F18) |
| `test_concurrent_reapers` | 4 reapers, 100 expired leases | Each run reclaimed exactly once (F19) |
| `test_audit_chains_verify_under_concurrency` | 8 workers, 200 runs, random faults | Per-run chains + anchor verify; v1 genesis intact (I10) |

### 6.3 Randomized chaos harness

`tests/v2/chaos/`: K worker processes, M runs (scripted models, so no network), a seeded random schedule of kills, pauses, store errors, duplicate and dropped wake-ups, approvals and cancels. After every step and at the end it checks invariants **I1–I12** from the state-machine document and that each run ends terminal or parked. Seeds that fail are kept as regression cases. Runs in CI on Linux and Windows with a fixed seed set; a longer soak (more seeds) runs on demand.

### 6.4 Not tested locally (and how it is covered)

| Gap | Coverage |
|---|---|
| Real Pub/Sub semantics | Pub/Sub **emulator** in Phase 6; then a staging project test after deployment approval |
| Postgres failover with unknown commit outcome | Docker Postgres with connection kills (Phase 5); Cloud SQL failover drill in staging (Phase 7, with approval) |
| Cloud Run SIGTERM timing | Staging drill (Phase 7) |

### As-built note (Phase 4)

* **F10, audit part.**
  * Events with a natural identity have a deterministic `event_id`, so a retried append after an unknown commit outcome is a no-op.
  * Events without one (for example `tool.refused`) get unique ids, so a real repeat is never merged away.
  * Tests: `test_duplicate_audit_append_is_noop`, plus the chaos gate's crashes at `after_claim_commit` and `after_transition_commit`, which end with a verified audit.
* **Recovery and anchors.** A crash before commit rolls back the run's events and its anchor together. A crash after commit leaves both written. A reclaim by another worker extends the same run chain, because the chain is per run, not per worker.

See the roadmap, §6 "Phase 4", for details.

### As-built note (Phase 5)

* **F9, F10 on PostgreSQL.** Lost connections, lock timeouts, statement timeouts and deadlocks surface as `sqlite3.OperationalError` subclasses, so they are retried like SQLite's. A connection lost during COMMIT is reported as an error, never as success.
* Tests: `test_a_worker_survives_losing_every_connection` kills all connections on the server while runs are in progress; the unknown-commit test breaks the connection around COMMIT. Failover and real network partitions are not tested.

### As-built note (Phase 6)

* **F6, F7 over Pub/Sub.** Tested against the emulator: 50 copies of each hint shared by four workers, late and forged hints, a lost hint that only the reaper can replace, and the loss of every message.
* **L3.** A nacked hint returns with the subscription's backoff (10 s to 600 s). A good hint is dropped on its fourth delivery; the reaper re-publishes after 30 s if nobody took the run. The client reconnects by itself after network errors; if the stream ends for another reason, such as a deleted subscription, the worker reopens it after 1, 5, 15, then every 60 s, and polls the queue meanwhile.

### As-built note (Phase 7, local preparation)

* **The 10 s shutdown window.** Workers run with `--drain-budget 2`. In the container, a worker waiting for a model that never answers stopped 3.5 s after SIGTERM, with its run back in the queue; an idle one took 1.1 s. `deploy/local_check.py` repeats this.
* **Connections.** The API is limited to 10 requests at once and the workers to 2, so that together they stay below the default database's connection limit.
* **An exception is not a crash.** ADK reacts to an exception by adding an event to the session, and that event changed how the run resumed. v2 leaves it out (`aegis.distributed.session`), so both cases recover the same way. See the roadmap, §6 "Phase 7", "Found on the way".
