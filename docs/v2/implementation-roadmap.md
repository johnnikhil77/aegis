# AEGIS v2 — Implementation Roadmap

Status: **proposed, awaiting approval.** No phase starts without an explicit go-ahead,
and Phase 7 (cloud) additionally requires a deployment approval (security document §8).

---

## 1. Gates that apply to every phase

| Gate | Check |
|---|---|
| **G1 v1 intact** | All **268 v1 tests pass unmodified** (`AEGIS_SKIP_LIVE=1 uv run pytest tests/ --ignore=tests/v2`), offline evals 10/10, on Linux and Windows CI |
| **G2 No v1 edits beyond hooks** | v1 modules change only by adding optional parameters or extension points with v1 defaults; `git diff v1.0.0 -- tests/ policy.yaml .env.example` stays empty |
| **G3 New tests** | Each phase's named tests (below) pass; mutation checks on each new safety property (the v1 practice) |
| **G4 Invariants** | From Phase 2 on, the chaos harness asserts I1–I12 with a fixed seed set in CI |
| **G5 Security** | No-shell scan clean, secret scan clean, S10–S16 tests for the phase pass |
| **G6 Docs** | The phase's as-built notes appended to these documents (decisions that changed are recorded, not silently edited) |

Work happens on `v2/distributed-workers`; `master` stays at v1 until v2 is accepted.

---

## 2. Phases

### Phase 1 — Store v2: leases, fences, migration (local SQLite)

* `schema_version = 2`: `runs` columns (lease, fence, not_before, failures, max_failures, cancel_*, failure_kind), `workers`, `wakeups`, new triggers (fence monotonic, lease columns only while RUNNING).
* Store v2 API: `claim`, `claim_next`, `renew`, fenced `transition`, `release`, `reclaim_expired`, fenced `execute_once`, `heartbeat`.
* `aegis migrate --to 2` with automatic backup; v2 refuses schema 1 for worker mode.
* **Verify first:** ADK resumes an invocation after an in-process exception (architecture §10.1).
* Tests: `test_claim_is_atomic_under_contention`, `test_fence_increments_per_claim`, `test_fenced_write_rejected_with_stale_fence`, `test_renew_does_not_resurrect_expired_lease`, `test_reclaim_requires_skew`, `test_execute_once_fenced`, `test_migration_backs_up_and_upgrades`, `test_v1_binary_refuses_v2_database`, `test_exception_resume_in_adk`.
* Exit: G1–G3, G5.

### Phase 2 — Worker process and local multi-process runtime

* `aegis worker [--capacity N] [--worker-id …]`: claim loop, lease keeper, heartbeat, semaphore, embedded reaper.
* `FencedSessionService` wrapper; `LeaseLost` handling (stop without writing).
* `aegis run` uses an embedded worker when no live worker heartbeat exists (v1 behaviour preserved).
* `aegis workers` command and `GET /workers` API (read-only).
* Fault-point hooks + guarded `--fault-plan` (S15).
* Tests: failure-document §6.2 F1–F6, F9, F14 rows; `test_fault_injection_refused_without_opt_in`; chaos harness v1 (kills, pauses, duplicate hints).
* Exit: G1–G5; 4 workers × 200 scripted runs with random kills complete with I1–I12 holding, on both OSes.

### Phase 3 — Dispatcher, retries, cancellation, shutdown

* Intake publishes to a `WakeupBus` (local: in-store `wakeups` table + polling).
* Run-level retry policy (failures, backoff, ATTEMPTS_EXHAUSTED), error classification.
* Cancellation (T8, T12, T13; CLI `aegis cancel`, API `POST /runs/{id}/cancel`).
* Graceful drain on SIGTERM/SIGINT with fenced release.
* Global `max_running` and the store-backed model rate bucket (fixes L9).
* Tests: F7, F8, F10–F17, F19 rows.
* Exit: G1–G5.

### Phase 4 — Audit continuity

* Per-run chains with idempotent `event_id`; anchor chain; migration seals the v1 chain as genesis.
* `aegis audit verify` checks v1 chain → anchor → per-run chains.
* Pluggable `AnchorSink` (local file for tests).
* Tests: `test_migration_seals_v1_chain`, `test_audit_chains_verify_under_concurrency`, `test_tampered_run_chain_detected`, `test_duplicate_audit_append_is_noop`.
* Exit: G1–G5.

### Phase 5 — Backend abstraction and PostgreSQL

* `CoordinationStore` protocol implemented by SQLite (existing) and Postgres (`SKIP LOCKED` claims, triggers ported from v1, DB roles for API/worker/read-only).
* ADK `DatabaseSessionService` on Postgres; investigate sharing AEGIS's transaction to fence session appends strongly (architecture §10.2).
* Tests run against Docker Postgres locally and a Postgres service container in CI; the whole Phase 1–4 suite is parametrized over both backends.
* Tests: `test_worker_role_cannot_decide_approval`, `test_read_only_role_cannot_write`, connection-kill tests for unknown commit outcome.
* Exit: G1–G5 on both backends.

### Phase 6 — Pub/Sub adapter (emulator only)

* `PubSubWakeupBus`: publish, streaming pull, ack after claim attempt, flow control, DLQ handling for malformed messages, re-publish on reaper signal.
* Tests against the Pub/Sub emulator: duplicate, delayed and dropped delivery; malformed messages to DLQ; S11 tests.
* Exit: G1–G5; no cloud resources used.

### Phase 7 — Cloud deployment (requires deployment approval)

* Terraform (reviewed, applied by a person): Cloud SQL Postgres, Pub/Sub topic/subscription/DLQ, Cloud Run worker pool (workers) and service (API behind IAP), service accounts and IAM, Secret Manager, Artifact Registry, log-based alerts.
* Staging drills: worker kill, scale-in SIGTERM, Cloud SQL failover, Pub/Sub backlog, approval flow with IAP identities, audit anchor export.
* Live evals (8/8) against staging with the paced, retrying client.
* Exit: drills pass; cost within the approved estimate; rollback procedure tested.

---

## 3. Sequencing and rough effort

| Phase | Depends on | Effort (focused days) |
|---|---|---|
| 1 Store v2 | — | 2–3 |
| 2 Workers | 1 | 3–4 |
| 3 Dispatcher/retry/cancel/drain | 2 | 2–3 |
| 4 Audit continuity | 1 (can run alongside 2–3) | 1–2 |
| 5 Postgres | 1–4 | 3–4 |
| 6 Pub/Sub (emulator) | 3 | 1–2 |
| 7 Cloud (approval) | 5, 6 | 2–3 + drills |

Phases 1–4 deliver the locally testable multi-process runtime the brief asks for first.

---

## 4. Risks

| Risk | Likelihood | Mitigation |
|---|---|---|
| ADK does not resume cleanly after an in-process exception | Medium | Verified first in Phase 1; fallback: treat such runs as non-retryable FAILED (v1 behaviour) |
| After a crash between a committed effect and ADK persisting the function response, ADK re-samples the model (new `function_call_id`) instead of re-dispatching the persisted call | Low–medium | Phase 2 test first; SENSITIVE unaffected (single-use approval); fallback key for WRITE tools (failure document F2) |
| ADK session appends cannot be fenced strongly | Medium | Pre-check + ADK stale detection (documented residual risk); Phase 5 investigation for same-transaction fencing on Postgres |
| SQLite write contention with many local workers | Medium | Local mode targets a handful of workers; short transactions; Postgres for scale |
| ADK version drift changes resumability or session internals | Medium | Exact pin (v1 practice); upgrade only with the resume and chaos suites green |
| Cloud costs (always-on Cloud SQL, worker pool instances) | Certain, size unknown | Estimate before Phase 7 approval; smallest tiers for staging; worker pool scaled by backlog |
| Free-tier model limits across many workers | High | Store-backed rate bucket (Phase 3) |
| Scope creep into a general workflow engine | Medium | Stay with runs as the only unit of work; no DAGs or sub-tasks in v2 |

---

## 5. Decisions needed before Phase 1

1. **Approve the architecture** (Pub/Sub as hints only; leases with fences; no new run statuses).
2. **Cloud store:** Cloud SQL for PostgreSQL (recommended) or Firestore with the compensating controls in the security document §6.
3. **Defaults:** lease 30 s, renew 10 s, skew 5 s, `max_failures` 3, run backoff 5 s → 5 min. Accept, or name others.
4. **Signed approval decisions** (security §5): include in Phase 7, or defer.
5. **Package layout:** new code under `src/aegis/distributed/` (proposed) vs. extending existing modules in place.

---

## 6. As-built notes

### Phase 1 (2026-12-20)

Branch `v2/distributed-workers`. Design decisions that changed are listed here instead of being silently edited above (G6).

**What was built**

| Piece | Where |
|---|---|
| Schema v2 (columns, indexes, `workers`, `wakeups`, triggers) | `src/aegis/distributed/schema.py` |
| Migration v1 → v2 with backup | `src/aegis/distributed/migrate.py` |
| `DistributedStore`, `Lease`, `holding()`, `RunRetryPolicy` | `src/aegis/distributed/store.py` |
| `aegis migrate --to 2 [--no-backup]` | `src/aegis/cli.py` (new subcommand) |
| Tests (48) | `tests/v2/` |

**Changes to v1 modules.** These are additive and behave identically for v1, and every v1 test passes unmodified:

* `store.py` gained a `Store.supported_schema_version` class attribute (default `SCHEMA_VERSION` = 1). The "newer schema" check uses it, so a subclass can open schema 2.
* `store.py` gained `Store._guard_run_write(conn, run_id, operation)`, a no-op in v1. It is called first inside the write transaction of `bind_session`, `create_approval` and `execute_once`. `DistributedStore` overrides it to enforce S10.
* `cli.py` gained the `migrate` subcommand. `main()` now turns "database schema v2 is newer than this code" into a one-line message with exit code 2 instead of a traceback.

**Decisions that differ from, or refine, the design**

1. **Exhaustion at reclaim and release.** When reclaiming an expired lease (T10) or releasing with `failed=True` (T9) would make `failures ≥ max_failures`, the run goes straight to FAILED (`failure_kind = ATTEMPTS_EXHAUSTED`, event `run.dead_lettered`). It no longer goes to QUEUED to be failed by the next claim (T2x). I8 therefore holds the moment the last failure is counted. T2x remains for budgets lowered by an operator.
2. **Fenced transitions are two methods.** `finish(lease, to)` covers T4–T8, and `finish(..., AWAITING_APPROVAL)` refuses unless the run has a PENDING approval. `release(lease, reason, failed)` covers T9.
3. **Fenced v1 writes use a context variable, not a new parameter.** The worker wraps the run in `with holding(lease):`. The variable follows the asyncio task and `asyncio.to_thread`. Without the lease, the three worker-only v1 writes raise `NoLease`, and with a stale lease they raise `LeaseLost`. API-side writes (`decide_approval`, AWAITING_APPROVAL → QUEUED via `transition_run`) are not fenced; they are T11/T12, not worker writes.
4. **The database enforces more than the design listed.** It rejects transitions outside `V2_RUN_TRANSITIONS`, which v1 checked only in Python. It also requires a lease if and only if the run is RUNNING. Consequence: v1's unleased claim (`transition_run(QUEUED → RUNNING)`) is refused, and so is any `transition_run` out of RUNNING that leaves the lease behind. Further rules:
   * a claim must raise the fence by exactly 1, and the fence changes only on a claim;
   * the owner can't change while a run stays RUNNING;
   * `failures` never decreases;
   * new rows must be QUEUED with fence 0 and no lease;
   * worker state only moves forward (STARTING → ACTIVE → DRAINING → STOPPED).
5. **Opening.** A new or empty database is created directly at schema v2 (there is nothing to back up). An existing v1 database makes `DistributedStore` raise `SchemaUpgradeRequired` until someone runs `aegis migrate --to 2`.
6. **Migration details.** The migration:
   * refuses while the folder's `runner.lock` is held, and when the audit chain does not verify;
   * makes the backup with SQLite's online backup API into `var/backups/aegis-v1-<UTC stamp>.db`, converts it to a single file (`journal_mode = DELETE`), and checks it read-only (`integrity_check` plus the audit chain) before touching the original;
   * does the rest in one transaction: re-queues runs left RUNNING by a dead v1 process (audited), applies the DDL, sets `schema_version = 2`, and appends a `schema.migrated` audit event {from, to, backup, requeued}.
   
   A failure part-way rolls everything back, and this is tested.
7. **A migrated database is v2-only until Phase 2.** v1 commands (`run`, `serve`, `approve`, `runs`, `audit`) and the v1.0.0 code refuse it. The test loads the real `store.py` from tag `v1.0.0`. Until Phase 2 ships a worker, a migrated folder has nothing that processes runs. To roll back, restore the backup.
8. **Time.** Lease and backoff times are v1-style ISO-8601 UTC strings with microseconds, so SQL string comparison orders them correctly.
9. **Built but not wired in yet.** `wakeups` (Phase 3/6), `heartbeat`/`list_workers` (no worker or liveness loop until Phase 2), and the `cancel_requested_*` columns (claims and renewals honour them, but the request API comes in Phase 3).

**Test-name mapping.** The roadmap and failure document names map to these tests:

| Planned name | Test |
|---|---|
| `test_claim_is_atomic_under_contention` | the same name; 6 real processes, 60 runs |
| `test_fence_increments_per_claim` | the same name |
| `test_fenced_write_rejected_with_stale_fence` | the same name |
| `test_renew_does_not_resurrect_expired_lease` | the same name |
| `test_reclaim_requires_skew` | the same name |
| `test_execute_once_fenced` | `test_execute_once_fenced_consumes_approval_only_for_current_owner` |
| `test_migration_backs_up_and_upgrades` | the same name |
| `test_v1_binary_refuses_v2_database` | the same name |
| `test_exception_resume_in_adk` | `test_exception_mid_invocation_is_resumable_from_a_fresh_process` |

The zombie tests at the store level cover the parts of S10 that Phase 1 can reach:
* `test_fenced_write_rejected_with_stale_fence`
* `test_stale_lease_of_the_same_worker_is_rejected`
* `test_lease_with_current_fence_but_wrong_owner_is_rejected`

The fault-injection versions (`test_zombie_cannot_*`) need the worker, so they stay planned for Phases 2–3.

**Mutation check.** 25 mutants of the guards, triggers and migration steps were run against `tests/v2`, and 24 were killed. The survivor removes `fence = ?` from the claim's compare-and-set. It is equivalent on SQLite, because the read and the update share one `BEGIN IMMEDIATE` transaction and the claim trigger also pins the fence to OLD+1. The CAS is kept for the PostgreSQL store (Phase 5), where read-committed isolation makes it load-bearing. Phase 5 needs a contention test there.

**Gates**

| Gate | Result |
|---|---|
| G1 | 316 passed and 3 skipped (268 v1 tests unmodified plus 48 v2; skips as in v1) |
| G2 | No v1 file under `tests/` was modified (`tests/v2/` is new), and `policy.yaml`, `.env.example`, `evals/`, `demo/`, `pyproject.toml` and `uv.lock` are identical to v1.0.0; v1 source diff is +51/−2 in `store.py` and `cli.py` |
| G3 | offline evals 10/10 |
| G5 | new code has no shell or exec use; secret scan is clean |
| Not run | Linux: no local Linux uv environment, and CI runs only on pushes to master |

### Phase 2 (2026-12-20)

**What was built**

| Piece | Where |
|---|---|
| Worker: claim loop, lease keeper, heartbeat, embedded reaper, timeouts, release on stop | `src/aegis/distributed/worker.py` |
| `DistributedRuntime`: v1's run logic driven under a lease | `src/aegis/distributed/runtime.py` |
| `FencedSqliteSessionService`: lease check before every ADK session append | `src/aegis/distributed/session.py` |
| Fault points and plans, opt-in guard (S15) | `src/aegis/distributed/faults.py` |
| v1 API over a v2 database, plus `GET /api/workers` | `src/aegis/distributed/api.py` |
| `aegis worker`, `aegis workers`; existing commands on a v2 database | `src/aegis/cli.py` |
| Tests: in-process, multi-process, chaos | `tests/v2/test_worker.py`, `test_worker_processes.py`, `test_chaos.py` |

**Changes to v1 modules.** Only `cli.py` changed, and only additively. When the database file exists at schema v2, `_store`, `_runtime`, `_process` and `serve` switch to the v2 classes. A new or v1 folder takes exactly v1's path. v1's `runtime.py`, `runner.py` and `api.py` are unchanged: v2 reuses `AegisRuntime._advance_running` and `create_app` as they are.

**Evidence: F2 is now tested end to end.** Since Phase 1 this was only expected. A worker crashed after `execute_once` committed and before ADK stored the function response. On resume, ADK 2.17.1 re-dispatched the *same* persisted function call, so `execute_once` found the key and returned the stored result (`replayed: true`); the model was not asked again. Both tests below pass:
* `test_crash_after_effect_commit_replays_not_reexecutes[WRITE]`;
* `test_crash_after_effect_commit_replays_not_reexecutes[SENSITIVE]`, where the approval is also consumed once.

The fallback idempotency key for WRITE tools that failure-recovery F2 proposed is therefore not needed with this ADK version. It stays the plan if an ADK upgrade changes this; the test will catch it.

**Decisions that differ from, or refine, the design**

1. **v1's runtime runs unchanged inside a lease.** `DistributedStore.transition_run` is lease-aware. When the caller holds the run's lease, RUNNING → QUEUED becomes a fenced `release` and every other transition a fenced `finish`. Without a lease it refuses to claim and otherwise behaves as in v1. The worker wraps each run in `holding(lease)`, so all of v1's writes (transitions, `execute_once`, `create_approval`, `bind_session`) are fenced without editing v1 code.
2. **The worker's audit events are fenced too.** `append_audit` with the run's lease in context checks the lease in its transaction, so a zombie cannot add to a run's history. API and CLI audit writes hold no lease and behave as in v1. The design only fenced effects, transitions and approvals.
3. **`tool.fenced` record (I3).** Each effect's transaction also appends `tool.fenced {fence, idempotency_key}`, actor = worker id. This makes I3 checkable from the audit log (the chaos test checks it for every effect).
4. **Fault-point semantics.**
   * `before_effect_commit` fires just *before* the effect's transaction opens, not inside it, so a `hang` does not hold SQLite's write lock while the paused worker's lease expires. For a crash, "before" and "inside" are equivalent: nothing commits.
   * `hang` blocks the event loop, because ADK calls synchronous tools on the loop. It therefore pauses lease renewal and heartbeats too: a stop-the-world pause, the realistic zombie.
5. **The event loop's stalls count against the lease.** ADK's cold start and SQLite calls block the loop. With a 1 s test lease, a worker's first run expired and was reclaimed by its own reaper (safely: one effect). The lease must be far longer than any synchronous stall: the default of 30 s is ample, and tests use 3 s.
6. **Cancellation and ADK's abort events.** When a worker cancels a run it has lost, ADK tries to append "aborted" events while unwinding. The fenced session service refuses them, and ADK logs that refusal as a traceback in the zombie's stderr. This is harmless, and it shows the check working.
7. **I12 is per lease owner.** The number of RUNNING runs may exceed workers × capacity for a while, because runs of killed workers stay RUNNING until their leases expire. The invariant that holds, and that the chaos test samples, is that no owner holds more leases than its capacity. `max_running` counts those orphaned runs too, which is conservative.
8. **Existing commands on a v2 database.**
   * `aegis run` and `aegis approve` use an *embedded worker* (it registers, drains what is claimable now, and stops) when no worker is live, meaning STARTING or ACTIVE with a heartbeat in the last 15 s. With live workers they leave the run queued and say so. New data folders still start at schema v1.
9. **`aegis serve` on a v2 database** runs the v1 API with an embedded worker in place of v1's RunManager. A `Worker` has the same `wake()`/`serve()` methods. It takes no runner lock, because leases coordinate, so several servers may share a database. The new endpoint is `GET /api/workers` (under `/api`, like the others), and the v1 hardening applies to it unchanged.
10. **`aegis worker` options** set lease, renewal, skew, heartbeat, reaper, poll, `--max-running` and `--idle-exit`. They also set the run backoff (`--retry-base-delay`, `--retry-max-delay`), which is used when this worker counts a failure. `--fault-plan` is hidden and refused unless S15's conditions hold.

**Still v1 behaviour, planned for Phase 3:**
* model errors fail the run instead of a counted retry, because there is no error classification yet;
* stopping releases runs immediately, with no grace window;
* nothing listens for wake-ups yet: workers poll, every second by default;
* worker rows are never pruned, so `aegis workers` shows past workers too (embedded workers add one row per command).

**Test mapping** (failure-recovery §6.2)

| Planned | Test |
|---|---|
| F1 `test_kill9_mid_model_call_is_resumed_by_another_worker` | `test_kill9_mid_run_is_resumed_by_another_worker[crash_after_claim, kill_process]`, with real processes and a real OS kill |
| F2 `test_crash_after_effect_commit_replays_not_reexecutes[WRITE,SENSITIVE]` | the same name, in-process |
| F3 `test_crash_before_effect_commit_executes_once` | the same name |
| F4 `test_zombie_cannot_commit_effect_after_losing_lease` | the same name, with processes |
| F4 `test_zombie_cannot_transition_or_consume_approval` | `test_zombie_cannot_consume_approval` and `test_zombie_cannot_park_the_run` |
| F5 `test_zombie_session_append_is_rejected` | the same name, with processes |
| F6 `test_duplicate_wakeups_claim_once` | the same name: 4 processes × 50 copies × 10 runs on the claim path. The message bus comes in Phase 3 |
| F9 `test_store_outage_during_renew_stops_run_without_writes` | the same name |
| F14 `test_poison_run_dead_letters_after_max_failures` | the same name, in-process (store level since Phase 1) |
| S15 | `test_fault_injection_refused_without_opt_in`, `test_fault_injection_refused_on_non_sqlite_store`, `test_cli_worker_refuses_fault_plan_without_opt_in` |
| Chaos harness v1 | `test_chaos_workers_with_random_crashes_and_kills` |

The chaos harness runs K `aegis worker` processes against M runs, with:
* seeded random crashes at five fault points;
* an OS kill of a random worker every 2–5 s, and a restart of every dead worker.

It checks I1–I4 and I7–I12, and that each run's session holds one consistent history. I5 and I11 need approvals, which the zombie tests cover. Every run calls one WRITE tool, so "exactly one note per run" checks exactly-once effects under at-least-once execution. The default size is 40 runs; the exit gate is `AEGIS_CHAOS_RUNS=200`.

**Mutation check.** 16 mutants of the worker, the fencing paths and the S15 guard were run against the Phase 2 tests. The first round killed 15. The survivor stopped the lease keeper from cancelling a run whose renewal reported the lease lost. That was still *safe*, because the zombie's next fenced write fails, but a zombie stuck in a long model call kept running. `test_lost_lease_stops_the_run_promptly` now kills it: with the mutant, the zombie ran 20.3 s.

Two mutants showed up as hangs rather than failures:
* a lost lease being released anyway made the worker release, re-claim and lose the run in a loop, without counting failures;
* routing a held-lease RUNNING → QUEUED away from `release` also hung.

Both count as detected. On Windows, a timed-out pytest run had to be stopped by hand: the venv launcher's child keeps the pipes open, a quirk already seen in v1.

**Gates**

| Gate | Result |
|---|---|
| G1 | 346 passed and 3 skipped (268 v1 tests unmodified plus 78 v2; skips as in v1) |
| G2 | No v1 test file, `policy.yaml`, `.env.example`, `evals/`, `demo/`, `pyproject.toml` or `uv.lock` changed. Among v1 modules, only `cli.py` changed in Phase 2 (additive) |
| G3 | offline evals 10/10 |
| G5 | new code has no shell or exec use; secret scan is clean; `.env` is ignored and untracked |
| Exit criterion | 4 workers × 200 runs (`AEGIS_CHAOS_RUNS=200`, seed 20261220) passed in 2 min 42 s. There were 80 worker starts, 40 OS kills and 36 injected crashes, and 118 counted failures were recovered. All 200 runs SUCCEEDED with exactly one note and one execution each. Fences were consecutive, every effect committed under the current fence, sessions were consistent, no worker ever held more than 2 leases, and the audit chain verified |
| Not run | Linux: the "on both OSes" half of the exit criterion waits for CI, which runs only on pushes to master |

**Timing sensitivity seen once.** v1's `test_s8_never_more_than_n_active[3]` failed once while I ran the offline evals in parallel with the suite. It passed 9 of 9 times alone, and in the clean full run. The test needs three 0.15 s runs to overlap, which heavy CPU load can prevent. It was not caused by v2, and it is unmodified (G2).

### Phase 3 (2026-12-21)

**What was built**

* **Wake-up bus** (`distributed/wakeups.py`): a `WakeupBus` interface (`publish`, `publish_many`, `subscribe`). The local transport records hints in the `wakeups` table, and subscribers read new rows with an indexed read (`idx_wakeups_published`).
  * The store publishes on intake, on a release or reclaim back to QUEUED, and when an approval decision releases a parked run.
  * Workers try the hinted runs first and poll the queue only at `poll_interval` (a backstop), when a slot frees, or on `wake()`.
  * The reaper re-publishes hints for claimable runs nobody picked up, at most 20 per pass in one transaction (`republish_due_wakeups`). This also covers retries whose backoff has just ended (F7).
  * Hints are disposable: duplicates and stale hints simply fail to claim (F8).
* **Error classification and run-level retry** (`distributed/errors.py`, `DistributedStore.fail`).
  * Retryable: model 429 (unless it is a per-day quota) and 5xx after the client's own retries, ADK `StaleSessionError`, `sqlite3.OperationalError`, connection and timeout errors. These are counted and retried after backoff, or become FAILED/`ATTEMPTS_EXHAUSTED`.
  * Everything else becomes FAILED/`NON_RETRYABLE` at once.
  * v1's runtime reports failures from inside its `except` block, so `transition_run(FAILED)` classifies the exception being handled. v1's code is unchanged.
  * A `LeaseLost` is never written as a failure: the worker stops without writing.
* **Cancellation (T8, T12, T13).** `request_cancel`:
  * a QUEUED or parked run becomes CANCELLED now, and its open approvals become EXPIRED;
  * a RUNNING run gets a recorded request. The owner sees it on its next renewal and stops ADK with the abort signal, and `finish()` lets a requested cancel win over parking, failing or timing out. Work that finished stays SUCCEEDED;
  * a release or reclaim of a run with a cancel request makes it CANCELLED, never QUEUED (owner dead, or shutting down).
  * Interfaces: `aegis cancel <run_id> [--by]` and `POST /api/runs/{id}/cancel` (behind v1's guards: CSRF header, JSON body, Host check).
* **Graceful drain.**
  * On SIGINT, SIGTERM or SIGBREAK (Windows: Ctrl+Break, or `CTRL_BREAK_EVENT` from a supervisor), the worker goes DRAINING and stops claiming. In-flight runs get `drain_budget` (default 5 s) to park or finish.
  * After that, the rest are cancelled **without** the abort signal, and their leases are revoked first so that ADK's abort-seal write is refused (see below). Then they are released with a fenced write and no counted failure.
  * A second signal (`force_stop()`) skips the budget.
* **Lost claim results (F10).** New fault points are `after_claim_commit` and `after_transition_commit`. The reaper pass (`_settle_leases`) finds leases the store says a worker holds but which no task of its own drives:
  * if the lease is still valid, the worker adopts the run (drives it), or releases it without a counted failure when it has no free slot;
  * if the lease has expired or was given up, the worker hands the run back with a counted failure, as the reaper would after `skew`.
* **Shared model pacing (L9)** (`distributed/pacing.py`): `SharedRequestPacer` keeps v1's `RequestPacer` interface but reserves each start time in the new `rate_buckets` table, so all workers together start at most one request per interval per model.
  * Interfaces: `AEGIS_MIN_REQUEST_INTERVAL` and `aegis worker --min-request-interval`.
  * If the store cannot be reached, the request goes out unpaced, and the client's 429 retry is the backstop.
  * `rate_buckets` and the wake-up index are created `IF NOT EXISTS` whenever a `DistributedStore` opens a database (`V2_ADDITIVE_STATEMENTS`), so databases migrated in Phase 1 get them too. `schema_version` stays 2.
* **CLI:**
  * `aegis worker` gains `--drain-budget`, `--republish-after` and `--min-request-interval`;
  * its `--json-summary` adds `adopted` and `hinted_claims`;
  * a stopped worker process ends even if one of ADK's non-daemon aiosqlite threads lingers (see below).

**v1 changes in Phase 3:** additions to `cli.py` only (the `cancel` command, the worker flags, and signal handling). No v1 test, config or module behaviour changed.

**Decisions and findings**

1. **One task per run in a worker.**
   * The bug: a lost lease's task can outlive the loss while ADK cleans up. If the worker claimed the same run again in that window, the new task replaced the old one's entry, and the old task's cleanup then removed the new one's. The new run was left uncounted, so the worker exceeded its capacity.
   * Chaos found it: a worker held 3 leases with capacity 2.
   * The fix: `claim_next(exclude=...)`, a task removes only its own entry, and `_start` asserts the run has no task.
2. **A given-up lease keeps its slot.**
   * The bug: when the keeper stopped a run without writing (R4), the store still named the worker as owner until the lease was reclaimed, but the worker had already freed the slot and claimed more. Chaos again found 3 leases on one worker.
   * The fix: such runs stay in `_stale`, which counts against capacity. The worker hands them back itself, checked at the start of every tick while there are any (before it claims).
   * Stale leases do not keep a worker from going idle: if the store keeps refusing the hand-back, the lease expires anyway, and waiting would stop `aegis run`'s embedded worker from ever exiting.
3. **Revocation.**
   * `DistributedStore.revoke(lease)` makes the worker's own process refuse session, audit and v1-path writes under a lease it gave up, without asking the database. `release()` stays allowed so it can hand the run back.
   * The session fence also refuses an expired lease now. Before, a lease that had expired but not yet been reclaimed still passed the fence check.
4. **ADK's abort seal can hang.**
   * When a run task is cancelled, ADK appends "aborted invocation" events. Under contention that write could stall forever inside aiosqlite, with both aiosqlite threads idle and the task awaiting a future that never completed. I could not pin down the root cause inside ADK/aiosqlite.
   * It happened when a lost lease's run was cancelled (about 40 % of graceful stops in a repro) and on graceful shutdown (chaos).
   * The fix: the worker revokes the lease before cancelling the run in both cases, so the seal is refused locally (ADK logs "Failed to seal aborted invocation", which is harmless). Not sealing a handoff is v1's rule anyway: the next owner resumes from the checkpoint, as after a kill -9, which never seals.
   * After the fix, the signal repro gave 10/10 clean stops, and the two 200-run gates that passed had 15 and 23 graceful stops with none stuck.
5. **Lingering aiosqlite threads.** ADK's aiosqlite connections run in non-daemon threads. A run cancelled while a connection is opening can leave one behind that never stops, which kept a stopped worker process alive. `aegis worker` now ends the process with `os._exit` if non-daemon threads remain 2 s after it stopped. All AEGIS writes have committed by then, since the store is synchronous.
6. **Hint storms.** Re-publishing one hint per claimable run, in one transaction each, on every reaper pass saturated SQLite's write lock once 200 runs were queued (the first 200-run attempt: 27 runs finished in 49 minutes). Re-publishing is now batched and capped at 20 per pass.
7. **Cold-start stalls cost leases now.** A worker's first run in a fresh process blocks the event loop while ADK initialises. That takes about 0.5 s on an idle machine, but under load it can exceed the 3 s test lease. With expiry now enforced by the session fence, that loses the lease (safely: the run is handed back and retried). Process tests therefore use a 6 s lease (`PROCESS_LEASE`), and in-process tests a 120 s run timeout. The production default (30 s) is far above any stall seen.
8. **Windows early-stop exit codes.** A Ctrl+Break that reaches a new worker before it has installed its handler ends it with 0xC000013A, or with 0xC0000142 while it is still loading its DLLs. Both are equivalent to a kill, which is safe. The chaos harness counts them as `stopped_early`.
9. **Changes to Phase 2 tests:**
   * the store-outage test now expects the worker to hand back the given-up lease itself (one counted failure) instead of leaving it to expire. The test uses a long backoff so the worker cannot claim the run again;
   * the zombie tests use a 20 s pause and a 9 s idle exit, to fit the 6 s process lease.

**Test mapping** (failure-recovery §6.2)

| Row | Test |
|---|---|
| F7 lost wake-up | `test_due_wakeups_cover_lost_hints_and_retries_that_became_due`, `test_idle_worker_claims_on_a_wakeup_hint`; in chaos, workers poll only every 2 s and re-published hints pick up due retries |
| F8 stale wake-up | `test_wakeups_are_published_and_read_once` (duplicate hint); `_claim_hinted` skips runs it cannot claim |
| F10 commit outcome unknown | `test_claim_whose_result_was_lost_is_adopted`, `test_crash_after_the_final_commit_leaves_nothing_to_redo`; chaos crashes at both new points |
| F12 model 429/503 | `test_error_classification`, `test_model_overload_is_retried_by_another_attempt`, `test_bad_request_fails_without_retry`, `test_v1_failure_path_uses_the_exception_being_handled` |
| F13 hung request | v1 stretch timeout, unchanged (Phase 2 `_advance_with_deadline`) |
| F14 poison run | `test_persistent_overload_is_dead_lettered`, `test_fail_dead_letters_when_the_budget_is_spent` (plus Phase 2's poison test) |
| F15 SIGTERM | `test_signal_drains_a_worker_process` (real process, `CTRL_BREAK_EVENT`), `test_graceful_stop_lets_a_short_run_finish`, `test_graceful_stop_releases_what_does_not_finish_in_budget`, `test_force_stop_skips_the_drain_budget`; chaos sends graceful stops |
| F16 SIGKILL during drain | chaos kills and graceful stops hit workers at random moments; the recovery path is F1's |
| F17 decision after cancel | `test_cancel_parked_run_expires_its_approvals` |
| F19 concurrent reapers | Phase 2 tests, plus chaos (every worker reaps) |
| Cancellation | `test_cancel_queued_run`, `test_cancel_running_run_is_a_request_the_owner_completes`, `test_work_that_finished_stays_succeeded_despite_a_late_cancel`, `test_cancel_wins_over_a_shutdown_release_and_over_reclaim`, `test_cancel_stops_a_running_run`, `test_cli_cancel`, `test_api_cancel` |
| Slots and revocation | `test_a_run_still_winding_down_is_not_claimed_again`, `test_a_lapsed_lease_keeps_its_slot_until_handed_back`, `test_a_revoked_lease_writes_nothing`, `test_an_expired_lease_cannot_append_to_the_session`, `test_lease_lost_in_v1_failure_path_is_not_written_as_failed` |
| L9 pacing | `test_shared_pacing_spaces_reservations_across_store_handles`, `test_shared_pacer_waits`, `test_resolve_shared_model` |

F11 (clock skew) has no dedicated test. Fencing makes skew a liveness concern only, and the `skew` allowance is unchanged from Phase 2.

**Chaos, Phase 3 edition** (`test_chaos.py`):
* workers poll only every 2 s and re-publish after 1 s;
* every 2–5 s the harness either kills a random worker or stops it gracefully, with a random drain budget of 0, 0.5 or 2 s;
* about 10 % of runs are cancelled at random moments;
* crashes are injected at 7 points.

The end checks allow CANCELLED only for runs someone cancelled, and at most one effect for a cancelled run.

**Gates**

| Gate | Result |
|---|---|
| G1 | 385 passed and 3 skipped (268 v1 tests unmodified plus 117 v2; skips as in v1) |
| G2 | No v1 test file, `policy.yaml`, `.env.example`, `evals/`, `demo/`, `pyproject.toml` or `uv.lock` changed. Among v1 modules, only `cli.py` changed in Phase 3 (additive) |
| G3 | offline evals 10/10 |
| G5 | new code has no shell or exec use; secret scan is clean; `.env` is ignored and untracked; no unused imports in new or changed files |
| Exit criterion | 4 workers × 200 runs (`AEGIS_CHAOS_RUNS=200`, seed 20261220) passed in 4 min 2 s on the final code. There were 96 worker starts, 14 OS kills, 52 injected crashes, 23 graceful stops (plus 3 that arrived before start-up finished) and 20 cancel requests, and 126 counted failures were recovered. An earlier passing run, before the last change, took 4 min 56 s with 118 recovered failures. Every run ended SUCCEEDED, or CANCELLED where it was cancelled. Every finished run had one effect and a consistent session, fences were consecutive, no worker held more than 2 leases, and the audit chain verified |
| Not run | Linux, as in Phase 2 |

**Gate runs that failed on the way, kept for the record.**
* The first 200-run attempt was too slow (the hint storm, finding 6).
* Two attempts stopped on graceful-stop hangs (finding 4).
* One attempt failed because the laptop entered Modern Standby: from 14:01:31 to 14:12:33 local time every process was suspended, and the harness hit its deadline on waking (Windows Kernel-Power events 506/507). The session now keeps the computer awake while gates run.

**Mutation check.** 21 mutants of the Phase 3 paths were run against `test_phase3.py`. The first round killed 17. Each survivor exposed a test that did not isolate the path it was meant to cover:

* **No wake-up on submit:** the reaper's re-publishing covered for the missing hint. The test now turns the reaper off.
* **`claim_next` exclude ignored:** at capacity 1 the old task already filled the only slot. The test now uses capacity 2.
* **Stale leases not counted:** settling every tick made counting matter only when the hand-back fails. The new `test_a_stale_lease_holds_its_slot_while_the_hand_back_fails` covers that case.
* **Stale-lease idle exit:** this guard was redundant and could stop a drain from ever ending, so it was removed rather than tested.

After those changes, all 20 remaining mutants are killed, and every source file was restored byte for byte after each mutant.

**Left for later phases:**
* worker rows are still never pruned, so `aegis workers` lists past workers;
* there is no dedicated clock-skew test (F11);
* the root cause of ADK's abort-seal stall inside aiosqlite is not identified (avoided, see finding 4);
* the exit criterion is not yet confirmed on Linux.

### Phase 4 (2026-12-21)

**What was built** (`distributed/audit.py`, plus hooks in `DistributedStore`, the migration, the worker and the CLI)

* **The v1 chain is sealed, not replaced.**
  * Every row written before the seal keeps v1's columns, hashing and global order, and v1's own `Store.verify_audit_chain` still passes on them.
  * The migration appends its `schema.migrated` entry to that chain, then writes anchor 1, `chain.migrated_from_v1`. Anchor 1 records the chain's last `seq` and `entry_hash` and how many entries it has.
  * From then on a trigger refuses rows without a chain, so v1's append path cannot extend the old chain.
  * A new database is sealed when it is created. A database migrated by a pre-release v2 build (Phases 1–3) is sealed the first time a `DistributedStore` opens it, but only if its chain verifies, as the migration requires.
* **Per-run chains in `audit_log`.**
  * Three columns were added: `chain` (the run id, or `@system` for events without a run), `chain_seq` and `event_id`. Each row's `prev_hash` is the previous row of the same chain.
  * The hash covers the chain, its position, the event id and all of v1's fields. It does not cover the global `seq`, which is only storage order, so no global counter is needed (Postgres, Phase 5).
  * Triggers refuse a row that does not extend its chain by exactly one with the right `prev_hash`. A fork or a gap therefore cannot be written, even by code that bypasses the store.
  * v1 readers (`list_audit`, `aegis runs show`, the API) see the same rows as before.
* **Anchor chain** (`audit_anchor`), append-only and hash-chained:
  * a transaction that leaves a run parked or finished also anchors the run's chain head, before it commits;
  * system events are anchored on every write.

  That comes to 1–3 anchors per run, never one per event.
* **Idempotent appends.**
  * Events with a natural identity get a deterministic `event_id`, and appending one that exists returns the existing entry and writes nothing. Natural identities: creation, a claim, release, reclaim, cancel or dead-letter under a fence, a transition `from → to` under a fence, an approval status change, and an effect's idempotency key.
  * Other events (for example `tool.refused`) get a unique id. A model that repeats a refused call under the same lease is therefore recorded twice, as in v1.
  * `append_audit(..., event_id=...)` lets callers name their own id.
* **Verification.** `DistributedStore.verify_audit()` returns an `AuditReport` and checks, in order:
  * the legacy chain;
  * the seal against the legacy chain's actual head;
  * the anchor chain;
  * every run chain (positions, links, hashes, run id);
  * that every anchor names an entry that still exists with that hash;
  * that every parked or finished run's chain ends at its last anchor;
  * optionally, external anchors.

  `verify_audit_chain()` keeps v1's `(ok, first_bad_seq)` shape, so v1's `GET /api/audit/verify` and every existing test now run the full check.
* **External anchors.**
  * `AnchorSink` is the interface. `FileAnchorSink` is a local JSON-lines file, one per exporter.
  * `aegis worker --anchor-file F --anchor-interval S` exports the anchor head on its first reaper pass, then at most every S seconds (default 300), and when it stops.
  * `aegis audit anchor --to F` exports once.
  * `aegis audit verify --anchors F` also checks a file.
  * On a v1 database, `aegis audit verify` prints exactly what v1 printed, and the new options are refused.

**v1 changes in Phase 4:** additions to `cli.py` only (the `audit anchor` command, `--anchors`, and the worker's anchor flags). `store.py` is unchanged since Phase 1. `migrate.py` now calls v1's `Store._append_audit` explicitly for the legacy entries.

**Decisions**

1. **Seal inside the migration transaction.** The seal names the migration's own `schema.migrated` entry, so the v1 history and the act of migrating it are both under the seal, and a failure rolls everything back.
2. **One table, not two.** Chain columns in `audit_log`, rather than a new events table, keep every v1 reader and the append-only triggers working unchanged. v1 rows have NULL chain columns.
3. **Anchor before commit, in the same transaction.** A finished run's chain head is therefore always anchored, and verification can require it. Truncating a finished run's history, or appending to it after it ended, is detected even when the forger recomputes the hashes. The window the design names applies only to runs still in progress.
4. **Unique ids where no natural identity exists.** The design proposed deterministic ids for every event. A content hash would merge real repeated events (two identical refusals), which would lose audit records, so those events get unique ids instead.
5. **Database triggers as well as verification.** The triggers stop accidental or buggy writes. Verification catches deliberate rewrites by someone who can drop the triggers. External anchors catch someone who rewrites the run chains and the anchor chain consistently.

**Test mapping** (`tests/v2/test_phase4.py`, 21 tests)

| Planned test | Test(s) |
|---|---|
| `test_migration_seals_v1_chain` | same name, plus `test_new_database_is_sealed_at_creation`, `test_pre_release_v2_database_is_sealed_on_open`, `test_broken_legacy_chain_is_never_sealed` |
| `test_audit_chains_verify_under_concurrency` | same name: 6 threads with separate store handles append to 6 runs and the system chain while 3 workers finish the runs. Across processes, chaos verifies at the end, with 4 worker processes under kills, crashes, stops and cancels |
| `test_tampered_run_chain_detected` | same name, 8 cases: edit, truncate, rewrite with recomputed hashes, drop a run, edit the legacy chain, move an entry to another run, append a correctly hashed entry after the run ended, edit an anchor |
| (external anchors) | `test_rewriting_the_anchor_chain_too_is_caught_by_external_anchors`: a consistent rewrite of a run chain and the whole anchor chain passes the in-database checks and is caught only by an exported anchor. Also `test_external_anchors_from_a_worker_and_the_cli` |
| `test_duplicate_audit_append_is_noop` | same name: an explicit `event_id`, a natural key (a claim record), and unkeyed events (both kept) |
| (database rules) | `test_chain_triggers_refuse_forks_and_rewrites`, `test_each_run_has_its_own_chain_anchored_when_it_ends`, `test_parked_run_is_anchored_and_anchored_again_when_it_ends`, `test_backup_copy_of_a_v2_database_verifies`, `test_audit_cli_on_v1_database` |

Chaos now gives each worker process its own anchor file (exported every 2 s). At the end it verifies the audit log and checks every file against it, including files from workers that were later killed.

**Gates**

| Gate | Result |
|---|---|
| G1 | 406 passed and 3 skipped (268 v1 tests unmodified plus 138 v2; skips as in v1) |
| G2 | No v1 test file, `policy.yaml`, `.env.example`, `evals/`, `demo/`, `pyproject.toml` or `uv.lock` changed. Among v1 modules, only `cli.py` changed in Phase 4 (additive) |
| G3 | offline evals 10/10 |
| G5 | `audit.py` has no shell or exec use; secret scan is clean; no unused imports in new or changed files. The project configures no linter |
| Exit criterion | 4 workers × 200 runs (seed 20261220) passed in 9 min 57 s, with the laptop on battery (about 4 min plugged in, Phase 3). There were 176 worker starts, 52 OS kills, 50 injected crashes, 39 graceful stops (plus 31 that arrived before start-up finished) and 20 cancel requests, and 282 counted failures were recovered. The audit held 201 chains (200 runs plus `@system`) and 202 anchors, and verified. All 117 exported anchor files matched |
| Not run | Linux |

**Mutation check.** 25 mutants of the audit paths were run against `test_phase4.py`, and the first round killed 20.
* Four survivors exposed missing tests, now added:
  * a correctly hashed entry appended after a run ended;
  * an edited anchor;
  * an anchor that skips a number, with a correct link;
  * anchoring an already-anchored head twice.
* The fifth guarded a check that other checks already covered, so the check was removed.

After those changes, all 24 remaining mutants are killed. Source files were restored after each mutant; only the line endings changed, from LF to CRLF, matching the repository's other files.

**Finding on the way.** One default (40-run) chaos run failed its 300 s deadline with 2 runs unfinished, while the laptop was on battery. Worker logs showed event-loop stalls longer than the 3 s chaos lease, so leases were lost over and over. That is safe, but slow.
* Phase 4's extra store cost is about 7 ms per run created, measured against the Phase 3 code.
* Start-up and import times showed no consistent difference.
* The next two full-suite runs, still on battery, passed the same test.

The 40-run deadline is tight on a throttled machine. Run the gates on mains power.

**Left for later phases:**
* the anchor export goes only to a local file (the cloud sink is Phase 7);
* verification reads the whole log (fine at the current size; incremental checks would need a stored checkpoint);
* worker rows are not pruned;
* there is no clock-skew test.

### Phase 5 (2026-12-23)

**What was built**

| Piece | Where |
|---|---|
| sqlite3-shaped connection over psycopg 3: placeholders, rows, errors, pool; strict translator for the schema's DDL | `src/aegis/distributed/pgsql.py` |
| `PostgresStore`: `DistributedStore`'s logic with PostgreSQL's locks | `src/aegis/distributed/pgstore.py` |
| `FencedPostgresSessionService`: ADK's `DatabaseSessionService`, fenced inside its own transaction | `src/aegis/distributed/pgsession.py` |
| Roles `aegis_api`, `aegis_worker`, `aegis_readonly` | `src/aegis/distributed/pgroles.py` |
| `CoordinationStore` protocol; backend chosen by `AEGIS_DATABASE_URL` | `src/aegis/distributed/backend.py` |
| `aegis db init [--roles]` | `src/aegis/cli.py` |
| Tests: every v2 test on both databases, plus 22 that are PostgreSQL's own | `tests/v2/pgtest.py`, `conftest.py`, `test_postgres.py` |
| CI job with a PostgreSQL service container | `.github/workflows/ci.yml` |

**Using it**

```
uv sync --extra postgres
AEGIS_DATABASE_URL=postgresql://user:password@host:5432/database
aegis db init --roles     # once, as the owner
aegis seed                # demo data
aegis worker              # any number, on any host that reaches the database
```

`AEGIS_DATABASE_READ_URL` optionally names a second login for reads (S5). URLs are read from the environment only, because command lines are visible to other users. Without `AEGIS_DATABASE_URL` nothing changes: SQLite needs no extra package and no server.

**Dependencies.** `pyproject.toml` and `uv.lock` now differ from v1.0.0, by the optional extra `postgres` only (`psycopg[binary]`, `sqlalchemy[asyncio]`). A base install is unchanged.

**Decisions that differ from, or refine, the design**

1. **One copy of the SQL and the schema.** Instead of a second, hand-written store, PostgreSQL runs the SQLite statements through a small translator. It accepts only the statement shapes AEGIS uses and raises on anything else, so a schema change cannot be half translated. All 23 triggers are ported this way, with the same messages. PostgreSQL adds triggers against `TRUNCATE`, which fires no row trigger.
2. **Locks replace SQLite's global write lock.** PostgreSQL runs write transactions side by side, so `DistributedStore` got a few overridable reads (`_run_row`, `_run_to_claim`, `_claimable`, `_expired`, `_lock`), plain on SQLite and locking on PostgreSQL:
   * the run's row, for every write that reads the run, which also serializes the run's audit chain;
   * `SKIP LOCKED` for claims and reclaims, so workers never queue behind each other;
   * advisory locks for what is not one row: the anchor chain, chains without a run, `max_running`, request pacing, and tool effects.

   The fixed order (claims, run, approval, effects, chain, anchor) rules out deadlocks.
3. **Tool effects run one at a time.** v1's tools check a precondition and then write, trusting that no other effect commits in between. One advisory lock keeps that true, at the cost of effect throughput. Tools that lock their own rows could drop it later.
4. **Session appends are now strictly fenced on PostgreSQL** (architecture §10.2: yes, it is possible). Sessions live in the same database, and a `begin` listener on the engine, a public SQLAlchemy hook, checks the lease in ADK's own transaction with `FOR KEY SHARE`. Claims take `FOR UPDATE`, so a run cannot change hands while an append is open. SQLite keeps the check-then-append of Phase 2.
5. **The session service has its own event loop**, in a thread. psycopg's async mode cannot use Windows' default loop, and a pool belongs to one loop.
6. **Workers warm up before their first claim.** Loading ADK's database layer takes seconds in a new process, and used to run under the first run's lease.
7. **An unknown commit outcome is an error, never a guess.** A connection lost during COMMIT surfaces as a retryable error; the idempotency key, the fence and `leases_held_by` settle what happened. PostgreSQL answers COMMIT of an already failed transaction with a silent rollback; the adapter turns that into an error.
8. **Fault injection stays SQLite-only (S15).** The PostgreSQL tests load fault plans through `tests/v2/pg_worker.py`, outside the package.
9. **Existing SQLite data is not copied.** A PostgreSQL database starts empty at schema v2. Moving a data folder would need its own tool and is not planned yet.

**Three older bugs found and fixed** (all on SQLite too)

* **A finished run could be reported as `LEASE_LOST`** (since Phase 2). If a renewal came due in the moment a run ended, the keeper found no lease and overrode the outcome. The run's data was always right; the worker's statistics and exit summary were not. Test: `test_a_renewal_due_as_the_run_ends_is_not_a_lost_lease`.
* **`aegis audit verify` could report tampering that was not there** (since Phase 4). It read several tables without one snapshot, so a run finishing meanwhile looked unanchored. Test: `test_verification_reads_one_snapshot`.
* **A worker could refuse to start on a good database** (since Phase 2). SQLite on Windows can give a short `disk I/O error` when another process using the database dies. The command line took any error while reading the schema version as "not schema v2", advised a migration and exited. It now retries such errors briefly, then reports the real one. Found in the 200-run gate, where one of 149 worker starts failed this way. Test: `test_a_read_error_is_not_mistaken_for_an_old_schema`.

**Mutation check.** 27 mutants of the new locks, fences, grants and translations were run, next to an unmutated baseline. The first round killed 22. Four survivors exposed weak tests, now fixed:
* two (one per database) removed the snapshot from audit verification, but the test added its run too late to be noticed;
* one let a worker login write the decision columns of an approval;
* one removed the anchor lock: `test_runs_ending_together_extend_one_anchor_chain` is new.

The fifth removed the lock on the approval row. That lock is redundant, because the run's row is locked first; a mutant that removes both is killed. The test now also checks that the losers of a decision race get `ApprovalError`, not a database error.

**Finding on the way: test leases on battery power.** The first full run, on battery at 27 % and below, had three failures and one setup error, all on SQLite. In at least three of them, workers had lost their 3 s test leases. On mains power the same code passed completely. In that run a recorder logged every lost lease, and all ten came from the five tests that cause one on purpose.
* Two test processes with separate databases stalled at the same instants, so those stalls came from the machine. The longest recorded was 0.7 s; the one that lost a lease was never caught in the act.
* The failures were safe: runs were handed back and retried. But a lease must be much longer than any stall. The default is 30 s.

**A flaky test, fixed.** `test_zombie_cannot_park_the_run` failed once on mains power. Its second worker gave up after 9 s idle, counted from the first worker's *claim*. A repeat of the scenario with timings showed why: the first worker took 16 s to get going, renewed its lease all along, and was rightly left alone. The four zombie tests now wait until the first worker has really stopped renewing.

**Gates**

| Gate | Result |
|---|---|
| G1 | 549 passed and 3 skipped (268 v1 tests unmodified plus 281 v2 across both databases; skips as in v1). The 14 multi-process tests were rerun, twice, after the test fix above |
| G2 | No v1 test file, `policy.yaml`, `.env.example`, `evals/` or `demo/` changed. `pyproject.toml` and `uv.lock` only gained the `postgres` extra. No v1 module other than `cli.py` changed in Phase 5 |
| G3 | offline evals 10/10 |
| G5 | no shell or exec use in the new code; secret scan is clean |
| Exit criterion | 4 workers × 200 runs (seed 20261220) passed on both databases, on mains power. **SQLite** (after the start-up fix): 9 min 27 s, 187 worker starts, 55 OS kills, 63 injected crashes, 252 counted failures recovered. **PostgreSQL:** 8 min 58 s, 185 worker starts, 76 OS kills, 49 injected crashes, 148 counted failures recovered. Each had 20 cancel requests, and each audit held 201 chains and 202 anchors and verified |
| Not run | Linux, and the new CI job (CI runs only on pushes to master) |

**Not covered**

* Real network failures and failover. Connections are killed from the server side, on one machine.
* Clock skew between hosts (F11): lease times still come from each worker's clock.
* TLS to the database: use `?sslmode=verify-full` in the URL. It is passed through, but not tested.

### Phase 6 (2026-12-23)

**What was built**

| Piece | Where |
|---|---|
| `PubSubWakeupBus` and its subscription; message rules (S11); emulator set-up | `src/aegis/distributed/pubsub.py` |
| Hints are now answered (`settle`), and a bus can be flushed and closed | `src/aegis/distributed/wakeups.py`, `worker.py` |
| Bus chosen by `AEGIS_PUBSUB_TOPIC` and `AEGIS_PUBSUB_SUBSCRIPTION` | `src/aegis/distributed/backend.py` |
| `aegis pubsub init` | `src/aegis/cli.py` |
| Tests; a Pub/Sub mode for the chaos harness | `tests/v2/test_pubsub.py`, `test_chaos.py` |
| The PostgreSQL CI job also starts the emulator | `.github/workflows/ci.yml` |

**Using it** (with any database)

```
uv sync --extra pubsub
docker run -d --name aegis-pubsub -p 127.0.0.1:8085:8085 \
  gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators \
  gcloud beta emulators pubsub start --project=aegis-test --host-port=0.0.0.0:8085

PUBSUB_EMULATOR_HOST=127.0.0.1:8085
AEGIS_PUBSUB_TOPIC=projects/aegis-test/topics/aegis-run-wakeups
AEGIS_PUBSUB_SUBSCRIPTION=projects/aegis-test/subscriptions/aegis-workers
aegis pubsub init
aegis worker
```

Without these variables hints stay in the database, as before.

**No cloud.** Without `PUBSUB_EMULATOR_HOST` the bus refuses to start and the client library is not even loaded, so a configuration mistake cannot reach a Google Cloud project. Phase 7 must remove this check on purpose (done since: the real service also needs `AEGIS_CLOUD_PROJECT`). No cloud resource was created or contacted.

**Dependencies.** `pyproject.toml` and `uv.lock` gained the optional extra `pubsub` (`google-cloud-pubsub`, Apache-2.0). No package already locked changed version, and a base install is unchanged.

**Decisions that differ from, or refine, the design**

1. **A hint reaches one worker, not all.** Workers share a subscription, while the database bus shows every hint to every worker. A full worker that swallowed a hint would hide the run from an idle one. So workers now answer each hint: *done* once a claim was tried, whatever came of it, and otherwise *not done*, which gives it back (nack).
2. **Good hints never reach the dead-letter topic.** They are given back at most three times and dropped on the fourth delivery; dead-lettering starts at five. So that topic holds malformed messages only, and a message in it is worth an alert. A dropped hint costs latency only: workers still poll, and the reaper announces the run again.
3. **Malformed messages** are always given back, and arrive in the dead-letter topic with their content intact. If the subscription has no dead-letter topic they are dropped, because they would return forever. Log entries give the reason, never the content.
4. **The `wakeups` table stays in use.** It records when each run was last announced, which is what the reaper goes by.
5. **Publishing never blocks.** Hints go to the client's background sender. At most 1000 wait in memory while Pub/Sub is down, and an outage logs one warning every 10 s rather than one per hint.
6. **Order at shutdown:** stop listening, hand the runs back, wait up to 5 s until those hints are sent. A worker that still listened would take its own hints.
7. **Workers subscribe after warming up.** Earlier, they would hold hints they cannot act on yet.

**Mutation check.** 27 mutants of the message rules, hint answers, configuration checks, reconnecting and shutdown order were run. 26 were killed. The survivor let a Pub/Sub client that cannot start stop a run from being created; `test_a_broken_client_does_not_stop_runs_from_being_created` is new and kills it.

**Finding on the way: worker start-up time.** The first PostgreSQL and Pub/Sub chaos gate failed: 43 of 200 runs were unfinished after its 800 s limit.
* The shell running the tests had `PYTHONDONTWRITEBYTECODE=1` set and the environment had no compiled bytecode for SQLAlchemy, psycopg or Pub/Sub, so every worker recompiled them. Starting took 9.7 s, and the harness kills or stops a worker every 2 to 5 s.
* With compiled bytecode it takes 6.6 s. Test workers no longer inherit that variable. The gate's limits did not change.
* A comparison on 40 runs, alternating: 96 s and 73 s with bytecode, 315 s (75 s of it in standby) and 201 s without. The 315 s run hit its limit in the same way as the original failure.
* For Phase 7: compile bytecode when building the container image (`uv sync --compile-bytecode`).

**Gates**

| Gate | Result |
|---|---|
| G1 | 651 passed and 3 skipped: 268 v1 tests unmodified, plus 383 v2 across both databases. After the change to the test harness, the tests that start worker processes were run again |
| G2 | No v1 test file, `policy.yaml`, `.env.example`, `evals/` or `demo/` changed. `pyproject.toml` and `uv.lock` only gained optional extras |
| G3 | offline evals 10/10 |
| G5 | no shell or exec use in the new code; the scan for API keys and private keys is clean |
| Exit criterion | duplicate, late, lost, forged and malformed messages are tested against the emulator; no cloud resource was used |
| Not run | Linux, and the changed CI job (CI runs only on pushes to master) |

Chaos gate, 4 workers x 200 runs. Each passing run also verified 201 audit chains and 202 anchors.

| Setup | Seed | Result |
|---|---|---|
| SQLite, hints in the database | 20261220 | passed, 6 min 14 s |
| PostgreSQL, Pub/Sub | 20261220 | **failed**, 43 runs unfinished at 800 s (start-up time, above) |
| PostgreSQL, Pub/Sub, start-up fixed | 20261220 | invalid: the laptop went into standby |
| same | 20261220 | passed, 6 min 9 s; 13 of 34 claims counted came from a hint |
| same | 20261223 | passed, 10 min 35 s, the last minutes in standby; 6 of 28 claims counted came from a hint |

The SQLite gate ran before the start-up fix. Claims are counted only for workers that stopped gracefully. On a laptop, a chaos run needs the screen on: Windows can suspend the workers in standby, and the time still counts against the limit.

**Not covered**

* The real service: its latency, quotas, permissions and regional behaviour. The emulator has no IAM, so "only the API and workers may publish" (S11) waits for Phase 7.
* Exactly how the real service spreads hints between workers. Correctness does not depend on it, but latency under load might.
* A flood of valid-looking hints costs each worker one claim attempt per hint, limited by its capacity per check. Nothing rate-limits the publisher.

### Phase 7, local preparation (2026-12-23)

**Nothing is deployed.** No Google Cloud resource was created or contacted, and no credentials were used. Deploying needs a separate approval ([security model §8](security-model.md)); the steps, permissions and costs are in the [deployment runbook](deployment-runbook.md).

**What was built**

| Piece | Where |
|---|---|
| Container image | `deploy/Dockerfile` |
| End-to-end check of the image, on this computer | `deploy/local_check.py` |
| Terraform | `deploy/terraform/` |
| API behind Identity-Aware Proxy, with a small approval page (`aegis serve-cloud`) | `src/aegis/distributed/cloud_api.py` |
| Opt-in for the real Pub/Sub: `AEGIS_CLOUD_PROJECT` must name the project | `src/aegis/distributed/pubsub.py` |
| Database logins made from their secret URLs (`aegis db init --roles --login`) | `src/aegis/distributed/pgroles.py` |
| Database URLs over a Unix socket (Cloud SQL) | `src/aegis/distributed/pgsql.py` |
| Logs as JSON on stderr (`AEGIS_LOG_FORMAT=cloud`); database passwords masked in logs | `src/aegis/logs.py`, `secret_scan.py` |
| Audit anchors as log events (`aegis worker --anchor-log`) | `src/aegis/distributed/audit.py` |
| Tests | `tests/v2/test_cloud.py` |

**Decisions**

1. **A separate API for the cloud.** The localhost API has no login, so it stays limited to loopback. The new one checks IAP's signature on every request, including the page and the health check. If IAP is switched off by mistake, everyone is locked out.
2. **Approvals.** The name in the audit log is the verified email address. Only listed approvers decide, and nobody approves their own run unless `allow_self_approval` is set, which a one-person staging project needs.
3. **The API process runs no worker and has no model key.** It uses only the `aegis_api` database role.
4. **Wake-ups are sent before the response.** Cloud Run may stop the CPU once a response is out, and with it a send in the background.
5. **No password passes through Terraform**, whose state file would keep it. The database receives only a SCRAM verifier, so a password cannot appear in its log either.
6. **Two steps.** `deploy_apps = false` creates the base; the applications follow when the image and the secrets exist.
7. **At most 2 workers and 1 API instance** on the default database. A worker can use 16 connections, and that size accepts about 50 (Google's documentation, read through a summary: check it).

**Found on the way**

* **Repeating the login set-up would have failed on Cloud SQL.** Its `postgres` user is no superuser, and `ALTER ROLE ... NOSUPERUSER` is refused even when it changes nothing. `test_set_up_without_a_superuser` runs the set-up as an owner with the rights that Google documents.
* **The approval page did not show the task**, and its refresh could move the buttons under the pointer. Both fixed after looking at it in a browser.

* **A database outage could lose a run, or make it look finished (Phases 1 to 6, not the cloud code).** `test_a_worker_survives_losing_every_connection` failed in the last gate, and then in about half of its repeats. Two causes, both in how ADK treats an exception from a plugin (AEGIS's audit and policy plugins write to the database around each tool call):
  1. ADK wraps the exception in a plain `RuntimeError`, which AEGIS took for a programming error: the run was FAILED at once instead of retried. Such errors are now judged by their cause (`errors.root_error`).
  2. ADK also appends an event with only an error code. When the run is resumed, that event makes ADK stop without running the tool, and AEGIS recorded **SUCCEEDED with nothing done**. v2 no longer stores that event, so a retry after an exception starts from the same session as after a crash. As a second line of defence, a run that still owes a tool call is FAILED, never SUCCEEDED.
* `tests/v2/test_outages.py` now fails each database write of a run in turn, for a note and for an approved action, on both databases. All recover with the work done once, except a failure of the tool's own write: there v1's rule applies, and the model is told that the tool failed.

**Mutation check.** 27 mutants of the identity check, approval rules, CSRF defences, Pub/Sub opt-in, logs and logins were run. 24 were killed. The other three exposed weak tests, now fixed, and are killed too. The worst: without the check that the caller is an approver, all tests still passed, because the test's only non-approver had also submitted the run and was refused for that. Four more mutants, of the outage fixes, were killed.

**Gates**

All on the final code, 2026-12-23, Windows, Python 3.12:

| Check | Result |
|---|---|
| v1 suite | 268 passed, 3 skipped (live tests) |
| v2 suite, SQLite and PostgreSQL | 476 passed |
| Offline evals | 10/10 |
| 200-run chaos gate, PostgreSQL and Pub/Sub emulator | passed in 9 min 5 s: 67 workers killed, 46 crashed |
| 200-run chaos gate, SQLite | passed in 7 min 16 s: 21 killed, 44 crashed |
| `deploy/local_check.py` on the final image | all 12 checks passed |
| `terraform fmt -check`, `terraform validate` | clean |
| v1 tests, `policy.yaml`, `.env.example`, `evals/`, `demo/` | identical to v1.0.0 |
| Secret scan | 127 files, no findings |

The laptop slept three times during this run (92 s at most), once during a chaos gate. Both gates passed anyway.

**Not covered**

* Everything that needs Google Cloud: whether it accepts the Terraform plan, the real IAP and its OAuth set-up, Cloud SQL, IAM, alerts, and every `gcloud` command in the runbook. `terraform validate` checks names and types only.
* The API with a valid IAP signature inside the container. The tests sign tokens with their own keys, in process; the container has no internet access to load Google's.
* The approval page has no automated browser test.
* `audit verify --anchors` needs the exported file next to a database connection, so in the cloud it runs from Cloud Shell, not from the admin job.
