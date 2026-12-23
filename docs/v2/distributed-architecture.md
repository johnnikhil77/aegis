# AEGIS v2: Distributed Agent Execution Runtime — Architecture

Status: **proposed, awaiting approval.** Nothing in this document is implemented.
Baseline: **AEGIS v1.0.0** (tag `v1.0.0` = `b6300da`, CI green on Ubuntu and Windows).
Companion documents: [task-state-machine.md](task-state-machine.md),
[failure-recovery-design.md](failure-recovery-design.md), [security-model.md](security-model.md),
[implementation-roadmap.md](implementation-roadmap.md).

---

## 0. Summary of the proposal

| Decision | Choice | Why (short) |
|---|---|---|
| Source of truth | The **coordination store** (SQLite locally, Cloud SQL for PostgreSQL in the cloud). Messages are only wake-up hints | Lets us assume at-least-once, lossy, reordered delivery and still be correct |
| Ownership | **Leases with fencing tokens** on each run (`lease_owner`, `lease_expires_at`, `fence`) | Replaces v1's single-process file lock; a stalled "zombie" worker cannot commit anything |
| Safety vs. liveness | **Fencing gives safety; clocks only affect liveness** | Clock skew or a long GC pause can delay recovery, never cause a duplicate side effect |
| Side effects | v1's `execute_once` (idempotency key + approval consumption + effect + audit in **one transaction**) plus a **fence check in that same transaction** | Effectively-once effects without exactly-once delivery |
| Run states | **v1's seven `RunStatus` values, unchanged**; leases, retry timers and cancellation are columns, not new states | v1 API/CLI clients never see an unknown status |
| Coordination | **No leader.** Every dispatcher/reaper action is a compare-and-set, so any number of copies can run | Removes a single point of failure and an election protocol |
| Local runtime (Phase 1–3) | N `aegis worker` processes on one machine sharing one SQLite database (WAL, local disk) | Testable multi-process behaviour, including real `kill -9`, before any cloud work |
| Cloud transport | **Pub/Sub** pull subscription, used only to wake workers; exactly-once delivery **off** | The store already deduplicates; correctness never depends on Pub/Sub |
| Cloud compute | **Cloud Run worker pools** for workers; a Cloud Run **service** (behind IAP) for the API and approvals | Worker pools are built for pull-based background work (GA 14 April 2026) |
| Cloud store | **Cloud SQL for PostgreSQL** recommended; Firestore evaluated and kept as an alternative | Postgres keeps v1's *database-enforced* invariants (triggers, CHECKs, row locks); Firestore cannot |
| Audit | Per-run hash chains + one global **anchor chain**; v1's chain is sealed and becomes the anchor chain's genesis | A single global chain is a write hotspot across workers; continuity with v1 stays verifiable |
| v1 compatibility | v1 code, config and tests unchanged; v1 binaries refuse a v2 database (existing schema-version check) | "Do not break v1" is enforced by code that already exists |

---

## 1. What v1 does today (inspected, not assumed)

All references are to `v1.0.0`.

| Concern | v1 implementation | Where |
|---|---|---|
| Run lifecycle | `RunStatus` = QUEUED, RUNNING, AWAITING_APPROVAL, SUCCEEDED, FAILED, CANCELLED, TIMED_OUT; allowed moves in `RUN_TRANSITIONS`; terminal states frozen by a trigger | `src/aegis/store.py:57`, `:71`, `:260` |
| Claiming a run | Compare-and-set `QUEUED → RUNNING` (`expected=QUEUED`). **No owner, no lease, no fencing token** | `src/aegis/runtime.py:142`, `store.py:511` |
| Exclusion between processes | One OS file lock per data folder (`var/runner.lock`, `msvcrt.locking` / `fcntl.flock`). Only the holder may process runs | `src/aegis/locking.py:45-47`, `:95`; `cli.py:117`, `:330` |
| Crash recovery | Holder of the lock re-queues **every** RUNNING run, on the assumption that their process died | `runtime.py:217`, `runner.py:82` |
| Concurrency bound | `asyncio.Semaphore(max_concurrent_runs)` in one process; runs parked for approval free their slot | `runner.py:92`, `:140` |
| Timeout | Per active stretch; ADK `abort_signal`, then forced cancel after a grace period | `runner.py` (`_advance_with_deadline`) |
| Shutdown | Cancels tasks **without** the abort signal (abort would seal the ADK invocation); re-queues them | `runner.py:132`, `:198` |
| Approvals | `approvals` table is the single source of truth; args-hash bound; expiry; single-use; status transitions enforced by triggers | `store.py` schema, `runtime.py` (`decide`, `release_if_ready`, `_next_input`) |
| Effectively-once tools | `execute_once`: replay check → consume approval → effect → `tool_executions` row → audit, **in one `BEGIN IMMEDIATE` transaction** | `store.py:712` |
| Idempotency keys | WRITE: `f"{run_id}:{function_call_id}"`; SENSITIVE: the approval id | `tools/demo_ops.py:348`, `:413` |
| Tool budgets | Persisted in ADK session state (`aegis:budget`), so they survive restarts | `policy.py:286` |
| Conversation state | ADK `SqliteSessionService` in a **separate file**, `var/sessions.db`; resumability via `(session_id, invocation_id)` | `runtime.py:338`, `docs/spike-hour0.md` |
| Audit | One global SHA-256 hash chain; each append reads the chain head inside the writer's transaction; UPDATE/DELETE blocked by triggers | `store.py:778`, `:817`, `:233` |
| Schema guard | A database with a newer `schema_version` than the code is refused | `store.py:50`, `:471` |
| Model client | `RetryingGemini`: bounded exponential backoff on 429/503; optional per-process request pacer | `src/aegis/live_model.py` |

---

## 2. Limitations of v1 for distributed execution

| # | Limitation | Consequence if we just "run more copies" |
|---|---|---|
| L1 | Exclusion is an **OS file lock**: one host, one process per data folder. `flock`/`msvcrt` locks are not reliable on network filesystems and do not exist across machines | No horizontal scaling at all; the lock is the scaling limit |
| L2 | **Recovery assumes all RUNNING runs are orphaned.** That is only true because L1 guarantees a single runner | With two runners, each would steal the other's healthy runs |
| L3 | A claim records **no owner and no expiry** | Nobody can tell a dead owner from a slow one |
| L4 | **No fencing.** `_force_status`/`_requeue_if_running` check only "status is still RUNNING" (`runner.py:189`, `:198`); `execute_once` checks only the idempotency key | A worker that stalled (GC pause, VM freeze, partition) and lost the run can still fail/re-queue it, or commit a WRITE whose call id the new owner has not reached yet |
| L5 | **SQLite is single-writer and single-host.** WAL needs shared memory on a local disk; every write (including every audit append) serializes on one lock; `busy_timeout` is 5 s (`store.py:402`) | Fine for several processes on one machine; not shareable by Cloud Run instances (ephemeral, per-instance filesystems) |
| L6 | **Two databases, no shared transaction.** Run state is in `aegis.db`, conversation events in `sessions.db` | Already handled by deriving progress from the session (v1 recovery), but fencing must account for it (§6.4) |
| L7 | **One global audit hash chain** | Every worker's every audit write contends on the chain head; in a distributed store that is a single hot record |
| L8 | **No run-level retry policy.** `attempts` is incremented on every RUNNING transition but never checked | A run that crashes its worker on every attempt is recovered and retried forever (poison run) |
| L9 | **Pacing is per process.** `RequestPacer` bounds one process's request rate | N workers × 15 RPM pacing = N×15 RPM against a free-tier key |
| L10 | **No worker health signal**; the API/CLI cannot tell whether anything is processing | Operators cannot see stuck or dead workers |
| L11 | Cancellation exists as a state but **nothing requests it** of an in-flight run | A distributed run can only be stopped by killing its worker |
| L12 | The API is **loopback-only and unauthenticated** (by design, S9) | A shared approval service needs authenticated, attributable approvers |

What does **not** need to change: the policy gate, the approval semantics, `execute_once`'s single-transaction design, ADK resumability and session-state budgets. Those are the parts v2 builds on.

---

## 3. Design principles

1. **The store is the truth; messages are hints.** A wake-up message carries only a `run_id`. Losing, duplicating or reordering messages changes latency, never outcomes.
2. **No exactly-once assumption anywhere.** Delivery is at-least-once; claims are compare-and-set; effects are effectively-once through idempotency keys committed with the effect.
3. **Fencing for safety, clocks for liveness.** Every write a worker makes on behalf of a run carries the run's `fence`; the store rejects stale fences. Lease expiry (clock-based) only decides *when* someone else may take over.
4. **Every coordination action is idempotent and compare-and-set.** So there is no leader: any worker can run the reaper, many at once.
5. **Reuse the v1 engine.** `AegisRuntime.advance`, the policy gate, the approval flow and the tool packs run unchanged inside workers; v2 adds ownership around them.
6. **Database-enforced invariants stay database-enforced.** v1's strongest guarantees are triggers and constraints, not Python. The cloud store must be able to express them (this decides §8.3).
7. **v1 keeps working.** Same CLI, same API, same statuses; v1 behaviour is a single embedded worker.

---

## 4. Components

```
                 submit / approve / cancel                  (cloud: IAP-authenticated)
  CLI  ──────────────►┌───────────────────────┐◄────────── API service (FastAPI, v1 routes + v2)
                      │   Coordination store   │
                      │  runs (+lease, fence)  │◄──── reaper (any worker; CAS, idempotent)
                      │  approvals             │        • reclaim expired leases
                      │  tool_executions       │        • release retry-due runs
                      │  audit (per-run+anchor)│        • expire approvals
                      │  workers (heartbeats)  │        • re-publish lost wake-ups
                      │  ADK sessions          │
                      └──────────▲─────────────┘
                 claim / renew / │ fenced writes
                                 │
   ┌──────────── worker process (×N; each bounded by a semaphore) ─────────────┐
   │  claim loop ─► lease keeper ─► AegisRuntime.advance (v1 engine, ADK)      │
   │                     │                │                                    │
   │              heartbeat task     policy gate ─► tools ─► execute_once      │
   │                                              (fence checked in same txn)  │
   └────────────────────────────────────────────▲───────────────────────────────┘
                                                │ wake-up hint (run_id only)
                         local: store polling   │   cloud: Pub/Sub pull subscription
```

| Component | Responsibility | Runs where |
|---|---|---|
| **Coordination store** | Durable state for runs, leases, approvals, tool executions, audit, worker heartbeats, ADK sessions | Local: `var/aegis.db` + `var/sessions.db` (SQLite). Cloud: one Cloud SQL Postgres database |
| **Dispatcher (intake)** | `submit` inserts a QUEUED run and publishes a wake-up | Inside the API service and the CLI |
| **Reaper** | Reclaims expired leases, releases retry-due runs, expires approvals, re-publishes wake-ups for QUEUED runs not claimed within a bound | A periodic task inside every worker (CAS makes duplicates harmless); optionally a Cloud Scheduler job |
| **Worker** | Claims runs, holds and renews leases, drives the v1 engine, writes heartbeats, drains on SIGTERM | `aegis worker` processes; cloud: Cloud Run worker pool instances |
| **Lease keeper** | Per in-flight run: renews the lease every `L/3`; on failure to renew within the safety margin, stops the run without writing (§ failure doc) | Task inside the worker |
| **Wake-up bus** | Interface `publish(run_id)` / `subscribe()` | Local: no-op + polling. Cloud: Pub/Sub |
| **Approval service** | v1 `decide` semantics; in the cloud, records the verified approver identity | API service |

---

## 5. Coordination store interface (backend-neutral)

The v1 `Store` grows a v2 interface. Each method is one transaction. `F` is the caller's fence.

| Method | Semantics |
|---|---|
| `claim_next(worker_id, lease_ttl, now) -> Claim \| None` | Atomically pick the oldest QUEUED run with `not_before <= now` and `cancel_requested_at IS NULL`, set RUNNING, `lease_owner`, `lease_expires_at`, `fence = fence + 1`; returns `(run, fence)`. Postgres: `FOR UPDATE SKIP LOCKED`. SQLite: inside `BEGIN IMMEDIATE` |
| `claim(run_id, worker_id, lease_ttl, now)` | Same, for a specific run (used when a wake-up names one) |
| `renew(run_id, F, lease_ttl, now) -> RenewResult` | Extends the lease iff `fence = F` and status is RUNNING; returns `cancel_requested` so cancellation piggybacks on renewal |
| `transition(run_id, to, F, ...)` | v1 `transition_run` plus `AND fence = F` (fenced). Unfenced variants remain for transitions not owned by a worker (approval release, API cancel of QUEUED/AWAITING runs) |
| `release(run_id, F, not_before, reason)` | RUNNING → QUEUED by the owner (shutdown, retryable failure); clears the lease |
| `reclaim_expired(now, skew) -> [run_id]` | RUNNING runs with `lease_expires_at < now - skew` → QUEUED; CAS on the observed fence |
| `execute_once(key, ..., fence=F)` | v1 `execute_once`; the same transaction first verifies `runs.fence = F AND status = RUNNING`, otherwise raises `LeaseLost` and commits nothing |
| `append_audit(run_id, ..., event_id)` | Appends to the run's chain; `event_id` makes retries idempotent (§7) |
| `heartbeat(worker_id, state, active_runs, now)` | Upsert into `workers` |

### 5.1 Schema additions (SQLite migration; Postgres DDL mirrors it)

`runs` gains (all nullable or defaulted, so v1 rows remain valid):

| Column | Type | Meaning |
|---|---|---|
| `lease_owner` | TEXT | `worker_id` holding the lease (NULL when not RUNNING) |
| `lease_expires_at` | TEXT (UTC ISO) | Lease deadline |
| `fence` | INTEGER NOT NULL DEFAULT 0 | Incremented on every claim; never decreases |
| `not_before` | TEXT | A QUEUED run is not claimable before this (retry backoff) |
| `failures` | INTEGER NOT NULL DEFAULT 0 | Failed attempts (crash, lease expiry, retryable error); approval resumes do **not** count |
| `max_failures` | INTEGER NOT NULL DEFAULT 3 | From `policy.yaml` at submit time |
| `cancel_requested_at` / `cancel_requested_by` | TEXT | Cancellation request (§ state machine) |
| `failure_kind` | TEXT | e.g. `ATTEMPTS_EXHAUSTED`, `LEASE_LOST_REPEATEDLY`, `NON_RETRYABLE` |

New tables: `workers` (heartbeats), `run_audit_heads` (per-run chain head), `audit_anchor` (global anchor chain), `wakeups` (last publish time per QUEUED run, for re-publishing). New triggers: `fence` may only increase; `lease_*` may only be set while RUNNING; v1 triggers kept verbatim.

`schema_version` becomes **2**. v1.0.0 code refuses it (`store.py:471`), which is exactly the compatibility guard we want: a v1 binary can never run a v1-style recovery against a v2 database.

---

## 6. Execution flow

### 6.1 Happy path

1. `submit(task)` → INSERT run (QUEUED, `fence=0`) + audit `run.created` → publish wake-up(`run_id`).
2. A worker receives the hint (or polls), checks `active < capacity`, calls `claim(run_id)`. Lost race → drop the hint (Pub/Sub: ack).
3. Lease keeper starts: renew every `L/3`.
4. `AegisRuntime.advance` drives ADK exactly as in v1. Every store write passes the fence; tools use fenced `execute_once`.
5. Outcome:
   * parked → fenced `RUNNING → AWAITING_APPROVAL`, lease cleared, slot freed;
   * finished → fenced terminal transition;
   * retryable error → fenced `release` with `not_before = now + backoff`, `failures + 1`;
   * lease lost → stop immediately, **write nothing** (the new owner owns the run).
6. Approval decided (API) → v1 `release_if_ready` → QUEUED → publish wake-up → any worker resumes from the ADK checkpoint.

### 6.2 Why resumption on a different worker works

v1 already resumes from persisted state in a *fresh process* (spike, `docs/spike-hour0.md` (d); `test_runner.py::test_killed_process_resumes_without_reexecuting_tools`). A different worker is just a fresh process with the same store. Requirement: every worker reads the same session store (local: same `sessions.db`; cloud: same database).

### 6.3 Bounded concurrency

* **Per worker:** v1 semaphore (`capacity`). A worker claims only when it has a free slot, so claims never exceed capacity.
* **Global (optional):** `max_running` enforced inside `claim_next` (count of RUNNING rows in the same transaction). Cheap in SQLite/Postgres; this is one reason Postgres is preferred over Firestore (§8.3).
* **Model rate limits (L9):** a store-backed token bucket (`rate_buckets` row per model key, refilled by time) consulted by `RetryingGemini`'s pacer, replacing the per-process pacer when more than one worker is configured. The 429/503 backoff from v1 stays as the backstop.

### 6.4 Fencing and the ADK session store (honest limits)

Tool side effects, approval consumption and run transitions are **strongly fenced**: the fence check and the write commit in one transaction.

ADK's session appends are **not** in AEGIS's transaction. Protection there is layered:

1. A thin `FencedSessionService` wrapper checks the lease before each `append_event` (narrows the window, does not close it).
2. ADK's own stale-writer detection: `SqliteSessionService` rejects an append when storage `update_time` is newer than the session object's (`BEGIN IMMEDIATE` + compare); `DatabaseSessionService` compares an exact revision marker and uses `SELECT … FOR UPDATE` on PostgreSQL/MySQL/MariaDB; both raise `StaleSessionError` (inspected in ADK 2.17.1). Two writers therefore cannot silently interleave: one of them fails.
3. On `LeaseLost`/`StaleSessionError` the zombie stops; the owner continues from the persisted session.

Worst case: a zombie appends one model event the new owner then builds on. That cannot cause a side effect (tools are fenced) and is visible in the audit trail. Closing this gap fully requires the session events and the fence in one transaction, which is possible with Postgres by giving the session service AEGIS's connection; that is listed as an option in the roadmap, not assumed.

---

## 7. Audit continuity across workers

v1: one global chain; each append reads the head inside the writer's transaction (`store.py:778`).

v2:

* **Per-run chain.** Each run's events are chained (`prev_hash` = previous event of the same run). Appends for one run are naturally serialized: by the lease for worker writes, and by the run row lock for API writes (approvals, cancel).
* **Global anchor chain.** When a run parks or terminates, its chain head is appended to `audit_anchor` (one low-rate global chain: a few writes per run, not one per event).
* **Idempotent appends.** Each event has a deterministic `event_id` (e.g. `sha256(run_id, fence, kind, call_id)`); a retried append with the same `event_id` is a no-op.
* **Continuity with v1.** Migration seals v1's chain: the first anchor entry is `chain.migrated_from_v1` carrying v1's last `seq` and `entry_hash`. `aegis audit verify` verifies v1's chain, then each per-run chain, then the anchor chain from that genesis.
* **External anchoring (cloud).** The anchor head is periodically written outside the database (e.g. Cloud Logging, or a Cloud Storage bucket with a retention policy), so someone with database write access can no longer rewrite history undetected. This closes v1's stated residual risk for S4.

---

## 8. Cloud target (design only; nothing is deployed without approval)

### 8.1 Pub/Sub

| Property (verified in Google's docs, Dec 2026) | Use in AEGIS |
|---|---|
| Delivery is at-least-once; with exactly-once delivery enabled, a message is not redelivered before its ack deadline or after a successful ack, but **duplicates from re-publishing still occur** | Not relied on. Exactly-once delivery stays **off**: the claim CAS already deduplicates |
| Ack deadline 10–600 s; client libraries extend it automatically | Ack within seconds: right after the claim attempt. Runs are never held on a message |
| Retry policy: exponential backoff, min/max 0–600 s (defaults 10 s / 600 s), best effort | For nacked hints (store temporarily unavailable) |
| Dead-letter topic: max delivery attempts 5–100 (default 5); best effort; counts reset in some cases; the DLQ topic needs its own subscription | Only for malformed messages. Run-level failure accounting lives in the store (`failures`), not in Pub/Sub delivery counts |
| Ordering keys exist (publisher must set them) | Not used: ordering is the store's job |

Message schema: `{"v": 1, "run_id": "run-…"}`. Anything else is ignored. Topic `aegis-run-wakeups`, pull subscription `aegis-workers`, dead-letter topic `aegis-run-wakeups-dlq` with a subscription.

Loss handling: the reaper re-publishes a wake-up for any QUEUED, claimable run whose last wake-up is older than `T_republish` (e.g. 30 s), and workers also poll the store at a low rate. So even total Pub/Sub loss only adds latency.

### 8.2 Cloud Run

| Option | Fit | Notes |
|---|---|---|
| **Worker pools** (GA 14 Apr 2026) | **Workers.** Built for continuous, non-HTTP, pull-based processing; CPU allocated for the instance lifetime; Google lists them at almost 40% less per vCPU-hour than instance-billed services | Instances receive SIGTERM and get **10 s** before SIGKILL; a configurable longer grace period (up to 10 min) is in preview. Scaling on Pub/Sub backlog is documented through the CREMA autoscaler tutorial. Design assumes the 10 s default |
| Services + push subscription | API and approval UI. Workers possible, but a run would have to fit in one HTTP request, and push redelivers after the ack deadline (max 600 s) | Request timeout limits: to verify on the current quotas page before relying on them |
| Jobs | Batch evals, migrations, backfills | Not for a continuous queue |

Recommendation: **API/approval service** on Cloud Run services (behind IAP), **workers** on a worker pool, **reaper** inside workers (no extra service), **evals** as a Cloud Run job.

Consequence of the 10 s shutdown window: on SIGTERM a worker stops claiming and **releases** its leases (fenced `RUNNING → QUEUED`) instead of trying to finish runs. Another instance resumes them from the ADK checkpoint. See the failure document.

### 8.3 Coordination store: evaluation

| Criterion | **Cloud SQL for PostgreSQL** | Firestore (Native, Standard edition) | SQLite (local only) |
|---|---|---|---|
| Atomic claim | `UPDATE … WHERE run_id = (SELECT … FOR UPDATE SKIP LOCKED LIMIT 1)` | Transaction read+write; Standard edition uses pessimistic locks for server SDKs; a query-then-claim needs a composite index and contends on hot docs | `BEGIN IMMEDIATE` (whole-DB writer lock) |
| Fence check in the effect's transaction | Yes, same transaction as the effect | Yes, if the effect's data is also in Firestore | Yes (v1 design) |
| **DB-enforced invariants** (append-only audit, immutable approvals, legal transitions, frozen terminal runs) | **Yes**: triggers and CHECK constraints, a near-direct port of v1's schema | **No**: no triggers or constraints; security rules do not apply to server SDKs; all invariants become application-enforced | Yes (v1) |
| ADK session service | `DatabaseSessionService` (SQLAlchemy) with row-level locking on PostgreSQL | `FirestoreSessionService` (ADK `integrations/firestore`; needs `google-cloud-firestore` extra): per-append transaction with stale check | `SqliteSessionService` |
| Transaction limits | Normal SQL | 270 s max, 60 s idle (fine for short claims; never hold a transaction across a model call) | — |
| Lease expiry | Query on indexed `lease_expires_at` | Query on indexed field. **TTL cannot be used**: deletion is "typically within 24 h", unordered, not guaranteed | Query |
| Global counters (`max_running`, rate buckets) | Cheap | Single-document hotspots (sustained per-document write rate: to verify; plan for sharded counters) | Cheap |
| Cost shape | Always-on instance | Pay per operation; scales to zero | Free |
| Local testing | Docker Postgres | Firestore emulator | Native |

**Recommendation: Cloud SQL for PostgreSQL.** The deciding factor is principle 6: v1's strongest guarantees are enforced by the database. Postgres keeps them (S3/S4 triggers, transition checks, frozen terminal runs) and adds `SKIP LOCKED` claims and row-locked ADK session appends. Firestore would turn every one of those guarantees into application code that any bug or compromised worker could bypass. Firestore remains a documented alternative if scale-to-zero cost outweighs that, with a compensating control set in the security document.

---

## 9. v1 compatibility

| Guarantee | How |
|---|---|
| v1 source, config and tests unchanged | v2 code lives in new modules (`aegis/v2/…` or `aegis/distributed/…`); v1 modules are extended only through new, optional parameters, and **all 268 v1 tests must pass unmodified at every phase gate** |
| Same CLI and API | `aegis run`, `approve`, `deny`, `runs`, `approvals`, `audit verify`, `serve` behave as in v1. With no live workers (no fresh heartbeat), `aegis run` processes inline as an **embedded worker** that takes a lease like any other |
| Same statuses | `RunStatus` is unchanged (§ state machine) |
| Same database for v1 users | v1 databases keep working with v1 code. Migration to schema v2 is explicit (`aegis migrate --to 2`), backs up `aegis.db` first, and is one-way |
| No mixed fleets | v1 code refuses schema v2 (existing check); v2 code refuses to start workers on a schema v1 database |
| `runner.lock` | Still used by v1 code paths. v2 workers do not use it; leases replace it |

---

## 10. Open questions and items to verify before implementation

1. Does ADK resume an invocation correctly after an **exception** (not a process kill) mid-invocation? v1 proved kill-and-resume; v2's retry-after-transient-error depends on this. Phase 1 adds a test before relying on it.
2. Can `DatabaseSessionService` share AEGIS's Postgres transaction (to fence session appends strongly)? **Yes, built in Phase 5**: the lease is checked inside ADK's own transaction (roadmap §6, Phase 5, decision 4).
3. Cloud Run worker pool scale-to-zero behaviour and current request timeout limits for services: check the quotas page at Phase 7.
4. Firestore sustained per-document write rate: only relevant if Firestore is chosen.
5. Approver authentication in the cloud: IAP identity vs. a separate approver role (decide at Phase 7). **Decided:** IAP identity plus a list of approvers (roadmap §6, Phase 7).

---

## Sources (cloud facts above)

* [Pub/Sub subscription properties](https://docs.cloud.google.com/pubsub/docs/subscription-properties) — ack deadline, exactly-once delivery semantics
* [Pub/Sub dead-letter topics](https://docs.cloud.google.com/pubsub/docs/dead-letter-topics) — 5–100 attempts, best effort
* [Pub/Sub subscription retry policy](https://docs.cloud.google.com/pubsub/docs/subscription-retry-policy) — 0–600 s backoff, best effort
* [Cloud Run release notes](https://docs.cloud.google.com/run/docs/release-notes?hl=en) — worker pools GA, 14 April 2026
* [Cloud Run worker pools at Estée Lauder](https://cloud.google.com/blog/products/serverless/cloud-run-worker-pools-at-estee-lauder-companies) — pricing comparison, pull-based design
* [Cloud Run container runtime contract](https://cloud.google.com/run/docs/samples/cloudrun-sigterm-handler) — SIGTERM, 10 s before SIGKILL
* [Temporal workers on Cloud Run worker pools](https://cloud.google.com/blog/products/serverless/temporal-serverless-workers-on-cloud-run-worker-pools) — configurable graceful shutdown up to 10 min (preview)
* [Autoscale worker pools on Pub/Sub volume](https://docs.cloud.google.com/run/docs/tutorials/autoscale-workerpools-pubsub) — CREMA
* [Firestore quotas and limits](https://docs.cloud.google.com/firestore/quotas) — 270 s / 60 s idle transactions
* [Firestore transaction data contention](https://cloud.google.com/firestore/docs/transaction-data-contention) — pessimistic (Standard) vs optimistic (Enterprise)
* [Firestore TTL policies](https://cloud.google.com/firestore/docs/ttl) — deletion typically within 24 h, not guaranteed
