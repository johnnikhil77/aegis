# AEGIS v2 — Task State Machine

Status: **proposed, awaiting approval.** Defines run, lease, approval and worker states,
every legal transition, who may make it, and the invariants the store must enforce.
Read with [distributed-architecture.md](distributed-architecture.md).

---

## 1. Design choice: v1 statuses, new attributes

v2 keeps **exactly the seven v1 `RunStatus` values** (`src/aegis/store.py:57`). Distributed
concerns are attributes of a run, not new statuses:

| Concern | Modelled as | Why not a new status |
|---|---|---|
| Ownership | `lease_owner`, `lease_expires_at`, `fence` on a RUNNING run | A lease is a property of "running", and v1 clients already understand RUNNING |
| Retry backoff | QUEUED with `not_before` in the future | A run waiting to retry *is* queued; it is just not claimable yet |
| Cancellation | `cancel_requested_at` on a non-terminal run, then CANCELLED | The request and the outcome are different facts; the outcome already exists in v1 |
| Dead-lettering | FAILED with `failure_kind = ATTEMPTS_EXHAUSTED` | Consumers already treat FAILED as terminal |

Result: v1's API, CLI and any external consumer of `status` keep working unchanged.

---

## 2. Run states

| Status | Terminal | Lease | Meaning |
|---|---|---|---|
| QUEUED | no | none | Waiting for a worker. Claimable iff `not_before IS NULL OR not_before <= now` and `cancel_requested_at IS NULL` |
| RUNNING | no | **required** | Owned by `lease_owner` until `lease_expires_at`; `fence` identifies this ownership epoch |
| AWAITING_APPROVAL | no | none | Parked on ≥ 1 PENDING approval; holds no worker slot |
| SUCCEEDED | yes | none | Final answer recorded |
| FAILED | yes | none | `error` and `failure_kind` say why |
| CANCELLED | yes | none | Cancelled by request, or by shutdown policy (never by default) |
| TIMED_OUT | yes | none | An active stretch exceeded `run_timeout_seconds` (v1 semantics, terminal) |

```mermaid
stateDiagram-v2
    [*] --> QUEUED: submit
    QUEUED --> RUNNING: claim (fence+1, lease set)
    QUEUED --> CANCELLED: cancel
    QUEUED --> FAILED: claim finds failures >= max_failures
    RUNNING --> RUNNING: renew (same fence)
    RUNNING --> AWAITING_APPROVAL: park (fenced)
    RUNNING --> SUCCEEDED: finish (fenced)
    RUNNING --> FAILED: non-retryable error (fenced)
    RUNNING --> TIMED_OUT: stretch timeout (fenced)
    RUNNING --> CANCELLED: cancel observed on renew (fenced)
    RUNNING --> QUEUED: release (fenced) / reclaim (lease expired)
    AWAITING_APPROVAL --> QUEUED: all approvals decided or expired
    AWAITING_APPROVAL --> CANCELLED: cancel
    AWAITING_APPROVAL --> FAILED: administrative fail (reserved)
```

The edge set is **identical to v1's `RUN_TRANSITIONS`** plus `QUEUED → FAILED`
(attempt budget exhausted at claim time) and the `RUNNING → RUNNING` renewal, which
changes only lease columns. Both need one addition to `RUN_TRANSITIONS` and the trigger.

---

## 3. Transition table

`F` = the fence the caller holds. "Fenced" means the write includes
`AND fence = F AND status = 'RUNNING'` and commits nothing otherwise.

| # | From → To | Actor | Guard (all in one transaction) | Effects | Audit event |
|---|---|---|---|---|---|
| T1 | ∅ → QUEUED | API/CLI (intake) | task length ≤ limit | `fence=0`, `failures=0`, `max_failures` from policy | `run.created` |
| T2 | QUEUED → RUNNING | worker (**claim**) | status = QUEUED; `not_before ≤ now`; no cancel request; `failures < max_failures`; worker has a free slot; optional global `max_running` not reached | `fence = fence+1`; `lease_owner = W`; `lease_expires_at = now + L`; `attempts+1` (v1 column, kept) | `run.claimed` {worker, fence} |
| T2x | QUEUED → FAILED | worker (claim) | as T2 but `failures ≥ max_failures` | `failure_kind = ATTEMPTS_EXHAUSTED` | `run.dead_lettered` |
| T3 | RUNNING → RUNNING | lease keeper (**renew**) | fenced; `lease_expires_at > now` (an already-expired lease is not renewed: the worker must stop) | `lease_expires_at = now + L`; returns `cancel_requested` | none (heartbeat metrics only) |
| T4 | RUNNING → AWAITING_APPROVAL | worker | fenced; ≥ 1 approval PENDING for the run | lease cleared | `run.parked` |
| T5 | RUNNING → SUCCEEDED | worker | fenced | `result_text`, `finished_at`; lease cleared | `run.transition` |
| T6 | RUNNING → FAILED | worker | fenced; error classified non-retryable, **or** retryable with `failures+1 ≥ max_failures` | `error` (redacted), `failure_kind` | `run.transition` |
| T7 | RUNNING → TIMED_OUT | worker | fenced; stretch exceeded timeout (ADK abort first, v1) | lease cleared | `run.transition` |
| T8 | RUNNING → CANCELLED | worker | fenced; cancel request observed (on renew) | ADK abort signal used (we own the run, sealing is intended); pending approvals → EXPIRED | `run.cancelled` |
| T9 | RUNNING → QUEUED | worker (**release**) | fenced | lease cleared; `not_before` = backoff for retryable errors, `NULL` on shutdown; `failures+1` only for errors | `run.released` {reason} |
| T10 | RUNNING → QUEUED | reaper (**reclaim**) | `lease_expires_at < now − skew`; CAS on the observed `fence` (so a renewal that raced in wins) | lease cleared; `failures+1`; `not_before = now + backoff` | `run.lease_expired` {old_owner, fence} |
| T11 | AWAITING_APPROVAL → QUEUED | API (`release_if_ready`, v1) or reaper (`sweep_expired`, v1) | no PENDING approvals remain; CAS on status | publish wake-up | `run.transition` |
| T12 | QUEUED / AWAITING_APPROVAL → CANCELLED | API | CAS on status | pending approvals → EXPIRED (reason "run cancelled") | `run.cancelled` |
| T13 | RUNNING (cancel requested) | API | status = RUNNING | sets `cancel_requested_at/by` only; the owner performs T8 | `run.cancel_requested` |
| T14 | AWAITING_APPROVAL → FAILED | operator only (reserved) | Present in v1's `RUN_TRANSITIONS` but **unused by v1 code**; v2 workers never use it either: a resume is claimed first (T2), so a session/approval mismatch surfaces as RUNNING → FAILED (T6). Kept for compatibility and for an explicit administrative fail | expire the run's open approvals | `run.transition` |

Not allowed (rejected by trigger, as in v1): any move out of a terminal state; any
lease column set while status ≠ RUNNING; `fence` decreasing; `failures` decreasing.

### 3.1 What counts as a failure

| Event | Effect on `failures` | Next state |
|---|---|---|
| Worker crash / kill / lost lease (T10) | +1 | QUEUED after backoff |
| Retryable error: model 429/503 after the client's own retries; transient store error; `StaleSessionError` | +1 | QUEUED after backoff (T9), or FAILED if exhausted (T6) |
| Non-retryable error: `ModelConfigError`, `RunStateError`, schema/policy errors, programming errors | n/a | FAILED (T6) |
| Graceful shutdown release | 0 | QUEUED immediately |
| Resume after an approval decision | 0 | (normal path) |
| Policy denial, tool precondition failure | 0 | Not a failure: returned to the model as data (v1) |
| Exception inside a tool, including a database outage during its own write | 0 | Returned to the model as data (v1) and audited as `tool.exception`; nothing was changed |
| Exception from a plugin, wrapped by ADK in a `RuntimeError` | as its cause | Judged by its cause |
| The agents stopped while a tool call was unanswered | n/a | FAILED, never SUCCEEDED (`RunStateError`) |
| Stretch timeout | n/a | TIMED_OUT (v1, terminal) |

Backoff for run-level retries: `min(5 min, 5 s × 2^(failures−1)) × (1 ± 0.25)`. Defaults
`max_failures = 3`; both configurable in `policy.yaml` (env may only lower, as in v1).

---

## 4. Lease and fence rules

| Rule | Statement |
|---|---|
| R1 | A run has at most one *valid* lease: `status = RUNNING AND lease_expires_at > now`. |
| R2 | `fence` increases by exactly one per successful claim, never otherwise, never decreases. |
| R3 | A worker may write on behalf of a run only while holding fence `F` equal to the stored fence. All such writes are fenced (checked in the same transaction). |
| R4 | A worker that cannot renew before `lease_expires_at − margin` must stop the run **without writing anything** (no abort events, no transition). |
| R5 | Reclaim requires `lease_expires_at < now − skew`, where `skew` bounds clock disagreement between workers and the store. |
| R6 | Renewal never resurrects an expired lease. |
| R7 | Clocks decide only *when* reclaim may happen. Correctness (no duplicate effect, no lost update) rests on R2–R3 alone. |

Default timings (all configurable): lease `L = 30 s`, renew every `10 s`, margin `5 s`,
skew `5 s`, reaper every `5 s`. Recovery latency after a crash ≤ `L + skew + reaper interval` ≈ 40 s.

---

## 5. Approval state machine (unchanged from v1)

`PENDING → APPROVED | DENIED | EXPIRED`, `APPROVED → CONSUMED | EXPIRED`
(trigger `approvals_status_transition`). Approved call details are immutable; approvals
cannot be deleted.

v2 additions, none of which add states:

| Addition | Rule |
|---|---|
| Fenced consumption | `APPROVED → CONSUMED` happens only inside fenced `execute_once`: a zombie cannot consume an approval |
| Cancellation | T8/T12 move the run's PENDING and APPROVED approvals to EXPIRED with reason `run cancelled` |
| Decision while RUNNING | Not possible: approvals are created only when a run parks (v1). A decision for a non-parked run is recorded but releases nothing |
| Double decision | Second decision fails the trigger (v1); API returns 409 |
| Approver identity | Cloud: `decided_by` comes from the authenticated principal, never from the request body |

---

## 6. Worker state machine

| State | Claims new runs | Renews leases | Heartbeat |
|---|---|---|---|
| STARTING | no | — | yes |
| ACTIVE | yes, while `active < capacity` | yes | yes |
| DRAINING (SIGTERM, or `aegis worker stop`) | **no** | yes, until released | yes |
| STOPPED | no | no (all released or abandoned) | final row written |

`STARTING → ACTIVE → DRAINING → STOPPED`; a crash goes straight to "stale" (no heartbeat for
`3 × heartbeat interval`), which is **observational only**: leases, not heartbeats, decide
ownership. One source of truth per question.

---

## 7. Invariants

The chaos tests (failure document §6) assert all of these after every step.

| # | Invariant |
|---|---|
| I1 | At most one valid lease per run (R1). |
| I2 | `fence` is monotonic per run; every `run.claimed` audit event has a distinct fence. |
| I3 | Every `tool_executions` row was committed under the fence that was current at commit time. |
| I4 | Each idempotency key appears at most once in `tool_executions` (v1 primary key). |
| I5 | Every SENSITIVE execution references exactly one approval, CONSUMED, same run, same args hash, consumed before expiry (v1 S3). |
| I6 | Terminal runs never change status (v1 trigger). |
| I7 | A RUNNING run always has `lease_owner` and `lease_expires_at`; a non-RUNNING run has neither. |
| I8 | `failures ≤ max_failures`; a run with `failures = max_failures` is terminal. |
| I9 | **Progress:** every run that is not AWAITING_APPROVAL reaches a terminal state or is claimable within `L + skew + reaper interval` of losing its owner. |
| I10 | Per-run audit chains and the anchor chain verify; the anchor chain starts with v1's sealed head. |
| I11 | A run parked on approvals holds no lease and no worker slot. |
| I12 | `active_runs ≤ capacity` for every worker; RUNNING count ≤ `max_running` if configured. |

---

### As-built note (Phase 1)

* **T9 and T10:** when the failure being counted makes `failures ≥ max_failures`, the run goes straight to FAILED (`ATTEMPTS_EXHAUSTED`, event `run.dead_lettered`) instead of QUEUED. T2x remains for budgets lowered by an operator.
* **Database-enforced rules:** the rules in §4 and the transition table are enforced by triggers, not only in Python.

See the roadmap, §6 "As-built notes, Phase 1", for details.

### As-built note (Phase 2)

* **I12** is enforced per lease owner. A global RUNNING count can briefly exceed workers × capacity while runs of dead workers wait for their leases to expire.
* **Worker states.** A worker writes STARTING → ACTIVE at start and DRAINING → STOPPED when it stops. A crashed worker leaves its row ACTIVE with an ageing heartbeat, which `aegis workers` shows as not live.
* **Reusing a worker id** replaces the old row (`register_worker`).

See the roadmap, §6 "Phase 2", for details.

### As-built note (Phase 3)

* **T8:** `finish()` lets a requested cancel win over AWAITING_APPROVAL, FAILED and TIMED_OUT. A stretch that reached SUCCEEDED stays SUCCEEDED.
* **T9/T10 with a cancel request** end in CANCELLED, never QUEUED. No failure is counted.
* **T6/T9:** `fail()` classifies the error. Retryable errors are counted and backed off (or become ATTEMPTS_EXHAUSTED); anything else is NON_RETRYABLE. A `LeaseLost` writes nothing.
* **I12 now includes given-up leases.** A worker counts a lease it stopped driving until the store no longer names it, so the store never shows more than `capacity` leases for one owner.

See the roadmap, §6 "Phase 3", for details.
