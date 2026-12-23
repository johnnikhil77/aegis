# AEGIS v2 — Security Model

Status: **proposed, awaiting approval.** Extends the v1 model in
[`docs/security-model.md`](../security-model.md) (S1–S9) to multiple workers and, later,
Google Cloud. v1's guarantees are kept; where distribution weakens one, this document says
how it is restored, or states the residual risk.

---

## 1. Threat model additions

v1 actors (untrusted model, untrusted task text and data, trusted local operator, hostile web
pages, out-of-scope local users) are unchanged. v2 adds:

| Actor / condition | Trust | What they could do | Main defences |
|---|---|---|---|
| A **stalled or partitioned worker** (zombie) | Trusted code, stale view | Commit an effect, consume an approval or change a run it no longer owns | Fencing in the same transaction as every write (S10) |
| **Wake-up message publishers** | Untrusted content | Inject run ids, flood, replay | Message carries only a `run_id`; schema-validated; the store decides everything; IAM restricts who may publish (S11) |
| **Other workers' bugs** | Trusted code | Corrupt another run's state | Fences, DB constraints and triggers apply to all workers alike |
| **Database administrators / anyone with store write access** | Partially trusted | Rewrite audit history (v1 residual risk) | External anchoring of the audit anchor chain (S4+) |
| **Cloud identities** (service accounts, approvers) | Per-role least privilege | Act beyond their role | Separate service accounts, IAP for humans, no long-lived keys (S12, S13) |
| **Compromised worker** (attacker with a worker's credentials) | Out of scope for full protection | Anything the worker's DB role allows | Least-privilege DB role, approval signatures (optional, §5), audit anchoring makes tampering evident |

Assets added: the coordination database, Pub/Sub topics, worker and API service accounts,
approval decisions and their signatures, the external audit anchors.

---

## 2. v1 invariants in v2

| # | v1 guarantee | Status in v2 | What changes |
|---|---|---|---|
| S1 | No tool can run shell commands or arbitrary code | **Kept as is** | Same guard and lint; workers run the same tool registry. Proposed for Phase 7: a minimal (distroless or slim) container image; the guard still refuses tool names regardless |
| S2 | Unknown or unlisted tool calls are denied | **Kept as is** | Same policy gate in every worker; `policy.yaml` is baked into the image or loaded read-only and its hash recorded in each `run.claimed` audit event, so mixed policy versions are visible |
| S3 | SENSITIVE tool runs only with a matching, unexpired, single-use approval for identical arguments | **Kept, strengthened** | Consumption is additionally fenced (only the current owner can consume). Cloud: approver identity from IAP, not from the request body; optional signed decisions (§5) |
| S4 | Audit log append-only and tamper-evident | **Kept, extended** | Per-run chains + anchor chain; v1 chain sealed as genesis; Postgres keeps the append-only triggers; anchors exported outside the database (closes v1's residual risk). Firestore alternative loses DB enforcement (see §6) |
| S5 | Read paths cannot write | **Kept** | SQLite: `mode=ro` + `query_only` (v1). Postgres: READ tools use a connection with a **read-only database role** and `default_transaction_read_only = on` |
| S6 | File reads stay inside the workspace root | **Kept** | Workspace is read-only in the container image (or a read-only mounted volume); same `resolve_in_root` checks |
| S7 | No secrets in repo, DB, audit, logs | **Kept, extended** | Messages carry no secrets or task text; secrets come from Secret Manager at runtime; no service-account key files; `redact` applies to every log line and stored error, including worker logs shipped to Cloud Logging |
| S8 | Bounded resources | **Kept, extended** | Per-worker semaphore (v1), optional global `max_running`, `max_failures` (no poison loops), lease-bounded recovery, store-backed model rate bucket, Pub/Sub DLQ for malformed messages, per-run tool budgets in session state (v1) |
| S9 | API reachable only from this machine | **Kept locally; replaced in the cloud** | Local mode unchanged (loopback, Host allowlist, header + JSON + same-origin). Cloud: the API service has **no unauthenticated access**: IAP in front, ingress restricted, every request carries a verified identity; CSRF defences kept for browser use |

---

## 3. New invariants

| # | Guarantee | Enforced by | Proven by (planned tests) | Residual risk |
|---|---|---|---|---|
| **S10** | A worker can change a run, consume an approval or commit a side effect **only while it holds the run's current fence** | Fence predicate in the same transaction as each write; trigger: `fence` never decreases; lease columns only while RUNNING | `test_zombie_cannot_commit_effect_after_losing_lease`, `test_zombie_cannot_transition_or_consume_approval`, chaos I3 | ADK session appends are only pre-checked plus ADK stale-writer detection (architecture §6.4); cannot cause a side effect |
| **S11** | Wake-up messages cannot cause any action by themselves | Payload = `{"v":1,"run_id":…}`, validated (length, charset, prefix); unknown fields ignored; every action re-reads the store; publish restricted by IAM to the API and worker service accounts | `test_malformed_wakeup_is_dropped`, `test_forged_wakeup_for_terminal_run_is_noop`, `test_duplicate_wakeups_claim_once` | Flooding costs CPU; bounded by subscription flow control and the DLQ |
| **S12** | Least privilege per identity | Separate service accounts: `aegis-api` (submit, decide, cancel, publish), `aegis-worker` (claim, renew, fenced writes, publish, read secrets for the model key), `aegis-reaper` if split out; DB roles mirror this (workers cannot UPDATE `approvals.status` to APPROVED/DENIED; only the API role can) | IAM policy review checklist; DB role tests in Phase 5 (`test_worker_role_cannot_decide_approval`) | Firestore cannot express per-collection rights for server SDKs (§6) |
| **S13** | No long-lived credentials | Workload identity on Cloud Run; Cloud SQL IAM database authentication or the Cloud SQL connector; model API key in Secret Manager, read at startup, never logged | Secret scan (v1) on images and repo; config lint rejecting key files | A leaked runtime token is short-lived but usable until expiry |
| **S14** | Audit continuity is verifiable end to end | v1 chain → `chain.migrated_from_v1` anchor genesis → per-run chains → anchor chain → external anchors | `test_audit_chains_verify_under_concurrency`, `test_migration_seals_v1_chain`, `test_tampered_run_chain_detected` | Window between anchor exports (default 5 min) |
| **S15** | Fault injection can never be enabled in a deployed environment | Fault plans only via test harness objects, or `--fault-plan` + `AEGIS_ALLOW_FAULT_INJECTION=1` + local SQLite store; refused otherwise | `test_fault_injection_refused_without_opt_in`, `test_fault_injection_refused_on_non_sqlite_store` | — |
| **S16** | Infrastructure changes require explicit human approval | No deploy scripts run from CI; Terraform plans are reviewed and applied by a person; the roadmap's Phase 7 gate | Process control, not code | Human error |

---

## 4. Approvals in a distributed system

The v1 rule is unchanged: **the approvals table is the single source of truth, and only APPROVED means yes.**

| Aspect | Local (v2 Phase 1–4) | Cloud (Phase 7) |
|---|---|---|
| Who may decide | Local operator via CLI/API (v1) | Authenticated principals with an `aegis.approver` role (IAP group); requester ≠ approver can be enforced by policy |
| Identity recorded | `decided_by` from CLI/API (v1, unverified) | From the IAP-verified identity; request body cannot set it |
| Expiry | `approval_ttl_seconds` (v1); reaper expires | Same |
| Consumption | Inside fenced `execute_once` | Same |
| Notification | CLI polling (v1) | Optional: decision pages link from a notification; no approval by email reply or chat button without authenticated identity |

---

## 5. Optional hardening: signed approval decisions

To protect S3 against a buggy or compromised worker writing `APPROVED` directly:

* The API signs each decision `(approval_id, run_id, tool, args_hash, status, decided_by, decided_at, expires_at)` with a Cloud KMS asymmetric key; the signature is stored with the approval.
* Workers hold only the **public** key. `execute_once` verifies the signature before consuming; an unsigned or mismatched decision is refused and audited (`tool.refused`, `BAD_APPROVAL_SIGNATURE`).
* With Postgres DB roles (S12) this is defence in depth; with Firestore it is the **primary** control.

Proposed as optional for Phase 7; decision needed (roadmap §5).

---

## 6. If Firestore is chosen instead of Postgres

Firestore has no triggers or constraints, and security rules do not apply to server client
libraries. Every v1 database-enforced guarantee becomes application-enforced. Compensating
controls, all required:

1. Signed approval decisions (§5) become mandatory.
2. Audit: per-run chain documents written only inside transactions that also check the fence; external anchoring frequency increased (e.g. every minute).
3. A periodic verifier job re-checks chains, approval transitions and terminal-state immutability, and alerts on violations (detective instead of preventive).
4. Separate Firestore databases per trust boundary if IAM must distinguish API from worker writes.

Residual risk: a worker bug can violate an invariant; it will be **detected**, not prevented.
This is the main reason the architecture recommends Cloud SQL for PostgreSQL.

---

## 7. Data handling in the cloud

| Data | Where it lives | Controls |
|---|---|---|
| Task text, model conversation, tool results (synthetic demo data in v1) | Coordination DB (sessions) | DB in a chosen region; encryption at rest (Google default, CMEK optional); not in Pub/Sub messages |
| Wake-up messages | Pub/Sub | Only run ids; message storage policy pinned to the same region |
| Logs | Cloud Logging | `redact` on every line (v1); no prompts or tool results at INFO level |
| Model API key | Secret Manager | Read by the worker identity only |
| Prompts and tool results sent to the model provider | Gemini API | As in v1 live mode: documented, synthetic data only in the demo |

---

## 8. Deployment approval gate

Nothing in Phases 1–6 creates cloud resources: they run on the local machine, Docker
(Postgres) and the Pub/Sub emulator. Phase 7 starts only after an explicit approval that names
the project, region, resources, estimated monthly cost and the Terraform plan output.

---

### As-built note (Phase 1)

S10 is implemented at the store level. Every fenced method checks `status = RUNNING AND fence = lease.fence AND lease_owner = lease.worker_id` in the transaction of its write. `execute_once`, `create_approval` and `bind_session` go through the `_guard_run_write` hook and require `holding(lease)`. Triggers reject unleased claims, fence changes outside a claim, and owner changes while RUNNING.

The fault-injection zombie tests listed for S10 come with the worker in Phases 2–3. The roadmap, §6 "As-built notes, Phase 1", maps the planned tests to the ones that exist.

### As-built note (Phase 2)

* **S10 now covers the whole worker:**
  * v1 transitions made under a lease are fenced;
  * the worker's audit events are fenced;
  * ADK session appends are lease-checked (`FencedSqliteSessionService`).

  The zombie tests run real processes that pause past their lease. A paused worker cannot then commit an effect, consume an approval, park the run, or append to its session.
* **S15:** `--fault-plan` is refused unless `AEGIS_ALLOW_FAULT_INJECTION=1` is set and the store is a `DistributedStore` on a local SQLite file. It is hidden from `--help`. Tests: `test_fault_injection_refused_without_opt_in`, `test_fault_injection_refused_on_non_sqlite_store`, `test_cli_worker_refuses_fault_plan_without_opt_in`.
* **S9:** `GET /api/workers` is read-only and served behind the unchanged v1 loopback, Host and CSRF guards (tested).

### As-built note (Phase 3)

* **S10, revocation:** once a worker gives up a lease (renewal lost or expired, or graceful handoff), its process refuses its own session, audit and v1-path writes under that lease without asking the database. The session fence also refuses expired leases.
* **S9:** `POST /api/runs/{id}/cancel` sits behind the unchanged v1 guards: loopback Host check, `x-aegis-request: 1`, JSON body with a declared length, and no CORS. `cancelled_by` is limited to `[A-Za-z0-9_.@-]{1,64}` and recorded in the audit log as `api:<name>`. Tests in `test_api_cancel`: 403 without the header, 422 on a bad name, 404 and 409.
* **`aegis cancel`** records `--by` (default `cli-user`) as `cancel_requested_by` and in the audit log.

See the roadmap, §6 "Phase 3", for details.

### As-built note (Phase 4)

* **S4 and S14.** Coverage now runs from the v1 chain, sealed as anchor 1, through per-run chains and the anchor chain to optional external anchors.
  * The database refuses unchained rows after the seal, and any row that does not extend its chain by one.
  * Verification detects these tampering cases: an edited entry, deletion, truncation, an entry moved to another run, a run dropped entirely, entries appended after a run ended, an edited anchor, and an edited legacy entry.
  * External anchors also detect a consistent rewrite of the run chains plus the anchor chain.
  * Remaining risk: tampering after the last export, for runs not yet anchored (in progress), or by someone who can also rewrite the export file. The local `FileAnchorSink` is protected only by file permissions. The cloud sink with a retention policy is Phase 7.
* **v1 compatibility.** `verify_audit_chain()` and `GET /api/audit/verify` keep their shape and run the full v2 check on a v2 database.

See the roadmap, §6 "Phase 4", for details.

### As-built note (Phase 5)

* **S5.** On PostgreSQL, `read()` is a `READ ONLY` transaction, so the server refuses writes. `AEGIS_DATABASE_READ_URL` can give reads a separate login in the role `aegis_readonly`.
* **S12.** `aegis db init --roles` creates `aegis_api`, `aegis_worker` and `aegis_readonly` without logins; the operator grants them to logins.
  * Grants are per column. The API cannot claim runs or write tool effects. A worker cannot write who decided an approval or why.
  * A trigger refuses APPROVED or DENIED from anyone but members of `aegis_api` and the tables' owner. So workers and the API must not log in as the owner.
* **Audit tables** also refuse `TRUNCATE`. The tables' owner can still disable triggers; external anchors (S14) remain the answer to that.
* **Session appends** are fenced inside ADK's own transaction on PostgreSQL, which closes the check-then-append gap that SQLite still has.
* **S15** is unchanged: fault plans are refused on anything but local SQLite.
* **Credentials.** Database URLs come only from the environment. Error messages, logs and `store.path` show host and database, never the user or password.

See the roadmap, §6 "Phase 5", for details.

### As-built note (Phase 6)

* **S11.** A Pub/Sub message is at most 512 bytes of UTF-8 JSON, `{"v":1,"run_id":"run-…"}`; other fields are ignored, and anything else is refused before a worker sees it. A valid message only makes a worker try to claim that run. For a finished, cancelled or unknown run that changes nothing, not even the audit log. Tests: `test_malformed_wakeup_is_dropped`, `test_forged_wakeup_for_terminal_run_is_noop`, `test_duplicated_hints_claim_once`.
* **What leaves the database:** run ids only, never task text or user names (`test_only_run_ids_are_sent`).
* **No cloud access:** the bus refuses to start without `PUBSUB_EMULATOR_HOST` (since Phase 7: or `AEGIS_CLOUD_PROJECT`, which must name the project of the topic and the subscription). Restricting who may publish needs IAM, which the emulator lacks, so it stays open until Phase 7.

See the roadmap, §6 "Phase 6", for details.

### As-built note (Phase 7, local preparation)

Built and tested locally; **not deployed**. See the roadmap, §6 "Phase 7", and the [runbook](deployment-runbook.md) §3 for the permissions.

* **S1, S6.** The image is slim, runs as user 10001, and owns none of its files. It works with a read-only disk, no capabilities and only `/tmp` writable.
* **S3, S9.** Every request to the cloud API needs a valid IAP signature: ES256 only, this service's audience, Google's issuer, at most 11 minutes old. The unsigned `x-goog-authenticated-user-email` header is never read. Changing requests also need the same CSRF defences as the localhost API. Tests: `test_forged_tokens_are_refused`, `test_nothing_is_served_without_an_identity`, `test_only_another_approver_can_approve`.
* **S7.** Passwords in the database URLs are masked in logs, as API keys already were.
* **S11, S12, S13.** One service account per process, without keys; roles on single topics, subscriptions and secrets. The exception is `roles/cloudsql.client`, which covers the project, hence a project used only for AEGIS. Tests: `test_the_deployment_has_no_keys_or_public_access`, `test_the_deployment_gives_each_secret_to_who_needs_it`.
* **S14.** Workers log each anchor head, and a log sink copies it to a bucket kept for 400 days. Until that bucket is locked, a project owner could still delete it.
* **Open question 5 of the architecture** (who approvers are) is answered by a list of email addresses verified by IAP.
* **Residual:** project owners and editors can start the admin job as the database owner.
