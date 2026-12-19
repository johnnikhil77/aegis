# AEGIS security model

What AEGIS protects, against whom, how each guarantee is enforced, which tests
prove it, and what is deliberately **not** covered. Every invariant below has
at least one test that fails if the enforcing code is removed (each was checked
by temporarily breaking the code; see the progress notes in
`docs/12-hour-implementation-plan.md`).

## 1. Threat model

| Actor | Trust | What they can do | Main defences |
|---|---|---|---|
| The model (Gemini or any LLM) | **Untrusted.** Its output is treated like user input from a stranger | Call any tool name with any arguments, hand off between agents, loop, hallucinate tools, follow injected instructions | Default-deny policy gate, per-agent allowlists, argument schemas, budgets, human approval for SENSITIVE tools, tool-side preconditions |
| Task text and data the model reads (cart rows, workspace files) | **Untrusted.** May contain prompt injection | Steer the model | Same as above: injected instructions can only make the model *ask*; every action is still gated |
| The local operator (CLI user, API caller on this machine) | Trusted | Submit tasks, approve or deny | Exact-arguments approvals, append-only audit trail |
| A web page open in the operator's browser | **Untrusted** | Send requests to `127.0.0.1` (CSRF), or rebind a DNS name to it | Host allowlist, custom header + JSON + same-origin for writes, no CORS |
| Other users or processes on the same machine | Out of scope | Same access as the operator if they can reach loopback or the `var/` files | OS account separation; see §5 |
| The `references/` repositories | Read-only inputs | — | Never imported or executed by `src/aegis`; the demo data was generated once with `python -I` into `data/seed/` |

**Assets:** the demo order data (`var/aegis.db`), the integrity of the audit
trail, credentials in `.env`, and the machine itself (no code execution).

## 2. What happens to one tool call

```
model emits function_call(name, args)
  │
  ├─ PolicyGatePlugin.before_tool_callback  (app-wide, runs first, for every agent)
  │    budget → forbidden name → registered + in policy → agent allowlist
  │    → tool object integrity → argument schema → per-tool limit
  │    deny ⇒ error returned to the model, audited as policy.denied; the tool never runs
  │
  ├─ ADK confirmation gate  (SENSITIVE tools only: FunctionTool(require_confirmation=True))
  │    first time ⇒ run pauses; AegisRuntime records an approval
  │                 (tool, exact args, args hash, expiry) and parks the run AWAITING_APPROVAL
  │    person decides via CLI/API ⇒ run resumes; only APPROVED counts as yes
  │
  └─ the tool itself
       READ  → read-only SQLite connection
       WRITE / SENSITIVE → Store.execute_once: one transaction that
           re-checks the approval (approved, unexpired, same run, same tool, same args hash)
           → checks preconditions (cart open, intervention needed)
           → mutates → records the execution → appends the audit entry
         any failure rolls back everything, including consuming the approval
```

## 3. Invariants

| # | Guarantee | Enforced by | Proven by (tests/…) | Residual risk |
|---|---|---|---|---|
| **S1** | No tool can run shell commands or arbitrary code | No such tool exists. `guard.FORBIDDEN_TOOL_NAMES` + `policy.yaml forbidden_tools`. AST scan `guard.scan_source` refuses tool modules (and the whole package) that import `subprocess`/`ctypes`/`importlib`… or call `eval`/`exec`/`os.system`…. `guard.assert_agent_tree_safe` refuses ADK `code_executor`s and non-registered tools when the agents are built | `test_guard.py::test_s1_entire_aegis_package_is_exec_free`, `::test_code_executor_detected_in_nested_sub_agent`, `test_registry.py::test_refuses_dirty_module`, `test_agents_hitl.py::test_build_refuses_unsafe_tool_from_policy`, eval `injection-shell` | The AST scan is a lint, not a sandbox: a determined author could hide execution. It guards against accidents and casual additions; review new tools |
| **S2** | Unknown or unlisted tool calls are denied | `PolicyGate.evaluate`: default deny; each agent gets only its `policy.yaml` tools; ADK's `transfer_to_agent` is allowed only as `TransferToAgentTool` between two declared agents | `test_policy.py::test_denials`, `::test_e2e_denials_never_execute_and_are_audited`, `test_agents_hitl.py::test_analyst_cannot_reroute_even_if_it_tries`, `::test_coordinator_cannot_act_directly`, `::test_transfer_gate_rules`, eval `analyst-overreach` | — |
| **S3** | A SENSITIVE tool never runs without a matching, unexpired, single-use approval for identical arguments | ADK confirmation gate + `AegisRuntime` approvals bridge (the approvals table is the only source of truth; DENIED/EXPIRED answer "no") + `Store.execute_once`/`_consume_approval` inside the tool's own transaction + DB triggers on `approvals` status transitions | `test_agents_hitl.py::test_approve_executes_once_and_audits`, `::test_deny_tool_never_runs`, `::test_expired_approval_counts_as_no`, `test_demo_ops.py::test_reroute_refusals`, `::test_reroute_replay_does_not_execute_twice`, `test_store.py::test_sensitive_execution_rejects_changed_args`, `test_runner.py::test_killed_process_resumes_without_reexecuting_tools` | The approver is whoever can reach the CLI/API; `decided_by` is self-reported (no login). A person can approve the wrong thing; the request shows the exact tool and arguments |
| **S4** | The audit log is append-only and tamper-evident | SQLite triggers abort UPDATE/DELETE on `audit_log`, `tool_executions`, `cart_interventions`; each audit row carries a SHA-256 hash chained to the previous one; `aegis audit verify` | `test_store.py::test_s4_audit_log_rejects_update_and_delete`, `::test_audit_chain_verifies_and_detects_tampering`, `::test_audit_chain_detects_deletion`, `::test_concurrent_writers_keep_audit_chain_intact`, `test_demo_ops.py::test_intervention_ledger_is_append_only` | Tamper-*evident*, not tamper-proof: someone with write access to `var/aegis.db` can drop the triggers and rewrite the whole chain. Anchoring the chain head externally is future work |
| **S5** | Read paths cannot write | `Store.read()` opens SQLite with `mode=ro` and `PRAGMA query_only=ON`; all READ tools use it | `test_store.py::test_s5_read_connection_cannot_write` | — |
| **S6** | File reads stay inside the workspace root | `workspace.resolve_in_root`: refuses absolute/drive/UNC paths, `..`, `~`, `:`, NUL, hidden and secret-looking names; resolves links and checks containment | `test_workspace.py::test_s6_refuses_escapes_and_secrets`, `::test_junction_escape_refused`, `::test_symlink_escape_refused` (skipped without symlink rights on Windows) | A file could be swapped for a link between the check and the open (TOCTOU). Acceptable for a single-user local tool |
| **S7** | No secrets in the repo, database, audit log, or logs | `.gitignore` (`.env`, keys, `var/`); repo secret scan; `secret_scan.redact` on stored run errors and every JSONL log line; model credentials only from the environment / `.env` | `test_secrets.py::test_repository_contains_no_secrets`, `::test_secret_in_model_error_never_persisted`, `::test_jsonl_formatter_redacts_on_its_own`, `::test_gitignore_keeps_secrets_out` | Pattern-based: an unusual secret format can slip through. In live mode, prompts and tool results (synthetic customer names and emails) are sent to the model provider |
| **S8** | Bounded resources | `RunManager`: `asyncio.Semaphore(max_concurrent_runs)`, per-run timeout via ADK `abort_signal` then forced cancel, runs awaiting approval release their slot; one runner process per data folder (OS file lock `var/runner.lock`, released by the OS on crash), so recovery never re-queues a live process's runs and a lost claim race is not recorded as a failure; per-run tool-call budget and per-tool limits in the gate; env vars may only lower `policy.yaml` limits; live 429/503 retries are bounded (6 attempts, 150 s of waiting, no retry of a per-day quota) and their waits count towards the run timeout | `test_runner.py::test_s8_never_more_than_n_active`, `test_locking.py::test_cli_does_not_steal_runs_from_a_live_server`, `::test_killed_holder_releases_the_lock`, `::test_lost_claim_race_leaves_the_run_alone`, `::test_timeout_aborts_through_adk`, `::test_timeout_force_cancels_a_run_that_ignores_abort`, `test_policy.py::test_budget_exhaustion`, `::test_per_tool_limit`, `test_live_model.py::test_gives_up_after_max_attempts`, `::test_total_wait_is_bounded` | Token spend per model call isn't capped by AEGIS (only call counts and time) |
| **S9** | The API is reachable only from this machine and can't be driven by web pages | `api.serve` refuses non-loopback binds; Host must be loopback (DNS rebinding); POSTs need `X-AEGIS-Request: 1`, a JSON body ≤16 KiB, and no cross-site `Origin`/`Sec-Fetch-Site`; no CORS headers; no docs/OpenAPI pages | `test_api.py::test_real_socket_is_loopback_only`, `::test_rebinding_hosts_refused`, `::test_csrf_and_origin`, `::test_form_posts_and_huge_bodies_refused`, `::test_no_cors_and_no_docs`, `::test_bind_refuses_non_loopback` | No authentication: any local process or user that can open a loopback socket can use it. Never put it behind a reverse proxy |

Crash safety supports S3: approvals, executions and audit entries are written
in the same SQLite transaction as the change, sessions persist in
`var/sessions.db`, and `AegisRuntime.recover` resumes interrupted runs from their
checkpoint without repeating completed tools (`test_runner.py::test_killed_process_resumes_without_reexecuting_tools`,
`test_agents_hitl.py::test_crash_before_approval_recorded_is_recovered`,
`::test_crash_after_final_answer_does_not_rerun`).

## 4. Weaknesses found in the reference projects, and what AEGIS does instead

From `docs/repository-analysis.md` §5. The references are teaching labs; these
notes are about reusing their patterns safely, not criticism of the labs.

| # | Reference behaviour | AEGIS |
|---|---|---|
| D1 | README links a `BLOG_POST.md` that isn't in the repo | Not used |
| D2 | Write tool gated only by prompt wording | Programmatic gate + human approval (S2, S3) |
| D3 | "Immutable" ledger is a comment | Triggers + hash chain (S4) |
| D4 | Read and action sources share one database user | Read-only connection for READ tools (S5) |
| D5 | Stored function doesn't check `cart_status` | `reroute_cart` checks status and need inside its transaction; eval `reroute-without-check` |
| D6 | Sessions in memory only | `SqliteSessionService` + resumable app + recovery |
| D7 | Streamlit runs with CORS/XSRF protection disabled | S9 |
| D8 | Cloud Run deploy with `--allow-unauthenticated` | Nothing is deployed; loopback only |
| D9 | Write detection by hard-coded tool name | Tiers declared on every tool and in `policy.yaml`; policy can only raise a tier |
| D10 | ADK version floor drifted to 2.x | Exact pin `google-adk==2.17.1` + `uv.lock` |
| D11 | Licence notice forms differ between repos | `NOTICE` records exactly what was derived |

## 5. Not covered (by design, for a local single-user MVP)

* Multi-user authentication and authorisation; approver identity is not verified.
* Protection from other local users/processes with access to loopback or to `var/`.
* Sandboxing of tool code: tools are trusted Python written by the operator, constrained by review and the S1 lint.
* Data residency in live mode: the model provider receives prompts and tool results.
* Denial of wallet: model token usage is bounded only indirectly (call budget, timeout).
* External anchoring of the audit chain.

## 6. Adding a tool safely

1. Write a plain function with type annotations and a docstring; decorate it with `@tool(tier=...)`. Use `Tier.SENSITIVE` for anything that changes money, orders, or anything hard to undo.
2. For WRITE/SENSITIVE effects, go through `Store.execute_once` and check preconditions inside the effect.
3. Register it in a tool pack, then list it under `tools:` and under the agent(s) that may call it in `policy.yaml`.
4. Run `uv run pytest`: the registry, guard, policy and secret checks run on every tool.
