# AEGIS 12-Hour MVP Implementation Plan

**Gate:** architecture in `docs/aegis-architecture.md` approved 2026-12-19.
**Progress:** Hour 0 done: 17/17 spike checks passed, no fallback needed (`docs/spike-hour0.md`).
Hour 1 done: `src/aegis/store.py` + `tests/test_store.py` (31 tests). Beyond plan: hash-chained audit log with `verify_audit_chain()`, DB-enforced approval state machine, `execute_once()` idempotent execution (spike finding #1).
Hour 2:30 done: `tools/registry.py`, `guard.py`, `policy.py`, `models.py` (ScriptedLlm) + 3 test files (70 tests; 105 total). Gate is an ADK **plugin** (runs before agent callbacks and before ADK's confirmation gate: `google/adk/flows/llm_flows/tools/_caller.py`); approved SENSITIVE calls re-enter the gate under the same call id, so the budget dedupes by call id.
Hour 4:00 done: `tools/demo_ops.py`, `tools/workspace.py`, `tools/packs.py`, `aegis seed`, `data/seed/` (synthetic CSVs + provenance), `workspace/`, `NOTICE`; 45 new tests (150 total). SENSITIVE tools link the ADK confirmation to the AEGIS approval via `Store.find_approval(run_id, function_call_id)`. Hour 5:30 must create that approval row when ADK emits `adk_request_confirmation`.
Hour 5:30 done: `agents.py` (coordinator → analyst/operator, policy-scoped tools, `PolicyGatePlugin` + `AuditPlugin`, resumable App, tree guard), `runtime.py` (`AegisRuntime.advance/decide/release_if_ready/sweep_expired/recover`, `open_runtime`; approvals table is the only source of truth for confirmations; DENIED/EXPIRED answer "no"). Policy gate allows ADK's `transfer_to_agent` only as `TransferToAgentTool` between two declared agents. 14 new tests (164 total), 7/7 mutations caught. Hour 7:00 wraps `advance()` with the semaphore, timeout (`abort_signal`, `on_abort=TIMED_OUT`) and queue loop.
Hour 7:00 done: `runner.py` (`RunManager.dispatch/drain/serve/shutdown/recover`, `RunnerLimits.from_policy`: env vars may only lower policy limits). Timeout covers each active stretch, never human approval time; ADK's `abort_signal` first, forced cancel after a grace period. Shutdown re-queues in-flight runs. Test helpers moved to `tests/harness.py`; real process-kill test in `tests/crash_child.py`. 12 new tests (176 total), 6/6 mutations caught.
Hour 8:30 done: `cli.py` (`seed`, `run`, `runs list/show`, `approvals list`, `approve`, `deny`, `audit verify`, `serve`; exit 10 = awaiting approval; `-v` shows ADK logs), `api.py` (FastAPI on loopback only: Host allowlist against DNS rebinding, `X-AEGIS-Request` + JSON + same-origin for POSTs, no CORS, no docs pages, 16 KiB bodies), `models.resolve_model` (`AEGIS_MODEL=scripted:<file>` offline mode, Gemini refused without credentials), `demo/rescue_script.yaml`. fastapi/uvicorn declared directly (already locked via ADK). 39 new tests (215 total), 12/12 mutations caught.
Hour 9:45 done: `secret_scan.py` (repo scan with explicit per-line allow marker; `redact()` applied to stored run errors and every JSONL line), `logs.py` (`var/logs/aegis.jsonl`, rotating; run started/parked/finished/timeout/recovered/crashed, approval decided), `evals.py` + `evals/cases.jsonl` (10 behavioural cases graded on tools, approvals, executions and cart state; `aegis eval [--live]`), `tests/test_live_smoke.py` (skips without credentials). Hardening found in passing: a crash outside `advance()` left runs RUNNING; the run manager now marks them FAILED. 26 new tests (241 total), 10/10 mutations caught. Live evals not yet run (no credentials here).
Hour 10:45 done: `README.md` (quickstart, live mode, commands, API, config, layout), `docs/security-model.md` (threat model, tool-call layers, S1–S9 with enforcement/tests/residual risk, D1–D11), `demo/run_demo.ps1` + `docs/demo-transcript.md` (recorded offline run), `NOTICE` (all derivations). Exit criterion verified on a real `git clone` of a staging copy (63 tracked files, no `references/`/`var/`/`.env`): `uv sync && uv run aegis seed && uv run pytest` → 241 passed, 3 skipped.
Hour 11:30 (buffer) done: review found two concurrency bugs and fixed them. (1) Every CLI `run`/`approve`/`deny` re-queued all RUNNING runs, so with `aegis serve` alive it could run the same work twice; now `locking.py` gives one runner per data folder (OS file lock, released on crash), recovery happens only under the lock, and `serve` refuses to start if another runner holds it. (2) The crash handler would mark a run FAILED when another worker had merely claimed it first; `RunAlreadyClaimed` is now left alone. 4 new tests, 5/5 mutations caught. Stretch items not started (MCP adapter, `adk web`, grounding docs, SQL analyzer).
Post-plan (2026-12-19): Apache-2.0 `LICENSE` (Copyright 2026 John Nikhil), referenced from `pyproject.toml` (`license = "Apache-2.0"`, `license-files`), README and NOTICE. Live client `aegis.live_model.RetryingGemini`: 429 RESOURCE_EXHAUSTED (and 503 UNAVAILABLE, seen from the model on 2026-12-19) retried with bounded exponential backoff, honouring the server's `retryDelay`, no retry of per-day quotas; `aegis eval --live --delay` (default 4 s) paces requests for the 15 RPM free tier. Fixed: the CLI found `.env` from its own source path, so the project's real key leaked into runs and tests started elsewhere; it now searches from the working folder. Live evals not yet run.
**Rules throughout:** `references/` stays read-only · no cloud resources created · no shell/exec tool · secrets only in env · every phase ends green (`uv run pytest`).

---

## Timeline

| Hour | Phase | Deliverables | Exit criterion | Reference patterns used |
|---|---|---|---|---|
| **0:00–1:00** | **Spike + scaffold** | `pyproject.toml` (Python ≥3.12, exact `google-adk` pin), `uv.lock`, `src/aegis/`, `tests/`, `.env.example`, `policy.yaml` stub. Throwaway spike script proving with a **scripted fake model**: (a) `SqliteSessionService` persists events; (b) `require_confirmation` tool pauses; (c) approve → resume via `invocation_id`; (d) kill → restart → resume | All four spike checks pass, or a fallback is chosen and documented (e.g. a custom approval state machine in the policy callback) | Upstream ADK 2.17.1 APIs listed in `docs/reusable-components.md` §6 |
| **1:00–2:30** | **Persistence layer** | `aegis/store.py`: `var/aegis.db` schema (`runs`, `approvals`, `audit_log`, domain tables), WAL, append-only triggers, separate read-only connection | Tests: audit UPDATE/DELETE aborts (S4); read connection cannot write (S5) | Ledger shape `references/project-04-alloydb-lakehouse-sync/sql/01_setup_operational_storefront.sql:49-65` (D3 fixed) |
| **2:30–4:00** | **Tool registry + policy gate** | `aegis/tools/registry.py` (tier metadata, arg schemas), `aegis/policy.py` (`policy.yaml` loader + validator; `before_tool_callback`: allowlist, schema, budget, tier routing); no-shell guard | Tests: unknown tool denied (S2); registry has no exec tool (S1); invalid `policy.yaml` fails startup | `references/project-05-adk-mcp-app/toolbox/tools.template.yaml:99-101, 352-416`; `references/gcp-agentic-data-skills/skills/gcp-adk-mcp-data-agent/scripts/validate_tools_yaml.py:82-106` |
| **4:00–5:30** | **Demo tool pack + data** | Generate CSVs with `python -I references/project-04-alloydb-lakehouse-sync/data/generate_storefront_ops_data.py --output-dir var/seed --seed 42` (writes **outside** `references/`); `aegis seed` loader; READ tools, `add_note` (WRITE), `reroute_cart` (SENSITIVE: precondition → mutate → audit in one transaction, idempotent per approval); sandboxed `read_workspace_file` | Tool unit tests incl. precondition rejection (D5), double-execute blocked, path traversal rejected (S6) | `references/project-04-alloydb-lakehouse-sync/sql/05_part5_agent_ready_views.sql:62-140`; `…/data/generate_storefront_ops_data.py:283-287` |
| **5:30–7:00** | **Agents + HITL** | `aegis/agents.py`: `build_app()` → coordinator + `analyst` (READ) + `operator` (READ+SENSITIVE), resumable `App`, `AuditPlugin`; approvals bound to an args hash with expiry | Fake-model integration test: request → SENSITIVE call parks run as `AWAITING_APPROVAL` → approve → executes once → audit row; deny → tool never runs (S3) | `references/project-05-adk-mcp-app/auraretail_agent/agent.py:56-189`; event walking `…/auraretail_agent/runtime.py:117-162` |
| **7:00–8:30** | **Run manager** | `aegis/runner.py`: queue from `runs` table, `Semaphore(MAX_CONCURRENT_RUNS)`, per-run timeout → `abort_signal`, slot released while awaiting approval, startup recovery of `RUNNING` runs | Tests: N+2 concurrent runs never exceed N active (S8); timeout marks `TIMED_OUT`; simulated crash → resume completes without re-executing completed tools | — (new) |
| **8:30–9:45** | **Interfaces** | `aegis` CLI: `seed`, `run "<task>"`, `runs list/show`, `approvals list`, `approve <id>`, `deny <id>`, `serve`. FastAPI on `127.0.0.1` exposing the same operations | CLI end-to-end test with the fake model; API binds to localhost only (S9) | Avoid `references/project-05-adk-mcp-app/entrypoint.sh:41-42` flags (D7) |
| **9:45–10:45** | **Hardening + evals** | Secret-scan test (S7); structured JSONL logging; 5–10 JSONL eval cases (prompt → expected tool sequence / outcome); live-model smoke test, skipped automatically without credentials | Full suite green offline; live smoke passes if a key is present | `references/project-05-adk-mcp-app/tests/validate_project.py:183-201`; `references/project-02-knowledge-catalog-semantics/eval/enrichment_eval_set.template.jsonl` |
| **10:45–11:30** | **Docs + demo** | `README.md` quickstart, `docs/security-model.md` (S1–S9), `NOTICE` (Apache-2.0 attribution if any adapted code), recorded demo script | A fresh clone runs `uv sync && uv run aegis seed && uv run pytest` | `docs/repository-analysis.md` §6 |
| **11:30–12:00** | **Buffer** | Fix-ups, cut stretch items | — | — |

## Stretch (only if ahead of schedule)

| Item | Effort | Notes |
|---|---|---|
| MCP adapter (`McpToolset` / `ToolboxToolset`) with mandatory tier mapping | ~1.5 h | Needs the `mcp` extra; pattern `references/project-05-adk-mcp-app/auraretail_agent/agent.py:20-23, 62-77` |
| `adk web` trace UI against `aegis.agents:root_agent` | ~15 min | `references/project-05-adk-mcp-app/README.md:72` |
| OKF-style grounding docs injected into instructions | ~30 min | `references/project-02-knowledge-catalog-semantics/okf_bundle/` |
| Read-only workspace analyzer tool wrapping the stdlib SQL scanner logic | ~45 min | `references/gcp-agentic-data-skills/skills/gcp-knowledge-grounding/scripts/scan_ungrounded_sql.py` (re-implement; don't import from `references/`) |

## Cut order if behind

1. FastAPI layer (CLI covers every operation) → 2. evals beyond 3 cases → 3. WRITE-tier demo tool → 4. JSONL logging polish. **Never cut:** policy gate, HITL, checkpoint/resume, append-only audit, no-shell guarantee.

## Proposed layout

```text
D:\aegis\
├── pyproject.toml / uv.lock / .env.example / .gitignore / policy.yaml / NOTICE
├── src/aegis/
│   ├── __init__.py        # exports root_agent for `adk web`
│   ├── config.py          # env + policy.yaml loading/validation
│   ├── store.py           # SQLite schema, triggers, ro/rw connections
│   ├── policy.py          # before_tool_callback gate, budgets, approvals binding
│   ├── agents.py          # build_app(): coordinator + analyst + operator
│   ├── runner.py          # bounded run manager, recovery, timeouts
│   ├── audit.py           # ADK plugin → audit_log
│   ├── models.py          # model selection + scripted fake model (tests)
│   ├── tools/{registry,workspace,demo_ops}.py
│   ├── cli.py / api.py
├── tests/                 # unit + fake-model integration + invariant tests
├── var/                   # runtime DBs and seed CSVs (gitignored)
├── docs/                  # these documents
└── references/            # read-only, gitignored
```

## Prerequisites to confirm with the user

| Item | Why |
|---|---|
| Gemini access path: AI Studio API key **or** Vertex ADC project | Needed for the live demo only; development uses the fake model |
| OK to `uv add google-adk==<pin>` (+ `fastapi`/`uvicorn`, already transitive) into the project venv | First dependency install |
| Demo domain: keep the storefront/cart demo pack, or swap in another | Affects only Hours 4:00–5:30 |
