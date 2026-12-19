# AEGIS MVP Architecture (approved 2026-12-19; as-built notes in docs/security-model.md)

**Status:** proposal. No application code has been written.
**Constraints from the brief:** local-first · Python 3.12+ · bounded concurrency · persistent checkpointing · human-in-the-loop (HITL) approval for sensitive tools · **no unrestricted shell execution** · 12-hour build.
**Local toolchain [run]:** Python 3.13.7 (meets 3.12+), `uv` 0.11.28. `google-adk` is not installed in the project yet.

---

## 1. Recommendation in one paragraph

Build AEGIS on **Google ADK** (pinned to a 2.x version), using project-05's coordinator-plus-scoped-specialists topology (`references/project-05-adk-mcp-app/auraretail_agent/agent.py:56-186`). Add the four things the references lack, all with upstream ADK primitives verified in 2.17.1:
1. `SqliteSessionService` + a resumable `App` for **persistent checkpointing**.
2. `FunctionTool(require_confirmation=...)` / `ToolContext.request_confirmation` for **real HITL**.
3. A `before_tool_callback` **deny-by-default policy gate**.
4. An asyncio **semaphore-bounded run manager**.

Tools are typed Python functions classified by MCP-style risk hints (`references/project-05-adk-mcp-app/toolbox/tools.template.yaml:99-101, 362-365`). Sensitive tools follow project-04's "guard → mutate → audit atomically" shape (`references/project-04-alloydb-lakehouse-sync/sql/05_part5_agent_ready_views.sql:62-140`), with append-only enforced by the database, not by a comment. **No shell or subprocess tool exists.** Everything runs on one machine with SQLite. The only network dependency is the LLM API.

---

## 2. Component diagram

```text
                ┌──────────────────────────────────────────────┐
  user ───────► │  Interface (127.0.0.1 only)                  │
                │   • `aegis` CLI   • FastAPI: runs/approvals  │
                └───────────────┬──────────────────────────────┘
                                │ submit / approve / deny / resume
                ┌───────────────▼──────────────────────────────┐
                │  Run Manager (asyncio)                       │
                │   • Semaphore(MAX_CONCURRENT_RUNS)           │
                │   • per-run timeout → abort_signal           │
                │   • crash recovery: re-queue RUNNING runs    │
                └───────────────┬──────────────────────────────┘
                                │ Runner.run_async(invocation_id=…)
                ┌───────────────▼──────────────────────────────┐
                │  ADK App (resumable)                         │
                │   coordinator LlmAgent                       │
                │     ├─ analyst  (READ tools only)            │
                │     └─ operator (READ + SENSITIVE tools)     │
                │   plugins: AuditPlugin                       │
                │   callbacks: before_tool_callback = Policy   │
                └───────┬───────────────────────┬──────────────┘
                        │                       │
        ┌───────────────▼─────────┐   ┌─────────▼────────────────────┐
        │ Tool Registry + Policy  │   │ Model Provider               │
        │  policy.yaml (validated)│   │  Gemini (API key or ADC)     │
        │  READ / WRITE /         │   │  Scripted fake for tests     │
        │  SENSITIVE tiers        │   └──────────────────────────────┘
        │  SENSITIVE ⇒ confirm    │
        │  NO shell / subprocess  │
        └───────────┬─────────────┘
                    │ parameterized calls only
        ┌───────────▼───────────────────────────────────────────────┐
        │ Local state (SQLite, WAL)                                 │
        │  var/sessions.db : ADK SqliteSessionService (events/state)│
        │  var/aegis.db    : runs · approvals · audit_log (append-  │
        │                    only via triggers) · domain tables     │
        └───────────────────────────────────────────────────────────┘
```

---

## 3. Components, decisions, and provenance

| Component | Decision | Provenance (reference → AEGIS change) |
|---|---|---|
| Agent framework | `google-adk`, exact pin (2.17.1 unless the spike finds a blocker) | project-05 uses `google-adk>=1.14.0` (`references/project-05-adk-mcp-app/requirements.txt:1`). The floor drifted to 2.x [run], so AEGIS pins |
| Topology | Coordinator + 2 specialists; each specialist gets only its tool subset | `…/auraretail_agent/agent.py:62-77, 159-185` → same idea, tool lists from the registry instead of Toolbox toolsets |
| Agent construction | `build_app(model, registry, policy)` factory + `root_agent` export | `…/auraretail_agent/agent.py:56, 189`, `__init__.py:7-9` → enables `adk web` and test injection |
| Sessions / checkpoints | `SqliteSessionService(db_path="var/sessions.db")`; `App(resumability_config=ResumabilityConfig(is_resumable=True))`; resume with `Runner.run_async(invocation_id=…)` | Upstream ADK 2.17.1 [run]. Replaces `InMemorySessionService` (`…/auraretail_agent/runtime.py:73`, gap D6) |
| Run lifecycle | `runs` table: `QUEUED → RUNNING → AWAITING_APPROVAL → SUCCEEDED / FAILED / CANCELLED / TIMED_OUT`; stores `session_id`, `invocation_id`, attempt count | New. On startup, rows left `RUNNING` are resumed (not restarted) |
| Bounded concurrency | `asyncio.Semaphore(N)` (default 3) around each run; `asyncio.timeout` per run, signalling `abort_signal`; per-run tool-call budget (e.g. 25) checked in the policy callback | New. Runs that are `AWAITING_APPROVAL` **release** their slot |
| Event loop | Single async process (FastAPI/uvicorn are already ADK dependencies [run]), so no sync bridge is needed | Avoids the thread-loop workaround in `…/auraretail_agent/runtime.py:62-83`. Kept as a fallback only |
| Tool risk tiers | `READ` (readOnlyHint), `WRITE` (reversible, non-destructive), `SENSITIVE` (destructive, external effect, or money/data movement) | Vocabulary from `…/toolbox/tools.template.yaml:99-101, 362-365` |
| Policy gate | App-wide ADK plugin `before_tool_callback` (`aegis.policy.PolicyGatePlugin`; runs before agent callbacks and ADK's confirmation gate): (1) tool in the agent's allowlist? (2) args validate against the schema? (3) budget OK? (4) tier ≥ WRITE → audit; SENSITIVE → confirmation required. Anything unknown is **denied** | Principle from `references/gcp-agentic-data-skills/skills/gcp-adk-mcp-data-agent/SKILL.md:12`. Enforced in code, unlike project-05's prompt rules (`…/agent.py:141-154`, gap D2) |
| HITL | SENSITIVE tools are registered as `FunctionTool(fn, require_confirmation=True)`, or use `tool_context.request_confirmation(...)` for an argument-dependent rule. The run parks as `AWAITING_APPROVAL`; an `approvals` row records the tool, args, args-hash, requester, and expiry. Approve or deny via CLI/API, then resume | Upstream ADK 2.17.1 [run]. Approval is bound to the **exact args hash**, so changed args require a new approval |
| Sensitive-tool shape | Python function: load record → check preconditions in code → mutate → insert audit row, **in one SQLite transaction**; idempotency key per approval | `references/project-04-alloydb-lakehouse-sync/sql/05_part5_agent_ready_views.sql:62-140`, fixing D5 (precondition was prompt-only) |
| Audit log | `audit_log` table with `BEFORE UPDATE` / `BEFORE DELETE` triggers that `RAISE(ABORT)`; written by an ADK plugin plus the policy gate | Fixes D3: project-04's ledger is "immutable" only in a comment (`…/sql/05_part5_agent_ready_views.sql:10`) |
| Data access | Parameterized queries only; no LLM-authored SQL; read tools use a separate **read-only** SQLite connection (`mode=ro` URI) | "Schema-first, no improvised SQL" (`references/project-05-adk-mcp-app/AGENTS.md:5`); separate connection fixes D4 (same DB user for both tiers) |
| Filesystem tools | Read-only, confined to a configured workspace root (resolve path, reject anything outside or symlinked out); size caps | New |
| Shell / code execution | **None.** No `subprocess`, `os.system`, code-exec tool, or ADK code executor is registered. A test asserts the registry contains no such tool | Brief requirement |
| Config and secrets | `policy.yaml` (tools, tiers, agent allowlists, limits) validated at startup; secrets only from env / `.env` (gitignored); repo secret-scan test | Validator model: `references/gcp-agentic-data-skills/skills/gcp-adk-mcp-data-agent/scripts/validate_tools_yaml.py:42-112`; scan model: `references/project-05-adk-mcp-app/tests/validate_project.py:183-201` |
| Model | Gemini via `google-genai`: AI Studio API key (local default) **or** Vertex ADC (`GOOGLE_GENAI_USE_VERTEXAI=TRUE`, as in `…/.env.example:28-31`). The model name is configurable | Tests use a scripted fake model, so the suite runs offline. *Exact fake-LLM hook (BaseLlm subclass) to be confirmed in spike* |
| Grounding | Small OKF-style markdown context files injected into instructions | `references/project-02-knowledge-catalog-semantics/okf_bundle/agents.md` |
| MCP | **Stretch:** optional `ToolboxToolset` / `McpToolset` adapter. Every MCP tool must be mapped to a tier in `policy.yaml` or it is denied | `…/auraretail_agent/agent.py:20-23`; `McpToolset` requires the `mcp` extra [run] |
| Observability | JSONL structured logs; `aegis runs show <id>` timeline built from session events + audit_log; `adk web` for dev traces | Event walking: `…/auraretail_agent/runtime.py:117-162` |

---

## 4. Demo tool pack (default; replaceable)

The core is domain-agnostic. To prove the end-to-end loop offline, ship one **demo pack** built on synthetic data from `references/project-04-alloydb-lakehouse-sync/data/generate_storefront_ops_data.py` (stdlib; writes `storefront_customers.csv`, `live_checkout_carts.csv`, `carrier_sla_metrics_euc.csv`, `historical_vip_fulfillment_log.csv`). Run it with an explicit `--output-dir` **outside** `references/` and load the CSVs into `var/aegis.db`.

| Tool | Tier | Mirrors |
|---|---|---|
| `list_at_risk_carts(region)` | READ | `alloydb_list_at_risk_vip_carts` (`…/toolbox/tools.template.yaml:211-252`) |
| `get_cart(cart_id)` | READ | `alloydb_get_cart_details` (`…:255-293`) |
| `get_kpis()` | READ | `alloydb_get_executive_kpis` (`…:173-208`) |
| `get_intervention_log(limit)` | READ | `alloydb_get_intervention_ledger` (`…:321-346`) |
| `read_workspace_file(path)`, `list_workspace_files(path)` | READ | new (sandboxed) |
| `add_note(cart_id, text)` | WRITE | new (reversible) |
| `reroute_cart(cart_id)` | **SENSITIVE** | `trigger_vip_priority_reroute` (`references/project-04-alloydb-lakehouse-sync/sql/05_part5_agent_ready_views.sql:62-140`), re-implemented in Python with the D5 precondition fix |

Demo script: "Which VIP carts are at risk in Europe? Save the biggest one." → analyst reads → operator proposes `reroute_cart` → run parks → human approves in CLI → run resumes → audit row + KPI change. Kill the process mid-run → restart → the run resumes from its checkpoint.

---

## 5. Security invariants (each backed by a test)

| # | Invariant | Enforced by |
|---|---|---|
| S1 | No tool can execute shell commands or arbitrary code | Registry has no such tool; test inspects the registry and greps the source for `subprocess` / `os.system` |
| S2 | Unknown or unlisted tool calls are denied | `before_tool_callback` default-deny |
| S3 | SENSITIVE tools never run without a matching, unexpired approval for identical args | ADK confirmation + args-hash check in the tool itself (defense in depth) |
| S4 | Audit log is append-only | SQLite triggers; test attempts UPDATE/DELETE and expects ABORT |
| S5 | Read tools cannot write | Read-only SQLite connection |
| S6 | File reads stay inside the workspace root | Path resolution check; traversal tests |
| S7 | No secrets in repo or config | `.gitignore` + secret-scan test |
| S8 | Bounded resources | Semaphore, per-run timeout, tool-call budget |
| S9 | API binds to localhost; approvals keep CSRF/same-origin checks | uvicorn `--host 127.0.0.1` (avoids D7) |

---

## 6. Out of scope for the MVP

Cloud deployment (Cloud Run, Secret Manager), BigQuery / BigLake / AlloyDB / Dataproc / Knowledge Catalog integrations, multi-user auth, a rich web UI, A2A, and long-term memory services. All need GCP resources or exceed 12 hours. The design leaves seams for them: tool packs, an MCP adapter, and a swappable session service such as `DatabaseSessionService` / `VertexAiSessionService`.

## 7. Open risks

| Risk | Mitigation |
|---|---|
| ADK 2.x confirmation/resume semantics differ from assumptions | Hour-0 spike proves pause → approve → resume and crash-resume with a fake model before any feature work |
| Gemini access (key or ADC) unavailable on the dev machine | Scripted fake model keeps all tests and the demo path runnable; a live model is needed only for the final demo |
| ADK upgrade breaks the API | Exact pin + `uv.lock` |
| Windows path and SQLite locking quirks | WAL mode, one writer connection, path tests on Windows |
