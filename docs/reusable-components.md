# Reusable Components — What AEGIS Takes, Adapts, or Leaves

Companion to `docs/repository-analysis.md`. Each row cites the exact source file.
**Reuse mode:** **Pattern** = re-implement the idea in AEGIS code (no copying) · **Adapt** = small, attributed derivative · **Run** = invoke the reference tool unchanged as a dev aid (never imported at runtime) · **Skip** = not for MVP.

---

## 1. Agent framework and orchestration

| # | Component | Source | What it gives AEGIS | Mode | MVP? |
|---|---|---|---|---|---|
| A1 | Coordinator plus specialist `LlmAgent` hierarchy via `sub_agents` | `references/project-05-adk-mcp-app/auraretail_agent/agent.py:56-186` | Proven ADK delegation topology: planner/coordinator → scoped workers | Pattern | **Yes** |
| A2 | One scoped toolset per specialist agent | `…/auraretail_agent/agent.py:62-77, 100, 125, 156` | Least privilege at the agent level: a worker cannot call tools it wasn't given | Pattern | **Yes** |
| A3 | `build_agent_hierarchy(...)` factory plus module-level `root_agent` export | `…/auraretail_agent/agent.py:56, 189`; `…/auraretail_agent/__init__.py:7-9` | Testable construction (inject model or tools); `adk web` trace UI works for free | Pattern | **Yes** |
| A4 | Persistent background event loop bridge | `…/auraretail_agent/runtime.py:62-184` | Avoids "Event loop is closed" when ADK runs under a sync caller | Pattern (only if a sync UI is used; an async FastAPI app makes it unnecessary) | Conditional |
| A5 | Event-stream tool tracing (`get_function_calls`, `transfer_to_agent`, `is_final_response`) | `…/auraretail_agent/runtime.py:117-162` | Basis for AEGIS audit trail and run timeline | Pattern (replace name-based write flag at `:135` with policy metadata) | **Yes** |
| A6 | Instruction rules: "never fabricate", "only claim success on tool confirmation" | `…/auraretail_agent/agent.py:118, 178` | Prompt-level guardrails (secondary to code enforcement) | Pattern | **Yes** |
| A7 | `.env` loader that doesn't override existing exports | `…/auraretail_agent/agent.py:26-42` | Minor; `python-dotenv` (already an ADK dependency [run]) does the same | Skip (use python-dotenv) | — |

## 2. Tool governance and safety

| # | Component | Source | What it gives AEGIS | Mode | MVP? |
|---|---|---|---|---|---|
| G1 | Risk vocabulary: `readOnlyHint`, `idempotentHint`, `destructiveHint` | `references/project-05-adk-mcp-app/toolbox/tools.template.yaml:99-101, 362-365` | Standard MCP annotation names for AEGIS's tool risk metadata | Pattern | **Yes** |
| G2 | Read-only vs action source split; one write tool only, via a parameterized function | `…/toolbox/tools.template.yaml:32-56, 352-383`; rule in `references/gcp-agentic-data-skills/skills/gcp-adk-mcp-data-agent/SKILL.md:12` | No free-form write/SQL tools; sensitive actions are narrow, typed functions | Pattern | **Yes** |
| G3 | Gated write + audit row in one transaction (look up → guard → mutate → log → return) | `references/project-04-alloydb-lakehouse-sync/sql/05_part5_agent_ready_views.sql:62-140`; ledger DDL `…/sql/01_setup_operational_storefront.sql:49-65` | Template for every AEGIS sensitive tool: precondition check plus audit record, atomic | Pattern (fix D3/D5: enforce append-only and preconditions in code) | **Yes** |
| G4 | Static config auditor: dangling refs, missing annotations, plaintext secrets, risky `execute-sql` | `references/gcp-agentic-data-skills/skills/gcp-adk-mcp-data-agent/scripts/validate_tools_yaml.py:42-112` | Model for AEGIS `policy.yaml` validation at startup and in tests | Pattern (AEGIS validates its own schema) | **Yes** |
| G5 | Zero-secret repo scan in tests | `references/project-05-adk-mcp-app/tests/validate_project.py:30, 183-201`; `references/gcp-agentic-data-skills/tests/validate_skills.py:42, 222` | Cheap CI guard against committed credentials | Pattern | **Yes** |
| G6 | Secret placeholders stay unexpanded on disk (`${VAR}` resolved at runtime) | `references/project-05-adk-mcp-app/toolbox/render_tools_yaml.py:36-60` | Config files never hold secrets | Pattern | **Yes** |
| G7 | "Schema-first, no improvised SQL" rule | `references/project-05-adk-mcp-app/AGENTS.md:5`; `references/gcp-agentic-data-skills/AGENTS.md` (Contributor Guardrails) | AEGIS data tools are parameterized queries only; no LLM-authored SQL | Pattern | **Yes** |
| G8 | Read-only-by-default scripts with explicit `--apply` / `--mode create` to mutate | `references/gcp-agentic-data-skills/skills/gcp-biglake-iceberg-ops/scripts/provision_or_audit_catalog.sh:27-28` | Same default for any AEGIS admin CLI | Pattern | Yes |

## 3. MCP integrations

| # | Component | Source | What it gives AEGIS | Mode | MVP? |
|---|---|---|---|---|---|
| M1 | `ToolboxToolset(server_url, toolset_name)` binding to MCP Toolbox for Databases | `references/project-05-adk-mcp-app/auraretail_agent/agent.py:20-23, 62-77` | Drop-in way to expose declarative DB tools to ADK agents | Pattern (optional adapter) | Stretch |
| M2 | `ToolboxSyncClient.load_tool(name)()` direct invocation | `…/auraretail_agent/runtime.py:222-237` | Non-LLM, deterministic tool calls (health checks, dashboards) | Pattern | Stretch |
| M3 | Toolbox sidecar lifecycle: start on loopback, TCP readiness poll, trap cleanup | `references/project-05-adk-mcp-app/entrypoint.sh:10-34`; `…/infra/02_run_local.sh:39-63` | Supervising a local MCP server subprocess safely | Pattern | Stretch |
| M4 | Hosted Knowledge Catalog Remote MCP (streamable HTTP, `2026-07-28`) client config | `references/gcp-agentic-data-skills/mcp/dataplex_remote_mcp.example.json`; `…/skills/gcp-knowledge-grounding/scripts/inspect_remote_mcp.py:27-46` | Example of a remote, read-only MCP server and its auth headers | Skip for MVP (needs GCP auth + IAM) | No |
| M5 | Generic ADK `McpToolset` | Upstream `google.adk.tools.mcp_tool.mcp_toolset` (not in references); needs the `mcp` package, absent from the base install [run] | Connect AEGIS to arbitrary MCP servers | Stretch (wrap with AEGIS policy gate) | Stretch |

## 4. Knowledge, evaluation, and data

| # | Component | Source | What it gives AEGIS | Mode | MVP? |
|---|---|---|---|---|---|
| K1 | OKF v0.2 context bundle (typed frontmatter: `context-set` / `concept`, sources, `verified` date, guardrails) | `references/project-02-knowledge-catalog-semantics/okf_bundle/agents.md`; `…/okf_bundle/documents/concepts/net-revenue.md` | Format for local, versioned grounding docs loaded into agent instructions | Pattern | Yes (small) |
| K2 | JSONL eval set (prompt → golden answer) | `references/project-02-knowledge-catalog-semantics/eval/enrichment_eval_set.template.jsonl` | Shape for AEGIS regression evals | Pattern | Yes (5–10 cases) |
| K3 | Deterministic stdlib synthetic data generators | `references/project-01-data-science-agent/data/generate_auraretail_data.py:340-350`; `references/project-04-alloydb-lakehouse-sync/data/generate_storefront_ops_data.py:283-287`; `references/project-03-borderless-lakehouse/data/generate_partner_logistics_data.py:314-324` | Offline demo dataset (CSV → local SQLite) with no cloud | **Run** with `--output-dir` outside `references/` | **Yes** |
| K4 | Static code auditors (semantic-gap scan, DS anti-pattern scan) | `references/gcp-agentic-data-skills/skills/gcp-knowledge-grounding/scripts/scan_ungrounded_sql.py`; `…/skills/gcp-bq-ds-workflow/scripts/audit_workspace_ds.py` | Candidate **read-only** "analyze workspace" tools for AEGIS agents | Run/Pattern | Stretch |

## 5. Agent Skills (Google Cloud)

| Skill | Path | Use for AEGIS |
|---|---|---|
| `gcp-adk-mcp-data-agent` | `references/gcp-agentic-data-skills/skills/gcp-adk-mcp-data-agent/` | **Most relevant.** Guardrail checklist (G2, G4, G6); `references/troubleshooting.md` §1–2 cover suppressed tools and event-loop errors. Can be installed into the dev harness as a dev-time skill via `install.sh --target claude` (not a runtime dependency) |
| `gcp-knowledge-grounding` | `references/gcp-agentic-data-skills/skills/gcp-knowledge-grounding/` | OKF format (K1); remote-MCP example (M4). Cloud-dependent beyond that |
| `gcp-bq-ds-workflow`, `gcp-biglake-iceberg-ops`, `gcp-alloydb-iceberg-sync` | `references/gcp-agentic-data-skills/skills/…` | Domain-specific to BigQuery, Iceberg, and AlloyDB. **Skip** for MVP |
| Lab skills (`auraretail-*-lab`) | `references/project-0[1-5]-*/.agents/skills/*/SKILL.md` | Tutorial flows tied to AuraRetail GCP resources. **Skip** |

## 6. Upstream capabilities AEGIS relies on (verified, not in references)

The references don't use these. They were confirmed by introspecting **google-adk 2.17.1** in a scratch venv; nothing was installed in the project.

| Capability | API (as introspected) | Fills gap |
|---|---|---|
| Persistent sessions (SQLite) | `google.adk.sessions.sqlite_session_service.SqliteSessionService(db_path: str)`; also `google.adk.sessions.DatabaseSessionService` | D6 (in-memory only) |
| Resumable invocations | `google.adk.apps.App(..., resumability_config=ResumabilityConfig(is_resumable=...))`; `Runner.run_async(..., invocation_id=..., abort_signal=asyncio.Event)` | Checkpoint and resume after crash or approval wait |
| Human-in-the-loop | `FunctionTool(func, *, require_confirmation: bool \| Callable[..., bool])`; `ToolContext.request_confirmation(...)`, `ToolContext.tool_confirmation`; `google.adk.tools.tool_confirmation.ToolConfirmation` | D2 (prompt-only gating) |
| Policy hook | `LlmAgent.before_tool_callback` / `after_tool_callback` / `on_tool_error_callback` | Deny-by-default enforcement in code |
| Cross-cutting plugins | `google.adk.plugins.BasePlugin`, `LoggingPlugin`, `ReflectAndRetryToolPlugin` | Audit and retry without touching each agent |
| Other model backends | `google.adk.models.lite_llm` requires `google-adk[extensions]` [run] | Optional local/alternate models |

> Exact call semantics (e.g. how a confirmation round-trip surfaces as events) must be confirmed in the Hour-0 spike (`docs/12-hour-implementation-plan.md`) before code depends on them.

## 7. Explicitly not reused

| Item | Source | Reason |
|---|---|---|
| Streamlit command center UI | `references/project-05-adk-mcp-app/app/command_center.py` (896 lines, mostly CSS/branding) | Domain-specific; needs an event-loop workaround; launched with XSRF disabled (D7) |
| Cloud Run / Secret Manager deploy | `references/project-05-adk-mcp-app/infra/03_deploy_cloud_run.sh`, `Dockerfile` | Brief: no cloud deployment; local-first |
| All `infra/*.sh` provisioning | `references/project-0[1-5]-*/infra/` | Create billable GCP resources |
| BigQuery / BigLake / Dataproc / AlloyDB SQL suites | `references/project-0[1-4]-*/sql/`, `spark/` | Require live GCP; unrelated to agent runtime |
| Knowledge Catalog REST client | `references/gcp-agentic-data-skills/skills/gcp-knowledge-grounding/scripts/lookup_context.py` | Shells out to `gcloud` (`:28-29`); cloud auth |
