# Repository Analysis — AEGIS Reference Reconnaissance

**Date:** 2026-12-19 · **Scope:** `references/` (read-only; nothing in it was modified)
**Method:** directory trees, READMEs, manifests, entrypoints, and core source were read directly. Behavior claims were checked against source code, not README prose. Where source and README disagree, the source wins and the gap is listed in §5.

> **Count note:** the brief says five repositories. `references/` has **six** directories: five numbered projects plus one skills library (`gcp-agentic-data-skills`). All six are covered.

Legend for evidence: **[src]** read in source code · **[run]** executed locally (read-only) · **[doc]** README/markdown claim only.

---

## 1. Inventory

| Repo | Origin (git remote) | HEAD | Purpose | Language / artifacts | Agent code? |
|---|---|---|---|---|---|
| `references/project-01-data-science-agent` | github.com/AbiramiSukumaran/project-01-data-science-agent | `6bd729a` | BigQuery + Colab Enterprise "Data Science Agent" lab (BQML churn, ARIMA forecast) | SQL, notebook, stdlib data generator, shell infra | **No** (console-driven agent; no agent code) |
| `references/project-02-knowledge-catalog-semantics` | …/project-02-knowledge-catalog-semantics | `cb581e3` | Knowledge Catalog (Dataplex) glossary, Context Sets, OKF v0.2 bundle, LookupContext and Remote MCP demo | Markdown OKF bundle, Python REST clients, SQL | **No** (context-grounding assets only) |
| `references/project-03-borderless-lakehouse` | …/project-03-borderless-lakehouse | `675b4c2` | BigLake Iceberg REST catalog, Spark ingest, PyIceberg vended-credential reader | PySpark, PyIceberg, SQL | **No** |
| `references/project-04-alloydb-lakehouse-sync` | …/project-04-alloydb-lakehouse-sync | `df400d2` | AlloyDB PG18 `bigquery_fdw` / `alloydb_sync` / `USING iceberg` + agent-ready views and a gated stored function | SQL (PL/pgSQL), psycopg scripts | **No** (but supplies the gated-write function the agent in project-05 calls) |
| `references/project-05-adk-mcp-app` | …/project-05-adk-mcp-app | `d1a7ce8` | **Google ADK multi-agent app + MCP Toolbox for Databases**, Streamlit UI, Cloud Run deploy | Python (ADK), YAML (Toolbox), Docker | **Yes**: the only repo with runnable agent code |
| `references/gcp-agentic-data-skills` | …/gcp-agentic-data-skills | `7d157eb` | Five standalone, portable Agent Skills (`SKILL.md` + scripts + references) + installer | Markdown skills, stdlib Python auditors, bash | Skills (agent instructions), not runtime code |

Projects 01–05 form one tutorial series ("AuraRetail"): each part builds on GCP resources created by the part before it. **Project-05 needs all of Parts 1–4 deployed live** before it runs (`references/project-05-adk-mcp-app/.agents/skills/auraretail-adk-mcp-lab/SKILL.md` Stage 0, "Check prerequisites" item 1).

---

## 2. Dependency manifests

| Repo | Manifest | Declared dependencies (verbatim lower bounds) |
|---|---|---|
| project-01 | `references/project-01-data-science-agent/requirements.txt` | `bigframes>=2.0.0,<3.0.0`, `google-cloud-bigquery>=3.25.0`, `google-cloud-bigquery-storage>=2.26.0`, `db-dtypes`, `pyarrow>=17`, `google-cloud-dataproc>=5.10.0`, `google-cloud-dataproc-spark-connect>=0.6.0`, `pandas`, `numpy<2`, `matplotlib`, `seaborn`, `scikit-learn`, `xgboost` |
| project-02 | `references/project-02-knowledge-catalog-semantics/requirements.txt` | `google-cloud-dataplex>=2.10.0`, `google-cloud-bigquery`, `google-cloud-storage`, `google-auth`, `requests`, `PyYAML`, `pandas` |
| project-03 | `references/project-03-borderless-lakehouse/requirements.txt` | `pyiceberg[pyarrow,gcsfs]>=0.9.0`, `google-auth`, `google-cloud-bigquery`, `google-cloud-storage`, `pandas`, `pyarrow`, `requests`, `matplotlib` |
| project-04 | `references/project-04-alloydb-lakehouse-sync/requirements.txt` | `pyiceberg[pyarrow,gcsfs]>=0.9.0`, `pyarrow`, `google-auth`, `psycopg[binary]>=3.2.0`, `tabulate`, `requests` |
| project-05 | `references/project-05-adk-mcp-app/requirements.txt` | **`google-adk>=1.14.0`**, **`toolbox-adk>=1.4.0`**, **`toolbox-core>=0.5.0`**, `streamlit>=1.41.0`, `plotly`, `pandas`, `PyYAML`, `httpx` |
| project-05 (binary) | `references/project-05-adk-mcp-app/Dockerfile:3,13-15` | MCP Toolbox for Databases binary **v1.19.0** downloaded from `storage.googleapis.com/mcp-toolbox-for-databases/…` |
| skills | none (stdlib-only scripts); `PyYAML` needed only by `skills/gcp-adk-mcp-data-agent/scripts/validate_tools_yaml.py:32-34` | — |

No repo has a `pyproject.toml` or `package.json`. None pin exact versions or ship a lockfile.

**Upstream drift [run]:** project-05 requires `google-adk>=1.14.0`. Installing that today in a scratch venv resolved **google-adk 2.17.1**, a major-version jump. AEGIS must pin its own ADK version and must not assume project-05's code runs unchanged on 2.x.

---

## 3. Per-repository findings

### 3.1 project-05-adk-mcp-app (primary reference)

| Area | Finding | Evidence |
|---|---|---|
| Agent hierarchy | 1 coordinator `LlmAgent` (`auraretail_command_agent`) with 3 specialist `sub_agents`; routing is LLM-driven delegation (`transfer_to_agent`) | `references/project-05-adk-mcp-app/auraretail_agent/agent.py:159-185` [src] |
| Tool scoping | Each specialist gets only its own `ToolboxToolset(server_url, toolset_name)` (least privilege per agent) | `…/auraretail_agent/agent.py:62-77, 100, 125, 156` [src] |
| Import fallback | `toolbox_adk.ToolboxToolset` with fallback to `google.adk.tools.toolbox_toolset.ToolboxToolset` | `…/auraretail_agent/agent.py:20-23` [src]; fallback module confirmed present in ADK 2.17.1 [run] |
| `adk web` compatibility | Package exports `root_agent` | `…/auraretail_agent/__init__.py:7-9` [src] |
| Runner bridge | One daemon thread runs a persistent asyncio loop. Sync callers use `run_coroutine_threadsafe(...).result(timeout)` | `…/auraretail_agent/runtime.py:62-184` [src] |
| Session storage | **`InMemorySessionService`**: conversation state is lost on restart. No checkpointing | `…/auraretail_agent/runtime.py:20, 73` [src] |
| Tool tracing | Walks `Runner.run_async` events, records `get_function_calls()`, and flags writes by hard-coded tool name | `…/auraretail_agent/runtime.py:117-147` (write flag at `:135`) [src] |
| Direct (non-LLM) tool calls | `ToolboxSyncClient(url).load_tool(name)()` for dashboard reads | `…/auraretail_agent/runtime.py:209-243` [src] |
| Declarative tools | Multi-document MCP Toolbox YAML: 4 sources, 12 tools, 4 toolsets | `references/project-05-adk-mcp-app/toolbox/tools.template.yaml` [src]; auditor reported "4 source(s), 12 tool(s), 4 toolset(s) … [PASS]" [run] |
| Read/write split | `alloydb-readonly-source` `readOnly: true` vs `alloydb-action-source` `readOnly: false` | `…/toolbox/tools.template.yaml:32-56` [src] |
| Tool risk annotations | MCP annotations `readOnlyHint` / `idempotentHint` / `destructiveHint` on tools | e.g. `…/toolbox/tools.template.yaml:99-101, 362-365` [src] |
| Single write tool | `alloydb_trigger_vip_reroute` calls the parameterized stored function `public.trigger_vip_priority_reroute($1,$2)`; no free-form SQL exposed | `…/toolbox/tools.template.yaml:352-383` [src] |
| "Confirmation gate" | Enforced by (a) a separate toolset, (b) agent **prompt** rules, and (c) DB function logic. **There is no programmatic human approval step**: no callback and no confirmation API | prompt rules `…/auraretail_agent/agent.py:141-154`; absence verified by reading `agent.py`, `runtime.py`, and grepping `app/command_center.py` [src] |
| Secret handling | Template renderer substitutes `{{…}}` tokens but leaves `${ALLOYDB_PASSWORD}` for Toolbox to expand at runtime | `references/project-05-adk-mcp-app/toolbox/render_tools_yaml.py:36-60` [src] |
| Process model | `entrypoint.sh` renders config, starts Toolbox on `127.0.0.1:5000`, TCP-polls readiness (30 s), then `exec`s Streamlit | `references/project-05-adk-mcp-app/entrypoint.sh:5-42` [src] |
| Model config | `GEMINI_MODEL` default `gemini-3.8-flash`; Vertex via ADC (`GOOGLE_GENAI_USE_VERTEXAI=TRUE`, `GOOGLE_CLOUD_LOCATION=global`) | `…/auraretail_agent/agent.py:47-52`; `…/.env.example:28-31` [src] |
| Offline validation | Stdlib validator: AST parse, YAML schema, `bash -n`, secret/PII regex scan | `references/project-05-adk-mcp-app/tests/validate_project.py:30, 39-201` [src] |

### 3.2 gcp-agentic-data-skills

| Skill | What it contains | Scripts (all default to read-only) | Evidence |
|---|---|---|---|
| `gcp-adk-mcp-data-agent` | ADK + Toolbox guardrails (least-privilege split, `readOnlyHint` rule, zero-secret, persistent-loop pattern, Cloud Run patterns) | `validate_tools_yaml.py` (stdlib + PyYAML static auditor) | `references/gcp-agentic-data-skills/skills/gcp-adk-mcp-data-agent/SKILL.md:10-50`; `…/scripts/validate_tools_yaml.py:42-112` [src][run] |
| `gcp-knowledge-grounding` | Semantic-gap scanning, Dataplex IAM audit, LookupContext / Remote MCP clients, OKF v0.2 | `scan_ungrounded_sql.py` (stdlib), `lookup_context.py` (shells out to `gcloud auth print-access-token`), `inspect_remote_mcp.py` (urllib, `tools/list`), `check_kc_3identity_iam.sh` | `…/skills/gcp-knowledge-grounding/scripts/lookup_context.py:28-29`; `…/inspect_remote_mcp.py:27-46` [src] |
| `gcp-bq-ds-workflow` | Engine routing for BQ / BigFrames / BQML / Spark | `audit_workspace_ds.py` (stdlib static auditor), `check_bq_dsa_prereqs.sh` | `…/skills/gcp-bq-ds-workflow/scripts/audit_workspace_ds.py:1-25` [src] |
| `gcp-biglake-iceberg-ops` | BigLake Iceberg REST catalog ops | `render_spark_iceberg_props.py` (stdlib), `inspect_iceberg_vended.py` (needs pyiceberg + ADC), `provision_or_audit_catalog.sh` (`--mode audit` default, `--mode create` mutates) | `…/scripts/provision_or_audit_catalog.sh:2, 27-28` [src] |
| `gcp-alloydb-iceberg-sync` | AlloyDB PG18 federation / sync SQL | `render_alloydb_sql.py` (stdlib SQL generator), `audit_alloydb_lakehouse.sh` | `…/scripts/render_alloydb_sql.py:1-22` [src] |
| Installer | Copies or symlinks skills to `.agents/`, `.claude/`, `.cursor/`, `.gemini/`, `.codex/` | `references/gcp-agentic-data-skills/install.sh` | [src] |
| Remote MCP config | Streamable-HTTP client config for `https://dataplex.googleapis.com/mcp`, protocol `2026-07-28` | `references/gcp-agentic-data-skills/mcp/dataplex_remote_mcp.example.json` | [src] |
| Self-test | Frontmatter, self-containment, AST, `bash -n`, secret scan | `references/gcp-agentic-data-skills/tests/validate_skills.py:33-42, 222` | [src] |

### 3.3 project-01 to project-04 (data-platform labs)

| Repo | Reusable for AEGIS? | Notable assets | Evidence |
|---|---|---|---|
| project-01 | Data only | Deterministic **stdlib-only** synthetic data generator (`--customers`, `--seed`, `--output-dir`) | `references/project-01-data-science-agent/data/generate_auraretail_data.py:340-350` [src] |
| project-02 | Patterns | OKF v0.2 context bundle (frontmatter-typed markdown: `context-set`, `concept`, guardrails); JSONL eval template (prompt → golden SQL) | `references/project-02-knowledge-catalog-semantics/okf_bundle/agents.md`; `…/okf_bundle/documents/concepts/net-revenue.md`; `…/eval/enrichment_eval_set.template.jsonl` [src] |
| project-03 | Data only | Stdlib synthetic logistics generator | `references/project-03-borderless-lakehouse/data/generate_partner_logistics_data.py:314-324` [src] |
| project-04 | **Pattern** (gated write + audit ledger) | `trigger_vip_priority_reroute()`: look up record → guard → update → insert audit row → return result; `vip_priority_interventions` ledger table; stdlib generator | `references/project-04-alloydb-lakehouse-sync/sql/05_part5_agent_ready_views.sql:62-140`; `…/sql/01_setup_operational_storefront.sql:49-65`; `…/data/generate_storefront_ops_data.py:283-287` [src] |

Each of 01–05 also ships a guided "lab" skill under `.agents/skills/<name>/SKILL.md` that uses stage-by-stage **Yes/No gates** (e.g. `references/project-05-adk-mcp-app/.agents/skills/auraretail-adk-mcp-lab/SKILL.md`, "Strict Facilitation Rules" #1). These are tutoring scripts, not reusable runtime components.

---

## 4. Google Cloud services used

| Service | Used by | Required for project to run? | Cost-bearing infra script |
|---|---|---|---|
| Gemini on Gemini Enterprise Agent Platform (`aiplatform.googleapis.com`) | 05 | Yes (LLM) | — |
| BigQuery / BigQuery ML / BigFrames | 01, 02, 03, 05 | Yes | `project-01…/infra/02_load_bigquery_dataset.sh` |
| Knowledge Catalog / Dataplex (+ hosted Remote MCP) | 02, 05, skills | Yes for 02/05 | `project-02…/infra/02_upload_unstructured_signals.sh`, `…/03_run_profiling_and_dq_scans.sh` |
| BigLake Metastore (Iceberg REST) + GCS | 03, 04, 05 | Yes | `project-03…/infra/02_create_lakehouse_catalog.sh` |
| Managed Spark / Dataproc Serverless | 01, 03 | Yes for 03 | `project-03…/infra/03_run_spark_ingest_and_evolve.sh` |
| AlloyDB for PostgreSQL 18 | 04, 05 | Yes | `project-04…/infra/02_create_alloydb_cluster.sh` (cluster provisioning, ~10–15 min per README) |
| Cloud Run, Cloud Build, Artifact Registry | 05 | Only for deploy | `project-05…/infra/03_deploy_cloud_run.sh` |
| Secret Manager | 05 | Only for deploy | `project-05…/infra/03_deploy_cloud_run.sh:62-78` |
| IAM (service accounts, `--condition=None` bindings) | all | Yes | every `infra/01_*.sh` |

**None of project-02 to project-05 can run locally without live GCP resources.** Only the stdlib generators, static auditors, and validators run offline.

---

## 5. Discrepancies and risks found during verification

| # | Finding | Evidence | AEGIS implication |
|---|---|---|---|
| D1 | README lists `docs/BLOG_POST.md`; the file does not exist | `references/project-05-adk-mcp-app/README.md:45` vs repo tree | Treat README structure sections as unverified |
| D2 | "Confirmation-gated" write has **no programmatic human-in-the-loop** step. It relies on prompt rules and toolset isolation | `…/auraretail_agent/agent.py:141-154` | AEGIS must add real HITL (§ upstream ADK confirmation, see `aegis-architecture.md`) |
| D3 | Ledger described as "immutable", but there is no REVOKE, trigger, or permission enforcing it | comment `references/project-04-alloydb-lakehouse-sync/sql/05_part5_agent_ready_views.sql:10`; DDL `…/01_setup_operational_storefront.sql:49-65`; grep for `REVOKE`/`TRIGGER`/`GRANT` found none | AEGIS audit log must enforce append-only in the store itself |
| D4 | Read-only and action sources use the **same DB user** (`{{ALLOYDB_USER}}`), so separation exists only in Toolbox, not in the database | `references/project-05-adk-mcp-app/toolbox/tools.template.yaml:40, 53` | Defense in depth: separate credentials or connections per risk tier |
| D5 | Stored function does not check `cart_status = 'CHECKOUT_OPEN'`; only the agent prompt requires that check | function `…/sql/05_part5_agent_ready_views.sql:84-97`; prompt `…/agent.py:148-149` | Put preconditions in tool code, not prompts; make sensitive tools idempotent |
| D6 | Session state is in memory only | `…/auraretail_agent/runtime.py:73` | AEGIS needs a persistent session service + checkpoints |
| D7 | Streamlit launched with CORS and XSRF protection disabled | `references/project-05-adk-mcp-app/entrypoint.sh:41-42`; `…/infra/02_run_local.sh:71-72` | Don't copy these flags; AEGIS approval UI must keep CSRF protection |
| D8 | Cloud Run deploy uses `--allow-unauthenticated` (commented as swappable) | `…/infra/03_deploy_cloud_run.sh:97, 103` | Out of MVP scope; flag for any future deploy |
| D9 | Write detection in tracing is a hard-coded tool name | `…/auraretail_agent/runtime.py:135` | AEGIS should derive risk from tool metadata/policy, not names |
| D10 | `google-adk>=1.14.0` floor now resolves to 2.17.1 | `…/requirements.txt:1` [run] | Pin exact versions in AEGIS |
| D11 | 5 repos ship a 649-byte short-form Apache notice ("Copyright 2026 Abirami Sukumaran"). project-05 ships an abridged Apache 2.0 text with **no copyright line** | `references/*/LICENSE` (byte sizes and md5 compared) | See licensing below |

---

## 6. Licensing

| Repo | License file | Form | Copyright line |
|---|---|---|---|
| gcp-agentic-data-skills, project-01 … project-04 | `references/<repo>/LICENSE` (649 bytes, identical md5) | Apache-2.0 short notice pointing to the full license URL | "Copyright 2026 Abirami Sukumaran" |
| project-05-adk-mcp-app | `references/project-05-adk-mcp-app/LICENSE` (5,580 bytes) | Abridged Apache-2.0 terms (sections 1–9, condensed) | None |
| google-adk (upstream, not in references) | wheel METADATA | `License :: OSI Approved :: Apache Software License` [run] | — |

**Practical rule for AEGIS:** Apache-2.0 allows reuse and modification. If AEGIS copies or adapts any non-trivial code from `references/`, it must (1) include the full Apache-2.0 text, (2) keep attribution to the original author, and (3) mark modified files as changed. The recommended plan re-implements patterns rather than copying code, which keeps this obligation small (one `NOTICE` / attribution entry).
