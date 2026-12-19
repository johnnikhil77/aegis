# Hour-0 Spike Findings: google-adk 2.17.1

**Result: 17/17 checks passed. No fallback needed.** Script: `spikes/hour0_adk_spike.py`; rerun by `tests/test_adk_spike.py`.
Environment: Python 3.12.13 (uv), `google-adk==2.17.1`, Windows 11, fully offline (scripted fake model).

## Checks

| Check | Result | How |
|---|---|---|
| (a) Events persist in SQLite | PASS | A new `SqliteSessionService(db_path)` instance reads back all session events |
| (b) Sensitive tool pauses | PASS | `FunctionTool(fn, require_confirmation=True)` emits an `adk_request_confirmation` function call. The invocation's event stream ends and the tool body does not run |
| (c) Approve → resume | PASS | `run_async(invocation_id=<paused>, new_message=FunctionResponse(id=<confirmation fc id>, name="adk_request_confirmation", response={"confirmed": True}))`: tool runs exactly once in the **same** invocation; earlier tools aren't re-run |
| (c) Deny | PASS | `{"confirmed": False}`: tool never runs; the model receives `{"error": "This tool call is rejected."}` |
| (d) Crash → resume | PASS | Child process hard-killed (`os._exit`) on model call #2. A fresh process reads `invocation_id` from the last persisted event, calls `run_async(invocation_id=…)` with no new message, and the run continues to the approval gate without re-running the completed read tool |

## Verified API facts AEGIS will build on

| Fact | Where it matters |
|---|---|
| Resumability is on via `App(..., resumability_config=ResumabilityConfig(is_resumable=True))`; `Runner(app=..., session_service=...)` | `agents.py`, `runner.py` |
| A paused run's resume key is the `(session_id, invocation_id)` pair; both are recoverable from SQLite events | `runs` table stores both; recovery scans `RUNNING` runs |
| The confirmation request carries `originalFunctionCall` and its own function-call id. ADK checks that the confirmed call matches the call in history before running it (`google/adk/flows/llm_flows/tools/_confirmation.py`, `_resolve_confirmation_targets`) | Approval UI shows `originalFunctionCall` args; AEGIS adds its own args-hash binding on top (defense in depth) |
| `require_confirmation` also accepts a callable, `(…) -> bool`; anything other than `True` lets the call through (`google/adk/tools/_confirmation_utils.py`, `apply_confirmation_gate`) | Policy-driven, argument-dependent approval rules |
| A custom model is a `BaseLlm` subclass implementing `generate_content_async`; override `capabilities` to avoid a name-based-detection `FutureWarning` | `models.py` scripted fake for tests |
| A history-driven fake model (next step = f(request contents)) survives process restarts | Deterministic integration tests for resume |
| ADK ships `google/adk/tools/bash_tool.py` | Must be on the forbidden list and checked by the no-shell test (S1) |

## Implications and changes to the plan

1. **Idempotency is mandatory for SENSITIVE tools.** The spike crashed *between* steps. A crash *inside* a tool (side effect committed, response not yet persisted by ADK) would re-run that tool on resume. Every SENSITIVE tool takes an idempotency key (approval id) and records it in the same transaction as its side effect.
2. **SQLite on Windows:** `with sqlite3.connect(...)` commits but does **not** close. Leaked handles lock DB files on Windows. `store.py` must close connections explicitly (`contextlib.closing` or explicit `close()`).
3. A benign log line `Skipping missing token usage metadata …` appears with the fake model. It's harmless; filter it in test logging if noisy.
4. No change to the architecture is needed. Hours 1:00 onward proceed as planned.
