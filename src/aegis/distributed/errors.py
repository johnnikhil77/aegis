"""Which failures of a run are worth retrying (docs/v2/task-state-machine.md §3.1).

* **Retryable** (counted, then retried after backoff; FAILED with ATTEMPTS_EXHAUSTED once the
  budget is spent): the model is rate-limited or overloaded *after* the client's own retries
  (429 except per-day quota, 500/502/503/504), ADK's ``StaleSessionError``, a transient store
  error (``sqlite3.OperationalError``: locked, busy, I/O), connection and timeout errors.
* **Non-retryable** (FAILED with ``failure_kind = NON_RETRYABLE`` at once): everything else,
  including configuration, policy and schema errors, other model errors (400, 403, ...) and
  programming errors. Retrying them would only spend the budget on the same failure.

ADK reports an exception from a plugin (AEGIS's audit plugin writes to the database) as a plain
``RuntimeError`` raised *from* it. Such an error is judged by its cause.

Policy denials and tool precondition failures never get here: v1 returns them to the model.
"""

from __future__ import annotations

import sqlite3

FAILURE_NON_RETRYABLE = "NON_RETRYABLE"
RETRYABLE_HTTP = frozenset({429, 500, 502, 503, 504})


def root_error(exc: BaseException | None) -> BaseException | None:
    """What a plain ``RuntimeError(...) from cause`` was raised from; any other error as it is."""
    for _ in range(10):
        if type(exc) is not RuntimeError or exc.__cause__ is None:
            break
        exc = exc.__cause__
    return exc


def is_retryable(exc: BaseException | None) -> bool:
    exc = root_error(exc)
    if exc is None:
        return False
    from aegis.distributed.store import LeaseLost

    if isinstance(exc, LeaseLost):  # not a failure of the run: the run belongs to someone else now
        return False
    try:
        from google.genai.errors import APIError

        from aegis.live_model import is_daily_quota

        if isinstance(exc, APIError):
            return exc.code in RETRYABLE_HTTP and not is_daily_quota(exc)
    except ImportError:  # pragma: no cover
        pass
    from google.adk.errors import StaleSessionError

    if isinstance(exc, StaleSessionError):
        return True
    if isinstance(exc, sqlite3.OperationalError):
        return True
    return isinstance(exc, (ConnectionError, TimeoutError))
