"""Structured operational log: one JSON object per line in var/logs/aegis.jsonl.

This is for operators (what ran, how long, what timed out). The security record
is the hash-chained audit_log table in var/aegis.db; this file can be rotated or
deleted freely. Every line passes through ``secret_scan.redact``.
"""

from __future__ import annotations

import json
import logging
import logging.handlers
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from aegis.secret_scan import redact

EVENT_LOGGER = "aegis.events"
_HANDLER_NAME = "aegis-jsonl"


class JsonlFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        obj: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        fields = getattr(record, "aegis", None)
        if isinstance(fields, dict):
            obj.update({k: v for k, v in fields.items() if k not in obj})
        if record.exc_info and record.exc_info[0] is not None:
            obj["exc_type"] = record.exc_info[0].__name__
            obj["exc"] = self.formatException(record.exc_info)
        return redact(json.dumps(obj, default=str, ensure_ascii=False))


def configure_jsonl_logging(var_dir: Path | str, *, max_bytes: int = 5 * 1024 * 1024, backups: int = 3) -> Path:
    """Attach (once) a rotating JSONL handler for the ``aegis`` logger tree. Returns the log path."""
    path = Path(var_dir) / "logs" / "aegis.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("aegis")
    for h in list(logger.handlers):
        if h.get_name() == _HANDLER_NAME:
            logger.removeHandler(h)
            h.close()
    handler = logging.handlers.RotatingFileHandler(path, maxBytes=max_bytes, backupCount=backups, encoding="utf-8")
    handler.set_name(_HANDLER_NAME)
    handler.setFormatter(JsonlFormatter())
    handler.setLevel(logging.INFO)
    logger.addHandler(handler)
    if logger.level == logging.NOTSET or logger.level > logging.INFO:
        logger.setLevel(logging.INFO)
    return path


#: ``AEGIS_LOG_FORMAT=cloud``: every log line, from any library, is one JSON object on stderr, which
#: Google Cloud Logging reads (https://docs.cloud.google.com/logging/docs/structured-logging).
CLOUD_FORMAT = "cloud"


class CloudFormatter(JsonlFormatter):
    RENAMED = {"ts": "time", "level": "severity", "msg": "message"}

    def format(self, record: logging.LogRecord) -> str:
        obj = json.loads(super().format(record))
        return json.dumps({self.RENAMED.get(k, k): v for k, v in obj.items()}, ensure_ascii=False)


def configure_cloud_logging() -> None:
    """Containers have no lasting disk, so nothing goes to a file. Replaces the root handlers."""
    handler = logging.StreamHandler()
    handler.setFormatter(CloudFormatter())
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    root.addHandler(handler)
    root.setLevel(logging.WARNING)
    logging.getLogger("aegis").setLevel(logging.INFO)


def close_jsonl_logging() -> None:
    logger = logging.getLogger("aegis")
    for h in list(logger.handlers):
        if h.get_name() == _HANDLER_NAME:
            logger.removeHandler(h)
            h.close()


def log_event(event: str, level: int = logging.INFO, **fields: Any) -> None:
    """Emit one structured event, e.g. ``log_event("run.finished", run_id=..., status=...)``."""
    logging.getLogger(EVENT_LOGGER).log(level, event, extra={"aegis": {"event": event, **fields}})
