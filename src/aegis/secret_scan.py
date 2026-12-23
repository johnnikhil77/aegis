"""Secret detection and redaction (security invariant S7: no secrets in the repo, logs or audit).

* ``scan_tree(root)``: find credential-looking strings in project files (used by
  tests/test_secrets.py; pattern idea from
  references/project-05-adk-mcp-app/tests/validate_project.py:183-201).
* ``redact(text)``: replace credential-looking strings and the values of known
  secret environment variables before text is logged or stored.

A line may opt out with the marker ``aegis: allow-secret-pattern`` (for test
fixtures that must contain a fake key); every opt-out is visible in review.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlsplit

ALLOW_MARKER = "aegis: allow-secret-pattern"

PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("Google API key", re.compile(r"AIza[0-9A-Za-z_\-]{35}")),
    ("private key block", re.compile(r"-----BEGIN (?:RSA |EC |DSA |OPENSSH |ENCRYPTED )?PRIVATE KEY-----")),
    ("service account key JSON", re.compile(r'"private_key_id"\s*:\s*"[0-9a-f]{20,}"')),
    ("Google OAuth refresh token", re.compile(r"\b1//0[0-9A-Za-z_\-]{40,}")),
    ("Google OAuth access token", re.compile(r"\bya29\.[0-9A-Za-z_\-]{20,}")),
    ("AWS access key id", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("GitHub token", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{36,}\b")),
    ("Slack token", re.compile(r"\bxox[abposr]-[0-9A-Za-z\-]{10,}")),
    ("Anthropic/OpenAI-style key", re.compile(r"\bsk-(?:ant-)?[A-Za-z0-9_\-]{32,}")),
    ("bearer token", re.compile(r"(?i)\bbearer\s+[A-Za-z0-9_\-\.=]{24,}")),
    ("hard-coded credential", re.compile(
        r"""(?ix)\b(?:api[_-]?key|secret|token|passw(?:or)?d|client[_-]?secret)\b["']?\s*[:=]\s*["'][^"'\s]{16,}["']""")),
]

SECRET_ENV_VARS = ("GOOGLE_API_KEY", "GEMINI_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS_JSON",
                   "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GITHUB_TOKEN")

#: Database URLs: their password is masked, in the form it has in the URL and decoded.
SECRET_URL_VARS = ("AEGIS_DATABASE_URL", "AEGIS_DATABASE_READ_URL", "AEGIS_API_DATABASE_URL",
                   "AEGIS_WORKER_DATABASE_URL", "AEGIS_READONLY_DATABASE_URL")

SKIP_DIRS = {"references", ".venv", "venv", "var", ".git", "__pycache__", ".pytest_cache", ".ruff_cache",
             ".mypy_cache", "node_modules", "dist", "build", ".adk", ".idea", ".vscode"}
SKIP_SUFFIXES = {".png", ".jpg", ".jpeg", ".gif", ".ico", ".pdf", ".db", ".sqlite", ".zip", ".gz", ".whl",
                 ".pyc", ".lock"}


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    kind: str

    def __str__(self) -> str:  # never print the matched value itself
        return f"{self.path}:{self.line}: {self.kind}"


def _is_env_file(name: str) -> bool:
    return (name == ".env" or name.startswith(".env.")) and name != ".env.example"


def iter_project_files(root: Path):
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS and not d.endswith(".egg-info"))
        for name in sorted(filenames):
            p = Path(dirpath) / name
            if _is_env_file(name) or p.suffix.lower() in SKIP_SUFFIXES:
                continue  # .env is gitignored and is where keys belong
            yield p


def scan_text(text: str, path: str = "<text>") -> list[Finding]:
    findings = []
    for n, line in enumerate(text.splitlines(), 1):
        if ALLOW_MARKER in line:
            continue
        for kind, pat in PATTERNS:
            if pat.search(line):
                findings.append(Finding(path, n, kind))
    return findings


def scan_tree(root: Path | str) -> tuple[list[Finding], int]:
    """Return (findings, files_scanned)."""
    root = Path(root)
    findings: list[Finding] = []
    scanned = 0
    for p in iter_project_files(root):
        try:
            data = p.read_bytes()
        except OSError:
            continue
        if b"\x00" in data[:4096]:
            continue
        scanned += 1
        findings.extend(scan_text(data.decode("utf-8", errors="ignore"), str(p.relative_to(root))))
    return findings, scanned


def _url_passwords(url: str) -> list[str]:
    try:
        password = urlsplit(url).password or ""
    except ValueError:
        return []
    return [p for p in {password, unquote(password)} if len(p) >= 8]


def redact(text: str, env: dict[str, str] | None = None) -> str:
    """Mask secret values (known env vars, then pattern matches)."""
    if not text:
        return text
    env = dict(os.environ) if env is None else env
    for var in SECRET_ENV_VARS:
        value = env.get(var)
        if value and len(value) >= 8:
            text = text.replace(value, f"[REDACTED:{var}]")
    for var in SECRET_URL_VARS:
        if url := env.get(var):
            for value in _url_passwords(url):
                text = text.replace(value, f"[REDACTED:{var}]")
    for kind, pat in PATTERNS:
        text = pat.sub(f"[REDACTED:{kind}]", text)
    return text
