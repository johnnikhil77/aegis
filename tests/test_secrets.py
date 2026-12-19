"""S7: no secrets in the repo, the database, the audit log, or the JSONL log."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from google.adk.models.base_llm import BaseLlm

from aegis.logs import close_jsonl_logging, configure_jsonl_logging
from aegis.secret_scan import ALLOW_MARKER, redact, scan_text, scan_tree
from aegis.store import RunStatus
from harness import Harness

ROOT = Path(__file__).resolve().parent.parent
# Built at runtime so this file itself contains no secret-looking literal.
FAKE_GOOGLE_KEY = "AIza" + "Sy" + "Q" * 33
FAKE_SAMPLES = {
    "Google API key": f"key = {FAKE_GOOGLE_KEY}",
    "private key block": "-----BEGIN " + "RSA PRIVATE KEY-----",
    "AWS access key id": "AKIA" + "ABCDEFGHIJKLMNOP",
    "GitHub token": "ghp_" + "a" * 36,
    "Google OAuth access token": "ya29." + "b" * 30,
    "hard-coded credential": 'api_key = "' + "z" * 24 + '"',
    "bearer token": "Authorization: Bearer " + "c" * 30,
}


def test_repository_contains_no_secrets() -> None:
    findings, scanned = scan_tree(ROOT)
    assert scanned > 40  # really walked the project
    assert findings == [], "\n".join(map(str, findings))


def test_references_and_env_files_are_excluded(tmp_path: Path) -> None:
    (tmp_path / "references").mkdir()
    (tmp_path / "references" / "x.py").write_text(FAKE_SAMPLES["Google API key"], encoding="utf-8")
    (tmp_path / ".env").write_text(f"GOOGLE_API_KEY={FAKE_GOOGLE_KEY}", encoding="utf-8")
    (tmp_path / ".env.example").write_text(f"GOOGLE_API_KEY={FAKE_GOOGLE_KEY}", encoding="utf-8")
    findings, _ = scan_tree(tmp_path)
    assert [f.path for f in findings] == [".env.example"]  # the template is checked; .env (gitignored) is not


@pytest.mark.parametrize("kind, sample", list(FAKE_SAMPLES.items()))
def test_scanner_detects(kind: str, sample: str) -> None:
    [finding] = scan_text(sample, "f.py")
    assert finding.kind == kind
    assert sample not in str(finding)  # findings never echo the secret
    assert scan_text(f"{sample}  # {ALLOW_MARKER}") == []


def test_scanner_ignores_ordinary_code() -> None:
    text = 'token_count = len(tokens)\npassword_field = "password"\nkey = os.environ["GOOGLE_API_KEY"]\n'
    assert scan_text(text) == []


def test_redact_env_values_and_patterns() -> None:
    env = {"GOOGLE_API_KEY": "my-very-private-value"}
    out = redact(f"failed with my-very-private-value and {FAKE_GOOGLE_KEY}", env)
    assert "my-very-private-value" not in out and FAKE_GOOGLE_KEY not in out
    assert "[REDACTED:GOOGLE_API_KEY]" in out and "[REDACTED:Google API key]" in out
    assert redact("short", {"GOOGLE_API_KEY": "abc"}) == "short"  # tiny values aren't blanket-replaced


def test_gitignore_keeps_secrets_out() -> None:
    lines = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    for needed in (".env", "*.key", "*.pem", "var/", "references/"):
        assert needed in lines, needed
    example = (ROOT / ".env.example").read_text(encoding="utf-8")
    assert "GOOGLE_API_KEY=\n" in example  # template ships empty


class LeakyFailingLlm(BaseLlm):
    """A model client whose error message includes the API key (as some HTTP errors do)."""

    model: str = "leaky"

    async def generate_content_async(self, llm_request, stream: bool = False):
        raise RuntimeError(f"401 Unauthorized for https://api.example/v1?key={FAKE_GOOGLE_KEY}")
        yield  # pragma: no cover


async def test_secret_in_model_error_never_persisted(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("GOOGLE_API_KEY", FAKE_GOOGLE_KEY)
    log_path = configure_jsonl_logging(tmp_path)
    try:
        h = Harness(tmp_path, {}, model=lambda name: LeakyFailingLlm())
        run = h.rt.submit("anything")
        done = await h.rt.advance(run.run_id)
    finally:
        close_jsonl_logging()

    assert done.status is RunStatus.FAILED and "401 Unauthorized" in done.error
    assert FAKE_GOOGLE_KEY not in done.error and "[REDACTED" in done.error
    audit_text = json.dumps([e.detail for e in h.store.list_audit()], default=str)
    assert FAKE_GOOGLE_KEY not in audit_text
    log_text = log_path.read_text(encoding="utf-8")
    assert "run.finished" in log_text and FAKE_GOOGLE_KEY not in log_text
    for line in log_text.splitlines():
        json.loads(line)  # every line is valid JSON
    for db in ("aegis.db", "aegis.db-wal"):
        p = tmp_path / db
        if p.exists():
            assert FAKE_GOOGLE_KEY.encode() not in p.read_bytes(), db


def test_jsonl_formatter_redacts_on_its_own(tmp_path: Path) -> None:
    """Defence in depth: even a log call that forgets to redact can't leak a key."""
    import logging

    path = configure_jsonl_logging(tmp_path)
    try:
        logging.getLogger("aegis.test").warning("upstream said: %s", f"bad key {FAKE_GOOGLE_KEY}")
        from aegis.logs import log_event

        log_event("probe", detail=f"token={FAKE_GOOGLE_KEY}")
    finally:
        close_jsonl_logging()
    text = path.read_text(encoding="utf-8")
    assert FAKE_GOOGLE_KEY not in text and text.count("[REDACTED:Google API key]") == 2
    assert [json.loads(x)["msg"] for x in text.splitlines()][1] == "probe"
