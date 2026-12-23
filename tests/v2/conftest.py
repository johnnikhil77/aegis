"""v2 tests reuse the v1 test harness (tests/harness.py) without modifying it, and run on every
available backend: SQLite, and PostgreSQL when AEGIS_TEST_PG_URL is set (see pgtest.py)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_TESTS = Path(__file__).resolve().parent.parent
if str(_TESTS) not in sys.path:
    sys.path.insert(0, str(_TESTS))

import pgtest  # noqa: E402 - needs the path above


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "sqlite_only(reason): about SQLite files or v1 databases, which "
                                       "PostgreSQL does not have")
    config.addinivalue_line("markers", "postgres_only: about PostgreSQL itself")


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    sqlite_only = any(metafunc.definition.iter_markers("sqlite_only"))
    postgres_only = any(metafunc.definition.iter_markers("postgres_only"))
    backends = [] if postgres_only else ["sqlite"]
    if postgres_only or (not sqlite_only and pgtest.ADMIN_URL):
        backends.append("postgres")
    metafunc.parametrize("_backend", backends, indirect=True, ids=backends)


@pytest.fixture(autouse=True)
def _backend(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("AEGIS_DATABASE_URL", raising=False)
    monkeypatch.delenv("AEGIS_DATABASE_READ_URL", raising=False)
    for name in ("AEGIS_PUBSUB_TOPIC", "AEGIS_PUBSUB_SUBSCRIPTION", "PUBSUB_EMULATOR_HOST", "AEGIS_CLOUD_PROJECT",
                 "AEGIS_LOG_FORMAT", "AEGIS_IAP_AUDIENCE", "AEGIS_APPROVERS", "AEGIS_SELF_APPROVAL"):
        monkeypatch.delenv(name, raising=False)
    if request.param == "sqlite":
        yield "sqlite"
        return
    if not pgtest.ADMIN_URL:
        pytest.skip("AEGIS_TEST_PG_URL is not set")
    pgtest.start()
    try:
        yield "postgres"
    finally:
        pgtest.stop()
