"""PostgreSQL for the v2 suite. Each test's data folder gets its own database.

Set AEGIS_TEST_PG_URL to a login that may create databases, on a server used only for tests:

    docker run -d --name aegis-pg-test -e POSTGRES_PASSWORD=... -p 127.0.0.1:55432:5432 postgres:17-alpine
    AEGIS_TEST_PG_URL=postgresql://postgres:...@127.0.0.1:55432/postgres

Every v2 test then runs twice, on SQLite and on PostgreSQL (conftest.py). Only databases named
``aegis_test_*``, created here, are ever dropped.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from aegis.distributed.store import DistributedStore

ADMIN_URL = os.environ.get("AEGIS_TEST_PG_URL") or None

_active = False                        # the current test runs on PostgreSQL
_databases: dict[str, str] = {}        # str(database path) or a store's printable path -> URL
_opened: list[Any] = []                # stores and session services to close


def active() -> bool:
    return _active


def admin_execute(sql: str) -> None:
    import psycopg

    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        conn.execute(sql)


def start() -> None:
    global _active
    _active = True


def stop() -> None:
    global _active
    _active = False
    for thing in _opened:
        out = thing.close()
        if asyncio.iscoroutine(out):
            asyncio.run(out)
    _opened.clear()
    for url in {u for u in _databases.values()}:
        admin_execute(f"DROP DATABASE IF EXISTS {url.rsplit('/', 1)[1]} WITH (FORCE)")
    _databases.clear()


def url_for(path: Path | str) -> str:
    """The database standing in for the SQLite file ``path``; created on first use."""
    key = str(path)
    if key not in _databases:
        name = "aegis_test_" + hashlib.sha256(f"{os.getpid()}:{key}".encode()).hexdigest()[:16]
        admin_execute(f"CREATE DATABASE {name}")
        _databases[key] = f"{ADMIN_URL.rsplit('/', 1)[0]}/{name}"
    return _databases[key]


def make_store(path: Path | str, **kwargs: Any) -> DistributedStore:
    """DistributedStore(path), or a PostgresStore on that path's database."""
    if not _active:
        return DistributedStore(path, **kwargs)
    from aegis.distributed.pgstore import PostgresStore

    url = url_for(path)
    store = PostgresStore(url, **kwargs)
    _databases[str(store.path)] = url
    _opened.append(store)
    return store


def make_sessions(var: Path, store: DistributedStore) -> Any:
    from aegis.distributed.backend import open_sessions

    service = open_sessions(var, store)
    if _active:
        _opened.append(service)
    return service


def child_env(path: Path | str) -> dict[str, str]:
    """Environment that points a child process at the same database."""
    return {"AEGIS_DATABASE_URL": url_for(path)} if _active else {}


@contextmanager
def cli_env(path: Path | str) -> Iterator[None]:
    """In-process `aegis` commands inside this block use the database of ``path``."""
    with pytest.MonkeyPatch.context() as mp:
        for key, value in child_env(path).items():
            mp.setenv(key, value)
        yield


def connect(db: Path | str) -> Any:
    """A raw autocommit connection to a store's database, as someone with write access would have."""
    if not _active:
        conn = sqlite3.connect(db, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn
    from aegis.distributed.pgsql import ConnectionPool

    return ConnectionPool(url_for(db), max_idle=0).take(writable=True)


def drop_audit_triggers(conn: Any) -> None:
    if not _active:
        for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger' AND "
                                    "(tbl_name = 'audit_log' OR tbl_name = 'audit_anchor')").fetchall():
            conn.execute(f"DROP TRIGGER {name}")
        return
    conn.execute("SET session_replication_role = replica")  # and no foreign keys, as on a raw SQLite connection
    for name, table in conn.execute("SELECT tgname, tgrelid::regclass::text FROM pg_trigger WHERE NOT tgisinternal "
                                    "AND tgrelid IN ('audit_log'::regclass, 'audit_anchor'::regclass)").fetchall():
        conn.execute(f"DROP TRIGGER {name} ON {table}")
