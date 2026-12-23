"""Database roles for PostgreSQL (docs/v2/security-model.md, S5 and S12).

Three group roles without login; give each process's login membership in what it needs:

    CREATE ROLE worker1 LOGIN PASSWORD '...' IN ROLE aegis_worker;

* ``aegis_api``: submit, cancel, decide approvals.
* ``aegis_worker``: claim, renew, fenced writes, tool effects. Cannot decide an approval.
* ``aegis_readonly``: SELECT only.

`aegis serve` runs a worker inside the API process, so its login needs both of the first two.
The roles limit a stolen or misused login. The owner of the tables stays outside them.
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import unquote, urlsplit

API, WORKER, READONLY = "aegis_api", "aegis_worker", "aegis_readonly"

SESSION_TABLES = ("adk_internal_metadata", "app_states", "events", "sessions", "user_states")

#: table -> privileges. Append-only tables get no UPDATE or DELETE, on top of their triggers.
_API_GRANTS = {
    "runs": "INSERT, UPDATE (status, error, result_text, updated_at, finished_at, lease_owner, lease_expires_at, "
            "cancel_requested_at, cancel_requested_by, max_failures)",  # not fence: the API cannot claim
    "approvals": "UPDATE (status, decided_at, decided_by, reason)",
    "audit_log": "INSERT", "audit_anchor": "INSERT",
    "wakeups": "INSERT, UPDATE",
}
_WORKER_GRANTS = {
    "runs": "UPDATE (status, session_id, invocation_id, attempts, error, result_text, updated_at, started_at, "
            "finished_at, lease_owner, lease_expires_at, fence, not_before, failures, failure_kind)",
    "approvals": "INSERT, UPDATE (status, consumed_at)",
    "tool_executions": "INSERT",
    "audit_log": "INSERT", "audit_anchor": "INSERT",
    "wakeups": "INSERT, UPDATE", "rate_buckets": "INSERT, UPDATE", "workers": "INSERT, UPDATE, DELETE",
    "live_checkout_carts": "UPDATE", "cart_notes": "INSERT", "cart_interventions": "INSERT",
    **{t: "INSERT, UPDATE" for t in SESSION_TABLES},
}

# Column privileges cannot say which value may be written, so a trigger does.
_DECISION_GUARD = (
    f"""CREATE OR REPLACE FUNCTION aegis_decision_needs_api() RETURNS trigger LANGUAGE plpgsql AS $aegis$
BEGIN
  IF NOT pg_has_role(current_user, '{API}', 'USAGE')
     AND current_user <> (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = TG_RELID) THEN
    RAISE EXCEPTION USING MESSAGE = 'only members of {API} may decide an approval', ERRCODE = 'insufficient_privilege';
  END IF;
  RETURN NEW;
END $aegis$""",
    """CREATE OR REPLACE TRIGGER approvals_decision_needs_api BEFORE INSERT OR UPDATE ON approvals
FOR EACH ROW WHEN (NEW.status IN ('APPROVED', 'DENIED')) EXECUTE FUNCTION aegis_decision_needs_api()""",
)


def install_roles(store: Any) -> list[str]:
    """Create the roles (if missing) and grant their privileges, in one transaction. Run it as the
    tables' owner with CREATEROLE. Safe to repeat. Returns the role names."""
    with store._raw_write() as conn:
        store._lock(conn, "roles")
        tables = {r[0] for r in conn.execute(
            "SELECT relname FROM pg_class WHERE relnamespace = current_schema()::regnamespace AND relkind IN ('r', 'v')")}
        missing = set(SESSION_TABLES) - tables
        if missing:
            raise ValueError(f"create ADK's session tables first (missing: {', '.join(sorted(missing))})")
        schema = conn.execute("SELECT quote_ident(current_schema())").fetchone()[0]
        for role in (API, WORKER, READONLY):
            if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = ?", (role,)).fetchone() is None:
                conn._run(f"CREATE ROLE {role} NOLOGIN")
            conn._run(f"REVOKE ALL ON ALL TABLES IN SCHEMA {schema} FROM {role}")
            conn._run(f"GRANT USAGE ON SCHEMA {schema} TO {role}")
            conn._run(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role}")
        for role, grants in ((API, _API_GRANTS), (WORKER, _WORKER_GRANTS)):
            conn._run(f"GRANT USAGE ON ALL SEQUENCES IN SCHEMA {schema} TO {role}")  # lastval()
            for table, privileges in grants.items():
                if table in tables:  # a store without the demo schema has no demo tables
                    conn._run(f"GRANT {privileges} ON {table} TO {role}")
        for statement in _DECISION_GUARD:
            conn._run(statement)
    return [API, WORKER, READONLY]


#: Login kind -> the role it gets (``aegis db init --login KIND=ENV_VARIABLE``).
LOGIN_ROLES = {"api": API, "worker": WORKER, "readonly": READONLY}


def install_login(store: Any, kind: str, url: str) -> str:
    """Create or update the login that ``url`` names, with the URL's password, as a member of exactly
    one AEGIS role. Returns its name. The server only receives a SCRAM verifier, so the password
    cannot show up in its logs. Run it as the tables' owner with CREATEROLE."""
    from psycopg import sql

    parts = urlsplit(url)
    name, password = unquote(parts.username or ""), unquote(parts.password or "")
    if not re.fullmatch(r"[a-z][a-z0-9_]{2,62}", name) or name in (API, WORKER, READONLY):
        raise ValueError(f"the {kind} URL needs a login name of its own (lower case letters, digits and _)")
    if len(password) < 16:
        raise ValueError(f"the {kind} URL needs a password of at least 16 characters")
    role = LOGIN_ROLES[kind]
    with store._raw_write() as conn:
        store._lock(conn, "roles")
        if name == conn.execute("SELECT current_user::text").fetchone()[0]:
            raise ValueError(f"the {kind} URL must not use the database owner's login")
        verifier = conn._raw.pgconn.encrypt_password(password.encode(), name.encode(), b"scram-sha-256").decode()
        exists = conn.execute("SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls FROM pg_roles "
                              "WHERE rolname = ?", (name,)).fetchone()
        if exists is not None and exists[0]:
            raise ValueError(f"{name} already exists and has administrator rights: use another name")
        login = sql.Identifier(name)
        # A new role has no special rights. Not repeated in ALTER: only a superuser may even mention
        # NOSUPERUSER there, and Cloud SQL's owner is none.
        conn._run(sql.SQL("{} ROLE {} LOGIN PASSWORD {}").format(
            sql.SQL("ALTER" if exists else "CREATE"), login, sql.Literal(verifier)))
        for other in LOGIN_ROLES.values():
            if other != role and conn.execute("SELECT pg_has_role(?, ?, 'MEMBER')", (name, other)).fetchone()[0]:
                conn._run(sql.SQL("REVOKE {} FROM {}").format(sql.Identifier(other), login))
        conn._run(sql.SQL("GRANT {} TO {}").format(sql.Identifier(role), login))
    return name
