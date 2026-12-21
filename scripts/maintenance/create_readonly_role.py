"""Create the read-only analysis role on the operational database.

Why this exists
---------------
Analysis scripts (formerly ``d4_check_final.py`` and its siblings, removed as
one-off root artifacts) read ``DATABASE_URL`` from ``.env``. That URL holds ``bega_prod_user``, which can write. A reporting
script pointed at a writable account is one typo away from a production write,
and the mistake is invisible: the script succeeds either way.

The boundary has to be the server, not the script. This command provisions a
``LOGIN`` role that owns nothing, has no ``CREATE`` on ``public``, and holds
``SELECT`` on exactly the tables in :data:`READONLY_TABLES`.
``default_transaction_read_only`` is set too, but only as an accident guard --
the role can turn it off, so it is not a privilege boundary.

Where it runs
-------------
``bega_prod_user`` is neither superuser nor ``CREATEROLE`` (measured
2026-10-30 on ``bega_prod``), so it cannot create a role. This command therefore
goes through the ``postgres`` superuser on the local socket of the
``kbo_postgres`` container, the same path ``change_db_password.py`` uses. No
``psql`` install and no separate DBA handoff are needed.

Password handling
-----------------
The password is generated (40 URL-safe characters), never printed, piped to
``psql`` through stdin so it never reaches a process argument list, and stored
in ``D:/server-data/secrets/kbo_readonly.pw`` with the ACL restricted to the
current user. ``READONLY_DB_URL`` is written to ``.env``, which is gitignored.

Usage
-----
    # Inspect: what exists now and the exact SQL that would run. Writes nothing.
    python scripts/maintenance/create_readonly_role.py

    # Provision the role, its grants, and the .env entry, then prove the boundary.
    python scripts/maintenance/create_readonly_role.py --apply

    # Undo (drops the role, removes the .env entry and the stored password).
    python scripts/maintenance/create_readonly_role.py --drop --apply

Exit codes
----------
0  success (or a dry run finished cleanly)
1  a step failed
2  invalid arguments or an unmet precondition
"""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import subprocess
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import quote

import psycopg
from psycopg import errors as pg_errors

if TYPE_CHECKING:
    from collections.abc import Callable

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_ENV_FILE = REPO_ROOT / ".env"
DEFAULT_SECRET_DIR = Path("D:/server-data/secrets")

DEFAULT_CONTAINER = "kbo_postgres"
DEFAULT_DATABASE = "bega_prod"
DEFAULT_HOST = "100.81.73.13"
DEFAULT_PORT = 5432
DEFAULT_ROLE = "kbo_readonly"

# The tables the analysis scripts actually read. Adding one here is the only
# way to widen the grant, which keeps the contract in one place.
READONLY_TABLES: tuple[str, ...] = (
    "game",
    "game_pitching_stats",
    "kbo_seasons",
    "player_season_pitching",
)

ENV_VAR = "READONLY_DB_URL"
DRIVER_SCHEME = "postgresql+psycopg"
KEEPALIVES = "keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5"

CONNECTION_LIMIT = 10
STATEMENT_TIMEOUT = "120s"
IDLE_TIMEOUT = "60s"

# Characters that survive a URL and a libpq keyword string without escaping.
URL_SAFE_ALPHABET = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
SECRET_LENGTH = 40

IDENTIFIER_PATTERN = re.compile(r"^[a-z_][a-z0-9_]*$")

_WRITABLE_TABLES_SQL = (
    "SELECT count(*) FROM pg_tables "
    "WHERE schemaname = 'public' "
    "AND has_table_privilege("
    "current_user, format('%I.%I', schemaname, tablename), "
    "'INSERT,UPDATE,DELETE,TRUNCATE')"
)

_UNGRANTED_TABLE_SQL = (
    "SELECT tablename FROM pg_tables "
    "WHERE schemaname = 'public' "
    "AND NOT has_table_privilege(current_user, format('%I.%I', schemaname, tablename), 'SELECT') "
    "ORDER BY tablename LIMIT 1"
)

# ``{exclusion}`` is filled by :func:`build_excluded_tables_clause`. The query
# must stay parameter-free: psycopg3 treats every ``%`` as a placeholder marker
# once parameters are passed, so ``format('%I.%I', ...)`` and a bound ``%s``
# cannot share one statement.
_EXTRA_GRANTED_TABLE_SQL = (
    "SELECT tablename FROM pg_tables "
    "WHERE schemaname = 'public' "
    "AND has_table_privilege(current_user, format('%I.%I', schemaname, tablename), 'SELECT') "
    "AND {exclusion} "
    "ORDER BY tablename"
)


class StepError(RuntimeError):
    """Raised when a procedural step fails and the run must stop."""


class PreconditionError(StepError):
    """Raised when the environment does not allow the command to run at all."""


def run_command(argv: list[str], *, stdin: str | None = None) -> tuple[int, str, str]:
    """Run a command and capture its output.

    Args:
        argv: Argument vector. Never contains a secret.
        stdin: Optional text piped to the process.

    Returns:
        Tuple of (returncode, stdout, stderr).

    """
    proc = subprocess.run(argv, input=stdin, text=True, capture_output=True, check=False)
    return proc.returncode, proc.stdout, proc.stderr


def container_is_running(container: str) -> bool:
    """Report whether a docker container is currently running."""
    code, out, _ = run_command(["docker", "inspect", "-f", "{{.State.Running}}", container])
    return code == 0 and out.strip() == "true"


def psql(
    container: str,
    *,
    database: str,
    sql: str | None = None,
    stdin: str | None = None,
    user: str = "postgres",
) -> tuple[int, str, str]:
    """Run SQL through ``psql`` inside a container.

    Args:
        container: Container holding the PostgreSQL server.
        database: Database to connect to.
        sql: Statement to execute. Ignored when ``stdin`` is given.
        stdin: Script piped to ``psql``. Used so secrets never reach argv.
        user: Role to authenticate as. The default relies on the local socket.

    Returns:
        Tuple of (returncode, stdout, stderr).

    """
    argv = ["docker", "exec"]
    if stdin is not None:
        argv.append("-i")
    argv += [container, "psql", "-X", "-U", user, "-d", database, "-v", "ON_ERROR_STOP=1", "-A", "-t"]
    if stdin is not None:
        argv += ["-f", "-"]
    else:
        argv += ["-c", sql or "SELECT 1"]
    return run_command(argv, stdin=stdin)


def sql_literal(value: str) -> str:
    """Render a string as a SQL literal, refusing anything that could escape.

    Args:
        value: Value to render.

    Returns:
        Single-quoted literal.

    Raises:
        StepError: If the value contains a quote or a NUL byte.

    """
    if "'" in value or "\x00" in value:
        message = "value contains a quote or NUL byte; refusing to build a literal"
        raise StepError(message)
    return f"'{value}'"


def sql_identifier(value: str, *, what: str) -> str:
    """Render a validated identifier with double quotes.

    Args:
        value: Identifier to validate and render.
        what: Human readable name of the identifier, used in the error.

    Returns:
        Double-quoted identifier.

    Raises:
        StepError: If the value is not a plain lowercase identifier.

    """
    if not IDENTIFIER_PATTERN.match(value):
        message = f"{what} must match {IDENTIFIER_PATTERN.pattern}: {value!r}"
        raise StepError(message)
    return f'"{value}"'


def build_excluded_tables_clause(tables: tuple[str, ...]) -> str:
    """Render a ``NOT IN`` list naming the tables the role is allowed to read.

    The result is embedded in :data:`_EXTRA_GRANTED_TABLE_SQL` and executed
    without parameters. It must therefore contain no ``%`` character: psycopg3
    reads ``%`` as a placeholder marker as soon as a statement is given
    parameters, which is what made the earlier parameterised form fail with
    ``got '%I'``.

    An empty grant list renders ``TRUE`` so the caller still sees every readable
    table rather than a syntax error from ``NOT IN ()``.

    Args:
        tables: Table names the role is expected to read.

    Returns:
        A boolean SQL expression, or ``TRUE`` when nothing is granted.

    """
    if not tables:
        return "TRUE"
    literals = ", ".join(sql_literal(table) for table in tables)
    return f"tablename NOT IN ({literals})"


def generate_secret() -> str:
    """Return a fresh URL-safe random password."""
    return "".join(secrets.choice(URL_SAFE_ALPHABET) for _ in range(SECRET_LENGTH))


def write_secret_file(path: Path, password: str) -> None:
    """Persist a generated password to a file only the current user can read.

    Args:
        path: Destination file.
        password: Plaintext password.

    """
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(password + "\n", encoding="utf-8")
    if os.name == "nt":
        username = os.environ.get("USERNAME", "")
        subprocess.run(
            ["icacls", str(path), "/inheritance:r", "/grant:r", f"{username}:F"],
            capture_output=True,
            text=True,
            check=False,
        )


def build_provision_sql(
    *,
    role: str,
    database: str,
    tables: tuple[str, ...],
    password: str,
    exists: bool,
) -> str:
    """Build the provisioning script.

    Everything runs in one transaction so a failure half way through leaves no
    role behind. ``CREATE``/``ALTER ROLE``/``GRANT`` are all transactional.

    Args:
        role: Quoted role identifier.
        database: Quoted database identifier.
        tables: Tables to grant ``SELECT`` on. Nothing else is granted.
        password: Plaintext password, rendered as a literal.
        exists: When True the role already exists and is reset with ``ALTER``.

    Returns:
        A complete SQL script ending in ``COMMIT``.

    """
    attributes = (
        "LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT "
        f"NOREPLICATION NOBYPASSRLS CONNECTION LIMIT {CONNECTION_LIMIT}"
    )
    statements = ["BEGIN;"]
    if exists:
        statements.append(f"ALTER ROLE {role} WITH {attributes};")
    else:
        statements.append(f"CREATE ROLE {role} {attributes};")
    statements.append(f"ALTER ROLE {role} WITH PASSWORD {sql_literal(password)};")
    statements.append(f"ALTER ROLE {role} SET default_transaction_read_only = on;")
    statements.append(f"ALTER ROLE {role} SET statement_timeout = {sql_literal(STATEMENT_TIMEOUT)};")
    statements.append(f"ALTER ROLE {role} SET idle_in_transaction_session_timeout = {sql_literal(IDLE_TIMEOUT)};")
    statements.append(f"GRANT CONNECT ON DATABASE {database} TO {role};")
    statements.append(f"GRANT USAGE ON SCHEMA public TO {role};")
    select_list = ", ".join(f"public.{table}" for table in tables)
    statements.append(f"GRANT SELECT ON {select_list} TO {role};")
    statements.append("COMMIT;")
    return "\n".join(statements) + "\n"


def build_drop_sql(*, role: str, database: str) -> str:
    """Build the rollback script.

    ``DROP OWNED BY`` runs first because it revokes the grants; ``DROP ROLE``
    alone would fail while the role still holds privileges.

    Args:
        role: Quoted role identifier.
        database: Quoted database identifier.

    Returns:
        A complete SQL script.

    """
    statements = [
        "BEGIN;",
        f"DROP OWNED BY {role};",
        f"DROP ROLE {role};",
        "COMMIT;",
    ]
    return "\n".join(statements) + "\n"


def build_readonly_url(*, role: str, password: str, host: str, port: int, database: str) -> str:
    """Build the application-side connection URL.

    The ``+psycopg`` driver is part of the URL on purpose: ``psql`` cannot parse
    it, while SQLAlchemy cannot use the bare scheme with a declared driver.

    Args:
        role: Role name.
        password: Plaintext password.
        host: Database host.
        port: Database port.
        database: Database name.

    Returns:
        SQLAlchemy URL.

    """
    return f"{DRIVER_SCHEME}://{role}:{quote(password, safe='')}@{host}:{port}/{database}?{KEEPALIVES}"


def upsert_env_value(text: str, key: str, value: str) -> str:
    """Return the env file text with ``key`` set to ``value``.

    An existing assignment is replaced in place so the file keeps its layout.
    A missing key is appended after a blank separator line. Running this twice
    produces the same text, which is what makes re-runs safe.

    Args:
        text: Current env file contents.
        key: Variable name.
        value: Variable value.

    Returns:
        Updated contents ending in a newline.

    """
    prefix = f"{key}="
    lines = text.splitlines()
    output: list[str] = []
    replaced = False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith(prefix) and not stripped.startswith("#"):
            output.append(f"{key}={value}")
            replaced = True
            continue
        output.append(line)
    if not replaced:
        if output and output[-1].strip():
            output.append("")
        output.append(f"{key}={value}")
    return "\n".join(output) + "\n"


def remove_env_value(text: str, key: str) -> str:
    """Return the env file text with every ``key`` assignment removed.

    Args:
        text: Current env file contents.
        key: Variable name.

    Returns:
        Updated contents ending in a newline.

    """
    prefix = f"{key}="
    kept = [
        line for line in text.splitlines() if not (line.strip().startswith(prefix) and not line.strip().startswith("#"))
    ]
    return "\n".join(kept) + "\n"


def write_env_change(env_path: Path, transform: Callable[[str], str]) -> bool:
    """Apply a pure transform to an env file, backing up the original first.

    Args:
        env_path: Env file to rewrite.
        transform: Callable taking and returning file text.

    Returns:
        True when the file changed.

    """
    if not env_path.exists():
        message = f"env file not found: {env_path}"
        raise PreconditionError(message)
    original = env_path.read_text(encoding="utf-8")
    updated = transform(original)
    if updated == original:
        return False
    backup = env_path.with_name(f"{env_path.name}.bak_{time.strftime('%Y%m%d_%H%M%S')}")
    backup.write_text(original, encoding="utf-8")
    env_path.write_text(updated, encoding="utf-8")
    return True


def role_exists(container: str, database: str, role: str) -> bool:
    """Report whether a role is already present.

    Args:
        container: Container holding the PostgreSQL server.
        database: Database to connect to.
        role: Role name.

    Returns:
        True when the role exists.

    Raises:
        PreconditionError: If the probe itself fails.

    """
    code, out, err = psql(
        container,
        database=database,
        sql=f"SELECT 1 FROM pg_roles WHERE rolname = {sql_literal(role)};",
    )
    if code != 0:
        message = f"could not read pg_roles: {(err or out).strip()[:400]}"
        raise PreconditionError(message)
    return out.strip() == "1"


def missing_tables(container: str, database: str, tables: tuple[str, ...]) -> list[str]:
    """Return the requested tables that do not exist in ``public``.

    A ``GRANT`` against a missing relation aborts the whole transaction, so this
    is checked before anything is written.

    Args:
        container: Container holding the PostgreSQL server.
        database: Database to connect to.
        tables: Tables the grant list names.

    Returns:
        Names that are absent.

    Raises:
        PreconditionError: If the probe itself fails.

    """
    wanted = ", ".join(sql_literal(table) for table in tables)
    code, out, err = psql(
        container,
        database=database,
        sql=f"SELECT tablename FROM pg_tables WHERE schemaname = 'public' AND tablename IN ({wanted});",
    )
    if code != 0:
        message = f"could not read pg_tables: {(err or out).strip()[:400]}"
        raise PreconditionError(message)
    present = {line.strip() for line in out.splitlines() if line.strip()}
    return [table for table in tables if table not in present]


def verify_readonly(
    *,
    host: str,
    port: int,
    database: str,
    role: str,
    password: str,
    tables: tuple[str, ...],
) -> list[str]:
    """Connect as the new role over TCP and prove it cannot write.

    The ``default_transaction_read_only`` setting is turned off before the write
    attempt. That is deliberate: it shows the refusal comes from the missing
    grant rather than from the setting, which the role could disable itself.

    Args:
        host: Database host.
        port: Database port.
        database: Database name.
        role: Role to authenticate as.
        password: Role password.
        tables: Tables the role is expected to read.

    Returns:
        Notes describing each passing check.

    Raises:
        StepError: If any check fails.

    """
    conninfo = (
        f"host={host} port={port} dbname={database} user={role} "
        f"password={password} connect_timeout=8 application_name=kbo_readonly_probe"
    )
    notes: list[str] = []
    try:
        with psycopg.connect(conninfo) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                _verify_with_cursor(cur, role=role, tables=tables, notes=notes)
    except psycopg.Error as exc:
        # The conninfo holds the password, so it never appears in the message.
        message = f"verification query failed: {str(exc).replace(password, '***')}"
        raise StepError(message) from exc
    return notes


def _verify_with_cursor(
    cur: psycopg.Cursor,
    *,
    role: str,
    tables: tuple[str, ...],
    notes: list[str],
) -> None:
    """Run every boundary check on an authenticated cursor.

    Args:
        cur: Cursor authenticated as the read-only role.
        role: Role the connection is expected to be.
        tables: Tables the role is expected to read.
        notes: List the passing checks are appended to.

    Raises:
        StepError: If any check fails.

    """
    cur.execute("SELECT current_user")
    connected_as = cur.fetchone()[0]
    if connected_as != role:
        message = f"connected as {connected_as}, expected {role}"
        raise StepError(message)
    notes.append(f"authenticated over TCP as {connected_as}")

    cur.execute("SHOW default_transaction_read_only")
    setting = cur.fetchone()[0]
    if setting != "on":
        message = f"default_transaction_read_only is {setting}, expected on"
        raise StepError(message)
    notes.append("default_transaction_read_only=on")

    cur.execute(_WRITABLE_TABLES_SQL)
    writable = cur.fetchone()[0]
    if writable:
        message = f"the role can write to {writable} table(s) in public"
        raise StepError(message)
    notes.append("0 writable tables in public")

    cur.execute("SET default_transaction_read_only = off")
    cur.execute("BEGIN")
    try:
        cur.execute("DELETE FROM public.kbo_seasons WHERE season_id = -1")
    except pg_errors.InsufficientPrivilege:
        notes.append("DELETE refused even with the read-only setting turned off")
    else:
        message = "the role can DELETE from kbo_seasons; the grant is too wide"
        raise StepError(message)
    finally:
        cur.execute("ROLLBACK")

    cur.execute(_UNGRANTED_TABLE_SQL)
    row = cur.fetchone()
    if row is not None:
        probe_table = row[0]
        try:
            cur.execute(f'SELECT count(*) FROM public."{probe_table}"')
        except pg_errors.InsufficientPrivilege:
            notes.append(f'SELECT refused on ungranted table "{probe_table}"')
        else:
            message = f'the role can SELECT from "{probe_table}", which is outside the grant list'
            raise StepError(message)

    cur.execute(_EXTRA_GRANTED_TABLE_SQL.format(exclusion=build_excluded_tables_clause(tables)))
    extra = [row[0] for row in cur.fetchall()]
    if extra:
        message = (
            f"SELECT is also granted on {extra}; revoke it or add the table to READONLY_TABLES "
            "if the grant is intentional"
        )
        raise StepError(message)
    notes.append(f"SELECT is limited to {len(tables)} table(s)")


def build_parser() -> argparse.ArgumentParser:
    """Build the command line parser."""
    parser = argparse.ArgumentParser(
        description="Create or drop the read-only analysis role on the operational database",
    )
    parser.add_argument("--role", default=DEFAULT_ROLE, help="Read-only role to provision")
    parser.add_argument("--database", default=DEFAULT_DATABASE, help="Database the role reads")
    parser.add_argument("--container", default=DEFAULT_CONTAINER, help="Container holding the PostgreSQL server")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Host used for the post-create login probe")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Port used for the post-create login probe")
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE, help="Env file to update")
    parser.add_argument(
        "--secret-out",
        type=Path,
        default=DEFAULT_SECRET_DIR / f"{DEFAULT_ROLE}.pw",
        help="Where a generated password is stored",
    )
    parser.add_argument("--no-env", action="store_true", help="Do not write READONLY_DB_URL to the env file")
    parser.add_argument("--drop", action="store_true", help="Remove the role, its env entry, and its stored password")
    parser.add_argument("--apply", action="store_true", help="Perform the change. Without it nothing is written.")
    return parser


def _provision(args: argparse.Namespace, *, role_q: str, database_q: str, exists: bool) -> int:
    """Provision the role, prove the boundary, then record the credential.

    The credential is written last on purpose: a role that fails verification
    never becomes the value an analysis script picks up.

    Args:
        args: Parsed command line arguments.
        role_q: Quoted role identifier.
        database_q: Quoted database identifier.
        exists: Whether the role is already present.

    Returns:
        Process exit code.

    """
    plan = {
        "role": args.role,
        "database": args.database,
        "container": args.container,
        "probe": f"{args.host}:{args.port}",
        "tables": list(READONLY_TABLES),
        "role_exists": exists,
        "env_file": str(args.env_file) if not args.no_env else None,
        "env_var": None if args.no_env else ENV_VAR,
        "apply": args.apply,
    }
    print(json.dumps(plan, indent=2, ensure_ascii=False))

    password = generate_secret() if args.apply else "<generated at apply time>"
    sql = build_provision_sql(
        role=role_q,
        database=database_q,
        tables=READONLY_TABLES,
        password=password,
        exists=exists,
    )
    if not args.apply:
        print(sql)
        print("dry run: nothing was changed (pass --apply to execute)")
        return 0

    code, out, err = psql(args.container, database=args.database, stdin=sql)
    if code != 0:
        message = f"provisioning failed: {(err or out).strip()[:600]}"
        raise StepError(message)
    print(f"OK: role {args.role} provisioned with SELECT on {len(READONLY_TABLES)} table(s)")

    notes = verify_readonly(
        host=args.host,
        port=args.port,
        database=args.database,
        role=args.role,
        password=password,
        tables=READONLY_TABLES,
    )
    for note in notes:
        print(f"OK: {note}")

    write_secret_file(args.secret_out, password)
    print(f"OK: password stored at {args.secret_out} (not printed)")

    if not args.no_env:
        url = build_readonly_url(
            role=args.role,
            password=password,
            host=args.host,
            port=args.port,
            database=args.database,
        )
        if write_env_change(args.env_file, lambda text: upsert_env_value(text, ENV_VAR, url)):
            print(f"OK: {ENV_VAR} written to {args.env_file}")
        else:
            print(f"OK: {ENV_VAR} in {args.env_file} was already current")

    print()
    print("NEXT: running containers only see the new variable when they are recreated:")
    print("  docker compose -f docker-compose.prod.yml up -d --no-deps --no-build scheduler")
    print("  (docker compose restart is not enough: env_file is read at container creation)")
    return 0


def _drop(args: argparse.Namespace, *, role_q: str, database_q: str, exists: bool) -> int:
    """Remove the role and every local trace of its credential.

    Args:
        args: Parsed command line arguments.
        role_q: Quoted role identifier.
        database_q: Quoted database identifier.
        exists: Whether the role is currently present.

    Returns:
        Process exit code.

    """
    sql = build_drop_sql(role=role_q, database=database_q)
    if not args.apply:
        if exists:
            print(sql)
        else:
            print(f"role {args.role} does not exist; nothing to drop")
        print("dry run: nothing was changed (pass --apply to execute)")
        return 0

    if exists:
        code, out, err = psql(args.container, database=args.database, stdin=sql)
        if code != 0:
            message = f"drop failed: {(err or out).strip()[:600]}"
            raise StepError(message)
        print(f"OK: role {args.role} dropped")
    else:
        print(f"OK: role {args.role} was already absent")

    if not args.no_env and write_env_change(args.env_file, lambda text: remove_env_value(text, ENV_VAR)):
        print(f"OK: {ENV_VAR} removed from {args.env_file}")

    if args.secret_out.exists():
        args.secret_out.unlink()
        print(f"OK: removed {args.secret_out}")
    return 0


def _preflight(args: argparse.Namespace) -> tuple[str, str, bool]:
    """Check every precondition and return the quoted identifiers.

    Args:
        args: Parsed command line arguments.

    Returns:
        Tuple of (quoted role, quoted database, role already exists).

    Raises:
        PreconditionError: If the container is down or a granted table is absent.

    """
    role_q = sql_identifier(args.role, what="role")
    database_q = sql_identifier(args.database, what="database")

    if not container_is_running(args.container):
        message = f"container {args.container} is not running"
        raise PreconditionError(message)

    absent = missing_tables(args.container, args.database, READONLY_TABLES)
    if absent:
        message = f"tables not found in {args.database}.public: {absent}"
        raise PreconditionError(message)

    return role_q, database_q, role_exists(args.container, args.database, args.role)


def main(argv: list[str] | None = None) -> int:
    """Run the provisioning or drop command.

    Args:
        argv: Optional argument vector.

    Returns:
        Process exit code.

    """
    args = build_parser().parse_args(argv)

    try:
        role_q, database_q, exists = _preflight(args)
        if args.drop:
            return _drop(args, role_q=role_q, database_q=database_q, exists=exists)
        return _provision(args, role_q=role_q, database_q=database_q, exists=exists)
    except PreconditionError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 2
    except StepError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
