"""Run a psql script or statement as the read-only analysis role.

Why this exists
---------------
The operational database is only reachable with a password, ``psql`` is not
installed on this host, and ``READONLY_DB_URL`` lives in ``.env`` rather than in
a shell variable. Pasting a Linux recipe like::

    psql "$READONLY_DB_URL" -v season_year=2026 -f query.sql

therefore cannot work here: there is no shell variable to expand and no client
to run. This command supplies both halves without ever printing the password.

Two separate questions, answered separately
-------------------------------------------
"Can the credential log in" and "can the role write" are different claims and
this command refuses to conflate them:

1. **Credential** -- a real TCP login with the URL from ``.env``, through
   ``psycopg``. This is the same path the application takes, so a wrong
   password fails here.
2. **Privilege** -- the query itself runs through ``psql`` inside the
   ``kbo_postgres`` container, where ``pg_hba.conf`` grants ``trust`` on
   ``127.0.0.1``. That is deliberate: it keeps the secret out of every process
   argument list. The trade-off is that this second step would still succeed
   with a wrong password, which is exactly why step 1 runs first and aborts.

Why ``docker cp`` instead of piping the file
--------------------------------------------
PowerShell re-encodes text it pipes into a native command, so a Korean team
name in a ``.sql`` file can arrive as mojibake. ``docker cp`` moves the bytes
unchanged and ``psql -f`` reads them as UTF-8.

Usage
-----
    # Prove the credential and the grant, in the shape the runbook asks for.
    python scripts/maintenance/run_readonly_sql.py --check

    # One statement.
    python scripts/maintenance/run_readonly_sql.py -c "SELECT count(*) FROM game"

    # A psql script with :variables, exactly as psql would run it.
    python scripts/maintenance/run_readonly_sql.py -f query.sql -v season_year=2026 -v team_code=KIA

Exit codes
----------
0  success
1  the query failed
2  a precondition was not met (no URL, wrong role, bad arguments)
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

import psycopg
from sqlalchemy.engine import make_url

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_ENV_FILE = REPO_ROOT / ".env"
DEFAULT_CONTAINER = "kbo_postgres"

ENV_VAR = "READONLY_DB_URL"
EXPECTED_ROLE = "kbo_readonly"

# Inside the container, not on this host. The name is fixed so a crashed run
# cannot accumulate scratch files that a later run would silently reuse.
CONTAINER_SQL_PATH = "/tmp/kbo_readonly_query.sql"  # noqa: S108


class PreconditionError(RuntimeError):
    """Raised when the command cannot run at all."""


def read_env_value(text: str, key: str) -> str | None:
    """Return the value assigned to ``key`` in an env file, or None.

    Commented lines are ignored so a documented example cannot be mistaken for
    the live value.

    Args:
        text: Contents of the env file.
        key: Variable name to look up.

    Returns:
        The trimmed value, or None when the key is absent.

    """
    prefix = f"{key}="
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("#"):
            continue
        if stripped.startswith(prefix):
            return stripped[len(prefix) :].strip()
    return None


def conninfo_from_url(url: str) -> str:
    """Render a SQLAlchemy URL as a libpq connection string.

    ``make_url`` is used rather than string splitting so a percent-encoded
    password is decoded exactly once.

    Args:
        url: SQLAlchemy URL such as ``postgresql+psycopg://u:p@h:5432/d``.

    Returns:
        A ``key=value`` connection string.

    Raises:
        PreconditionError: If the URL has no host or no username.

    """
    parsed = make_url(url)
    if not parsed.host or not parsed.username:
        message = f"{ENV_VAR} is not a usable connection URL (host/user missing)"
        raise PreconditionError(message)
    return (
        f"host={parsed.host} port={parsed.port or 5432} dbname={parsed.database} "
        f"user={parsed.username} password={parsed.password or ''} "
        "connect_timeout=8 application_name=kbo_readonly_check"
    )


def build_psql_argv(
    *,
    container: str,
    database: str,
    role: str,
    sql_path: str,
    variables: list[str],
    unaligned: bool,
    tuples_only: bool,
) -> list[str]:
    """Build the ``psql`` invocation that runs inside the container.

    The connection uses ``127.0.0.1`` so it matches the container's ``trust``
    line; no password enters this argument vector.

    Args:
        container: Container holding the PostgreSQL server.
        database: Database to connect to.
        role: Role to run as.
        sql_path: Path to the script inside the container.
        variables: ``key=value`` pairs forwarded with ``-v``.
        unaligned: Pass ``-A`` for ``|`` separators.
        tuples_only: Pass ``-t`` to drop headers and footers.

    Returns:
        Argument vector for ``docker exec``.

    """
    argv = [
        "docker",
        "exec",
        container,
        "psql",
        "-X",
        "-h",
        "127.0.0.1",
        "-U",
        role,
        "-d",
        database,
        "-v",
        "ON_ERROR_STOP=1",
    ]
    for variable in variables:
        argv += ["-v", variable]
    if unaligned:
        argv.append("-A")
    if tuples_only:
        argv.append("-t")
    argv += ["-f", sql_path]
    return argv


def verify_credential(url: str) -> tuple[str, bool, bool]:
    """Log in over TCP with the configured URL and report the role's standing.

    Args:
        url: SQLAlchemy URL holding the read-only credential.

    Returns:
        Tuple of (current_user, is_superuser, can_insert_on_game_pitching_stats).

    Raises:
        PreconditionError: If the login fails or the wrong role answered.

    """
    password = make_url(url).password
    conninfo = conninfo_from_url(url)
    check = (
        "SELECT current_user, "
        "(SELECT rolsuper FROM pg_roles WHERE rolname = current_user), "
        "has_table_privilege(current_user, 'game_pitching_stats', 'INSERT')"
    )
    try:
        with psycopg.connect(conninfo) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(check)
                row = cur.fetchone()
    except psycopg.Error as exc:
        # A driver that echoes its connection string would echo the password too.
        message = f"could not log in as the read-only role: {redact_secret(str(exc), password)}"
        raise PreconditionError(message) from exc
    if row is None:
        message = "the credential check returned no row"
        raise PreconditionError(message)
    current_user, is_superuser, can_insert = row
    if current_user != EXPECTED_ROLE:
        message = (
            f"{ENV_VAR} authenticates as {current_user}, not {EXPECTED_ROLE}. "
            "It is pointing at a writable account; refusing to run."
        )
        raise PreconditionError(message)
    return current_user, bool(is_superuser), bool(can_insert)


def redact_secret(text: str, secret: str | None) -> str:
    """Scrub a secret out of a message before it reaches a console or a log.

    Args:
        text: Message that may embed the secret.
        secret: Value to remove, or None when there is nothing to remove.

    Returns:
        The message with every occurrence of ``secret`` replaced by ``***``.

    """
    if not secret:
        return text
    return text.replace(secret, "***")


def refuse_writable_role(*, current_user: str, is_superuser: bool, can_insert: bool) -> None:
    """Stop the run when the credential turned out to be able to write.

    Args:
        current_user: Role that answered the login.
        is_superuser: Whether that role is a superuser.
        can_insert: Whether that role may insert into the probed table.

    Raises:
        PreconditionError: If the role holds either write capability.

    """
    if not (is_superuser or can_insert):
        return
    message = (
        f"{current_user} can write (superuser={psql_bool(is_superuser)}, "
        f"insert={psql_bool(can_insert)}); refusing to run"
    )
    raise PreconditionError(message)


def psql_bool(value: bool) -> str:
    """Render a boolean the way ``psql`` does.

    Args:
        value: Boolean to render.

    Returns:
        ``t`` or ``f``.

    """
    return "t" if value else "f"


def run_psql(argv: list[str]) -> int:
    """Run the psql invocation, streaming its output to this console.

    Args:
        argv: Argument vector for ``docker exec``.

    Returns:
        The process exit code.

    """
    return subprocess.run(argv, check=False).returncode


def copy_in(container: str, host_path: Path, container_path: str) -> None:
    """Copy a file into the container, refusing to continue if it fails.

    Args:
        container: Container to copy into.
        host_path: File on this machine.
        container_path: Destination inside the container.

    Raises:
        PreconditionError: If the copy fails.

    """
    result = subprocess.run(
        ["docker", "cp", str(host_path), f"{container}:{container_path}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        message = f"could not copy the script into {container}: {result.stderr.strip()[:300]}"
        raise PreconditionError(message)


def remove_in(container: str, container_path: str) -> None:
    """Remove a file inside the container, ignoring a missing file.

    Args:
        container: Container to clean up in.
        container_path: Path to remove.

    """
    subprocess.run(["docker", "exec", container, "rm", "-f", container_path], capture_output=True, check=False)


def build_parser() -> argparse.ArgumentParser:
    """Build the command line parser."""
    parser = argparse.ArgumentParser(
        description="Run SQL as the read-only analysis role without exposing its password",
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument("-c", "--command", help="Statement to run")
    source.add_argument("-f", "--file", type=Path, help="psql script to run")
    parser.add_argument("--check", action="store_true", help="Only verify the credential and the grant")
    parser.add_argument("-v", "--var", action="append", default=[], help="key=value passed to psql -v (repeatable)")
    parser.add_argument("--unaligned", action="store_true", help="Pass -A for | separators")
    parser.add_argument("--tuples-only", action="store_true", help="Pass -t to drop headers and footers")
    parser.add_argument("--container", default=DEFAULT_CONTAINER, help="Container holding the PostgreSQL server")
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE, help="Env file holding the URL")
    return parser


def _resolve_url(args: argparse.Namespace) -> str:
    """Read the read-only URL out of the env file.

    Args:
        args: Parsed command line arguments.

    Returns:
        The configured URL.

    Raises:
        PreconditionError: If the env file or the key is missing.

    """
    if not args.env_file.exists():
        message = f"env file not found: {args.env_file}"
        raise PreconditionError(message)
    value = read_env_value(args.env_file.read_text(encoding="utf-8"), ENV_VAR)
    if not value:
        message = (
            f"{ENV_VAR} is not set in {args.env_file}. Run: python scripts/maintenance/create_readonly_role.py --apply"
        )
        raise PreconditionError(message)
    return value


def _run_script(args: argparse.Namespace, *, sql_text: str, database: str) -> int:
    """Write the script, run it inside the container, and always clean up.

    Args:
        args: Parsed command line arguments.
        sql_text: Script to execute.
        database: Database to connect to.

    Returns:
        The psql exit code.

    Raises:
        PreconditionError: If the copy into the container fails.

    """
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False, encoding="utf-8") as handle:
        handle.write(sql_text)
        scratch_path = Path(handle.name)
    try:
        copy_in(args.container, scratch_path, CONTAINER_SQL_PATH)
        argv = build_psql_argv(
            container=args.container,
            database=database,
            role=EXPECTED_ROLE,
            sql_path=CONTAINER_SQL_PATH,
            variables=args.var,
            unaligned=args.unaligned,
            tuples_only=args.tuples_only,
        )
        return run_psql(argv)
    finally:
        remove_in(args.container, CONTAINER_SQL_PATH)
        scratch_path.unlink(missing_ok=True)


def _load_sql_text(args: argparse.Namespace) -> str:
    """Return the script to execute, from ``-f`` or ``-c``.

    Args:
        args: Parsed command line arguments.

    Returns:
        The SQL text.

    Raises:
        PreconditionError: If neither source was given or the file is missing.

    """
    if args.file is not None:
        if not args.file.exists():
            message = f"script not found: {args.file}"
            raise PreconditionError(message)
        return args.file.read_text(encoding="utf-8")
    if args.command is not None:
        return args.command if args.command.rstrip().endswith(";") else f"{args.command};"
    message = "nothing to run: pass -c, -f, or --check"
    raise PreconditionError(message)


def main(argv: list[str] | None = None) -> int:
    """Run the requested SQL as the read-only role.

    Args:
        argv: Optional argument vector.

    Returns:
        Process exit code.

    """
    args = build_parser().parse_args(argv)

    try:
        url = _resolve_url(args)
        current_user, is_superuser, can_insert = verify_credential(url)
        danger = is_superuser or can_insert
        if args.check:
            print(f"{current_user}|{psql_bool(is_superuser)}|{psql_bool(can_insert)}")
            if danger:
                print("FAIL: this role can write; do not run queries with it", file=sys.stderr)
                return 2
            return 0
        if danger:
            refuse_writable_role(current_user=current_user, is_superuser=is_superuser, can_insert=can_insert)

        sql_text = _load_sql_text(args)
        database = make_url(url).database or "bega_prod"
        return _run_script(args, sql_text=sql_text, database=database)
    except PreconditionError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
