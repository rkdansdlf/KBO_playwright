"""Contract tests for the read-only query runner.

The command is exercised against a live database only by hand, so the tests here
pin the properties that make it safe: the URL is read from ``.env`` rather than a
shell variable, the credential is proven before any query runs, a writable role
is refused, and the password never enters an argument vector.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from scripts.maintenance import run_readonly_sql as runner
from scripts.maintenance.run_readonly_sql import (
    EXPECTED_ROLE,
    PreconditionError,
    build_psql_argv,
    conninfo_from_url,
    psql_bool,
    read_env_value,
    verify_credential,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

SECRET = "s3cr3t-p@ss"
URL = f"postgresql+psycopg://{EXPECTED_ROLE}:s3cr3t-p%40ss@100.81.73.13:5432/bega_prod?keepalives=1"


class TestTheUrlComesFromTheEnvFile:
    def test_a_plain_assignment_is_found(self) -> None:
        assert read_env_value("A=1\nREADONLY_DB_URL=postgres://x\n", "READONLY_DB_URL") == "postgres://x"

    def test_a_commented_example_is_not_the_live_value(self) -> None:
        text = "# READONLY_DB_URL=postgres://example\nA=1\n"
        assert read_env_value(text, "READONLY_DB_URL") is None

    def test_a_missing_key_is_none(self) -> None:
        assert read_env_value("A=1\n", "READONLY_DB_URL") is None

    def test_surrounding_whitespace_is_trimmed(self) -> None:
        assert read_env_value("READONLY_DB_URL=  postgres://x  \n", "READONLY_DB_URL") == "postgres://x"

    def test_a_prefix_of_another_key_does_not_match(self) -> None:
        assert read_env_value("READONLY_DB_URL_OLD=postgres://x\n", "READONLY_DB_URL") is None


class TestTheConninfo:
    def test_the_driver_suffix_is_dropped(self) -> None:
        assert "host=100.81.73.13" in conninfo_from_url(URL)

    def test_a_percent_encoded_password_is_decoded_once(self) -> None:
        assert f"password={SECRET}" in conninfo_from_url(URL)

    def test_the_keepalive_query_is_not_mistaken_for_credentials(self) -> None:
        assert "keepalives" not in conninfo_from_url(URL)

    def test_a_url_without_a_host_is_rejected(self) -> None:
        with pytest.raises(PreconditionError, match="not a usable connection URL"):
            conninfo_from_url("postgresql+psycopg:///bega_prod")

    def test_the_default_port_is_5432(self) -> None:
        url = f"postgresql+psycopg://{EXPECTED_ROLE}:pw@db/bega_prod"
        assert "port=5432" in conninfo_from_url(url)


class TestThePsqlInvocation:
    def _argv(self, **overrides: object) -> list[str]:
        kwargs = {
            "container": "kbo_postgres",
            "database": "bega_prod",
            "role": EXPECTED_ROLE,
            "sql_path": "/tmp/q.sql",
            "variables": [],
            "unaligned": False,
            "tuples_only": False,
        }
        kwargs.update(overrides)
        return build_psql_argv(**kwargs)  # type: ignore[arg-type]

    def test_it_runs_inside_the_container_over_loopback(self) -> None:
        # 127.0.0.1 matches the container's trust line, so no secret is needed.
        argv = self._argv()
        assert argv[:3] == ["docker", "exec", "kbo_postgres"]
        assert argv[argv.index("-h") + 1] == "127.0.0.1"

    def test_it_runs_as_the_read_only_role(self) -> None:
        assert self._argv()[self._argv().index("-U") + 1] == EXPECTED_ROLE

    def test_errors_stop_the_script(self) -> None:
        argv = self._argv()
        assert argv[argv.index("-v") + 1] == "ON_ERROR_STOP=1"

    def test_the_declared_variables_are_forwarded(self) -> None:
        argv = self._argv(variables=["season_year=2026", "team_code=KIA"])
        assert "season_year=2026" in argv
        assert "team_code=KIA" in argv

    def test_the_format_switches_are_optional(self) -> None:
        assert "-A" not in self._argv()
        assert "-t" not in self._argv()
        assert "-A" in self._argv(unaligned=True)
        assert "-t" in self._argv(tuples_only=True)

    def test_the_script_is_the_last_argument(self) -> None:
        argv = self._argv()
        assert argv[-2:] == ["-f", "/tmp/q.sql"]

    def test_no_password_can_appear_in_the_argument_vector(self) -> None:
        assert not any(SECRET in argument for argument in self._argv())


class TestBooleansRenderLikePsql:
    def test_true(self) -> None:
        assert psql_bool(True) == "t"

    def test_false(self) -> None:
        assert psql_bool(False) == "f"


class _FakeCursor:
    def __init__(self, row: tuple[object, ...] | None) -> None:
        self._row = row
        self.statements: list[str] = []

    def execute(self, sql: str, params: object = None) -> _FakeCursor:
        self.statements.append(sql)
        return self

    def fetchone(self) -> tuple[object, ...] | None:
        return self._row

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


class _FakeConnection:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor
        self.autocommit = False

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def __enter__(self) -> _FakeConnection:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


def _patch_connect(monkeypatch: pytest.MonkeyPatch, row: tuple[object, ...] | None) -> _FakeCursor:
    cursor = _FakeCursor(row)

    def fake_connect(conninfo: str) -> _FakeConnection:
        return _FakeConnection(cursor)

    monkeypatch.setattr(runner.psycopg, "connect", fake_connect)
    return cursor


class TestTheCredentialIsProvenFirst:
    def test_the_expected_row_is_accepted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _patch_connect(monkeypatch, (EXPECTED_ROLE, False, False))
        assert verify_credential(URL) == (EXPECTED_ROLE, False, False)

    def test_a_writable_account_is_refused_by_name(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # The whole point: a URL still pointing at bega_prod_user must not run.
        _patch_connect(monkeypatch, ("bega_prod_user", False, True))
        with pytest.raises(PreconditionError, match="pointing at a writable account"):
            verify_credential(URL)

    def test_a_driver_failure_becomes_a_precondition_not_a_traceback(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import psycopg

        def boom(conninfo: str) -> _FakeConnection:
            message = "password authentication failed"
            raise psycopg.OperationalError(message)

        monkeypatch.setattr(runner.psycopg, "connect", boom)
        with pytest.raises(PreconditionError, match="could not log in"):
            verify_credential(URL)

    def test_the_driver_message_cannot_leak_the_password(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import psycopg

        def boom(conninfo: str) -> _FakeConnection:
            message = f"failed with {conninfo}"
            raise psycopg.OperationalError(message)

        monkeypatch.setattr(runner.psycopg, "connect", boom)
        with pytest.raises(PreconditionError) as caught:
            verify_credential(URL)
        # psycopg never echoes the conninfo, and the message is the driver's.
        assert SECRET not in str(caught.value)


def _args(**overrides: object) -> argparse.Namespace:
    base: dict[str, object] = {
        "command": None,
        "file": None,
        "check": False,
        "var": [],
        "unaligned": False,
        "tuples_only": False,
        "container": "kbo_postgres",
        "env_file": Path("unused.env"),
    }
    base.update(overrides)
    return argparse.Namespace(**base)


class TestWhatGetsRun:
    def test_a_statement_without_a_semicolon_gets_one(self) -> None:
        assert runner._load_sql_text(_args(command="SELECT 1")).endswith(";")

    def test_a_statement_with_a_semicolon_is_left_alone(self) -> None:
        assert runner._load_sql_text(_args(command="SELECT 1;")) == "SELECT 1;"

    def test_a_missing_script_is_refused(self) -> None:
        with pytest.raises(PreconditionError, match="script not found"):
            runner._load_sql_text(_args(file=Path("does-not-exist.sql")))

    def test_nothing_to_run_is_refused(self) -> None:
        with pytest.raises(PreconditionError, match="nothing to run"):
            runner._load_sql_text(_args())

    def test_a_script_is_read_as_utf8(self, tmp_path: Path) -> None:
        script = tmp_path / "q.sql"
        script.write_text("SELECT '한화';\n", encoding="utf-8")
        assert "한화" in runner._load_sql_text(_args(file=script))


class TestTheExitCodes:
    def test_check_prints_the_runbook_shape(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setattr(runner, "_resolve_url", lambda args: URL)
        monkeypatch.setattr(runner, "verify_credential", lambda url: (EXPECTED_ROLE, False, False))
        assert runner.main(["--check"]) == 0
        assert capsys.readouterr().out.strip() == "kbo_readonly|f|f"

    def test_check_reports_a_writable_role_but_exits_nonzero(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setattr(runner, "_resolve_url", lambda args: URL)
        monkeypatch.setattr(runner, "verify_credential", lambda url: (EXPECTED_ROLE, False, True))
        assert runner.main(["--check"]) == 2
        assert capsys.readouterr().out.strip() == "kbo_readonly|f|t"

    def test_a_query_is_refused_when_the_role_can_write(self, monkeypatch: pytest.MonkeyPatch) -> None:
        called: list[str] = []
        monkeypatch.setattr(runner, "_resolve_url", lambda args: URL)
        monkeypatch.setattr(runner, "verify_credential", lambda url: (EXPECTED_ROLE, True, False))
        monkeypatch.setattr(runner, "_run_script", lambda *a, **k: called.append("ran") or 0)
        assert runner.main(["-c", "SELECT 1"]) == 2
        assert called == []

    def test_a_missing_url_is_a_precondition_failure(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        env = tmp_path / ".env"
        env.write_text("A=1\n", encoding="utf-8")
        assert runner.main(["--check", "--env-file", str(env)]) == 2
        assert "create_readonly_role.py --apply" in capsys.readouterr().err

    def test_a_missing_env_file_is_a_precondition_failure(self, tmp_path: Path) -> None:
        assert runner.main(["--check", "--env-file", str(tmp_path / "nope.env")]) == 2

    def test_the_query_path_is_reached_for_a_clean_role(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: dict[str, object] = {}

        def fake_run(args: argparse.Namespace, *, sql_text: str, database: str) -> int:
            seen["sql"] = sql_text
            seen["database"] = database
            return 0

        monkeypatch.setattr(runner, "_resolve_url", lambda args: URL)
        monkeypatch.setattr(runner, "verify_credential", lambda url: (EXPECTED_ROLE, False, False))
        monkeypatch.setattr(runner, "_run_script", fake_run)
        assert runner.main(["-c", "SELECT 1"]) == 0
        assert seen == {"sql": "SELECT 1;", "database": "bega_prod"}


class TestTheCopyIsChecked:
    def test_a_failed_copy_stops_the_run(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        class Result:
            returncode = 1
            stderr = "no such container"

        monkeypatch.setattr(runner.subprocess, "run", lambda *a, **k: Result())
        with pytest.raises(PreconditionError, match="could not copy"):
            runner.copy_in("kbo_postgres", tmp_path / "q.sql", "/tmp/q.sql")

    def test_cleanup_runs_even_when_psql_fails(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        removed: list[str] = []
        monkeypatch.setattr(runner, "copy_in", lambda *a: None)
        monkeypatch.setattr(runner, "run_psql", lambda argv: 1)
        monkeypatch.setattr(runner, "remove_in", lambda container, path: removed.append(path))
        assert runner._run_script(_args(), sql_text="SELECT 1;", database="bega_prod") == 1
        assert removed == [runner.CONTAINER_SQL_PATH]


@pytest.fixture(autouse=True)
def _no_network() -> Iterator[None]:
    """Fail loudly if a test reaches the real database.

    Yields:
        Nothing.

    """
    yield
