"""Contract tests for the read-only role provisioning script.

The script itself is exercised against a live database only by hand, so the
tests here pin the properties that make the grant safe: which tables are named,
that no write privilege is ever emitted, that the transaction is atomic, and
that the env-file edit is idempotent.
"""

from __future__ import annotations

import re

import pytest
from psycopg import errors as pg_errors

from scripts.maintenance.create_readonly_role import (
    ENV_VAR,
    READONLY_TABLES,
    StepError,
    _EXTRA_GRANTED_TABLE_SQL,
    _verify_with_cursor,
    build_drop_sql,
    build_excluded_tables_clause,
    build_provision_sql,
    build_readonly_url,
    generate_secret,
    remove_env_value,
    sql_identifier,
    sql_literal,
    upsert_env_value,
)

GRANT_LINE = re.compile(r"^GRANT .*;$", re.MULTILINE)
WRITE_KEYWORDS = ("INSERT", "UPDATE", "DELETE", "TRUNCATE", "ALL PRIVILEGES")

# psycopg3 rejects any ``%`` it does not recognise once a statement is given
# parameters, so these are the only markers a parameterised query may carry.
BOUND_PLACEHOLDERS = ("%s", "%b", "%t")


def _sql(*, exists: bool = False) -> str:
    return build_provision_sql(
        role='"kbo_readonly"',
        database='"bega_prod"',
        tables=READONLY_TABLES,
        password="secret-value",
        exists=exists,
    )


def _grant_lines() -> list[str]:
    return GRANT_LINE.findall(_sql())


class TestTheGrantIsNarrow:
    def test_select_is_granted_on_exactly_the_declared_tables(self) -> None:
        select_lines = [line for line in _grant_lines() if line.startswith("GRANT SELECT ON")]
        assert len(select_lines) == 1
        granted = {
            item.strip().removeprefix("public.")
            for item in select_lines[0].removeprefix("GRANT SELECT ON ").split(" TO ")[0].split(",")
        }
        assert granted == set(READONLY_TABLES)

    def test_no_write_privilege_is_ever_emitted(self) -> None:
        for line in _grant_lines():
            for keyword in WRITE_KEYWORDS:
                assert keyword not in line, f"{keyword} leaked into: {line}"

    def test_create_is_not_granted_on_the_public_schema(self) -> None:
        # verify_live_postgres.py treats CREATE on public as a read-only violation.
        assert "GRANT CREATE ON SCHEMA" not in _sql()

    def test_the_schema_grant_is_usage_only(self) -> None:
        assert 'GRANT USAGE ON SCHEMA public TO "kbo_readonly";' in _sql()

    def test_every_grant_names_the_role(self) -> None:
        for line in _grant_lines():
            assert line.endswith('TO "kbo_readonly";'), line


class TestTheTransactionIsAtomic:
    def test_the_script_is_one_transaction(self) -> None:
        sql = _sql()
        assert sql.count("BEGIN;") == 1
        assert sql.count("COMMIT;") == 1
        assert sql.index("BEGIN;") < sql.index("COMMIT;")

    def test_nothing_appears_after_the_commit(self) -> None:
        assert _sql().strip().endswith("COMMIT;")

    def test_the_role_is_created_when_absent_and_reset_when_present(self) -> None:
        assert 'CREATE ROLE "kbo_readonly" LOGIN' in _sql(exists=False)
        assert 'CREATE ROLE "kbo_readonly" LOGIN' not in _sql(exists=True)
        assert 'ALTER ROLE "kbo_readonly" WITH LOGIN' in _sql(exists=True)

    def test_the_read_only_setting_is_recorded_on_the_role(self) -> None:
        # An accident guard, not a boundary: the role can turn it off.
        assert 'ALTER ROLE "kbo_readonly" SET default_transaction_read_only = on;' in _sql()

    def test_the_role_cannot_create_roles_or_databases(self) -> None:
        create_line = next(line for line in _sql().splitlines() if "CREATE ROLE" in line)
        assert "NOSUPERUSER" in create_line
        assert "NOCREATEDB" in create_line
        assert "NOCREATEROLE" in create_line
        assert "NOBYPASSRLS" in create_line


class TestTheDropRevokesBeforeDropping:
    def test_drop_owned_runs_before_drop_role(self) -> None:
        sql = build_drop_sql(role='"kbo_readonly"', database='"bega_prod"')
        assert sql.index("DROP OWNED BY") < sql.index("DROP ROLE")

    def test_the_drop_is_one_transaction(self) -> None:
        sql = build_drop_sql(role='"kbo_readonly"', database='"bega_prod"')
        assert sql.count("BEGIN;") == 1
        assert sql.count("COMMIT;") == 1


class TestIdentifiersCannotBeInjected:
    @pytest.mark.parametrize("value", ['bad"name', "Bad", "with-dash", "with space", "", "1leading", "a;b"])
    def test_unsafe_identifiers_are_rejected(self, value: str) -> None:
        with pytest.raises(StepError):
            sql_identifier(value, what="role")

    def test_a_plain_identifier_is_quoted(self) -> None:
        assert sql_identifier("kbo_readonly", what="role") == '"kbo_readonly"'

    def test_a_quote_inside_a_literal_is_rejected(self) -> None:
        with pytest.raises(StepError):
            sql_literal("pa'ss")

    def test_a_plain_literal_is_quoted(self) -> None:
        assert sql_literal("120s") == "'120s'"


class TestTheEnvEntry:
    def test_an_existing_assignment_is_replaced_in_place(self) -> None:
        text = "A=1\nREADONLY_DB_URL=old\nB=2\n"
        assert upsert_env_value(text, ENV_VAR, "new") == "A=1\nREADONLY_DB_URL=new\nB=2\n"

    def test_a_missing_assignment_is_appended(self) -> None:
        text = "A=1\n"
        assert upsert_env_value(text, ENV_VAR, "new") == "A=1\n\nREADONLY_DB_URL=new\n"

    def test_a_comment_mentioning_the_key_is_left_alone(self) -> None:
        text = "# READONLY_DB_URL=documented\nA=1\n"
        result = upsert_env_value(text, ENV_VAR, "new")
        assert "# READONLY_DB_URL=documented" in result
        assert result.count("READONLY_DB_URL=") == 2

    def test_applying_twice_changes_nothing_the_second_time(self) -> None:
        once = upsert_env_value("A=1\n", ENV_VAR, "new")
        assert upsert_env_value(once, ENV_VAR, "new") == once

    def test_unrelated_lines_keep_their_position(self) -> None:
        text = "FIRST=1\nREADONLY_DB_URL=old\nLAST=9\n"
        assert upsert_env_value(text, ENV_VAR, "new").splitlines()[0] == "FIRST=1"

    def test_removal_drops_only_the_key(self) -> None:
        text = "A=1\nREADONLY_DB_URL=old\nB=2\n"
        assert remove_env_value(text, ENV_VAR) == "A=1\nB=2\n"

    def test_removal_of_an_absent_key_is_a_no_op(self) -> None:
        assert remove_env_value("A=1\n", ENV_VAR) == "A=1\n"


class TestTheUrl:
    def test_the_scheme_names_the_declared_driver(self) -> None:
        url = build_readonly_url(role="kbo_readonly", password="pw", host="h", port=5432, database="bega_prod")
        assert url.startswith("postgresql+psycopg://")

    def test_the_keepalives_are_carried(self) -> None:
        # Without them the remote host reaps idle connections mid-transaction.
        url = build_readonly_url(role="kbo_readonly", password="pw", host="h", port=5432, database="bega_prod")
        for parameter in ("keepalives=1", "keepalives_idle=60", "keepalives_interval=10", "keepalives_count=5"):
            assert parameter in url

    def test_a_password_with_reserved_characters_is_encoded(self) -> None:
        url = build_readonly_url(role="r", password="p@ss/w:rd", host="h", port=1, database="d")
        assert "p%40ss%2Fw%3Ard" in url

    def test_the_role_and_database_land_in_the_right_places(self) -> None:
        url = build_readonly_url(role="kbo_readonly", password="pw", host="1.2.3.4", port=5432, database="bega_prod")
        assert "//kbo_readonly:pw@1.2.3.4:5432/bega_prod?" in url


class TestTheGeneratedPassword:
    def test_it_is_long_enough_to_not_be_guessed(self) -> None:
        assert len(generate_secret()) == 40

    def test_it_is_url_safe(self) -> None:
        assert re.fullmatch(r"[A-Za-z0-9]{40}", generate_secret())

    def test_two_calls_differ(self) -> None:
        assert generate_secret() != generate_secret()


class TestTheExclusionClauseCarriesNoPlaceholder:
    """The query that finds over-broad grants must stay parameter-free.

    ``format('%I.%I', ...)`` is a literal, but psycopg3 reads every ``%`` as a
    placeholder marker the moment a statement is given parameters. Mixing the
    two produced ``only '%s', '%b', '%t' are allowed as placeholders, got
    '%I'`` *after* the role had already been created, so the credential was
    never recorded and the run looked half-applied.
    """

    def test_the_clause_contains_no_percent_character(self) -> None:
        clause = build_excluded_tables_clause(READONLY_TABLES)
        assert "%" not in clause

    def test_the_clause_names_every_granted_table(self) -> None:
        clause = build_excluded_tables_clause(READONLY_TABLES)
        for table in READONLY_TABLES:
            assert f"'{table}'" in clause

    def test_an_empty_grant_list_is_a_truth_value_not_an_empty_in(self) -> None:
        # ``NOT IN ()`` is a syntax error, which would look like a failed check.
        assert build_excluded_tables_clause(()) == "TRUE"

    def test_the_rendered_statement_binds_nothing(self) -> None:
        rendered = _EXTRA_GRANTED_TABLE_SQL.format(exclusion=build_excluded_tables_clause(READONLY_TABLES))
        for placeholder in BOUND_PLACEHOLDERS:
            assert placeholder not in rendered, f"{placeholder} would make the %I literal illegal"

    def test_the_only_percent_tokens_are_the_format_identifiers(self) -> None:
        rendered = _EXTRA_GRANTED_TABLE_SQL.format(exclusion=build_excluded_tables_clause(READONLY_TABLES))
        assert rendered.count("%") == 2
        assert rendered.count("%I") == 2


class _FakeCursor:
    """Minimal cursor stand-in that records every statement it is handed.

    Args:
        current_user: Value ``SELECT current_user`` returns.
        read_only: Value ``SHOW default_transaction_read_only`` returns.
        writable: Count ``_WRITABLE_TABLES_SQL`` returns.
        ungranted: Table the ungranted probe finds, or None.
        extra: Tables the over-broad grant probe reports.
        delete_allowed: Whether the DELETE is permitted instead of refused.

    """

    def __init__(
        self,
        *,
        current_user: str = "kbo_readonly",
        read_only: str = "on",
        writable: int = 0,
        ungranted: str | None = "game_batting_stats",
        extra: tuple[str, ...] = (),
        delete_allowed: bool = False,
    ) -> None:
        self.calls: list[tuple[str, object]] = []
        self._current_user = current_user
        self._read_only = read_only
        self._writable = writable
        self._ungranted = ungranted
        self._extra = extra
        self._delete_allowed = delete_allowed
        self._rows: list[tuple[object, ...]] = []

    def execute(self, sql: str, params: object | None = None) -> _FakeCursor:
        self.calls.append((sql, params))
        normalized = " ".join(sql.split())
        if normalized.startswith("SELECT current_user"):
            self._rows = [(self._current_user,)]
        elif normalized.startswith("SHOW default_transaction_read_only"):
            self._rows = [(self._read_only,)]
        elif normalized.startswith("SELECT count(*) FROM pg_tables"):
            self._rows = [(self._writable,)]
        elif normalized.startswith("SELECT count(*) FROM public."):
            message = "permission denied for table"
            raise pg_errors.InsufficientPrivilege(message)
        elif normalized.startswith("DELETE FROM"):
            if not self._delete_allowed:
                message = "permission denied for table kbo_seasons"
                raise pg_errors.InsufficientPrivilege(message)
            self._rows = []
        elif "NOT has_table_privilege" in normalized:
            self._rows = [] if self._ungranted is None else [(self._ungranted,)]
        elif normalized.startswith("SELECT tablename FROM pg_tables"):
            self._rows = [(table,) for table in self._extra]
        else:
            self._rows = []
        return self

    def fetchone(self) -> tuple[object, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[object, ...]]:
        return list(self._rows)


def _verify(cur: _FakeCursor) -> list[str]:
    notes: list[str] = []
    _verify_with_cursor(cur, role="kbo_readonly", tables=READONLY_TABLES, notes=notes)
    return notes


class TestTheVerificationProvesTheBoundary:
    def test_a_correctly_granted_role_passes_every_check(self) -> None:
        notes = _verify(_FakeCursor())
        assert "authenticated over TCP as kbo_readonly" in notes
        assert "0 writable tables in public" in notes
        assert any("DELETE refused" in note for note in notes)
        assert any("SELECT refused on ungranted table" in note for note in notes)
        assert f"SELECT is limited to {len(READONLY_TABLES)} table(s)" in notes

    def test_no_statement_is_ever_given_parameters(self) -> None:
        cur = _FakeCursor()
        _verify(cur)
        for sql, params in cur.calls:
            assert params is None, f"parameters were bound to: {sql}"

    def test_connecting_as_the_wrong_role_fails(self) -> None:
        with pytest.raises(StepError, match="expected kbo_readonly"):
            _verify(_FakeCursor(current_user="bega_prod_user"))

    def test_a_role_that_can_still_write_fails(self) -> None:
        with pytest.raises(StepError, match="can write to 1 table"):
            _verify(_FakeCursor(writable=1))

    def test_the_delete_must_be_refused_by_the_grant_not_the_setting(self) -> None:
        with pytest.raises(StepError, match="grant is too wide"):
            _verify(_FakeCursor(delete_allowed=True))

    def test_a_readable_table_outside_the_list_fails(self) -> None:
        with pytest.raises(StepError, match="revoke it or add the table"):
            _verify(_FakeCursor(extra=("game_batting_stats",)))

    def test_a_read_only_setting_that_is_off_fails(self) -> None:
        with pytest.raises(StepError, match="expected on"):
            _verify(_FakeCursor(read_only="off"))
