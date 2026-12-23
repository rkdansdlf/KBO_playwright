"""Value objects and pure SQL/schema helpers for the data quality regression pack.

Kept apart from :mod:`src.validators.data_quality_regression_pack` so the runner
and the baseline writers can share them without either owning the other.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from sqlalchemy import inspect

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection


@dataclass(frozen=True)
class _PackOptions:
    target_date: str | None
    season: int | None
    require_schema: bool


@dataclass(frozen=True)
class QualityRegressionResult:
    """QualityRegressionResult class."""

    check_id: str
    description: str
    status: str
    violation_count: int
    message: str
    sample_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Handle the to dict operation.

        Returns:
            Dictionary result.

        """
        return {
            "check_id": self.check_id,
            "description": self.description,
            "status": self.status,
            "violation_count": self.violation_count,
            "message": self.message,
            "sample_ids": list(self.sample_ids),
        }


@dataclass(frozen=True)
class QualityRegressionReport:
    """QualityRegressionReport class."""

    results: tuple[QualityRegressionResult, ...]

    @property
    def ok(self) -> bool:
        """Handle the ok operation.

        Returns:
            True if successful, False otherwise.

        """
        return all(result.status != "fail" for result in self.results)

    @property
    def check_count(self) -> int:
        """Check count.

        Returns:
            Integer result.

        """
        return len(self.results)

    @property
    def failure_count(self) -> int:
        """Handle the failure count operation.

        Returns:
            Integer result.

        """
        return sum(1 for result in self.results if result.status == "fail")

    def to_dict(self) -> dict[str, Any]:
        """Handle the to dict operation.

        Returns:
            Dictionary result.

        """
        return {
            "ok": self.ok,
            "check_count": self.check_count,
            "failure_count": self.failure_count,
            "results": [result.to_dict() for result in self.results],
        }


@dataclass(frozen=True)
class BaselineVerdict:
    """What changed since a recorded baseline, by row rather than by total.

    A total answers "is anything wrong" and both a steady backlog and a bleeding
    one answer yes. Naming the rows answers "is this getting worse", which is
    the only question a backlog nobody can repair can still act on.
    """

    #: Rows failing now that no baseline entry claimed.
    new_violations: tuple[str, ...]
    #: Rows failing now that a baseline entry already claimed.
    baseline_violations: tuple[str, ...]
    #: Baseline rows that no longer fail.
    resolved_violations: tuple[str, ...]
    #: Checks the baseline names that this pack does not run.
    unknown_checks: tuple[str, ...]
    #: The baseline was recorded over a different scope than this run.
    is_scope_mismatch: bool = False
    #: Whether a record for this scope was found at all.
    #:
    #: The file-backed reader raises instead, because a missing path there means
    #: the operator has not run the command yet. In the database, absence is a
    #: normal state a fresh install is in, so it has to be representable without
    #: being an error and without being mistaken for an empty record.
    baseline_available: bool = True

    @property
    def is_new_damage(self) -> bool:
        """Whether anything failed that was not already known to fail."""
        return (
            bool(self.new_violations)
            or bool(self.unknown_checks)
            or self.is_scope_mismatch
            or not self.baseline_available
        )


class BaselineUnreadableError(RuntimeError):
    """Raised when a baseline cannot be read, rather than being treated as empty.

    An absent or corrupt baseline compared against nothing reports the entire
    backlog as new damage, and compared the other way reports none of it. Both
    readings hide a real break in opposite directions, so the caller is told
    instead of being handed a verdict.
    """


@dataclass(frozen=True)
class UnrecoverableVerdict:
    """How the unfixable rows stand against what was recorded before.

    Separate from ``BaselineVerdict`` because the question is different. A
    baseline asks whether the defect is growing; this asks whether the rows nobody
    can repair are still the same ones, which is the only thing left to check
    about a permanent backlog.
    """

    #: Rows now unfixable that the record did not name.
    newly_unrecoverable: tuple[str, ...]
    #: Rows the record named that are still unfixable.
    still_unrecoverable: tuple[str, ...]


def _missing_columns(columns: set[str], required: tuple[str, ...]) -> list[str]:
    """Name the required columns a table does not have.

    ``source`` is matched against ``data_source`` because the local schema and the
    deployed one spell it differently and the check's SQL is rewritten for
    whichever is present, so its absence from ``columns`` is not a gap.
    """
    return [
        column for column in required if column not in columns and not (column == "source" and "data_source" in columns)
    ]


def _table_exists(conn: Connection, table: str) -> bool:
    """Return whether a record table is present.

    Both tables come from the migrations. Creating them here would split the
    schema between the migration history and the code that reads it, and a
    read-only connection cannot do it anyway -- so an absent table is reported as
    "not compared" rather than papered over.
    """
    return table in set(inspect(conn).get_table_names())


def _scope_predicate(
    table: str,
    *,
    target_date: str | None,
    season: int | None,
) -> tuple[str | None, dict[str, object], tuple[str, ...]]:
    game_tables = {"game_batting_stats", "game_pitching_stats", "game_lineups"}
    season_tables = {"player_season_batting", "player_season_pitching"}
    if table in game_tables:
        if target_date:
            return "game_id LIKE :target_game_prefix", {"target_game_prefix": f"{target_date}%"}, ("game_id",)
        if season is not None:
            return "game_id LIKE :target_game_prefix", {"target_game_prefix": f"{season}%"}, ("game_id",)
    if table in season_tables and season is not None:
        return "season = :target_season", {"target_season": season}, ("season",)
    return None, {}, ()


def _append_scope_predicate(sql: str, predicate: str | None) -> str:
    if predicate is None:
        return sql
    query, separator, limit = sql.rpartition("LIMIT")
    if separator:
        return f"{query.rstrip()} AND {predicate}\nLIMIT{limit}"
    return f"{sql.rstrip()} AND {predicate}"


def _adapt_limit_clause(sql: str, dialect: str) -> str:
    """Translate SQLite/PostgreSQL sample SQL syntax for Oracle."""
    if dialect != "oracle":
        return sql
    sql = sql.replace("CAST(game_id AS TEXT)", "TO_CHAR(game_id)")
    sql = sql.replace("CAST(player_id AS TEXT)", "TO_CHAR(player_id)")
    query, separator, limit = sql.rpartition("LIMIT")
    if separator and limit.strip().isdigit():
        return f"{query.rstrip()}\nFETCH FIRST {limit.strip()} ROWS ONLY"
    return sql


def _adapt_schema_aliases(sql: str, columns: set[str]) -> str:
    """Adapt known local/OCI column aliases in invariant SQL."""
    if "source" not in columns and "data_source" in columns:
        return sql.replace("source", "data_source")
    return sql
