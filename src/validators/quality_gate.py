"""Statistical quality gate for KBO data."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from src.validators.quality_gate_common import (
    AGGREGATE_TEAM_CODES,
    BATTING_PA_ABSOLUTE_TOLERANCE,
    BATTING_PA_RELATIVE_TOLERANCE,
    BATTING_TEAM_STAT_FIELDS,
    CUMULATIVE_SOURCE_PRIORITY,
    FUTURES_BATTING_TOLERANCE,
    FUTURES_FIP_TOLERANCE,
    FUTURES_PITCHING_TOLERANCE,
    INVALID_TEAM_CODES,
    OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS,
    PITCHING_OUTS_RELATIVE_TOLERANCE,
    PITCHING_TEAM_STAT_FIELDS,
    PLAYER_SEASON_SOURCE_PRIORITY,
    TEAM_STAT_ABSOLUTE_TOLERANCE,
    TEAM_STATS_AGGREGATED_SOURCE,
    TEAM_STATS_SCRAPED_SOURCE,
    PitchingCumulativeRow,
    _batting_pa_mismatch,
    _ip_to_outs_float,
    _is_cross_checkable,
    _normalize_source_marker,
    _pa_formula_expected,
    _round_stat_half_up,
    _team_batting_stat_diffs,
    _team_pitching_stat_diffs,
    _team_row_source,
    _team_stat_mismatch,
    build_cumulative_map,
    build_quality_result,
    cumulative_row_order,
    get_regular_season_ids,
    pitching_decision_issue,
)
from src.validators.quality_gate_futures import (
    check_futures_batting_impossible,
    check_futures_batting_rates,
    check_futures_pitching_impossible,
    check_futures_pitching_rates,
    validate_futures_batting,
    validate_futures_pitching,
)
from src.validators.quality_gate_season import (
    missing_pitching_cumulative_record,
    pitching_outs_mismatch,
    resolve_pitching_cumulative_outs,
    validate_season_batting,
    validate_season_pa_formula,
    validate_season_pitching,
)
from src.validators.quality_gate_team import (
    any_cross_checkable,
    player_source_filter,
    summarize_team_provenance,
    team_code_expression,
    valid_team_code_filters,
    validate_season_team_batting,
    validate_season_team_pitching,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from sqlalchemy.orm import Session
    from sqlalchemy.sql.elements import ColumnElement

    from src.models.base import Base
    from src.models.player import PlayerSeasonBatting, PlayerSeasonPitching

__all__ = [
    "AGGREGATE_TEAM_CODES",
    "BATTING_PA_ABSOLUTE_TOLERANCE",
    "BATTING_PA_RELATIVE_TOLERANCE",
    "BATTING_TEAM_STAT_FIELDS",
    "CUMULATIVE_SOURCE_PRIORITY",
    "FUTURES_BATTING_TOLERANCE",
    "FUTURES_FIP_TOLERANCE",
    "FUTURES_PITCHING_TOLERANCE",
    "INVALID_TEAM_CODES",
    "OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS",
    "PITCHING_OUTS_RELATIVE_TOLERANCE",
    "PITCHING_TEAM_STAT_FIELDS",
    "PLAYER_SEASON_SOURCE_PRIORITY",
    "TEAM_STATS_AGGREGATED_SOURCE",
    "TEAM_STATS_SCRAPED_SOURCE",
    "TEAM_STAT_ABSOLUTE_TOLERANCE",
    "PitchingCumulativeRow",
    "QualityGate",
    "_batting_pa_mismatch",
    "_ip_to_outs_float",
    "_is_cross_checkable",
    "_normalize_source_marker",
    "_pa_formula_expected",
    "_round_stat_half_up",
    "_team_batting_stat_diffs",
    "_team_pitching_stat_diffs",
    "_team_row_source",
    "_team_stat_mismatch",
    "build_cumulative_map",
    "build_quality_result",
    "cumulative_row_order",
    "get_regular_season_ids",
    "pitching_decision_issue",
    "run_quality_gate",
]


class QualityGate:
    """Validate consistency between cumulative and game-by-game records."""

    def __init__(self, session: Session) -> None:
        """Initialize a new instance.

        Args:
            session: Session.
            session: Session.

        """
        self.session = session

    def _get_regular_season_ids(self, year: int) -> list[int]:
        return get_regular_season_ids(self.session, year)

    def _result(
        self,
        *,
        season: int,
        league: str,
        checked_players: int = 0,
        mismatches: list[dict[str, Any]] | None = None,
        error: str | None = None,
    ) -> dict[str, Any]:
        return build_quality_result(
            season=season,
            league=league,
            checked_players=checked_players,
            mismatches=mismatches,
            error=error,
        )

    def _team_code_expression(self, model: type[Base]) -> ColumnElement[object]:
        return team_code_expression(self.session, model)

    def _player_source_filter(
        self,
        model: type[PlayerSeasonBatting | PlayerSeasonPitching],
        season: int,
        league: str,
    ) -> tuple[ColumnElement[bool] | None, str | None]:
        return player_source_filter(self.session, model, season, league)

    @staticmethod
    def _summarize_team_provenance(rows: Iterable[Any]) -> str | None:
        return summarize_team_provenance(rows)

    @classmethod
    def _any_cross_checkable(cls, rows: Iterable[Any]) -> bool:
        return any_cross_checkable(rows)

    @staticmethod
    def _cumulative_row_order(row: object) -> tuple[int, int, int, int]:
        return cumulative_row_order(row)

    @classmethod
    def _cumulative_map(cls, rows: Sequence[Any]) -> dict[Any, Any]:
        return build_cumulative_map(rows, row_order_fn=cls._cumulative_row_order)

    @staticmethod
    def _valid_team_code_filters(
        model: type[Base],
        team_expr: ColumnElement[object] | None = None,
        *,
        exclude_empty_string: bool = False,
    ) -> tuple[Any, ...]:
        return valid_team_code_filters(
            model,
            team_expr,
            exclude_empty_string=exclude_empty_string,
        )

    def validate_season_batting(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Compare cumulative and transactional batting totals for one season."""
        return validate_season_batting(self.session, season, league, cumulative_map_fn=self._cumulative_map)

    @staticmethod
    def _resolve_pitching_cumulative_outs(cumulative_row: PitchingCumulativeRow) -> int | None:
        return resolve_pitching_cumulative_outs(cumulative_row)

    @staticmethod
    def _pitching_outs_mismatch(row: object, cumulative_outs: int | None) -> dict[str, Any] | None:
        return pitching_outs_mismatch(row, cumulative_outs)

    @staticmethod
    def _pitching_decision_issue(values: Sequence[object]) -> str | None:
        return pitching_decision_issue(values)

    @staticmethod
    def _missing_pitching_cumulative_record(row: object) -> dict[str, Any]:
        return missing_pitching_cumulative_record(row)

    def validate_season_pitching(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Compare cumulative and transactional pitching totals for one season."""
        return validate_season_pitching(self.session, season, league, cumulative_map_fn=self._cumulative_map)

    def validate_season_pa_formula(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Validate the PA = AB + BB + HBP + SH + SF identity for one season."""
        return validate_season_pa_formula(self.session, season, league)

    def validate_season_team_batting(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Compare team batting totals with the player-season sum by team."""
        return validate_season_team_batting(self.session, season, league)

    def validate_season_team_pitching(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Compare team pitching totals with the player-season sum by team."""
        return validate_season_team_pitching(self.session, season, league)

    def _check_futures_batting_impossible(self, player: PlayerSeasonBatting) -> str | None:
        return check_futures_batting_impossible(player)

    def _check_futures_batting_rates(self, player: PlayerSeasonBatting) -> list[str]:
        return check_futures_batting_rates(player)

    def validate_futures_batting(self, season: int) -> dict[str, Any]:
        """Validate Futures batting lines for impossible values and rates."""
        return validate_futures_batting(self.session, season)

    def _check_futures_pitching_impossible(self, player: PlayerSeasonPitching) -> str | None:
        return check_futures_pitching_impossible(player)

    def _check_futures_pitching_rates(self, player: PlayerSeasonPitching) -> list[str]:
        return check_futures_pitching_rates(player)

    def validate_futures_pitching(self, season: int) -> dict[str, Any]:
        """Validate Futures pitching lines for impossible values and rates."""
        return validate_futures_pitching(self.session, season)


def run_quality_gate(session: Session, season: int) -> dict[str, Any]:
    """Run quality gate.

    Args:
        session: Session.
        season: Season year.

    Returns:
        Dictionary result.

    """
    gate = QualityGate(session)

    batting_result = gate.validate_season_batting(season)
    pitching_result = gate.validate_season_pitching(season)
    pa_formula_result = gate.validate_season_pa_formula(season)
    team_batting_result = gate.validate_season_team_batting(season)
    team_pitching_result = gate.validate_season_team_pitching(season)
    futures_batting_result = gate.validate_futures_batting(season)
    futures_pitching_result = gate.validate_futures_pitching(season)

    return {
        "batting": batting_result,
        "pitching": pitching_result,
        "pa_formula": pa_formula_result,
        "team_batting": team_batting_result,
        "team_pitching": team_pitching_result,
        "futures_batting": futures_batting_result,
        "futures_pitching": futures_pitching_result,
        "ok": batting_result.get("ok", False)
        and pitching_result.get("ok", False)
        and pa_formula_result.get("ok", False)
        and team_batting_result.get("ok", False)
        and team_pitching_result.get("ok", False)
        and futures_batting_result.get("ok", False)
        and futures_pitching_result.get("ok", False),
    }
