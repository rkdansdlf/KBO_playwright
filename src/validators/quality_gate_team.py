"""Team rollup checks for the statistical quality gate."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from sqlalchemy import case, column, func, or_, select
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.exc import SQLAlchemyError

from src.constants import MAX_OUTS
from src.models.player import PlayerSeasonBatting, PlayerSeasonPitching
from src.models.team_stats import TeamSeasonBatting, TeamSeasonPitching
from src.utils.team_codes import STANDARD_TEAM_CODES
from src.validators.quality_gate_common import (
    AGGREGATE_TEAM_CODES,
    INVALID_TEAM_CODES,
    OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS,
    PITCHING_TEAM_STAT_FIELDS,
    PLAYER_SEASON_SOURCE_PRIORITY,
    TEAM_STATS_AGGREGATED_SOURCE,
    TEAM_STATS_SCRAPED_SOURCE,
    _is_cross_checkable,
    _team_batting_stat_diffs,
    _team_pitching_stat_diffs,
    _team_row_source,
    build_quality_result,
    get_regular_season_ids,
)

if TYPE_CHECKING:
    from collections.abc import Iterable

    from sqlalchemy.orm import Session
    from sqlalchemy.sql.elements import ColumnElement

    from src.models.base import Base


def team_code_expression(session: Session, model: type[Base]) -> ColumnElement[object]:
    """Use canonical team code only when the target schema has that column."""
    try:
        bind = session.get_bind()
        columns = {str(column["name"]).lower() for column in sa_inspect(bind).get_columns(model.__tablename__)}
        if "canonical_team_code" not in columns:
            return model.team_code  # type: ignore[attr-defined]
    except SQLAlchemyError, AttributeError, TypeError:
        pass
    return func.coalesce(
        model.canonical_team_code,  # type: ignore[attr-defined]
        model.team_code,  # type: ignore[attr-defined]
    )


def player_source_filter(
    session: Session,
    model: type[PlayerSeasonBatting | PlayerSeasonPitching],
    season: int,
    league: str,
) -> tuple[ColumnElement[bool] | None, str | None]:
    """Select the highest-priority source available for one season/league."""
    try:
        bind = session.get_bind()
        columns = {str(column["name"]).lower() for column in sa_inspect(bind).get_columns(model.__tablename__)}
    except SQLAlchemyError, AttributeError, TypeError:
        return None, None

    source_column: Any
    if "source" in columns:
        source_column = model.source
    elif "data_source" in columns:
        source_column = column("data_source")
    else:
        return None, None

    if "id" in columns:
        source_rank = case(
            *((source_column == source, rank) for rank, source in enumerate(PLAYER_SEASON_SOURCE_PRIORITY)),
            else_=len(PLAYER_SEASON_SOURCE_PRIORITY),
        )
        partition_by: list[Any] = [model.player_id, model.season, model.league]
        if "level" in columns:
            partition_by.append(func.coalesce(model.level, "KBO1"))
        partition_by.append(team_code_expression(session, model))
        ranked_rows = (
            select(
                model.id.label("source_row_id"),
                func.row_number()
                .over(
                    partition_by=partition_by,
                    order_by=(source_rank, model.id.desc()),
                )
                .label("source_rank"),
            )
            .where(model.season == season, model.league == league)
            .subquery()
        )
        selected_rows = select(ranked_rows.c.source_row_id).where(ranked_rows.c.source_rank == 1)
        return model.id.in_(selected_rows), "PER_KEY"

    source_rows = (
        session.execute(
            select(source_column).where(model.season == season, model.league == league),
        )
        .scalars()
        .all()
    )
    sources = {str(source).strip().upper() for source in source_rows if source}
    selected = next((source for source in PLAYER_SEASON_SOURCE_PRIORITY if source in sources), None)
    if selected is None:
        return None, None
    return source_column == selected, selected


def summarize_team_provenance(rows: Iterable[Any]) -> str | None:
    """Return one label describing where the compared team totals came from.

    A single label is enough for a report and keeps a mixed season readable: any
    scraped row means some rows were genuinely cross-checked, no marker at all
    means the totals predate provenance tracking, and anything else means every
    compared row was derived from the player sums.
    """
    # Filtering while building keeps the element type `str`, so the
    # `sorted()` below joins known strings rather than a set that still
    # admits `None` to the type checker.
    markers = {source for source in (_team_row_source(row) for row in rows) if source is not None}
    if not markers:
        return None
    if TEAM_STATS_SCRAPED_SOURCE in markers:
        return TEAM_STATS_SCRAPED_SOURCE
    if markers == {TEAM_STATS_AGGREGATED_SOURCE}:
        return TEAM_STATS_AGGREGATED_SOURCE
    return "+".join(sorted(markers))


def any_cross_checkable(rows: Iterable[Any]) -> bool:
    """Return whether at least one compared team total was an independent read."""
    return any(_is_cross_checkable(row) for row in rows)


def valid_team_code_filters(
    model: type[Base],
    team_expr: ColumnElement[object] | None = None,
    *,
    exclude_empty_string: bool = False,
) -> tuple[Any, ...]:
    """Return SQL filters that drop aggregate and all-star team codes."""
    if team_expr is None:
        team_expr = func.coalesce(
            model.canonical_team_code,  # type: ignore[attr-defined]
            model.team_code,  # type: ignore[attr-defined]
        )
    invalid_codes = tuple(code for code in INVALID_TEAM_CODES if not (exclude_empty_string and code == ""))
    aggregate_codes = tuple(code for code in AGGREGATE_TEAM_CODES if not (exclude_empty_string and code == ""))
    return (
        team_expr.isnot(None),
        team_expr.not_in(invalid_codes),
        or_(
            model.team_code.is_(None),  # type: ignore[attr-defined]
            model.team_code.not_in(aggregate_codes),  # type: ignore[attr-defined]
        ),
    )


def validate_season_team_batting(session: Session, season: int, league: str = "REGULAR") -> dict[str, Any]:
    """Compare TeamSeasonBatting with PlayerSeasonBatting sum grouped by team.

    Args:
        session: Session.
        season: Season year.
        league: League.

    """
    if league != "REGULAR":
        return build_quality_result(season=season, league=league)

    reg_season_ids = get_regular_season_ids(session, season)
    if not reg_season_ids:
        return build_quality_result(
            season=season,
            league=league,
            error=f"No Regular Season IDs found for {season}",
        )

    # 1. Get team-level totals from team_season_batting
    team_stmt = select(
        TeamSeasonBatting.team_id,
        TeamSeasonBatting.games,
        TeamSeasonBatting.plate_appearances,
        TeamSeasonBatting.at_bats,
        TeamSeasonBatting.runs,
        TeamSeasonBatting.hits,
        TeamSeasonBatting.doubles,
        TeamSeasonBatting.triples,
        TeamSeasonBatting.home_runs,
        TeamSeasonBatting.rbi,
        TeamSeasonBatting.stolen_bases,
        TeamSeasonBatting.caught_stealing,
        TeamSeasonBatting.walks,
        TeamSeasonBatting.strikeouts,
        TeamSeasonBatting.intentional_walks,
        TeamSeasonBatting.hbp,
        TeamSeasonBatting.sacrifice_hits,
        TeamSeasonBatting.sacrifice_flies,
        TeamSeasonBatting.gdp,
        TeamSeasonBatting.extra_stats,
    ).where(
        TeamSeasonBatting.season == season,
        TeamSeasonBatting.league == league,
    )
    team_data = session.execute(team_stmt).all()
    team_map = {r.team_id: r for r in team_data if r.team_id in STANDARD_TEAM_CODES}

    if not team_map:
        return build_quality_result(season=season, league=league)

    # 2. Get player-level aggregates per team
    team_code_expr = team_code_expression(session, PlayerSeasonBatting)
    source_filter, selected_source = player_source_filter(session, PlayerSeasonBatting, season, league)
    player_filters = [
        PlayerSeasonBatting.season == season,
        PlayerSeasonBatting.league == league,
        *valid_team_code_filters(
            PlayerSeasonBatting,
            team_code_expr,
        ),
    ]
    if source_filter is not None:
        player_filters.append(source_filter)
    player_agg = (
        select(
            team_code_expr.label("team_code"),
            func.sum(PlayerSeasonBatting.games).label("games"),
            func.sum(PlayerSeasonBatting.plate_appearances).label("plate_appearances"),
            func.sum(PlayerSeasonBatting.at_bats).label("at_bats"),
            func.sum(PlayerSeasonBatting.runs).label("runs"),
            func.sum(PlayerSeasonBatting.hits).label("hits"),
            func.sum(PlayerSeasonBatting.doubles).label("doubles"),
            func.sum(PlayerSeasonBatting.triples).label("triples"),
            func.sum(PlayerSeasonBatting.home_runs).label("home_runs"),
            func.sum(PlayerSeasonBatting.rbi).label("rbi"),
            func.sum(PlayerSeasonBatting.stolen_bases).label("stolen_bases"),
            func.sum(PlayerSeasonBatting.caught_stealing).label("caught_stealing"),
            func.sum(PlayerSeasonBatting.walks).label("walks"),
            func.sum(PlayerSeasonBatting.strikeouts).label("strikeouts"),
            func.sum(PlayerSeasonBatting.intentional_walks).label("intentional_walks"),
            func.sum(PlayerSeasonBatting.hbp).label("hbp"),
            func.sum(PlayerSeasonBatting.sacrifice_hits).label("sacrifice_hits"),
            func.sum(PlayerSeasonBatting.sacrifice_flies).label("sacrifice_flies"),
            func.sum(PlayerSeasonBatting.gdp).label("gdp"),
        )
        .where(*player_filters)
        .group_by(team_code_expr)
    )
    player_data = session.execute(player_agg).all()
    player_map = {r.team_code: r for r in player_data if r.team_code}

    mismatches = []
    unavailable_fields: set[str] = set()
    semantics_exempt_diffs: list[str] = []
    for team_id, team_r in team_map.items():
        player_r = player_map.get(team_id)
        if player_r is None:
            mismatches.append(
                {
                    "team_id": team_id,
                    "issue": "No player season batting records for this team",
                },
            )
            continue

        diffs, player_unavailable, player_semantics_exempt = _team_batting_stat_diffs(team_r, player_r)
        unavailable_fields.update(player_unavailable)
        semantics_exempt_diffs.extend(f"{team_id}: {detail}" for detail in player_semantics_exempt)

        if diffs:
            mismatches.append(
                {
                    "team_id": team_id,
                    "issue": "Team batting stats mismatch with player sum",
                    "diffs": diffs[:10],
                },
            )

    result = build_quality_result(
        season=season,
        league=league,
        checked_players=len(team_map),
        mismatches=mismatches,
    )
    result["player_source"] = selected_source
    result["unavailable_fields"] = sorted(unavailable_fields)
    result["semantics_exempt_fields"] = sorted(OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS)
    result["semantics_exempt_diffs"] = semantics_exempt_diffs[:10]
    result["team_source"] = summarize_team_provenance(team_map.values())
    result["cross_checkable"] = any_cross_checkable(team_map.values())
    return result


def validate_season_team_pitching(session: Session, season: int, league: str = "REGULAR") -> dict[str, Any]:
    """Compare TeamSeasonPitching with PlayerSeasonPitching sum grouped by team.

    Args:
        session: Session.
        season: Season year.
        league: League.

    """
    if league != "REGULAR":
        return build_quality_result(season=season, league=league)

    reg_season_ids = get_regular_season_ids(session, season)
    if not reg_season_ids:
        return build_quality_result(
            season=season,
            league=league,
            error=f"No Regular Season IDs found for {season}",
        )

    # 1. Get team-level totals from team_season_pitching
    team_stmt = select(
        TeamSeasonPitching.team_id,
        TeamSeasonPitching.games,
        TeamSeasonPitching.wins,
        TeamSeasonPitching.losses,
        TeamSeasonPitching.saves,
        TeamSeasonPitching.holds,
        TeamSeasonPitching.innings_pitched,
        TeamSeasonPitching.runs_allowed,
        TeamSeasonPitching.earned_runs,
        TeamSeasonPitching.hits_allowed,
        TeamSeasonPitching.home_runs_allowed,
        TeamSeasonPitching.walks_allowed,
        TeamSeasonPitching.strikeouts,
        TeamSeasonPitching.innings_outs,
        TeamSeasonPitching.intentional_walks,
        TeamSeasonPitching.hit_batters,
        TeamSeasonPitching.tbf,
        TeamSeasonPitching.complete_games,
        TeamSeasonPitching.shutouts,
        TeamSeasonPitching.wild_pitches,
        TeamSeasonPitching.balks,
        TeamSeasonPitching.sacrifices_allowed,
        TeamSeasonPitching.sacrifice_flies_allowed,
        TeamSeasonPitching.extra_stats,
    ).where(
        TeamSeasonPitching.season == season,
        TeamSeasonPitching.league == league,
    )
    team_data = session.execute(team_stmt).all()
    team_map = {r.team_id: r for r in team_data if r.team_id in STANDARD_TEAM_CODES}

    if not team_map:
        return build_quality_result(season=season, league=league)

    # 2. Get player-level aggregates per team
    team_code_expr = team_code_expression(session, PlayerSeasonPitching)
    source_filter, selected_source = player_source_filter(session, PlayerSeasonPitching, season, league)
    player_filters = [
        PlayerSeasonPitching.season == season,
        PlayerSeasonPitching.league == league,
        *valid_team_code_filters(
            PlayerSeasonPitching,
            team_code_expr,
        ),
    ]
    if source_filter is not None:
        player_filters.append(source_filter)
    player_agg = (
        select(
            team_code_expr.label("team_code"),
            func.sum(PlayerSeasonPitching.games).label("games"),
            func.sum(PlayerSeasonPitching.wins).label("wins"),
            func.sum(PlayerSeasonPitching.losses).label("losses"),
            func.sum(PlayerSeasonPitching.saves).label("saves"),
            func.sum(PlayerSeasonPitching.holds).label("holds"),
            func.sum(PlayerSeasonPitching.innings_outs).label("innings_outs"),
            func.sum(PlayerSeasonPitching.runs_allowed).label("runs_allowed"),
            func.sum(PlayerSeasonPitching.earned_runs).label("earned_runs"),
            func.sum(PlayerSeasonPitching.hits_allowed).label("hits_allowed"),
            func.sum(PlayerSeasonPitching.home_runs_allowed).label("home_runs_allowed"),
            func.sum(PlayerSeasonPitching.walks_allowed).label("walks_allowed"),
            func.sum(PlayerSeasonPitching.strikeouts).label("strikeouts"),
            func.sum(PlayerSeasonPitching.intentional_walks).label("intentional_walks"),
            func.sum(PlayerSeasonPitching.hit_batters).label("hit_batters"),
            func.sum(PlayerSeasonPitching.tbf).label("tbf"),
            func.sum(PlayerSeasonPitching.complete_games).label("complete_games"),
            func.sum(PlayerSeasonPitching.shutouts).label("shutouts"),
            func.sum(PlayerSeasonPitching.wild_pitches).label("wild_pitches"),
            func.sum(PlayerSeasonPitching.balks).label("balks"),
            func.sum(PlayerSeasonPitching.sacrifices_allowed).label("sacrifices_allowed"),
            func.sum(PlayerSeasonPitching.sacrifice_flies_allowed).label("sacrifice_flies_allowed"),
        )
        .where(*player_filters)
        .group_by(team_code_expr)
    )
    player_data = session.execute(player_agg).all()
    player_map = {r.team_code: r for r in player_data if r.team_code}

    mismatches = []
    unavailable_fields: set[str] = set()
    all_semantics_exempt_diffs: list[str] = []
    for team_id, team_r in team_map.items():
        player_r = player_map.get(team_id)
        if player_r is None:
            mismatches.append(
                {
                    "team_id": team_id,
                    "issue": "No player season pitching records for this team",
                },
            )
            continue

        player_unavailable = frozenset(field for field in PITCHING_TEAM_STAT_FIELDS if getattr(player_r, field) is None)
        unavailable_fields.update(player_unavailable)
        diffs, semantics_exempt_diffs = _team_pitching_stat_diffs(
            team_r,
            player_r,
            unavailable_fields=player_unavailable,
        )
        all_semantics_exempt_diffs.extend(f"{team_id}: {detail}" for detail in semantics_exempt_diffs)

        # Compare innings_pitched (special: float, not integer)
        team_ip = team_r.innings_pitched or 0.0
        if player_r.innings_outs is None:
            unavailable_fields.add("innings_pitched")
        else:
            player_outs = player_r.innings_outs
            expected_outs = int(team_ip * 3 + 0.5) if team_ip else 0
            if abs(player_outs - expected_outs) > MAX_OUTS:
                diffs.append(
                    f"innings_pitched: team_ip={team_ip} ({expected_outs} outs) player_outs={player_outs}",
                )

        if diffs:
            mismatches.append(
                {
                    "team_id": team_id,
                    "issue": "Team pitching stats mismatch with player sum",
                    "diffs": diffs[:10],
                    "semantics_exempt_diffs": semantics_exempt_diffs[:10],
                },
            )

    result = build_quality_result(
        season=season,
        league=league,
        checked_players=len(team_map),
        mismatches=mismatches,
    )
    result["player_source"] = selected_source
    result["unavailable_fields"] = sorted(unavailable_fields)
    result["semantics_exempt_fields"] = sorted(OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS)
    result["semantics_exempt_diffs"] = all_semantics_exempt_diffs[:10]
    result["team_source"] = summarize_team_provenance(team_map.values())
    result["cross_checkable"] = any_cross_checkable(team_map.values())
    return result
