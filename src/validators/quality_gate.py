"""Statistical quality gate for KBO data."""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import TYPE_CHECKING, Any, Protocol

from sqlalchemy import case, column, func, or_, select, text
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import load_only

from src.constants import IP_FRAC_THIRD, IP_FRAC_TWO_THIRDS, MAX_OUTS
from src.models.base import Base
from src.models.game import Game, GameBattingStat, GamePitchingStat
from src.models.player import PlayerSeasonBatting, PlayerSeasonPitching
from src.models.team_stats import TeamSeasonBatting, TeamSeasonPitching
from src.utils.game_status import COMPLETED_LIKE_GAME_STATUSES
from src.utils.team_codes import STANDARD_TEAM_CODES

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from sqlalchemy.orm import Session
    from sqlalchemy.sql.elements import ColumnElement

AGGREGATE_TEAM_CODES = ("", "합계", "TOTAL", "ALL", "-")
INVALID_TEAM_CODES = (*AGGREGATE_TEAM_CODES, "EA", "WE")
BATTING_PA_ABSOLUTE_TOLERANCE = 2
BATTING_PA_RELATIVE_TOLERANCE = 0.005
PITCHING_OUTS_RELATIVE_TOLERANCE = 0.01
TEAM_STAT_ABSOLUTE_TOLERANCE = 5
FUTURES_BATTING_TOLERANCE = 0.005
FUTURES_PITCHING_TOLERANCE = 0.01
FUTURES_FIP_TOLERANCE = 0.02
# Team decisions and earned runs can differ from sums of player-season rows because
# official team tables use different source semantics and decision attribution.
OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS = frozenset(
    {"earned_runs", "wins", "losses", "stolen_bases", "caught_stealing"},
)
BATTING_TEAM_STAT_FIELDS = (
    "plate_appearances",
    "at_bats",
    "runs",
    "hits",
    "doubles",
    "triples",
    "home_runs",
    "rbi",
    "stolen_bases",
    "caught_stealing",
    "walks",
    "strikeouts",
    "intentional_walks",
    "hbp",
    "sacrifice_hits",
    "sacrifice_flies",
    "gdp",
)
PITCHING_TEAM_STAT_FIELDS = (
    "wins",
    "losses",
    "saves",
    "holds",
    "runs_allowed",
    "earned_runs",
    "hits_allowed",
    "home_runs_allowed",
    "walks_allowed",
    "strikeouts",
    "intentional_walks",
    "hit_batters",
    "tbf",
    "complete_games",
    "shutouts",
    "wild_pitches",
    "balks",
    "sacrifices_allowed",
    "sacrifice_flies_allowed",
)
PLAYER_SEASON_SOURCE_PRIORITY = (
    "OFFICIAL_ARCHIVE",
    "CRAWLER",
    "FINAL_VERIFICATION",
    "MANUAL_RECALC",
    "AGGREGATED",
    "RECALC",
    "PROFILE",
    # Written by both player crawlers when the source page was blocked and the season
    # line was rebuilt from game rows; ``audit_fallback_stats`` treats these as official
    # values. Unranked, the source ranking fell through to its else branch and the gate
    # read whichever row sorted next -- for a player whose team code drifted, another
    # team's total.
    "AUDIT_FIX",
    "FALLBACK_AUTO",
    "FALLBACK",
    "FALLBACK_BACKFILL",
    "ROLLUP",
)
CUMULATIVE_SOURCE_PRIORITY = (
    "AGGREGATED",
    *(source for source in PLAYER_SEASON_SOURCE_PRIORITY if source != "AGGREGATED"),
)

# The cumulative tables allow several rows per player-season because ``team_code``
# is part of the unique key, so a collapse rule has to pick one.  Ranking the
# sources is the first half of that rule; the attributes below decide the rest.
_CUMULATIVE_SOURCE_RANK = {source: rank for rank, source in enumerate(CUMULATIVE_SOURCE_PRIORITY)}

# Attributes that measure how much of a season a row covers, in the order they
# are tried.  Pitching counts outs and batting counts plate appearances, and a
# row that carries neither still compares on the remaining keys.
_CUMULATIVE_VOLUME_ATTRIBUTES = ("innings_outs", "plate_appearances")

# ``INVALID_TEAM_CODES`` is a tuple because it is also used as a SQL ``IN``
# payload; the collapse rule needs membership, not order.
_INVALID_TEAM_CODE_SET = frozenset(code.strip().upper() for code in INVALID_TEAM_CODES)


class PitchingCumulativeRow(Protocol):
    """Minimal row shape needed to resolve cumulative pitching outs."""

    innings_outs: int | None
    extra_stats: dict[str, Any] | None
    innings_pitched: float | str | None


def _batting_pa_mismatch(diff: int, cumulative_pa: int) -> bool:
    """Return True when transactional PA exceeds cumulative PA beyond tolerance."""
    return diff > BATTING_PA_ABSOLUTE_TOLERANCE and diff / (cumulative_pa or 1) > BATTING_PA_RELATIVE_TOLERANCE


def _team_stat_mismatch(diff: int, threshold: int = TEAM_STAT_ABSOLUTE_TOLERANCE) -> bool:
    """Return True when absolute team/player stat difference exceeds threshold."""
    return abs(diff) > threshold


# The team pages are parsed into these rows, so their provenance travels in extra_stats.
# Normalized to upper case because the markers are written by crawlers, not by this module.
TEAM_STATS_SCRAPED_SOURCE = "KBO_TEAM_PAGE"
TEAM_STATS_AGGREGATED_SOURCE = "PLAYER_ROLLUP"


def _normalize_source_marker(value: object) -> str | None:
    """Return an upper-cased source marker, or None when the value is not one.

    Only real strings count. A row object that was never given a marker can answer
    this attribute with a placeholder, and a placeholder is not provenance.
    """
    if isinstance(value, str) and value.strip():
        return value.strip().upper()
    return None


def _team_row_source(row: object) -> str | None:
    """Return the provenance marker a team season row was written with.

    ``extra_stats`` is where the crawlers already record it -- parsed rows carry the
    page they came from, aggregated rows carry the rollup that produced them. The
    ``source`` column fallback keeps a future dedicated column working without a
    second code path here.
    """
    extra_stats = getattr(row, "extra_stats", None)
    if isinstance(extra_stats, dict):
        marker = _normalize_source_marker(extra_stats.get("source"))
        if marker:
            return marker

    return _normalize_source_marker(getattr(row, "source", None))


def _is_cross_checkable(row: object) -> bool:
    """Return whether comparing this team row against player sums checks anything.

    Only a total read from the official team page is independent of the player rows.
    A total summed from those same rows agrees with them by construction, so a green
    result there means "nothing was compared" rather than "two sources agreed".
    """
    return _team_row_source(row) == TEAM_STATS_SCRAPED_SOURCE


def _team_pitching_stat_diffs(
    team_row: object,
    player_row: object,
    *,
    unavailable_fields: frozenset[str] = frozenset(),
) -> tuple[list[str], list[str]]:
    """Compare team/player pitching fields and separate non-blocking differences."""
    diffs: list[str] = []
    semantics_exempt_diffs: list[str] = []
    for field in PITCHING_TEAM_STAT_FIELDS:
        if field in unavailable_fields:
            continue
        team_value = getattr(team_row, field) or 0
        player_value = getattr(player_row, field) or 0
        diff = abs(team_value - player_value)
        if not _team_stat_mismatch(diff):
            continue
        detail = f"{field}: team={team_value} player_sum={player_value} diff={diff}"
        if field in OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS:
            semantics_exempt_diffs.append(detail)
        else:
            diffs.append(detail)
    return diffs, semantics_exempt_diffs


def _team_batting_stat_diffs(
    team_row: object,
    player_row: object,
) -> tuple[list[str], set[str], list[str]]:
    """Compare team/player batting fields and separate unavailable/non-blocking fields."""
    diffs: list[str] = []
    unavailable_fields: set[str] = set()
    semantics_exempt_diffs: list[str] = []
    for field in BATTING_TEAM_STAT_FIELDS:
        player_value = getattr(player_row, field)
        if player_value is None:
            unavailable_fields.add(field)
            continue
        team_value = getattr(team_row, field) or 0
        diff = abs(team_value - (player_value or 0))
        if _team_stat_mismatch(diff):
            detail = f"{field}: team={team_value} player_sum={player_value} diff={diff}"
            if field in OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS:
                semantics_exempt_diffs.append(detail)
            else:
                diffs.append(detail)
    return diffs, unavailable_fields, semantics_exempt_diffs


def _pa_formula_expected(
    ab: int | None,
    bb: int | None,
    hbp: int | None,
    sh: int | None,
    sf: int | None,
) -> int:
    """Return expected PA formula: AB + BB + HBP + SH + SF."""
    return (ab or 0) + (bb or 0) + (hbp or 0) + (sh or 0) + (sf or 0)


def _ip_to_outs_float(team_ip: float | None) -> int:
    """Convert team innings_pitched (float) to outs (int), round-half-up."""
    if not team_ip:
        return 0
    return int(team_ip * 3 + 0.5)


def _round_stat_half_up(value: float) -> float:
    """Round a displayed statistical value using conventional half-up rounding."""
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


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
        """Fetch season_ids that correspond to Regular Season (league_type_code=0).

        Args:
            year: Season year.
            year: Season year.

        """
        stmt = text("SELECT season_id FROM kbo_seasons WHERE season_year = :year AND league_type_code = 0")

        result = self.session.execute(stmt, {"year": year}).scalars().all()
        return [int(r) for r in result]

    def _result(
        self,
        *,
        season: int,
        league: str,
        checked_players: int = 0,
        mismatches: list[dict[str, Any]] | None = None,
        error: str | None = None,
    ) -> dict[str, Any]:
        mismatches = mismatches or []
        return {
            "season": season,
            "league": league,
            "checked_players": checked_players,
            "mismatches": mismatches,
            "ok": not error and len(mismatches) == 0,
            "error": error,
        }

    def _team_code_expression(self, model: type[Base]) -> ColumnElement[object]:
        """Use canonical team code only when the target schema has that column."""
        try:
            bind = self.session.get_bind()
            columns = {str(column["name"]).lower() for column in sa_inspect(bind).get_columns(model.__tablename__)}
            if "canonical_team_code" not in columns:
                return model.team_code  # type: ignore[attr-defined]
        except SQLAlchemyError, AttributeError, TypeError:
            pass
        return func.coalesce(
            model.canonical_team_code,  # type: ignore[attr-defined]
            model.team_code,  # type: ignore[attr-defined]
        )

    def _player_source_filter(
        self,
        model: type[PlayerSeasonBatting | PlayerSeasonPitching],
        season: int,
        league: str,
    ) -> tuple[ColumnElement[bool] | None, str | None]:
        """Select the highest-priority source available for one season/league."""
        try:
            bind = self.session.get_bind()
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
            partition_by.append(self._team_code_expression(model))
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
            self.session.execute(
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

    @staticmethod
    def _summarize_team_provenance(rows: Iterable[Any]) -> str | None:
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

    @classmethod
    def _any_cross_checkable(cls, rows: Iterable[Any]) -> bool:
        """Return whether at least one compared team total was an independent read."""
        return any(_is_cross_checkable(row) for row in rows)

    @staticmethod
    def _cumulative_row_order(row: object) -> tuple[int, int, int, int]:
        """Return a sort key where the smallest tuple is the row to keep.

        The keys are, in order: the source rank, whether the row's team code was
        resolved to a real franchise, how much of the season the row covers, and
        finally the row id.

        The resolution check comes before volume because the two answer
        different questions.  Volume says how much of a season a row claims to
        describe; resolution says whether that claim could be tied back to a
        real franchise.  A line filed under an all-star pseudo team (``EA`` /
        ``WE``) is not a franchise, so ranking on size first would keep a row the
        rest of the pipeline already treats as invalid -- ``INVALID_TEAM_CODES``
        contains both pseudo codes.

        A row is resolved when ``canonical_team_code or team_code`` names
        something outside ``INVALID_TEAM_CODES``.  That is the same reading the
        rest of the repository uses (``canonical_team_code or team_code``), and
        it is why a NULL canonical is not itself a defect: the resolver leaves
        the column empty when the raw code is already canonical.  Treating NULL
        canonical as unresolved would rank a real ``LT`` row below a pseudo row
        that happened to carry a resolved franchise.

        Resolution settles exactly one group in the data measured on 2026-12-02:
        player 56536 in 2026 REGULAR pitching holds an ``EA`` row with 98 outs
        and an ``LT`` row with 177 outs, both from ``CRAWLER``, and the season
        page reports 177.  Volume settles one batting group, rank settles 21
        groups and the id settles 55, so no key here is decorative -- and none of
        them is the physical row order, which is what used to decide.

        The id is the last key so that a group of rows identical in every other
        respect still resolves the same way on every run.
        """
        source = str(getattr(row, "source", "") or "").strip().upper()
        rank = _CUMULATIVE_SOURCE_RANK.get(source, len(CUMULATIVE_SOURCE_PRIORITY))
        canonical = getattr(row, "canonical_team_code", None)
        resolved_code = str(canonical or getattr(row, "team_code", None) or "").strip().upper()
        unresolved = 0 if resolved_code and resolved_code not in _INVALID_TEAM_CODE_SET else 1
        volume = 0
        for attribute in _CUMULATIVE_VOLUME_ATTRIBUTES:
            value = getattr(row, attribute, None)
            if value is not None:
                volume = -int(value)
                break
        row_id = getattr(row, "id", None)
        # Real ids are positive, so the negated value sorts larger ids first.
        # A row without an id sorts after every identified row instead of
        # silently outranking one.
        identity = -int(row_id) if isinstance(row_id, int) else 1
        return (rank, unresolved, volume, identity)

    @classmethod
    def _cumulative_map(cls, rows: Sequence[Any]) -> dict[Any, Any]:
        """Collapse cumulative rows to one per player, deterministically.

        Ties used to be decided by whatever order the database returned, which
        made the gate's verdict depend on physical row order rather than on the
        data.  ``_cumulative_row_order`` replaces that with a total order, so a
        ``VACUUM`` cannot flip a result.
        """
        cumulative_map: dict[Any, Any] = {}
        for row in rows:
            player_id = getattr(row, "player_id", None)
            current = cumulative_map.get(player_id)
            if current is None or cls._cumulative_row_order(row) < cls._cumulative_row_order(current):
                cumulative_map[player_id] = row
        return cumulative_map

    def _is_oracle(self) -> bool:
        """Return whether the active quality-gate connection uses Oracle."""
        try:
            return self.session.get_bind().dialect.name == "oracle"
        except AttributeError, TypeError:
            return False

    @staticmethod
    def _valid_team_code_filters(
        model: type[Base],
        team_expr: ColumnElement[object] | None = None,
        *,
        exclude_empty_string: bool = False,
    ) -> tuple[Any, ...]:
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

    def validate_season_batting(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Compare PlayerSeasonBatting (cumulative) with GameBattingStat sum (transactional).

        Args:
            season: Season year.
            league: League.
            season: Season year.
            league: League.

        """
        if league != "REGULAR":
            return self._result(season=season, league=league)

        reg_season_ids = self._get_regular_season_ids(season)
        if not reg_season_ids:
            return self._result(
                season=season,
                league=league,
                error=f"No Regular Season IDs found for {season}",
            )

        # 1. Get cumulative totals per player
        cumulative_stmt = select(
            PlayerSeasonBatting.id,
            PlayerSeasonBatting.player_id,
            PlayerSeasonBatting.plate_appearances,
            PlayerSeasonBatting.hits,
            PlayerSeasonBatting.runs,
            PlayerSeasonBatting.home_runs,
            PlayerSeasonBatting.team_code,
            PlayerSeasonBatting.canonical_team_code,
            PlayerSeasonBatting.source,
        ).where(
            PlayerSeasonBatting.season == season,
            PlayerSeasonBatting.league == league,
        )
        cumulative_data = self.session.execute(cumulative_stmt).all()
        cumulative_map = self._cumulative_map(cumulative_data)

        # 2. Get transactional totals per player
        transactional_stmt = (
            select(
                GameBattingStat.player_id,
                func.sum(GameBattingStat.plate_appearances).label("pa"),
                func.sum(GameBattingStat.hits).label("hits"),
                func.sum(GameBattingStat.runs).label("runs"),
                func.sum(GameBattingStat.home_runs).label("hr"),
            )
            .join(
                Game,
                Game.game_id == GameBattingStat.game_id,
            )
            .where(
                Game.game_status.in_(tuple(COMPLETED_LIKE_GAME_STATUSES)),
                Game.season_id.in_(reg_season_ids),
            )
            .group_by(GameBattingStat.player_id)
        )

        transactional_data = self.session.execute(transactional_stmt).all()
        mismatches = []
        for row in transactional_data:
            pid = row.player_id
            if pid is None:
                continue
            if pid not in cumulative_map:
                mismatches.append(
                    {
                        "player_id": pid,
                        "issue": "Missing cumulative record",
                        "transactional": {"pa": row.pa, "hits": row.hits},
                    },
                )
                continue

            cum = cumulative_map[pid]
            # Allow 0.5% tolerance or small absolute diff (1-2 units)
            # because KBO site sometimes has sync delay between summary and detail
            diff = (row.pa or 0) - (cum.plate_appearances or 0)
            if _batting_pa_mismatch(diff, cum.plate_appearances or 0):
                mismatches.append(
                    {
                        "player_id": pid,
                        "issue": "Transactional PA > Cumulative PA",
                        "cumulative": cum.plate_appearances,
                        "transactional": row.pa,
                    },
                )

        return self._result(
            season=season,
            league=league,
            checked_players=len(transactional_data),
            mismatches=mismatches,
        )

    @staticmethod
    def _resolve_pitching_cumulative_outs(cumulative_row: PitchingCumulativeRow) -> int | None:
        cum_outs = cumulative_row.innings_outs
        if cum_outs is not None:
            return int(cum_outs)
        if cumulative_row.extra_stats and "innings_outs" in cumulative_row.extra_stats:
            return int(cumulative_row.extra_stats["innings_outs"])
        if cumulative_row.innings_pitched is None:
            return None
        ip = float(cumulative_row.innings_pitched)
        whole = int(ip)
        frac = round((ip - whole) * 100)
        if frac == IP_FRAC_THIRD:
            return whole * 3 + 1
        if frac == IP_FRAC_TWO_THIRDS:
            return whole * 3 + 2
        return whole * 3

    @staticmethod
    def _pitching_outs_mismatch(row: object, cumulative_outs: int | None) -> dict[str, Any] | None:
        diff = (row.outs or 0) - (cumulative_outs or 0)  # type: ignore[attr-defined]
        if diff <= MAX_OUTS or (
            cumulative_outs is not None and diff / (cumulative_outs or 1) <= PITCHING_OUTS_RELATIVE_TOLERANCE
        ):
            return None
        return {
            "player_id": row.player_id,  # type: ignore[attr-defined]
            "issue": "Transactional Outs > Cumulative Outs",
            "cumulative": cumulative_outs,
            "transactional": row.outs,  # type: ignore[attr-defined]
        }

    @staticmethod
    def _pitching_decision_issue(values: Sequence[object]) -> str | None:
        """Return why a season pitching line is physically impossible, or None.

        ``values`` is (wins, losses, saves, holds, games, games_started). One
        appearance yields at most one decision -- win, loss, save and hold are
        mutually exclusive outcomes of the same outing -- and at most one
        start. Non-integer values (NULLs, and the loose attribute carriers test
        doubles pass as rows) read as zero rather than raising: the gate's job
        is to compare recorded numbers, and a missing number is the outs and
        rate checks' concern, not this one's.
        """

        def _int_or_zero(value: object) -> int:
            return value if isinstance(value, int) and not isinstance(value, bool) else 0

        wins, losses, saves, holds, games, games_started = (_int_or_zero(v) for v in values)
        if wins < 0 or losses < 0 or saves < 0 or holds < 0 or games < 0 or games_started < 0:
            return (
                f"Negative values found (games={games}, W={wins}, L={losses}, S={saves}, H={holds}, GS={games_started})"
            )
        if wins + losses + saves + holds > games:
            return f"W+L+S+H ({wins + losses + saves + holds}) > Games ({games})"
        if games_started > games:
            return f"Games Started ({games_started}) > Games ({games})"
        return None

    @staticmethod
    def _missing_pitching_cumulative_record(row: object) -> dict[str, Any]:
        return {
            "player_id": row.player_id,  # type: ignore[attr-defined]
            "issue": "Missing cumulative record",
            "transactional": {"outs": row.outs, "wins": row.wins},  # type: ignore[attr-defined]
        }

    def validate_season_pitching(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Compare PlayerSeasonPitching (cumulative) with GamePitchingStat sum (transactional).

        Args:
            season: Season year.
            league: League.
            season: Season year.
            league: League.

        """
        if league != "REGULAR":
            return self._result(season=season, league=league)

        reg_season_ids = self._get_regular_season_ids(season)
        if not reg_season_ids:
            return self._result(
                season=season,
                league=league,
                error=f"No Regular Season IDs found for {season}",
            )

        cumulative_stmt = select(
            PlayerSeasonPitching.id,
            PlayerSeasonPitching.player_id,
            PlayerSeasonPitching.innings_outs,
            PlayerSeasonPitching.innings_pitched,
            PlayerSeasonPitching.extra_stats,
            PlayerSeasonPitching.wins,
            PlayerSeasonPitching.losses,
            PlayerSeasonPitching.saves,
            PlayerSeasonPitching.holds,
            PlayerSeasonPitching.games,
            PlayerSeasonPitching.games_started,
            PlayerSeasonPitching.strikeouts,
            PlayerSeasonPitching.team_code,
            PlayerSeasonPitching.canonical_team_code,
            PlayerSeasonPitching.source,
        ).where(
            PlayerSeasonPitching.season == season,
            PlayerSeasonPitching.league == league,
        )
        cumulative_data = self.session.execute(cumulative_stmt).all()
        cumulative_map = self._cumulative_map(cumulative_data)

        # Wins come from the per-game decision column, never from summing
        # GamePitchingStat.wins: that column holds the season-to-date snapshot
        # printed on the boxscore at crawl time, so summing it counts the same
        # win once per appearance after it happened.
        transactional_stmt = (
            select(
                GamePitchingStat.player_id,
                func.sum(GamePitchingStat.innings_outs).label("outs"),
                func.sum(case((GamePitchingStat.decision == "W", 1), else_=0)).label("wins"),
                func.sum(GamePitchingStat.strikeouts).label("so"),
            )
            .join(
                Game,
                Game.game_id == GamePitchingStat.game_id,
            )
            .where(
                Game.game_status.in_(tuple(COMPLETED_LIKE_GAME_STATUSES)),
                Game.season_id.in_(reg_season_ids),
            )
            .group_by(GamePitchingStat.player_id)
        )

        transactional_data = self.session.execute(transactional_stmt).all()
        mismatches = []
        for row in transactional_data:
            pid = row.player_id
            if pid is None:
                continue
            if pid not in cumulative_map:
                mismatches.append(self._missing_pitching_cumulative_record(row))
                continue

            cum = cumulative_map[pid]
            # The row the source-priority collapse selected is the row downstream
            # readers aggregate, so its decisions must be physically possible:
            # at most one of W/L/S/H and at most one start per appearance. Rows
            # the collapse did not select are the regression pack's concern.
            decision_issue = self._pitching_decision_issue(
                (
                    getattr(cum, "wins", None),
                    getattr(cum, "losses", None),
                    getattr(cum, "saves", None),
                    getattr(cum, "holds", None),
                    getattr(cum, "games", None),
                    getattr(cum, "games_started", None),
                ),
            )
            if decision_issue:
                mismatches.append({"player_id": pid, "issue": f"Impossible pitching decisions: {decision_issue}"})
            cum_outs = self._resolve_pitching_cumulative_outs(cum)
            mismatch = self._pitching_outs_mismatch(row, cum_outs)
            if mismatch:
                mismatches.append(mismatch)

        return self._result(
            season=season,
            league=league,
            checked_players=len(transactional_data),
            mismatches=mismatches,
        )

    def validate_season_pa_formula(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Validate PA = AB + BB + HBP + SH + SF consistency for game batting stats.

        Args:
            season: Season year.
            league: League.
            season: Season year.
            league: League.

        """
        if league != "REGULAR":
            return self._result(season=season, league=league)

        reg_season_ids = self._get_regular_season_ids(season)
        if not reg_season_ids:
            return self._result(
                season=season,
                league=league,
                error=f"No Regular Season IDs found for {season}",
            )

        # Get transactional totals per player from game_batting_stats
        transactional_stmt = (
            select(
                GameBattingStat.player_id,
                func.sum(GameBattingStat.plate_appearances).label("pa"),
                func.sum(GameBattingStat.at_bats).label("ab"),
                func.sum(GameBattingStat.walks).label("bb"),
                func.sum(GameBattingStat.hbp).label("hbp"),
                func.sum(GameBattingStat.sacrifice_hits).label("sh"),
                func.sum(GameBattingStat.sacrifice_flies).label("sf"),
            )
            .join(
                Game,
                Game.game_id == GameBattingStat.game_id,
            )
            .where(
                Game.game_status.in_(tuple(COMPLETED_LIKE_GAME_STATUSES)),
                Game.season_id.in_(reg_season_ids),
            )
            .group_by(GameBattingStat.player_id)
        )

        transactional_data = self.session.execute(transactional_stmt).all()
        mismatches = []
        for row in transactional_data:
            pid = row.player_id
            if pid is None:
                continue

            # Calculate expected PA from components
            expected_pa = (row.ab or 0) + (row.bb or 0) + (row.hbp or 0) + (row.sh or 0) + (row.sf or 0)
            actual_pa = row.pa or 0

            if actual_pa != expected_pa:
                mismatches.append(
                    {
                        "player_id": pid,
                        "issue": "PA formula mismatch",
                        "expected_pa": expected_pa,
                        "actual_pa": actual_pa,
                        "difference": actual_pa - expected_pa,
                    },
                )

        return self._result(
            season=season,
            league=league,
            checked_players=len(transactional_data),
            mismatches=mismatches,
        )

    def validate_season_team_batting(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Compare TeamSeasonBatting with PlayerSeasonBatting sum grouped by team.

        Args:
            season: Season year.
            league: League.
            season: Season year.
            league: League.

        """
        if league != "REGULAR":
            return self._result(season=season, league=league)

        reg_season_ids = self._get_regular_season_ids(season)
        if not reg_season_ids:
            return self._result(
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
        team_data = self.session.execute(team_stmt).all()
        team_map = {r.team_id: r for r in team_data if r.team_id in STANDARD_TEAM_CODES}

        if not team_map:
            return self._result(season=season, league=league)

        # 2. Get player-level aggregates per team
        team_code_expr = self._team_code_expression(PlayerSeasonBatting)
        source_filter, selected_source = self._player_source_filter(PlayerSeasonBatting, season, league)
        player_filters = [
            PlayerSeasonBatting.season == season,
            PlayerSeasonBatting.league == league,
            *self._valid_team_code_filters(
                PlayerSeasonBatting,
                team_code_expr,
                exclude_empty_string=self._is_oracle(),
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
        player_data = self.session.execute(player_agg).all()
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

        result = self._result(
            season=season,
            league=league,
            checked_players=len(team_map),
            mismatches=mismatches,
        )
        result["player_source"] = selected_source
        result["unavailable_fields"] = sorted(unavailable_fields)
        result["semantics_exempt_fields"] = sorted(OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS)
        result["semantics_exempt_diffs"] = semantics_exempt_diffs[:10]
        result["team_source"] = self._summarize_team_provenance(team_map.values())
        result["cross_checkable"] = self._any_cross_checkable(team_map.values())
        return result

    def validate_season_team_pitching(self, season: int, league: str = "REGULAR") -> dict[str, Any]:
        """Compare TeamSeasonPitching with PlayerSeasonPitching sum grouped by team.

        Args:
            season: Season year.
            league: League.
            season: Season year.
            league: League.

        """
        if league != "REGULAR":
            return self._result(season=season, league=league)

        reg_season_ids = self._get_regular_season_ids(season)
        if not reg_season_ids:
            return self._result(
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
        team_data = self.session.execute(team_stmt).all()
        team_map = {r.team_id: r for r in team_data if r.team_id in STANDARD_TEAM_CODES}

        if not team_map:
            return self._result(season=season, league=league)

        # 2. Get player-level aggregates per team
        team_code_expr = self._team_code_expression(PlayerSeasonPitching)
        source_filter, selected_source = self._player_source_filter(PlayerSeasonPitching, season, league)
        player_filters = [
            PlayerSeasonPitching.season == season,
            PlayerSeasonPitching.league == league,
            *self._valid_team_code_filters(
                PlayerSeasonPitching,
                team_code_expr,
                exclude_empty_string=self._is_oracle(),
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
        player_data = self.session.execute(player_agg).all()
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

            player_unavailable = frozenset(
                field for field in PITCHING_TEAM_STAT_FIELDS if getattr(player_r, field) is None
            )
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

        result = self._result(
            season=season,
            league=league,
            checked_players=len(team_map),
            mismatches=mismatches,
        )
        result["player_source"] = selected_source
        result["unavailable_fields"] = sorted(unavailable_fields)
        result["semantics_exempt_fields"] = sorted(OFFICIAL_SOURCE_SEMANTICS_EXEMPT_FIELDS)
        result["semantics_exempt_diffs"] = all_semantics_exempt_diffs[:10]
        result["team_source"] = self._summarize_team_provenance(team_map.values())
        result["cross_checkable"] = self._any_cross_checkable(team_map.values())
        return result

    def _check_futures_batting_impossible(self, player: PlayerSeasonBatting) -> str | None:
        pa = player.plate_appearances or 0
        ab = player.at_bats or 0
        hits = player.hits or 0
        doubles = player.doubles or 0
        triples = player.triples or 0
        hr = player.home_runs or 0
        so = player.strikeouts or 0
        walks = player.walks or 0

        if ab > pa:
            return f"AB ({ab}) > PA ({pa})"
        if hits > ab:
            return f"Hits ({hits}) > AB ({ab})"
        if doubles + triples + hr > hits:
            return f"Extra-base hits ({doubles + triples + hr}) > Hits ({hits})"
        if so > pa:
            return f"Strikeouts ({so}) > PA ({pa})"
        if walks > pa:
            return f"Walks ({walks}) > PA ({pa})"
        return None

    def _check_futures_batting_rates(self, player: PlayerSeasonBatting) -> list[str]:
        ab = player.at_bats or 0
        hits = player.hits or 0
        doubles = player.doubles or 0
        triples = player.triples or 0
        hr = player.home_runs or 0
        walks = player.walks or 0
        hbp = player.hbp or 0
        sf = player.sacrifice_flies or 0
        avg = player.avg
        obp = player.obp
        slg = player.slg

        diffs = []
        if ab > 0 and avg is not None:
            expected_avg = round(hits / ab, 3)
            if abs(avg - expected_avg) > FUTURES_BATTING_TOLERANCE:
                diffs.append(f"AVG mismatch: recorded={avg}, expected={expected_avg}")

        obp_denom = ab + walks + hbp + sf
        if player.sacrifice_flies is not None and obp_denom > 0 and obp is not None:
            expected_obp = round((hits + walks + hbp) / obp_denom, 3)
            if abs(obp - expected_obp) > FUTURES_BATTING_TOLERANCE:
                diffs.append(f"OBP mismatch: recorded={obp}, expected={expected_obp}")

        if ab > 0 and slg is not None:
            singles = hits - doubles - triples - hr
            tb = singles + 2 * doubles + 3 * triples + 4 * hr
            expected_slg = round(tb / ab, 3)
            if abs(slg - expected_slg) > FUTURES_BATTING_TOLERANCE:
                diffs.append(f"SLG mismatch: recorded={slg}, expected={expected_slg}")
        return diffs

    def validate_futures_batting(self, season: int) -> dict[str, Any]:
        """Validate Futures batting stats for impossible values and wOBA consistency.

        Args:
            season: Season year.

        """
        import contextlib

        from sqlalchemy.exc import SQLAlchemyError

        from src.aggregators.sabermetrics_calculator import SabermetricsCalculator

        players = (
            self.session.query(PlayerSeasonBatting)
            .options(
                load_only(
                    PlayerSeasonBatting.player_id,
                    PlayerSeasonBatting.plate_appearances,
                    PlayerSeasonBatting.at_bats,
                    PlayerSeasonBatting.hits,
                    PlayerSeasonBatting.doubles,
                    PlayerSeasonBatting.triples,
                    PlayerSeasonBatting.home_runs,
                    PlayerSeasonBatting.strikeouts,
                    PlayerSeasonBatting.walks,
                    PlayerSeasonBatting.intentional_walks,
                    PlayerSeasonBatting.hbp,
                    PlayerSeasonBatting.sacrifice_flies,
                    PlayerSeasonBatting.avg,
                    PlayerSeasonBatting.obp,
                    PlayerSeasonBatting.slg,
                    PlayerSeasonBatting.extra_stats,
                ),
            )
            .filter(
                PlayerSeasonBatting.season == season,
                PlayerSeasonBatting.league == "FUTURES",
            )
            .all()
        )

        if not players:
            return self._result(season=season, league="FUTURES")

        lg_constants = None
        with contextlib.suppress(SQLAlchemyError, ValueError):
            lg_constants = SabermetricsCalculator.get_league_constants(self.session, season, level="KBO2")

        mismatches = []
        for player in players:
            pid = player.player_id

            impossible_issue = self._check_futures_batting_impossible(player)
            if impossible_issue:
                mismatches.append({"player_id": pid, "issue": f"Impossible batting stats: {impossible_issue}"})
                continue

            rate_diffs = self._check_futures_batting_rates(player)
            mismatches.extend({"player_id": pid, "issue": diff} for diff in rate_diffs)

            if lg_constants and player.extra_stats and "woba" in player.extra_stats:
                woba = player.extra_stats["woba"]
                metrics = SabermetricsCalculator.calculate_batting_metrics(player, lg_constants)
                expected_woba = metrics["woba"]
                if abs(woba - expected_woba) > FUTURES_BATTING_TOLERANCE:
                    mismatches.append(
                        {
                            "player_id": pid,
                            "issue": f"wOBA mismatch: recorded={woba}, calculated={expected_woba}",
                        }
                    )

        return self._result(
            season=season,
            league="FUTURES",
            checked_players=len(players),
            mismatches=mismatches,
        )

    def _check_futures_pitching_impossible(self, player: PlayerSeasonPitching) -> str | None:
        outs = player.innings_outs or 0
        er = player.earned_runs or 0
        r_allowed = player.runs_allowed or 0
        walks_allowed = player.walks_allowed or 0
        so = player.strikeouts or 0

        if er > r_allowed:
            return f"Earned Runs ({er}) > Runs Allowed ({r_allowed})"
        decision_issue = self._pitching_decision_issue(
            (player.wins, player.losses, player.saves, player.holds, player.games, player.games_started),
        )
        if decision_issue:
            return decision_issue
        if outs < 0 or walks_allowed < 0 or so < 0:
            return f"Negative values found (outs={outs}, bb={walks_allowed}, so={so})"
        return None

    def _check_futures_pitching_rates(self, player: PlayerSeasonPitching) -> list[str]:
        outs = player.innings_outs or 0
        er = player.earned_runs or 0
        hits_allowed = player.hits_allowed or 0
        walks_allowed = player.walks_allowed or 0
        era = player.era
        whip = player.whip

        diffs = []
        if outs > 0 and era is not None:
            expected_era = _round_stat_half_up((er * 27) / outs)
            if abs(era - expected_era) > FUTURES_PITCHING_TOLERANCE:
                diffs.append(f"ERA mismatch: recorded={era}, expected={expected_era}")

        if outs > 0 and whip is not None:
            expected_whip = round(((walks_allowed + hits_allowed) * 3) / outs, 2)
            if abs(whip - expected_whip) > FUTURES_PITCHING_TOLERANCE:
                diffs.append(f"WHIP mismatch: recorded={whip}, expected={expected_whip}")
        return diffs

    def validate_futures_pitching(self, season: int) -> dict[str, Any]:
        """Validate Futures pitching stats for impossible values and FIP consistency.

        Args:
            season: Season year.

        """
        import contextlib

        from sqlalchemy.exc import SQLAlchemyError

        from src.aggregators.sabermetrics_calculator import SabermetricsCalculator

        players = (
            self.session.query(PlayerSeasonPitching)
            .options(
                load_only(
                    PlayerSeasonPitching.player_id,
                    PlayerSeasonPitching.games,
                    PlayerSeasonPitching.innings_outs,
                    PlayerSeasonPitching.innings_pitched,
                    PlayerSeasonPitching.wins,
                    PlayerSeasonPitching.losses,
                    PlayerSeasonPitching.saves,
                    PlayerSeasonPitching.holds,
                    PlayerSeasonPitching.runs_allowed,
                    PlayerSeasonPitching.earned_runs,
                    PlayerSeasonPitching.hits_allowed,
                    PlayerSeasonPitching.home_runs_allowed,
                    PlayerSeasonPitching.walks_allowed,
                    PlayerSeasonPitching.strikeouts,
                    PlayerSeasonPitching.hit_batters,
                    PlayerSeasonPitching.era,
                    PlayerSeasonPitching.whip,
                    PlayerSeasonPitching.fip,
                    PlayerSeasonPitching.extra_stats,
                ),
            )
            .filter(
                PlayerSeasonPitching.season == season,
                PlayerSeasonPitching.league == "FUTURES",
            )
            .all()
        )

        if not players:
            return self._result(season=season, league="FUTURES")

        lg_constants = None
        with contextlib.suppress(SQLAlchemyError, ValueError):
            lg_constants = SabermetricsCalculator.get_league_constants(self.session, season, level="KBO2")

        mismatches = []
        for player in players:
            pid = player.player_id

            impossible_issue = self._check_futures_pitching_impossible(player)
            if impossible_issue:
                mismatches.append({"player_id": pid, "issue": f"Impossible pitching stats: {impossible_issue}"})
                continue

            rate_diffs = self._check_futures_pitching_rates(player)
            mismatches.extend({"player_id": pid, "issue": diff} for diff in rate_diffs)

            if lg_constants and player.fip is not None:
                fip = player.fip
                metrics = SabermetricsCalculator.calculate_pitching_metrics(player, lg_constants)
                expected_fip = metrics["fip_adj"]
                if abs(fip - expected_fip) > FUTURES_FIP_TOLERANCE:
                    mismatches.append(
                        {
                            "player_id": pid,
                            "issue": f"FIP mismatch: recorded={fip}, calculated={expected_fip}",
                        }
                    )

        return self._result(
            season=season,
            league="FUTURES",
            checked_players=len(players),
            mismatches=mismatches,
        )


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
