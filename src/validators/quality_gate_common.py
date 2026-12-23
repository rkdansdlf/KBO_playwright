"""Shared constants, protocol, and pure helpers for the statistical quality gate."""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import TYPE_CHECKING, Any, Protocol

from sqlalchemy import text

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from sqlalchemy.orm import Session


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


def get_regular_season_ids(session: Session, year: int) -> list[int]:
    """Fetch season_ids that correspond to Regular Season (league_type_code=0).

    Args:
        session: Session.
        year: Season year.
        year: Season year.

    """
    stmt = text("SELECT season_id FROM kbo_seasons WHERE season_year = :year AND league_type_code = 0")

    result = session.execute(stmt, {"year": year}).scalars().all()
    return [int(r) for r in result]


def build_quality_result(
    *,
    season: int,
    league: str,
    checked_players: int = 0,
    mismatches: list[dict[str, Any]] | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """Build the per-check result payload shared by every gate check."""
    mismatches = mismatches or []
    return {
        "season": season,
        "league": league,
        "checked_players": checked_players,
        "mismatches": mismatches,
        "ok": not error and len(mismatches) == 0,
        "error": error,
    }


def cumulative_row_order(row: object) -> tuple[int, int, int, int]:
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


def build_cumulative_map(
    rows: Sequence[Any],
    *,
    row_order_fn: Callable[[object], tuple[int, int, int, int]],
) -> dict[Any, Any]:
    """Collapse cumulative rows to one per player, deterministically.

    Ties used to be decided by whatever order the database returned, which
    made the gate's verdict depend on physical row order rather than on the
    data.  ``cumulative_row_order`` replaces that with a total order, so a
    ``VACUUM`` cannot flip a result.

    Args:
        rows: Cumulative rows to collapse.
        row_order_fn: Total order that decides which row of a tie is kept.

    """
    cumulative_map: dict[Any, Any] = {}
    for row in rows:
        player_id = getattr(row, "player_id", None)
        current = cumulative_map.get(player_id)
        if current is None or row_order_fn(row) < row_order_fn(current):
            cumulative_map[player_id] = row
    return cumulative_map


def pitching_decision_issue(values: Sequence[object]) -> str | None:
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
        return f"Negative values found (games={games}, W={wins}, L={losses}, S={saves}, H={holds}, GS={games_started})"
    if wins + losses + saves + holds > games:
        return f"W+L+S+H ({wins + losses + saves + holds}) > Games ({games})"
    if games_started > games:
        return f"Games Started ({games_started}) > Games ({games})"
    return None
