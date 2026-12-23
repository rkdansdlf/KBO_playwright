"""Naver schedule API transport and payload mapping for the schedule crawl.

This module holds everything the schedule crawl knows about Naver: the API
endpoints, the status vocabulary, and the conversion of one Naver entry into
the KBO schedule payload schema. It carries no Playwright dependency -- the
browser fallback and the run ledger stay in ``schedule_crawler`` -- so the
HTTP path can be exercised without a page.

Failure reasons are *returned* rather than recorded here. The crawler owns
``_last_failure_reason``; a function that wrote to it would need the crawler
instance, and then this boundary would no longer be pure.
"""

from __future__ import annotations

import calendar
import logging
from typing import TYPE_CHECKING, Any

from src.constants import DATE_STR_LEN
from src.crawlers.failure_taxonomy import FailureCode
from src.crawlers.result import CrawlOutcome, CrawlResult
from src.utils.game_status import (
    GAME_STATUS_CANCELLED,
    GAME_STATUS_COMPLETED,
    GAME_STATUS_LIVE,
    GAME_STATUS_SCHEDULED,
    GAME_STATUS_SUSPENDED,
    GAME_STATUS_UNRESOLVED,
)
from src.utils.schedule_validation import validate_schedule_game_payload
from src.utils.season_classification import (
    ALLSTAR,
    EXHIBITION,
    REGULAR,
    calendar_season_type,
    has_season_calendar,
    season_type_from_naver_game_id,
    season_type_from_naver_round_code,
)
from src.utils.team_codes import normalize_kbo_game_id

if TYPE_CHECKING:
    from src.crawlers.http_client import CrawlerHttpClient

logger = logging.getLogger(__name__)

NAVER_SCHEDULE_API_URL = "https://api-gw.sports.naver.com/schedule/today-games"
NAVER_GAME_DETAIL_API_URL = "https://api-gw.sports.naver.com/schedule/games/{game_id}"
#: Months in which a date-prefixed Naver game may be an exhibition game. Outside
#: them a date-prefixed id is always a regular-season game (postseason ids carry
#: a series prefix), so no detail lookup is needed.
NAVER_EXHIBITION_MONTHS = frozenset({2, 3, 4})
NAVER_SPORTS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.0 Mobile/15E148 Safari/604.1",
    "Origin": "https://m.sports.naver.com",
    "Referer": "https://m.sports.naver.com/",
}
NAVER_STATUS_TO_GAME_STATUS = {
    "BEFORE": GAME_STATUS_SCHEDULED,
    "LIVE": GAME_STATUS_LIVE,
    "RESULT": GAME_STATUS_COMPLETED,
    "CANCEL": GAME_STATUS_CANCELLED,
}
NAVER_DATETIME_MIN_LEN = 16
KBO_HOME_STADIUM_BY_TEAM: dict[str, str] = {
    "OB": "잠실",
    "LG": "잠실",
    "WO": "고척",
    "SK": "문학",
    "KT": "수원",
    "HH": "한밭",
    "HT": "광주",
    "SS": "대구",
    "LT": "사직",
    "NC": "창원",
    "MBC": "잠실",
    "TH": "광주",
    "BG": "한밭",
    "CW": "인천",
}


def naver_season_type(raw: dict[str, Any], game_date: str, day_season_type: str | None) -> tuple[str, bool]:
    """Classify one Naver schedule entry.

    Postseason (and all-star) ids carry the KBO series id as a prefix, so a
    date-prefixed id is never a postseason game; it is an exhibition game
    when the detail lookup or the season calendar says so, otherwise regular.

    Args:
        raw: Naver schedule game entry.
        game_date: Game date as ``YYYYMMDD``.
        day_season_type: Exhibition/regular answer for the day, if looked up.

    Returns:
        ``(season_type, confirmed)``. ``confirmed`` is True only when the type
        was actually established from the game id prefix (a series prefix,
        or a plain date id on a postseason/all-star calendar date, which the
        id itself rules out) or from the detail ``roundCode``. A type taken
        from the calendar or the regular default is not confirmed.

    """
    prefixed = season_type_from_naver_game_id(raw.get("gameId"))
    if prefixed is not None:
        return prefixed, True
    if day_season_type is not None:
        return day_season_type, True
    calendar = calendar_season_type(game_date)
    if calendar == EXHIBITION:
        return EXHIBITION, False
    if calendar is not None and raw.get("gameId"):
        # The calendar says postseason/all-star but the id has no series
        # prefix: the id proves it is not such a game.
        return REGULAR, True
    return REGULAR, False


def naver_game_to_payload(
    raw: dict[str, Any],
    year: int,
    month: int,
    dh_counts: dict[tuple[str, str, str], int],
    *,
    day_season_type: str | None = None,
) -> dict[str, Any] | None:
    """Map a Naver schedule entry to the KBO schedule payload schema.

    Args:
        raw: Naver schedule game entry.
        year: Season year.
        month: Month.
        dh_counts: Double-header counter keyed by (date, away, home).
        day_season_type: Exhibition/regular answer for the day, if looked up.

    Returns:
        Schedule payload or None when the entry is not a valid KBO game.

    """
    away_code = str(raw.get("awayTeamCode") or "").strip()
    home_code = str(raw.get("homeTeamCode") or "").strip()
    if not away_code or not home_code:
        return None
    game_date = str(raw.get("gameDate") or "").replace("-", "")
    if len(game_date) != DATE_STR_LEN or not game_date.isdigit():
        return None

    dh_key = (game_date, away_code, home_code)
    dh_no = dh_counts.get(dh_key, 0)
    dh_counts[dh_key] = dh_no + 1

    game_id = f"{game_date}{away_code}{home_code}{dh_no}"
    raw_status_code = str(raw.get("statusCode") or "").strip()
    status_code = raw_status_code.upper()
    if bool(raw.get("suspended")):
        status = GAME_STATUS_SUSPENDED
    elif bool(raw.get("cancel")) or status_code == "CANCEL":
        status = GAME_STATUS_CANCELLED
    elif not status_code:
        status = GAME_STATUS_SCHEDULED
    elif status_code in NAVER_STATUS_TO_GAME_STATUS:
        status = NAVER_STATUS_TO_GAME_STATUS[status_code]
    else:
        logger.warning(
            "Unknown Naver schedule statusCode=%r for %s; classifying as %s",
            raw_status_code,
            game_id,
            GAME_STATUS_UNRESOLVED,
        )
        status = GAME_STATUS_UNRESOLVED
    game_time = None
    date_time = str(raw.get("gameDateTime") or "")
    if len(date_time) >= NAVER_DATETIME_MIN_LEN:
        game_time = date_time[11:16]

    season_type, season_type_confirmed = naver_season_type(raw, game_date, day_season_type)
    schedule_game = {
        "game_id": normalize_kbo_game_id(game_id),
        "game_date": f"{game_date[:4]}-{game_date[4:6]}-{game_date[6:]}",
        "season_year": year,
        "season_type": season_type,
        # Only a type established from the id prefix / roundCode is
        # confirmed; the calendar must not override it, but may still
        # decide a calendar-or-default guess (src.utils.season_classification).
        "season_type_confirmed": season_type_confirmed,
        "away_team_code": away_code,
        "home_team_code": home_code,
        "doubleheader_no": dh_no,
        "game_status": status,
        "crawl_status": "naver_api",
        "game_time": game_time,
        "stadium": KBO_HOME_STADIUM_BY_TEAM.get(home_code) or raw.get("stadium"),
    }
    if status == GAME_STATUS_UNRESOLVED and raw_status_code:
        schedule_game["raw_game_status"] = raw_status_code
    is_valid, failure_reason = validate_schedule_game_payload(
        schedule_game,
        expected_year=year,
        expected_month=month,
    )
    if not is_valid:
        logger.warning("Filtered Naver schedule row: %s reason=%s", game_id, failure_reason)
        return None
    return schedule_game


async def enrich_allstar_stadium(http: CrawlerHttpClient, raw: dict[str, Any]) -> dict[str, Any]:
    """Fill the stadium for an all-star row from the game detail.

    The schedule list carries no stadium for all-star games and EA/WE have
    no home-stadium map entry, so the payload validator drops the row
    (missing_stadium) -- which is why the 2024/2025 all-star games never
    reached the DB. The detail endpoint names the venue.

    Args:
        http: Crawler HTTP client.
        raw: Naver schedule game entry.

    Returns:
        The entry, with ``stadium`` filled when the detail named one.

    """
    if season_type_from_naver_game_id(raw.get("gameId")) != ALLSTAR:
        return raw
    home_code = str(raw.get("homeTeamCode") or "").strip()
    if raw.get("stadium") or home_code in KBO_HOME_STADIUM_BY_TEAM:
        return raw
    game_id = str(raw.get("gameId") or "").strip()
    if not game_id:
        return raw
    result = await http.fetch_json(NAVER_GAME_DETAIL_API_URL.format(game_id=game_id))
    if not result.ok or not isinstance(result.data, dict):
        logger.warning("Naver game detail %s unavailable for stadium lookup: %s", game_id, result.error)
        return raw
    detail = (result.data.get("result") or {}).get("game") or {}
    stadium = detail.get("stadium")
    if stadium:
        return {**raw, "stadium": stadium}
    return raw


async def naver_day_round_type(
    http: CrawlerHttpClient,
    year: int,
    month: int,
    raw_games: list[dict[str, Any]],
) -> str | None:
    """Ask Naver whether a pre-season day's date-prefixed games are exhibition games.

    The schedule list does not say; the game detail's ``roundCode`` does.
    Only needed for early-season months of a year without a season calendar,
    and one lookup covers the whole day (exhibition and regular games never
    share a date).

    Args:
        http: Crawler HTTP client.
        year: Season year.
        month: Month (1-12).
        raw_games: Naver schedule entries for one day.

    Returns:
        ``exhibition`` / ``regular`` from the detail, or None when the lookup
        is unnecessary or failed (the caller then falls back to the calendar).

    """
    if month not in NAVER_EXHIBITION_MONTHS or has_season_calendar(year):
        return None
    probe = next(
        (
            str(raw.get("gameId"))
            for raw in raw_games
            if raw.get("gameId") and season_type_from_naver_game_id(raw.get("gameId")) is None
        ),
        None,
    )
    if probe is None:
        return None
    result = await http.fetch_json(NAVER_GAME_DETAIL_API_URL.format(game_id=probe))
    if not result.ok or not isinstance(result.data, dict):
        logger.warning("Naver game detail %s unavailable for season-type lookup: %s", probe, result.error)
        return None
    detail = (result.data.get("result") or {}).get("game") or {}
    season_type = season_type_from_naver_round_code(detail.get("roundCode"))
    if season_type not in (EXHIBITION, REGULAR):
        return None
    return season_type


async def crawl_naver_month(
    http: CrawlerHttpClient,
    year: int,
    month: int,
) -> tuple[CrawlResult[list[dict]], str | None]:
    """Fetch a month of games from the Naver sports schedule API.

    The API is queried day by day, so a month is only trustworthy when every
    day answered. That is what separates the three outcomes the caller cares
    about:

    * games found -> ``SUCCESS``
    * every day answered with no games -> ``EMPTY``, a real off-season month
    * any day failed -> a failure, because the month is incomplete and the KBO
      page should be tried instead of reporting a partial month as fact

    Args:
        http: Crawler HTTP client.
        year: Season year.
        month: Month (1-12).

    Returns:
        ``(result, failure_reason)``. The reason is ``naver_api_failure`` for an
        incomplete month, ``naver_api_empty`` for a month with no games, and
        None on success -- the caller owns where that is recorded.

    """
    games: list[dict] = []
    dh_counts: dict[tuple[str, str, str], int] = {}
    total_days = calendar.monthrange(year, month)[1]
    failed_days = 0
    first_code: str | None = None

    for day in range(1, total_days + 1):
        result = await http.fetch_json(
            NAVER_SCHEDULE_API_URL,
            params={
                "sectionId": "kbaseball",
                "categoryId": "kbo",
                "seasonYear": str(year),
                "date": f"{year}-{month:02d}-{day:02d}",
            },
        )
        if result.outcome is CrawlOutcome.EMPTY:
            # A date with no games is an answer, not an outage. Treating it
            # as a failure would send every off-season day to the browser.
            continue
        if not result.ok:
            failed_days += 1
            if first_code is None:
                first_code = result.error_code
            logger.warning(
                "Naver schedule day %s-%02d-%02d failed: %s",
                year,
                month,
                day,
                result.error,
            )
            continue
        raw_games = (result.data.get("result") or {}).get("games") or []
        day_season_type = await naver_day_round_type(http, year, month, raw_games)
        for raw in raw_games:
            enriched_raw = await enrich_allstar_stadium(http, raw)
            game = naver_game_to_payload(
                enriched_raw,
                year,
                month,
                dh_counts,
                day_season_type=day_season_type,
            )
            if game is not None:
                games.append(game)

    if failed_days:
        return (
            CrawlResult.failure(
                CrawlOutcome.PERMANENT_ERROR,
                error=f"{failed_days} of {total_days} days failed (first: {first_code})",
                error_code=first_code or FailureCode.FETCH_HTTP_ERROR.value,
            ),
            "naver_api_failure",
        )
    if not games:
        return CrawlResult.empty(), "naver_api_empty"
    return CrawlResult.success(games), None
