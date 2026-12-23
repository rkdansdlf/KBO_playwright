"""KBO schedule page parsing: DOM extraction, status normalization, season typing.

This module is the KBO-page half of the schedule crawl. ``extract_games`` drives
the page's own JavaScript extraction and turns each row into a validated
schedule payload; the helpers classify statuses and season types.

It carries no HTTP client, run ledger or dead-letter dependency -- the
Playwright page is the only external thing it touches -- so a parser change can
be verified without a crawl. The team-code resolvers are *injected* rather than
imported: ``schedule_crawler`` passes its module-level globals so that patching
them at the crawler keeps working, and this module stays free of that import
cycle.

``SCHEDULE_CRAWLER_EXCEPTIONS`` lives here because the extraction is what needs
to survive a browser fault; ``schedule_crawler`` imports it for its own page
orchestration, which keeps one definition instead of two drifting copies.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from playwright.async_api import Error as PlaywrightError

from src.urls import KBO_BASE
from src.utils.game_status import (
    GAME_STATUS_CANCELLED,
    GAME_STATUS_COMPLETED,
    GAME_STATUS_DELAYED,
    GAME_STATUS_LIVE,
    GAME_STATUS_POSTPONED,
    GAME_STATUS_SCHEDULED,
    GAME_STATUS_SUSPENDED,
    GAME_STATUS_UNRESOLVED,
    normalize_game_status,
)
from src.utils.schedule_validation import validate_schedule_game_payload
from src.utils.season_classification import (
    POSTSEASON,
    POSTSEASON_STAGES,
    calendar_season_type,
    season_type_from_kbo_series,
)
from src.utils.stadium_codes import STADIUM_SHORT_NAME_MAP
from src.utils.team_codes import normalize_kbo_game_id

if TYPE_CHECKING:
    from collections.abc import Callable

    from playwright.async_api import Page

logger = logging.getLogger(__name__)

SCHEDULE_CRAWLER_EXCEPTIONS = (PlaywrightError, TimeoutError, RuntimeError, ValueError, TypeError, KeyError, OSError)


def normalize_schedule_status(status: object) -> str:
    """Map a KBO schedule status label to a canonical game status."""
    text = str(status or "").strip()
    if not text:
        return GAME_STATUS_SCHEDULED

    normalized = normalize_game_status(text)
    if normalized:
        return normalized

    labels = {
        "경기전": GAME_STATUS_SCHEDULED,
        "예정": GAME_STATUS_SCHEDULED,
        "경기예정": GAME_STATUS_SCHEDULED,
        "경기종료": GAME_STATUS_COMPLETED,
        "종료": GAME_STATUS_COMPLETED,
        "경기중": GAME_STATUS_LIVE,
        "진행중": GAME_STATUS_LIVE,
        "지연": GAME_STATUS_DELAYED,
        "서스펜디드": GAME_STATUS_SUSPENDED,
        "일시정지": GAME_STATUS_SUSPENDED,
        "취소": GAME_STATUS_CANCELLED,
        "우천취소": GAME_STATUS_CANCELLED,
        "경기취소": GAME_STATUS_CANCELLED,
        "순연": GAME_STATUS_POSTPONED,
        "연기": GAME_STATUS_POSTPONED,
    }
    mapped = labels.get(text)
    if mapped is not None:
        return mapped

    logger.warning(
        "Unknown schedule status label %r; classifying as %s instead of SCHEDULED",
        text,
        GAME_STATUS_UNRESOLVED,
    )
    return GAME_STATUS_UNRESOLVED


def kbo_series_season_type(series_value: str) -> str | None:
    """Map a ``#ddlSeries`` option to a season type.

    The live page groups series ("0,9,6" regular, "3,4,5,7" postseason). An
    unknown option is left to the calendar instead of silently becoming
    regular, which is how every postseason game used to be saved as regular.

    Args:
        series_value: The ``#ddlSeries`` option value.

    Returns:
        The season type, or None when the option is unknown.

    """
    season_type = season_type_from_kbo_series(series_value)
    if season_type is None:
        logger.warning("[WARN] Unknown KBO series option %r; season type left to the calendar", series_value)
    return season_type


def kbo_page_season_type(series_type: str | None, game_date: str) -> tuple[str | None, bool]:
    """Classify a KBO-page row from the series option it was listed under.

    Args:
        series_type: Season type of the series option the row was listed under.
        game_date: Game date as ``YYYYMMDD``.

    Returns:
        ``(season_type, confirmed)``. The grouped postseason option names no
        stage, so the stage comes from the calendar and is not "confirmed";
        when the calendar has no stage either, the type stays ``postseason``
        and the repository keeps/derives the stage instead of guessing.

    """
    if series_type == POSTSEASON:
        stage = calendar_season_type(game_date)
        if stage in POSTSEASON_STAGES:
            return stage, False
        return POSTSEASON, False
    if series_type is None:
        return None, False
    return series_type, True


def extract_game_id(href: str) -> str:
    """URL(href)에서 game_id를 안전하게 추출합니다.

    Args:
        href: Href.

    Returns:
        The game id, or an empty string when the URL carries none.

    """
    try:
        if "gameId=" in href:
            return href.split("gameId=")[1].split("&", maxsplit=1)[0]
    except IndexError, ValueError:
        logger.warning("Failed to parse game_id from href")
    return ""


def build_extracted_game_payload(
    raw_game: dict[str, Any],
    away_code: str | None,
    home_code: str | None,
) -> dict[str, Any]:
    """Build a normalized schedule payload from one JS-extracted table row.

    Args:
        raw_game: One row as returned by the page extraction script.
        away_code: Resolved away team code, or None when it could not be resolved.
        home_code: Resolved home team code, or None when it could not be resolved.

    Returns:
        The schedule payload in the KBO schema.

    """
    game_season_type, season_type_confirmed = kbo_page_season_type(
        raw_game.get("season_type"),
        raw_game["game_date"],
    )
    raw_status = raw_game.get("game_status")
    normalized_status = normalize_schedule_status(raw_status)
    url_suffix = raw_game.get("url_suffix")
    schedule_game: dict[str, Any] = {
        "game_id": normalize_kbo_game_id(raw_game["game_id"]),
        "game_date": raw_game["game_date"],
        "season_year": raw_game["season_year"],
        "season_type": game_season_type,
        "season_type_confirmed": season_type_confirmed,
        "away_team_code": away_code,
        "home_team_code": home_code,
        "doubleheader_no": raw_game["doubleheader_no"],
        "game_status": normalized_status,
        "crawl_status": raw_game["crawl_status"],
        "game_time": raw_game.get("game_time"),
        "stadium": raw_game.get("stadium"),
        "url": f"{KBO_BASE}{url_suffix}" if url_suffix and url_suffix.startswith("/") else url_suffix,
    }
    if normalized_status == GAME_STATUS_UNRESOLVED and str(raw_status or "").strip():
        schedule_game["raw_game_status"] = str(raw_status).strip()
    return schedule_game


async def extract_games(  # noqa: PLR0913
    page: Page,
    year: int,
    month: int,
    season_type: str | None = "regular",
    *,
    team_code_from_game_id_segment_fn: Callable[[str | None, int], str | None],
    resolve_team_code_fn: Callable[[str | None, int], str | None],
) -> list[dict]:
    """페이지에서 경기 관련 데이터를 추출합니다.

        (JS Fast Path).

    `gameId`가 포함된 모든 링크를 찾아, 각 링크에서 경기 ID, 날짜, 팀 정보 등을 파싱합니다.

    Args:
        page: Page.
        year: Season year.
        month: Month.
        season_type: Season Type.
        team_code_from_game_id_segment_fn: Resolver for a team code embedded in
            a game id segment. Injected so patching it at the crawler still applies.
        resolve_team_code_fn: Resolver for a team code from a team name. Injected
            for the same reason.

    Returns:
        The validated schedule payloads found on the page.

    """
    # JS를 사용하여 모든 게임 정보를 한 번에 추출

    extraction_script = r"""
        ([{year, season_type}, STADIUM_SHORT_NAME_MAP]) => {
            const results = [];
            const rows = document.querySelectorAll('.tbl tbody tr');
            let currentDateString = ""; // To handle rowspan or implicit date
            const stadiumNames = new Set(Object.keys(STADIUM_SHORT_NAME_MAP));

            function inferStatus(text) {
                if (/우천|취소|콜드취소|경기취소/.test(text)) return "CANCELLED";
                if (/순연|연기/.test(text)) return "POSTPONED";
                if (/서스펜디드|일시정지/.test(text)) return "SUSPENDED";
                if (/지연/.test(text)) return "DELAYED";
                if (/경기중|진행중/.test(text)) return "LIVE";
                if (/경기종료|종료/.test(text)) return "COMPLETED";
                if (/\d+\s*vs\s*\d+/.test(text)) return "COMPLETED";
                return "SCHEDULED";
            }

            function findGameTime(cells) {
                for (const cell of cells) {
                    const txt = cell.innerText.trim();
                    const match = txt.match(/\b\d{1,2}:\d{2}\b/);
                    if (match) return match[0];
                }
                return null;
            }

            function findStadium(cells, matchCellIndex) {
                for (let i = Math.max(0, matchCellIndex + 1); i < cells.length; i++) {
                    const txt = cells[i].innerText.trim();
                    if (stadiumNames.has(txt)) return txt;
                }
                for (const cell of cells) {
                    const txt = cell.innerText.trim();
                    if (stadiumNames.has(txt)) return txt;
                }
                return "";
            }

            rows.forEach(tr => {
                // If it's a "No Game" row, skip
                if (tr.innerText.includes("데이터가 없습니다")) return;

                const cells = Array.from(tr.querySelectorAll('td'));
                if (cells.length < 3) return;

                let firstCellText = cells[0].innerText.trim();
                let timeCellIndex = 1;
                let matchCellIndex = 2;
                let stadiumCellIndex = 7;

                // heuristic: Date like "03.28" or "03.28(토)"
                const dateMatch = firstCellText.match(/(\d{2})\.(\d{2})/);
                if (dateMatch) {
                    currentDateString = dateMatch[0];
                } else if (/^\d{1,2}:\d{2}$/.test(firstCellText)) {
                    timeCellIndex = 0;
                    matchCellIndex = 1;
                    stadiumCellIndex = 6;
                }

                if (!currentDateString) return;

                const timeText = cells[timeCellIndex] ? cells[timeCellIndex].innerText.trim() : "";
                if (!/^\d{1,2}:\d{2}$/.test(timeText)) return;

                const matchText = cells[matchCellIndex] ? cells[matchCellIndex].innerText.trim() : "";
                if (!matchText.includes("vs")) return;

                const teams = matchText.split("vs");
                if (teams.length !== 2) return;

                // Strip trailing/leading numbers and whitespace (e.g., "삼성 0" -> "삼성")
                const awayName = teams[0].replace(/[\d\s]+$/, "").replace(/^[\d\s]+/, "").trim();
                const homeName = teams[1].replace(/[\d\s]+$/, "").replace(/^[\d\s]+/, "").trim();

                const stadium = findStadium(cells, matchCellIndex);
                const status = inferStatus(tr.innerText);

                // Construct Game ID only if link is missing
                const link = tr.querySelector('a[href*="gameId="]');
                if (link) return;

                const [mm, dd] = currentDateString.split(".");
                const fullDate = `${year}${mm}${dd}`;

                results.push({
                    game_id: null,
                    game_date: fullDate,
                    season_year: year,
                    season_type: season_type,
                    away_name: awayName,
                    home_name: homeName,
                    doubleheader_no: 0,
                    game_status: status,
                    crawl_status: 'text_parsed',
                    url_suffix: '',
                    game_time: timeText,
                    stadium: stadium
                });
            });

            const linkSet = new Set();
            const links = document.querySelectorAll('a[href*="gameId="]');
            links.forEach(link => {
                const href = link.getAttribute('href');
                const match = href.match(/gameId=([^&]+)/);
                if (!match) return;
                const gameId = match[1];
                if (linkSet.has(gameId)) return;
                linkSet.add(gameId);

                const gameDate = gameId.substring(0, 8);

                // Flexible segment extraction: search for team codes in the remaining string
                const suffix = gameId.substring(8);
                let away_segment = "";
                let home_segment = "";
                let dh = 0;

                const m = suffix.match(/^([A-Z]{2,3})([A-Z]{2,3})(\d)?$/);
                if (m) {
                    away_segment = m[1];
                    home_segment = m[2];
                    dh = m[3] ? parseInt(m[3]) : 0;
                }

                let gameTime = null;
                let stadium = "";
                let status = "SCHEDULED";
                try {
                    const row = link.closest('tr');
                    if (row) {
                        const cells = Array.from(row.querySelectorAll('td'));
                        const linkCell = link.closest('td');
                        const matchCellIndex = linkCell ? cells.indexOf(linkCell) : 2;
                        gameTime = findGameTime(cells);
                        stadium = findStadium(cells, matchCellIndex);
                        status = inferStatus(row.innerText);
                    }
                } catch(e) {}

                results.push({
                    game_id: gameId,
                    game_date: gameDate,
                    season_year: year,
                    season_type: season_type,
                    away_segment: away_segment,
                    home_segment: home_segment,
                    doubleheader_no: dh,
                    game_status: status,
                    crawl_status: 'link_parsed',
                    url_suffix: href,
                    game_time: gameTime,
                    stadium: stadium
                });
            });

            return results;
        }
        """

    try:
        raw_games = await page.evaluate(
            extraction_script,
            [{"year": year, "season_type": season_type}, STADIUM_SHORT_NAME_MAP],
        )
        games = []

        for g in raw_games:
            away_code = team_code_from_game_id_segment_fn(g.get("away_segment"), year)
            home_code = team_code_from_game_id_segment_fn(g.get("home_segment"), year)

            # Fallback Construction if game_id is missing (future games or link not found)
            if not g.get("game_id"):
                away_name = g.get("away_name")
                home_name = g.get("home_name")

                # Pass 'year' to ensure history-aware resolution
                away_code = resolve_team_code_fn(away_name, year)
                home_code = resolve_team_code_fn(home_name, year)

                if not away_code or not home_code:
                    logger.info("[WARN] Skipping game due to unresolved team names: %s vs %s", away_name, home_name)
                    continue

                # KBO Website uses LEGACY codes in Game IDs.
                # We must map our canonical codes (KH, DB, SSG, KIA) to KBO legacy (WO, OB, SK, HT).
                kbo_legacy_codes = {
                    "KH": "WO",  # Kiwoom -> Woori
                    "DB": "OB",  # Doosan -> OB
                    "SSG": "SK",  # SSG -> SK (Wyverns)
                    "KIA": "HT",  # KIA -> Haitai
                    "LT": "LT",
                    "LG": "LG",
                    "NC": "NC",
                    "HH": "HH",
                    "KT": "KT",
                    "SS": "SS",
                }

                kbo_away_code = kbo_legacy_codes.get(away_code, away_code)
                kbo_home_code = kbo_legacy_codes.get(home_code, home_code)

                if g.get("game_date") and kbo_away_code and kbo_home_code:
                    # Construct ID: YYYYMMDD + AWAY + HOME + DH
                    dh = g.get("doubleheader_no", 0)
                    constructed_id = f"{g['game_date']}{kbo_away_code}{kbo_home_code}{dh}"
                    g["game_id"] = constructed_id

            schedule_game = build_extracted_game_payload(g, away_code, home_code)
            is_valid, failure_reason = validate_schedule_game_payload(
                schedule_game,
                expected_year=year,
                expected_month=month,
            )
            if not is_valid:
                logger.warning(
                    "Filtered schedule row: %s reason=%s",
                    schedule_game.get("game_id") or "<missing>",
                    failure_reason,
                )
                continue

            games.append(schedule_game)

    except SCHEDULE_CRAWLER_EXCEPTIONS:
        logger.exception("[WARN] Error extracting game (JS)")
        return []

    if not games:
        # Debugging: Check if table exists or content
        content = await page.content()
        logger.debug("No games found. Page content len: %d", len(content))
        if "gameId=" in content:
            logger.debug("'gameId=' string FOUND in HTML but extraction failed.")
        else:
            logger.debug("'gameId=' string NOT found in HTML.")
            # Dump first few rows of the table to see structure
            debug_script = """
                 () => {
                     const rows = document.querySelectorAll('.tbl tbody tr');
                     const data = [];
                     for(let i=0; i<Math.min(rows.length, 5); i++) {
                         data.push(rows[i].innerText);
                     }
                     return data;
                 }
                 """
            try:
                rows_text = await page.evaluate(debug_script)
                logger.info("Table rows sample: %s", rows_text)
            except PlaywrightError, TimeoutError:
                logger.info("Debug evaluate failed")

    return games
