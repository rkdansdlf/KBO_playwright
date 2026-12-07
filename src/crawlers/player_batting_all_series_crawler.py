"""KBO 전체 시리즈 타자 기록 크롤러.

- 정규시즌, 시범경기, 와일드카드, 준플레이오프, 플레이오프, 한국시리즈.

Usage:
    # 2025년 모든 시리즈 크롤링
    python -m src.crawlers.player_batting_all_series_crawler --year 2025 --save

    # 특정 시리즈만
    python -m src.crawlers.player_batting_all_series_crawler --year 2025 --series regular --save
    python -m src.crawlers.player_batting_all_series_crawler --year 2025 --series exhibition --save

"""

from __future__ import annotations

import argparse
import logging
import os
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from playwright.sync_api import Browser, ElementHandle, Page, sync_playwright
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
from sqlalchemy.exc import SQLAlchemyError

from src.aggregators.season_stat_aggregator import SeasonStatAggregator
from src.constants import KST
from src.crawlers.season_series_outcome import (
    SeriesRead,
    SeriesReadRecorder,
    SeriesStatus,
    run_series_crawl,
)
from src.db.engine import SessionLocal
from src.models.game import Game, GameBattingStat
from src.models.player import PlayerBasic
from src.models.season import KboSeason
from src.repositories.safe_batting_repository import save_batting_stats_safe
from src.urls import HITTER_BASIC1
from src.utils.compliance import compliance
from src.utils.crawler_failure_logger import record_crawl_failure
from src.utils.fallback_monitor import FallbackMonitor
from src.utils.player_season_stat_validation import filter_valid_season_stat_payloads
from src.utils.player_stats_helpers import extract_rows_fast
from src.utils.playwright_blocking import install_sync_resource_blocking
from src.utils.playwright_retry import NAV_TIMEOUT, SEL_TIMEOUT, retry_navigation, retry_wait_for_selector
from src.utils.request_policy import RequestPolicy
from src.utils.team_codes import resolve_team_code
from src.utils.team_mapping import get_team_code, get_team_mapping_for_year

if TYPE_CHECKING:
    from collections.abc import Iterator

    from src.repositories.crawl_execution_repository import CrawlRunSpec
    from src.services.player_id_resolver import PlayerIdResolver

logger = logging.getLogger(__name__)

MIN_BATTING_TABLE_CELLS = 10
MIN_LEGACY_ROW_CELLS = 5
PLAYER_NAME_CELL_INDEX = 1
TEAM_NAME_CELL_INDEX = 2
DEBUG_ROW_LIMIT = 3
TEAM_FILTER_REFRESH_WAIT_MS = 3000
BATTING_TEAM_SELECTOR = 'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlTeam$ddlTeam"]'
BATTING_TEAM_REFRESH_SCRIPT = """
    ({ value, label, prevPlayer }) => {
        const selector = document.querySelector(
            'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlTeam$ddlTeam"]',
        );
        if (!selector || selector.value !== value) return false;
        const row = document.querySelector('table.tData01 tbody tr');
        if (!row) return true;
        const link = row.querySelector('a');
        let currPlayer = '';
        if (link) {
            currPlayer = link.getAttribute('href') || link.textContent.trim();
        } else {
            const cell = row.querySelector('td:nth-child(2)');
            currPlayer = cell ? (cell.textContent || '').trim() : '';
        }
        if (prevPlayer && currPlayer && currPlayer === prevPlayer) {
            return false;
        }
        const rows = Array.from(document.querySelectorAll('table.tData01 tbody tr'));
        return rows.length > 0 && rows.some(r => r.textContent.includes(label));
    }
"""


@dataclass
class BattingCrawlContext:
    """BattingCrawlContext class."""

    page: Page
    year: int
    series_key: str
    iteration_targets: list[dict]
    by_team: bool
    limit: int | None
    policy: RequestPolicy
    unique_players: set[int | tuple[int, str | None]]
    all_players_data: list[dict]
    preserve_team_splits: bool = False
    resolver: PlayerIdResolver | None = None


@dataclass
class BattingRowData:
    """BattingRowData class."""

    cells: list[str]
    player_id: int
    player_name: str
    team_code: str
    series_key: str
    is_basic2: bool
    year: int | None = None
    resolver: PlayerIdResolver | None = None


@dataclass
class LegacyRowContext:
    """LegacyRowContext class."""

    row_idx: int
    row: ElementHandle
    current_header: str
    description: str
    year: int
    team_mapping: dict[str, str]


CRAWLER_EXCEPTIONS = (
    PlaywrightError,
    PlaywrightTimeoutError,
    RuntimeError,
    ValueError,
    TypeError,
    AttributeError,
    OSError,
)
DB_SAVE_EXCEPTIONS = (*CRAWLER_EXCEPTIONS, SQLAlchemyError)


def get_series_mapping() -> dict[str, dict[str, str]]:
    """시리즈 이름과 선택 값 매핑 (실제 페이지에서 확인된 값)."""
    return {
        "regular": {"name": "KBO 정규시즌", "value": "0", "league": "REGULAR"},
        "exhibition": {"name": "KBO 시범경기", "value": "1", "league": "EXHIBITION"},
        "wildcard": {"name": "KBO 와일드카드", "value": "4", "league": "WILDCARD"},
        "semi_playoff": {"name": "KBO 준플레이오프", "value": "3", "league": "SEMI_PLAYOFF"},
        "playoff": {"name": "KBO 플레이오프", "value": "5", "league": "PLAYOFF"},
        "korean_series": {"name": "KBO 한국시리즈", "value": "7", "league": "KOREAN_SERIES"},
    }


def safe_parse_number(value_str: str | None, data_type: type, *, _allow_zero: bool = True) -> int | float | None:
    """안전하게 숫자를 파싱하는 함수.

    Args:
        value_str: Value Str.
        data_type: Data Type.
        _allow_zero: Allow Zero.
        value_str: 파싱할 문자열
        data_type: 변환할 데이터 타입 (int 또는 float)
        allow_zero: 0 값을 허용할지 여부

    Returns:
        파싱된 숫자 또는 None

    """
    if not value_str:
        return None

    value_str = value_str.strip()

    # 빈 문자열, "-", "N/A" 등은 None으로 처리
    if not value_str or value_str in ["-", "N/A", ""]:
        return None

    try:
        return data_type(value_str)
    except ValueError, TypeError:
        return None


def _extract_player_id_from_href(href: str | None) -> int | None:
    if not href:
        return None
    match = re.search(r"playerId=(\d+)", href)
    return int(match.group(1)) if match else None


def _is_basic2_headers(headers: list[str]) -> bool:
    basic2_indicators = ["BB", "볼넷", "IBB", "HBP", "SLG", "OBP", "OPS"]
    combined = "".join(headers)
    return any(indicator in combined for indicator in basic2_indicators)


def _resolve_season_player_id(  # noqa: PLR0913
    resolver: PlayerIdResolver | None,
    href_id: int,
    player_name: str,
    team_code: str,
    season: int,
    *,
    is_pitcher: bool,
) -> int:
    """Return the canonical player id for a season-record href id.

    The record page sometimes carries a sequential/stub id instead of the
    canonical one. The game crawl already routes names through
    ``PlayerIdResolver``; season crawls now do the same when a resolver is
    available. Any abstention or failure keeps the href id, so behaviour
    without a resolver is unchanged.
    """
    if resolver is None:
        return href_id
    try:
        resolved = resolver.resolve_id(player_name, team_code, season, is_pitcher=is_pitcher)
    except SQLAlchemyError, TypeError, ValueError:
        logger.exception("시즌 크롤러 선수 id 리졸버 실패 -- href id 유지: %s", player_name)
        return href_id
    return resolved or href_id


@contextmanager
def _season_player_resolver(year: int) -> Iterator[PlayerIdResolver | None]:
    """Yield a strict season resolver, or ``None`` when the DB is unavailable."""
    from src.services.player_id_resolver import PlayerIdResolver

    session = SessionLocal()
    resolver: PlayerIdResolver | None = None
    try:
        resolver = PlayerIdResolver(session, strict_game_resolution=True, allow_auto_register=False)
        resolver.preload_season_index(year)
    except SQLAlchemyError, TypeError, ValueError, RuntimeError:
        logger.warning("%s년 시즌 리졸버를 만들 수 없어 href id를 그대로 쓴다", year, exc_info=True)
        resolver = None
    try:
        yield resolver
    finally:
        session.close()


def _build_batting_data(ctx: BattingRowData) -> dict[str, Any]:
    year = ctx.year or datetime.now(KST).year
    player_id = _resolve_season_player_id(
        ctx.resolver, ctx.player_id, ctx.player_name, ctx.team_code, year, is_pitcher=False
    )
    series_map = get_series_mapping()
    league_name = series_map.get(ctx.series_key, {}).get("league", "REGULAR")

    def cell(idx: int) -> str | None:
        """Handle the cell operation.

        Args:
            idx: Idx.
            idx: Idx.

        Returns:
            The result of the operation.

        """
        return ctx.cells[idx] if len(ctx.cells) > idx else None

    if ctx.series_key == "regular":
        if ctx.is_basic2:
            return {
                "player_id": player_id,
                "player_name": ctx.player_name,
                "team_code": ctx.team_code,
                "season": year,
                "league": league_name,
                "avg": safe_parse_number(cell(3), float),
                "walks": safe_parse_number(cell(4), int),
                "intentional_walks": safe_parse_number(cell(5), int),
                "hbp": safe_parse_number(cell(6), int),
                "strikeouts": safe_parse_number(cell(7), int),
                "gdp": safe_parse_number(cell(8), int),
                "slg": safe_parse_number(cell(9), float),
                "obp": safe_parse_number(cell(10), float),
                "ops": safe_parse_number(cell(11), float),
                "extra_stats": {
                    "multi_hits": safe_parse_number(cell(12), int),
                    "risp_avg": safe_parse_number(cell(13), float),
                    "pinch_hit_avg": safe_parse_number(cell(14), float),
                },
            }
        return {
            "player_id": player_id,
            "player_name": ctx.player_name,
            "team_code": ctx.team_code,
            "season": year,
            "league": league_name,
            "avg": safe_parse_number(cell(3), float),
            "games": safe_parse_number(cell(4), int),
            "plate_appearances": safe_parse_number(cell(5), int),
            "at_bats": safe_parse_number(cell(6), int),
            "runs": safe_parse_number(cell(7), int),
            "hits": safe_parse_number(cell(8), int),
            "doubles": safe_parse_number(cell(9), int),
            "triples": safe_parse_number(cell(10), int),
            "home_runs": safe_parse_number(cell(11), int),
            "total_bases": safe_parse_number(cell(12), int),
            "rbi": safe_parse_number(cell(13), int),
            "sacrifice_hits": safe_parse_number(cell(14), int),
            "sacrifice_flies": safe_parse_number(cell(15), int),
        }

    return {
        "player_id": player_id,
        "player_name": ctx.player_name,
        "team_code": ctx.team_code,
        "season": year,
        "league": league_name,
        "avg": safe_parse_number(cell(3), float),
        "games": safe_parse_number(cell(4), int),
        "plate_appearances": safe_parse_number(cell(5), int),
        "at_bats": safe_parse_number(cell(6), int),
        "hits": safe_parse_number(cell(7), int),
        "doubles": safe_parse_number(cell(8), int),
        "triples": safe_parse_number(cell(9), int),
        "home_runs": safe_parse_number(cell(10), int),
        "rbi": safe_parse_number(cell(11), int),
        "stolen_bases": safe_parse_number(cell(12), int),
        "caught_stealing": safe_parse_number(cell(13), int),
        "walks": safe_parse_number(cell(14), int),
        "hbp": safe_parse_number(cell(15), int),
        "strikeouts": safe_parse_number(cell(16), int),
        "gdp": safe_parse_number(cell(17), int),
        "extra_stats": {"errors": safe_parse_number(cell(18), int)},
    }


def _parse_batting_stats_table_fast(
    page: Page, series_key: str, year: int | None = None, *, resolver: PlayerIdResolver | None = None
) -> list[dict]:
    """Parse batting table using JS extraction for reduced RPC.

    Args:
        page: Page.
        series_key: Series Key.
        year: Season year.
        resolver: Optional PlayerIdResolver for canonical ids.

    """
    year = year or datetime.now(KST).year

    get_team_mapping_for_year(year)

    extraction_script = r"""
    () => {
        const table = document.querySelector('table.tData01.tt');
        if (!table) return null;
        const rows = table.querySelectorAll('tbody tr');
        if (rows.length === 0) return null;

        const headers = Array.from(document.querySelectorAll('table thead th')).map(th => th.textContent.trim());
        const basic2_indicators = ['BB', '볼넷', 'IBB', 'HBP', 'SLG', 'OBP', 'OPS'];
        const is_basic2 = basic2_indicators.some(ind => headers.join('').includes(ind));

        const results = [];
        rows.forEach(row => {
            const cells = Array.from(row.querySelectorAll('td'));
            if (cells.length < 10) return;

            const nameLink = cells[1].querySelector('a');
            if (!nameLink) return;

            const playerName = nameLink.textContent.trim();
            const href = nameLink.getAttribute('href');
            const idMatch = href ? href.match(/playerId=(\d+)/) : null;
            if (!idMatch) return;
            const playerId = parseInt(idMatch[1], 10);

            const teamName = cells[2].textContent.trim();
            results.push({
                player_id: playerId,
                player_name: playerName,
                team_name: teamName,
                raw_cells: cells.map(c => c.textContent.trim()),
            });
        });
        return { is_basic2, results };
    }
    """

    try:
        js_result = page.evaluate(extraction_script)
        if not js_result or not isinstance(js_result, dict) or not js_result.get("results"):
            return []

        extracted_rows = js_result["results"]
        is_basic2 = js_result.get("is_basic2", False)

        players_data = []
        for row in extracted_rows:
            player_id = row["player_id"]
            player_name = row["player_name"]
            team_name = row["team_name"]
            cells = row["raw_cells"]

            team_code = resolve_team_code(team_name, year) or team_name

            batting_data = _build_batting_data(
                BattingRowData(
                    cells=cells,
                    player_id=player_id,
                    player_name=player_name,
                    team_code=team_code,
                    series_key=series_key,
                    is_basic2=is_basic2,
                    year=year,
                    resolver=resolver,
                ),
            )
            players_data.append(batting_data)

    except CRAWLER_EXCEPTIONS:
        logger.exception("❌ 테이블 파싱 오류 (JS)")
        return []
    else:
        return players_data


def _parse_batting_stats_table_legacy(
    page: Page, series_key: str, year: int | None = None, *, resolver: PlayerIdResolver | None = None
) -> list[dict]:
    year = year or datetime.now(KST).year
    get_team_mapping_for_year(year)
    try:
        table = page.query_selector("table")
        if not table:
            return []

        thead = table.query_selector("thead")
        headers = []
        if thead:
            header_cells = thead.query_selector_all("th")
            headers = [(cell.text_content() or "").strip() for cell in header_cells]
        is_basic2 = _is_basic2_headers(headers) if headers else False

        tbody = table.query_selector("tbody")
        rows = tbody.query_selector_all("tr") if tbody else table.query_selector_all("tr")
        if not rows:
            return []

        players_data = []
        for row in rows:
            cell_nodes = row.query_selector_all("td")
            if len(cell_nodes) < MIN_BATTING_TABLE_CELLS:
                continue

            cells = [(cell.text_content() or "").strip() for cell in cell_nodes]
            name_link = cell_nodes[PLAYER_NAME_CELL_INDEX].query_selector("a")
            href = name_link.get_attribute("href") if name_link else None
            player_id = _extract_player_id_from_href(href)
            if not player_id:
                continue

            player_name = (
                (name_link.text_content() or "").strip()
                if name_link
                else (cells[PLAYER_NAME_CELL_INDEX] if len(cells) > PLAYER_NAME_CELL_INDEX else "")
            )
            team_name = cells[TEAM_NAME_CELL_INDEX] if len(cells) > TEAM_NAME_CELL_INDEX else ""
            team_code = resolve_team_code(team_name, year) or team_name

            batting_data = _build_batting_data(
                BattingRowData(
                    cells=cells,
                    player_id=player_id,
                    player_name=player_name,
                    team_code=team_code,
                    series_key=series_key,
                    is_basic2=is_basic2,
                    year=year,
                    resolver=resolver,
                ),
            )
            players_data.append(batting_data)

    except CRAWLER_EXCEPTIONS:
        logger.exception("❌ 테이블 파싱 오류 (Legacy)")
        return []
    else:
        return players_data


def parse_batting_stats_table(
    page: Page,
    series_key: str,
    year: int | None = None,
    *,
    use_fast: bool | None = None,
    resolver: PlayerIdResolver | None = None,
) -> list[dict]:
    """Parse batting stats table.

    Args:
        page: Page.
        series_key: Series Key.
        year: Season year.
        use_fast: Use Fast.
        resolver: Optional PlayerIdResolver for canonical ids.
        page: Page.
        series_key: Series Key.
        year: Season year.

    Returns:
        List of results.

    """
    year = year or datetime.now(KST).year

    if use_fast is None:
        use_fast = os.getenv("KBO_FAST_PARSE", "1") != "0"
    if use_fast:
        return _parse_batting_stats_table_fast(page, series_key, year, resolver=resolver)
    return _parse_batting_stats_table_legacy(page, series_key, year, resolver=resolver)


def build_batting_crawl_summary(rows: list[dict]) -> tuple[dict[str, object], list[dict]]:
    """Build batting summary.

    Args:
        rows: Rows.
        rows: Rows.

    Returns:
        Tuple result.

    """
    valid_rows, failure_counts = filter_valid_season_stat_payloads(rows, stat_type="batting")

    summary = {
        "processed_rows": len(rows),
        "valid_rows": len(valid_rows),
        "filtered_rows": len(rows) - len(valid_rows),
        "failure_counts": dict(failure_counts),
    }
    return summary, valid_rows


def go_to_next_page(page: Page, current_page_num: int, policy: RequestPolicy | None = None) -> bool:
    """다음 페이지로 이동 (1→2,3,4,5→다음→6,7,8,9,10→다음 반복).

    Args:
        page: Page.
        current_page_num: Current Page Num.
        policy: Policy.

    """
    try:
        if current_page_num % 5 == 0:  # 5페이지마다 "다음" 버튼 클릭
            selector = 'a[href*="btnNext"]'
            desc = f"다음 버튼 클릭 ({current_page_num}페이지 후)"
        else:  # 개별 페이지 번호 클릭
            next_page_num = current_page_num + 1
            relative_page_num = ((next_page_num - 1) % 5) + 1
            selector = f'a[href*="btnNo{relative_page_num}"]'
            desc = f"{next_page_num}페이지로 이동 (btnNo{relative_page_num})"

        # 빠른 종료: pagination 컨테이너 자체가 없으면 마지막 페이지
        paging = page.query_selector('td[id*="paging"], div.paging')
        if not paging:
            return False

        # 1회만 확인 (리로드 없음)
        btn = page.query_selector(selector)
        if not btn or btn.get_attribute("disabled") or "disabled" in (btn.get_attribute("class") or ""):
            return False

        if policy:
            policy.delay()

        # 이전 페이지의 첫 번째 행 데이터 캡처
        prev_first_player = page.evaluate("""() => {
            const row = document.querySelector('table.tData01 tbody tr');
            if (!row) return '';
            const link = row.querySelector('a');
            if (link) return link.getAttribute('href') || link.textContent.trim();
            const cell = row.querySelector('td:nth-child(2)');
            return cell ? (cell.textContent || '').trim() : '';
        }""")

        page.click(selector, timeout=SEL_TIMEOUT)
        page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)

        # 다음 페이지 번호 클릭 후 표 첫 번째 행의 선수 데이터가 달라질 때까지 Explicit Wait (행 갱신 필수 검증)
        try:
            page.wait_for_function(
                """({ prevPlayer }) => {
                    const row = document.querySelector('table.tData01 tbody tr');
                    if (!row) return false;
                    const link = row.querySelector('a');
                    let currPlayer = '';
                    if (link) {
                        currPlayer = link.getAttribute('href') || link.textContent.trim();
                    } else {
                        const cell = row.querySelector('td:nth-child(2)');
                        currPlayer = cell ? (cell.textContent || '').trim() : '';
                    }
                    if (!currPlayer) return false;
                    return prevPlayer ? currPlayer !== prevPlayer : true;
                }""",
                arg={"prevPlayer": prev_first_player},
                timeout=SEL_TIMEOUT,
            )
        except PlaywrightTimeoutError:
            logger.warning("페이지 이동 후 테이블 갱신 대기 타임아웃 (%sp -> next), 계속 진행합니다", current_page_num)
    except CRAWLER_EXCEPTIONS:
        logger.exception("❌ 페이지 이동 실패 (%sp -> next)", current_page_num)
        return False
    else:
        logger.info("➡️ %s", desc)
        return True


def _select_year_option(page: Page, year: int, policy: RequestPolicy | None) -> None:
    try:
        season_selector = 'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlSeason$ddlSeason"]'
        if not retry_wait_for_selector(page, season_selector):
            logger.warning("   ⚠️ 연도 선택기를 찾을 수 없습니다.")
        else:
            if policy:
                policy.delay()
            page.select_option(season_selector, str(year))
            page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)
    except CRAWLER_EXCEPTIONS:
        logger.exception("   ⚠️ 연도 선택 중 오류 (무시)")


def _select_series_option(page: Page, series_value: str, policy: RequestPolicy | None) -> None:
    try:
        series_selector = 'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlSeries$ddlSeries"]'
        if retry_wait_for_selector(page, series_selector):
            if policy:
                policy.delay()
            page.select_option(series_selector, value=series_value)
            page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)
    except CRAWLER_EXCEPTIONS:
        logger.exception("   ⚠️ 시리즈 선택 중 오류 (무시)")


def _navigate_to_basic2(page: Page, policy: RequestPolicy | None) -> bool:
    try:
        next_link_selector = 'a[href="/Record/Player/HitterBasic/Basic2.aspx"]'
        if retry_wait_for_selector(page, next_link_selector):
            if policy:
                policy.delay()
            page.click(next_link_selector)
            page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)
            success = True
        else:
            logger.error("   ❌ Basic2 이동 링크를 찾을 수 없습니다.")
            success = False
    except CRAWLER_EXCEPTIONS:
        logger.exception("   ❌ Basic2 이동 중 오류")
        return False
    else:
        return success


#: Fields that identify a row rather than measure it. A later page restating
#: these is the same player, so a differing value there is a disagreement to
#: resolve elsewhere, not a reading to replace.
_BATTING_IDENTITY_FIELDS = frozenset(
    {
        "player_id",
        "player_name",
        "team_code",
        "season",
        "league",
        "level",
        "source",
    },
)


def merge_batting_layout_fields(target: dict, incoming: dict) -> None:
    """Fold one layout's row into another without letting absence overwrite.

    The batting table ships different columns per layout, and ``_build_batting_data``
    indexes a fixed position per branch -- so a branch reads cells that belong to
    the other layout's headers and gets ``None`` back from
    ``safe_parse_number``. Those ``None`` entries are the absence of a reading,
    not a reading, and a plain ``dict.update`` stored them as one.

    The pager decides which layout lands last, so which half of a player's row
    survived depended on it. Season rows exist with ``walks`` NULL beside a real
    ``sacrifice_hits``, which is the basic2 walk counts being erased by the
    regular layout that followed.

    ``None`` therefore never overwrites, and a reported zero still does: zero is
    a value the page reported, and keeping the earlier one would pin a stale
    count for the rest of the crawl. Identity fields are left to the first row
    that established them.

    Args:
        target: The accumulated row, modified in place.
        incoming: The row read from the current page.

    """
    for key, value in incoming.items():
        if value is None or key in _BATTING_IDENTITY_FIELDS:
            continue
        target[key] = value


def _collect_basic2_pages(
    page: Page,
    year: int,
    all_player_data: dict[int, dict],
    policy: RequestPolicy | None = None,
    *,
    resolver: PlayerIdResolver | None = None,
) -> None:
    page_num = 1
    while True:
        if not retry_wait_for_selector(page, "table.tData01.tt thead th", timeout=SEL_TIMEOUT):
            logger.warning("   ⚠️ %s페이지 테이블 헤더 로딩 실패", page_num)
            break

        current_page_data = parse_batting_stats_table(page, "regular", year, resolver=resolver)
        for player_stat in current_page_data:
            pid = player_stat["player_id"]
            if pid not in all_player_data:
                all_player_data[pid] = player_stat
            else:
                merge_batting_layout_fields(all_player_data[pid], player_stat)

        if not go_to_next_page(page, page_num, policy):
            break
        page_num += 1


def crawl_basic2_with_headers(
    page: Page,
    year: int,
    series_info: dict,
    policy: RequestPolicy | None = None,
    *,
    resolver: PlayerIdResolver | None = None,
) -> dict[int, dict]:
    """정규시즌용 Basic2 페이지에서 각 헤더를 클릭하여 고급 통계 데이터 수집.

    Args:
        page: Page.
        year: Season year.
        series_info: Series Info.
        policy: Policy.
        resolver: Optional PlayerIdResolver for canonical ids.

    """
    all_player_data: dict[int, dict] = {}

    try:
        logger.info("   🔍 Basic2 접근을 위해 Basic1에서 시작...")

        url = HITTER_BASIC1
        if policy:
            policy.delay()
        if not retry_navigation(page, url, timeout=45000):
            logger.error("   ❌ Basic1 페이지 로딩 실패")
            return {}

        _select_year_option(page, year, policy)
        _select_series_option(page, series_info["value"], policy)

        if not _navigate_to_basic2(page, policy):
            return {}

        _collect_basic2_pages(page, year, all_player_data, policy, resolver=resolver)
        logger.info("   ✅ Basic2 전체 수집 완료: %s명", len(all_player_data))

    except CRAWLER_EXCEPTIONS:
        logger.exception("   ❌ Basic2 크롤링 중 오류")

    return all_player_data


def _extract_basic2_stat_by_header(
    current_header: str,
    cells: list[str],
    batting_data: dict[str, Any],
) -> None:
    """Basic2 테이블의 헤더(BB, IBB, HBP 등)에 맞춰 데이터를 파싱하여 batting_data에 추가합니다.

    Args:
        current_header: Current Header.
        cells: Cells.
        batting_data: Batting Data.

    """
    mapping = {
        "BB": (4, int, "walks"),
        "IBB": (5, int, "intentional_walks"),
        "HBP": (6, int, "hbp"),
        "SO": (7, int, "strikeouts"),
        "GDP": (8, int, "gdp"),
        "SLG": (9, float, "slg"),
        "OBP": (10, float, "obp"),
        "OPS": (11, float, "ops"),
    }

    if current_header in mapping:
        idx, data_type, key = mapping[current_header]
        if len(cells) > idx:
            batting_data[key] = safe_parse_number(cells[idx], data_type)
        return

    extra_mapping = {
        "MH": (12, int, "multi_hits"),
        "RISP": (13, float, "risp_avg"),
        "PH-BA": (14, float, "pinch_hit_avg"),
    }

    if current_header in extra_mapping:
        idx, data_type, key = extra_mapping[current_header]
        if len(cells) > idx:
            batting_data.setdefault("extra_stats", {})
            batting_data["extra_stats"][key] = safe_parse_number(cells[idx], data_type)


def _log_debug_legacy_table(page: Page, rows: list, description: str) -> None:
    thead = page.query_selector("thead")
    if thead:
        header_cells = thead.query_selector_all("th")
        headers = [(cell.text_content() or "").strip() for cell in header_cells]
        logger.info("      🔍 %s 기준 테이블 헤더: %s", description, headers)

    if len(rows) > 0:
        first_row_cells = rows[0].query_selector_all("td")
        logger.info("      🔍 %s 기준 첫 행 데이터 (%s개 컬럼):", description, len(first_row_cells))
        for i, cell in enumerate(first_row_cells[:10]):
            content = cell.text_content().strip()
            logger.info("         [%s]: '%s'", i, content)


def _log_first_rows_basic2_legacy(
    row_idx: int,
    player_name: str,
    team_name: str,
    current_header: str,
    batting_data: dict[str, Any],
) -> None:
    if row_idx < DEBUG_ROW_LIMIT:
        sort_value = "N/A"
        if current_header in ["BB", "IBB", "HBP", "SO", "GDP", "SLG", "OBP", "OPS"]:
            sort_value = batting_data.get(current_header.lower(), "N/A")
        elif current_header in ["MH", "RISP", "PH-BA"]:
            sort_value = batting_data.get("extra_stats", {}).get(
                current_header.lower().replace("-", "_"),
                "N/A",
            )
        logger.info("      ✅ %s (%s) - %s: %s", player_name, team_name, current_header, sort_value)


def _parse_legacy_row(ctx: LegacyRowContext) -> tuple[int, dict] | None:
    cells = ctx.row.query_selector_all("td")
    if len(cells) < MIN_LEGACY_ROW_CELLS:
        return None

    try:
        name_cell = cells[PLAYER_NAME_CELL_INDEX]
        name_link = name_cell.query_selector("a")
        if not name_link:
            return None

        player_name = (name_link.text_content() or "").strip()
        href = name_link.get_attribute("href")
        player_id = _extract_player_id_from_href(href)
        if not player_id:
            return None

        team_name = (cells[TEAM_NAME_CELL_INDEX].text_content() or "").strip()
        team_code = get_team_code(team_name, ctx.year)
        if not team_code:
            team_code = ctx.team_mapping.get(team_name, team_name)
            logger.warning("⚠️ %s년 '%s' 팀 매핑 실패, 폴백: %s", ctx.year, team_name, team_code)

        batting_data = {
            "player_id": player_id,
            "player_name": player_name,
            "team_code": team_code,
        }

        cell_texts = [(c.text_content() or "").strip() for c in cells]
        _extract_basic2_stat_by_header(ctx.current_header, cell_texts, batting_data)

        _log_first_rows_basic2_legacy(ctx.row_idx, player_name, team_name, ctx.current_header, batting_data)
    except ValueError, AttributeError:
        logger.exception("      ⚠️ %s 행 파싱 오류", ctx.description)
        return None
    else:
        return player_id, batting_data


def _parse_basic2_header_data_legacy(
    page: Page,
    current_header: str,
    description: str,
    year: int | None = None,
) -> dict[int, dict]:
    """Basic2 페이지에서 특정 헤더 클릭 후 데이터 파싱.

    각 헤더 클릭시 해당 기준으로 정렬된 선수 데이터를 수집.

    Args:
        page: Page.
        current_header: Current Header.
        description: Description.
        year: Season year.

    """
    year = year or datetime.now(KST).year

    players_data: dict[int, dict] = {}
    team_mapping = get_team_mapping_for_year(year)

    try:
        table = page.query_selector("table")
        if not table:
            return players_data

        tbody = table.query_selector("tbody")
        rows = tbody.query_selector_all("tr") if tbody else table.query_selector_all("tr")

        if len(rows) == 0:
            return players_data

        _log_debug_legacy_table(page, rows, description)

        for row_idx, row in enumerate(rows):
            res = _parse_legacy_row(
                LegacyRowContext(
                    row_idx=row_idx,
                    row=row,
                    current_header=current_header,
                    description=description,
                    year=year,
                    team_mapping=team_mapping,
                ),
            )
            if res:
                player_id, batting_data = res
                players_data[player_id] = batting_data

    except CRAWLER_EXCEPTIONS:
        logger.exception("      ❌ %s 테이블 파싱 오류", description)

    return players_data


def _log_debug_fast_table(rows_data: list[dict], description: str, thead_node: ElementHandle | None) -> None:
    if thead_node:
        header_cells = thead_node.query_selector_all("th")
        headers = [(cell.text_content() or "").strip() for cell in header_cells]
        logger.info("      🔍 %s 기준 테이블 헤더: %s", description, headers)

    if rows_data:
        first_row = rows_data[0]
        cells = first_row.get("cells") or []
        logger.info("      🔍 %s 기준 첫 행 데이터 (%s개 컬럼):", description, len(cells))
        for idx, value in enumerate(cells[:10]):
            logger.info("         [%s]: '%s'", idx, value)


def _parse_fast_row(
    row: dict,
    current_header: str,
    year: int,
    team_mapping: dict[str, str],
) -> tuple[int, dict] | None:
    cells = row.get("cells") or []
    if len(cells) < MIN_LEGACY_ROW_CELLS:
        return None

    href = row.get("linkHref")
    player_id = _extract_player_id_from_href(href)
    if not player_id:
        return None

    player_name = (
        row.get("linkText") or (cells[PLAYER_NAME_CELL_INDEX] if len(cells) > PLAYER_NAME_CELL_INDEX else "")
    ).strip()
    team_name = cells[TEAM_NAME_CELL_INDEX] if len(cells) > TEAM_NAME_CELL_INDEX else ""
    team_code = get_team_code(team_name, year)
    if not team_code:
        team_code = team_mapping.get(team_name, team_name)

    batting_data = {
        "player_id": player_id,
        "player_name": player_name,
        "team_code": team_code,
    }

    _extract_basic2_stat_by_header(current_header, cells, batting_data)
    return player_id, batting_data


def _parse_basic2_header_data_fast(
    page: Page,
    current_header: str,
    description: str,
    year: int | None = None,
) -> dict[int, dict]:
    year = year or datetime.now(KST).year
    players_data: dict[int, dict] = {}
    team_mapping = get_team_mapping_for_year(year)

    rows_data = extract_rows_fast(page)
    if not rows_data:
        return players_data

    thead = page.query_selector("thead")
    _log_debug_fast_table(rows_data, description, thead)

    for row in rows_data:
        res = _parse_fast_row(row, current_header, year, team_mapping)
        if res:
            player_id, batting_data = res
            players_data[player_id] = batting_data

    return players_data


def parse_basic2_header_data(
    page: Page,
    current_header: str,
    description: str,
    year: int | None = None,
    *,
    use_fast: bool | None = None,
) -> dict[int, dict]:
    """Parse basic2 header data.

    Args:
        page: Page.
        current_header: Current Header.
        description: Description.
        year: Season year.
        use_fast: Use Fast.
        page: Page.
        current_header: Current Header.
        description: Description.
        year: Season year.

    Returns:
        Dictionary result.

    """
    year = year or datetime.now(KST).year

    if use_fast is None:
        use_fast = os.getenv("KBO_FAST_PARSE", "1") != "0"
    if use_fast:
        return _parse_basic2_header_data_fast(page, current_header, description, year)
    return _parse_basic2_header_data_legacy(page, current_header, description, year)


# ---------------------------------------------------------------------------
# Fallback logic
# ---------------------------------------------------------------------------


def fallback_batting_from_db(year: int, series_key: str, reason: str = "Manual Trigger") -> list[dict]:
    """KBO 페이지 장애 시 로컬 DB의 상세 기록을 합산하여 타자 시즌 기록을 생성합니다.

    Args:
        year: Season year.
        series_key: Series Key.
        reason: Reason.

    """
    FallbackMonitor.log_fallback(year, series_key, "BATTING", reason)

    logger.info("🔄 로컬 DB 기반 타자 기록 집계 시작 (연도: %s, 시리즈: %s)...", year, series_key)
    all_players_data = []

    with SessionLocal() as session:
        # 1. 벌크 집계 데이터 가져오기
        bulk_stats = SeasonStatAggregator.aggregate_batting_season_bulk(session, year, series_key)
        if not bulk_stats:
            logger.info("✅ DB 집계 완료: 총 0명")
            return []

        player_ids = [s["player_id"] for s in bulk_stats if s.get("player_id")]
        logger.info("🔍 DB에서 %s명의 타자를 발견했습니다.", len(player_ids))

        # 2. 선수 기본 정보 벌크 로드
        players = (
            session.query(PlayerBasic.player_id, PlayerBasic.name).filter(PlayerBasic.player_id.in_(player_ids)).all()
        )
        player_name_map = {p.player_id: p.name for p in players}

        # 3. 최근 소속팀 매핑 벌크 로드 (N+1 방지)
        recent_games = (
            session.query(GameBattingStat.player_id, GameBattingStat.team_code, Game.game_date)
            .join(Game, GameBattingStat.game_id == Game.game_id)
            .join(KboSeason, Game.season_id == KboSeason.season_id)
            .filter(GameBattingStat.player_id.in_(player_ids))
            .filter(KboSeason.season_year == year)
            .all()
        )

        player_team_map: dict[int, str] = {}
        player_latest_date: dict[int, Any] = {}
        for pid, team_code, gdate in recent_games:
            if not pid or not team_code:
                continue
            if pid not in player_latest_date or gdate > player_latest_date[pid]:
                player_latest_date[pid] = gdate
                player_team_map[pid] = team_code

        series_mapping = get_series_mapping()
        series_info = series_mapping.get(series_key, {})
        league_name = series_info.get("league", "REGULAR")

        # 4. 데이터 딕셔너리 구성
        for agg_data in bulk_stats:
            pid = agg_data["player_id"]
            player_data = {
                "player_id": pid,
                "player_name": player_name_map.get(pid) or agg_data.get("player_name") or f"Player_{pid}",
                "season": year,
                "league": league_name,
                "source": "FALLBACK",
            }
            player_data.update(agg_data)

            # 최근 팀 보정
            if pid in player_team_map:
                player_data["team_code"] = player_team_map[pid]

            all_players_data.append(player_data)

    logger.info("✅ DB 집계 완료: 총 %s명", len(all_players_data))
    return all_players_data


def _select_season_and_series(
    page: Page,
    year: int,
    series_info: dict,
    policy: RequestPolicy,
) -> None:
    season_selector = 'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlSeason$ddlSeason"]'
    policy.delay()
    page.select_option(season_selector, str(year))
    logger.info("✅ %s년 시즌 선택", year)
    page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)

    series_selector = 'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlSeries$ddlSeries"]'
    policy.delay()
    page.select_option(series_selector, value=series_info["value"])
    logger.info("✅ %s 선택", series_info["name"])
    page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)


def _get_team_options(page: Page, *, by_team: bool) -> list[dict]:
    if not by_team:
        return [{"value": "", "text": "전체"}]
    try:
        team_selector = 'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlTeam$ddlTeam"]'
        options = page.eval_on_selector_all(
            f"{team_selector} option",
            "options => options.map(o => ({text: o.textContent, value: o.value}))",
        )
        team_options = [opt for opt in options if opt["value"]]  # Empty value is "Team Selection"
        logger.info("[info] 팀별 순회 모드: %s개 팀 발견", len(team_options))
    except CRAWLER_EXCEPTIONS:
        logger.exception("⚠️ 팀 목록 추출 실패, 전체 모드로 진행")
        return [{"value": "", "text": "전체"}]
    else:
        return team_options


def _apply_pa_sorting(page: Page, policy: RequestPolicy) -> None:
    pa_sort_link = "a[href=\"javascript:sort('PA_CN');\"]"
    if page.query_selector(pa_sort_link):
        page.click(pa_sort_link)
        logger.info("✅ 타석(PA) 기준 정렬 적용")
        page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)
        policy.delay()
    else:
        logger.warning("⚠️ 타석 정렬 버튼을 찾을 수 없습니다.")


def _select_team_if_needed(page: Page, tm: dict, *, by_team: bool, policy: RequestPolicy) -> bool:
    if by_team and tm["value"]:
        logger.info("🔍 팀 선택: %s (%s)", tm["text"], tm["value"])
        try:
            prev_first_player = page.evaluate("""() => {
                const row = document.querySelector('table.tData01 tbody tr');
                if (!row) return '';
                const link = row.querySelector('a');
                if (link) return link.getAttribute('href') || link.textContent.trim();
                const cell = row.querySelector('td:nth-child(2)');
                return cell ? (cell.textContent || '').trim() : '';
            }""")
            page.select_option(
                BATTING_TEAM_SELECTOR,
                tm["value"],
            )
            page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)
            page.wait_for_timeout(TEAM_FILTER_REFRESH_WAIT_MS)
            page.wait_for_function(
                BATTING_TEAM_REFRESH_SCRIPT,
                arg={"value": tm["value"], "label": tm["text"].strip(), "prevPlayer": prev_first_player},
                timeout=NAV_TIMEOUT,
            )
            policy.delay()
        except CRAWLER_EXCEPTIONS:
            logger.exception("⚠️ 팀 선택 실패 (%s)", tm["text"])
            return False
        else:
            return True
    return True


def _process_current_page_batting(  # noqa: PLR0913
    page: Page,
    year: int,
    series_key: str,
    unique_players: set[int | tuple[int, str | None]],
    all_players_data: list[dict],
    *,
    preserve_team_splits: bool = False,
    resolver: PlayerIdResolver | None = None,
) -> int:
    current_page_data = parse_batting_stats_table(page, series_key, year, resolver=resolver)
    for player_stat in current_page_data:
        pid = player_stat["player_id"]
        if preserve_team_splits:
            team_key = (pid, player_stat.get("team_code"))
            if team_key not in unique_players:
                unique_players.add(team_key)
                all_players_data.append(player_stat)
            else:
                for existing in all_players_data:
                    if (existing["player_id"], existing.get("team_code")) == team_key:
                        merge_batting_layout_fields(existing, player_stat)
                        break
        elif pid not in unique_players:
            unique_players.add(pid)
            all_players_data.append(player_stat)
        else:
            for p in all_players_data:
                if p["player_id"] == pid:
                    merge_batting_layout_fields(p, player_stat)
                    break
    return len(current_page_data)


def _collect_batting_stats_loop(ctx: BattingCrawlContext) -> None:
    total_collected = 0
    for tm in ctx.iteration_targets:
        if not _select_team_if_needed(ctx.page, tm, by_team=ctx.by_team, policy=ctx.policy):
            continue

        _apply_pa_sorting(ctx.page, ctx.policy)

        page_num = 1
        while True:
            added = _process_current_page_batting(
                page=ctx.page,
                year=ctx.year,
                series_key=ctx.series_key,
                unique_players=ctx.unique_players,
                all_players_data=ctx.all_players_data,
                preserve_team_splits=ctx.preserve_team_splits,
                resolver=ctx.resolver,
            )
            total_collected += added

            logger.info(
                "   ▶ %s페이지: %s명 처리 (누적 %s명)",
                page_num,
                added,
                total_collected,
            )

            if ctx.limit and total_collected >= ctx.limit:
                logger.info("🎯 목표 수(%s명) 달성. 수집 중단.", ctx.limit)
                return

            if not go_to_next_page(ctx.page, page_num, ctx.policy):
                break

            page_num += 1
            ctx.policy.delay()

        if page_num > 1:
            first_page = 'a[href*="btnNo1"]'
            try:
                if ctx.page.query_selector(first_page):
                    ctx.policy.delay()
                    ctx.page.click(first_page, timeout=SEL_TIMEOUT)
                    ctx.page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)
                    ctx.page.wait_for_timeout(TEAM_FILTER_REFRESH_WAIT_MS)
            except CRAWLER_EXCEPTIONS:
                logger.exception("❌ 타자 첫 페이지 복귀 실패")


def _merge_basic2_data(  # noqa: PLR0913
    all_players_data: list[dict],
    page: Page,
    year: int,
    series_info: dict,
    policy: RequestPolicy,
    *,
    resolver: PlayerIdResolver | None = None,
) -> list[dict]:
    """Enrich the regular-season rows with the advanced columns basic2 carries.

    The two regular-season layouts share no measurement column: basic1 gives
    games/PA/AB/runs/hits/2B/3B/HR/TB/RBI/SH/SF, basic2 gives
    walks/IBB/HBP/SO/GDP/SLG/OBP/OPS. Without this merge every basic1 row is
    stored with the advanced half NULL, which the PA contract reads as zero.

    basic2 is collected without a team filter, so it holds **one league-wide
    season total per player**. A ``by_team`` sweep instead keeps one row per
    ``(player_id, team_code)``, and for a player traded mid-season each of those
    rows holds only that team's share. Writing the league total onto such a row
    states a number the row never had -- and because the contract is
    ``PA = AB + BB + HBP + SH + SF``, it manufactures a violation instead of
    removing one. Those players are therefore skipped, not guessed at, and the
    rows are returned unchanged so the caller keeps its team splits.

    Args:
        all_players_data: The accumulated basic1 rows, modified in place.
        page: Page positioned on the basic1 table.
        year: Season year.
        series_info: Series mapping entry for the season.
        policy: Request policy used for the navigation.
        resolver: Optional PlayerIdResolver for canonical ids.

    Returns:
        The same list it was given, with unambiguous rows enriched.

    """
    logger.info("\n🔍 정규시즌 Basic2 추가 데이터 수집 시작...")
    basic2_data = crawl_basic2_with_headers(page, year, series_info, policy, resolver=resolver)

    if not basic2_data:
        logger.warning("⚠️ Basic2 데이터 수집 실패, Basic1 데이터만 사용")
        return all_players_data

    rows_by_player: dict[int, list[dict]] = {}
    for player_row in all_players_data:
        rows_by_player.setdefault(player_row["player_id"], []).append(player_row)

    merged_count = 0
    split_count = 0
    for player_id, basic2_player in basic2_data.items():
        player_rows = rows_by_player.get(player_id)
        if not player_rows:
            continue
        if len(player_rows) > 1:
            split_count += 1
            continue
        for key, value in basic2_player.items():
            if value is not None and key not in _BATTING_IDENTITY_FIELDS:
                player_rows[0][key] = value
        merged_count += 1

    logger.info(
        "✅ Basic1 + Basic2 데이터 병합 완료 (%s명 병합, %s명 팀 분할로 제외)",
        merged_count,
        split_count,
    )
    return all_players_data


def _handle_batting_fallback(
    year: int,
    series_key: str,
    reason: str,
    *,
    save_to_db: bool,
) -> list[dict]:
    all_players_data = fallback_batting_from_db(year, series_key, reason=reason)
    # Set source to FALLBACK_AUTO
    for s in all_players_data:
        s["source"] = "FALLBACK_AUTO"

    FallbackMonitor.log_fallback(
        year,
        series_key,
        "BATTING",
        f"Fallback completed via {reason}",
        player_count=len(all_players_data),
    )
    if save_to_db and all_players_data:
        save_batting_stats_safe(all_players_data)
    return all_players_data


@dataclass(frozen=True, slots=True)
class BattingSeriesCrawlRequest:
    """Selection and persistence settings for a series batting crawl."""

    year: int | None = None
    series_key: str = "regular"
    limit: int | None = None
    save_to_db: bool = False
    headless: bool = False
    by_team: bool = True
    preserve_team_splits: bool = False
    browser: Browser | None = None


@dataclass
class BattingSeriesExecutionContext:
    """Runtime state for one browser-backed batting crawl."""

    browser: Browser | None
    year: int
    series_key: str
    series_info: dict[str, str]
    limit: int | None
    save_to_db: bool
    by_team: bool
    preserve_team_splits: bool
    policy: RequestPolicy
    unique_players: set[int | tuple[int, str | None]]
    all_players_data: list[dict]
    #: Where the crawl reports an outcome the runner cannot infer from the rows.
    recorder: SeriesReadRecorder | None = None
    resolver: PlayerIdResolver | None = None


def _report_series_fallback(ctx: BattingSeriesExecutionContext, reason_key: str) -> None:
    """Report a fallback whose cause is only known here.

    The fallback helper fetches rows; why they were needed is the caller's
    knowledge, so the classification is made where the cause is visible rather
    than threaded through the helper as another argument.
    """
    if ctx.recorder is not None:
        ctx.recorder(
            SeriesRead(
                status=SeriesStatus.FALLBACK,
                reason=reason_key,
                rows=len(ctx.all_players_data),
            ),
        )


def _execute_batting_crawl(ctx: BattingSeriesExecutionContext) -> list[dict]:
    """Execute the page workflow for one batting series."""
    if ctx.browser is None:
        raise ValueError

    context = ctx.browser.new_context(**ctx.policy.build_context_kwargs(locale="ko-KR"))
    page = context.new_page()
    page.set_default_timeout(30000)
    install_sync_resource_blocking(page)

    try:
        logger.info("\n📊 %s년 %s 타자 기록 수집 시작 (by_team=%s)", ctx.year, ctx.series_info["name"], ctx.by_team)
        logger.info("-" * 60)

        if not compliance.is_allowed_sync(HITTER_BASIC1):
            logger.info("[COMPLIANCE] Navigation to %s aborted.", HITTER_BASIC1)
            ctx.all_players_data = _handle_batting_fallback(
                ctx.year,
                ctx.series_key,
                "KBO robots.txt blocked",
                save_to_db=False,
            )
            _report_series_fallback(ctx, "compliance_blocked")
            return ctx.all_players_data

        ctx.policy.delay(host="www.koreabaseball.com")
        page.goto(HITTER_BASIC1, wait_until="load", timeout=NAV_TIMEOUT)
        page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)

        try:
            _select_season_and_series(page, ctx.year, ctx.series_info, ctx.policy)
        except CRAWLER_EXCEPTIONS as e:
            reason = f"Season/Series selection error: {e}"
            logger.exception("Season/Series selection error, falling back to DB aggregation")
            ctx.all_players_data = _handle_batting_fallback(
                ctx.year,
                ctx.series_key,
                reason,
                save_to_db=False,
            )
            _report_series_fallback(ctx, "season_series_selection_failed")
            return ctx.all_players_data

        team_options = _get_team_options(page, by_team=ctx.by_team)
        _collect_batting_stats_loop(
            BattingCrawlContext(
                page=page,
                year=ctx.year,
                series_key=ctx.series_key,
                iteration_targets=team_options,
                by_team=ctx.by_team,
                limit=ctx.limit,
                policy=ctx.policy,
                unique_players=ctx.unique_players,
                all_players_data=ctx.all_players_data,
                preserve_team_splits=ctx.preserve_team_splits,
                resolver=ctx.resolver,
            ),
        )

        # basic2 is a column source, not a team-split decision: the merge keeps
        # the caller's rows and only enriches the players whose row is the whole
        # season, so it is safe to run whether or not splits are preserved.
        if ctx.series_key == "regular" and ctx.all_players_data:
            ctx.all_players_data = _merge_basic2_data(
                ctx.all_players_data, page, ctx.year, ctx.series_info, ctx.policy, resolver=ctx.resolver
            )

        logger.info("✅ %s 데이터 수집 완료", ctx.series_info["name"])

    except DB_SAVE_EXCEPTIONS as e:
        logger.exception("❌ 크롤링 중 오류")
        record_crawl_failure(
            "player_batting_series",
            f"{ctx.year}_{ctx.series_key}",
            HITTER_BASIC1,
            "crawl_error",
            error=e,
        )
        if ctx.recorder is not None and not ctx.all_players_data:
            # The broad catch above turns a raised crawl into "no rows", which is
            # also what a season that has not started returns. Saying so here is
            # what keeps the two apart for the ledger.
            ctx.recorder(SeriesRead(status=SeriesStatus.FAILED, reason="crawl_error", rows=0))

    finally:
        context.close()

    return ctx.all_players_data


def crawl_series_batting_stats(
    request: BattingSeriesCrawlRequest,
    *,
    recorder: SeriesReadRecorder | None = None,
) -> list[dict]:
    """특정 시리즈의 타자 기록을 크롤링.

    Args:
        request: Selection and persistence settings.
        recorder: Where an outcome the rows cannot express is reported.

    Returns:
        수집된 타자 기록 리스트

    """
    year = request.year or datetime.now(KST).year
    series_key = request.series_key
    limit = request.limit
    save_to_db = request.save_to_db
    headless = request.headless
    by_team = request.by_team
    preserve_team_splits = request.preserve_team_splits or by_team

    series_mapping = get_series_mapping()

    if series_key not in series_mapping:
        logger.error("❌ 지원하지 않는 시리즈: %s", series_key)
        if recorder is not None:
            recorder(SeriesRead(status=SeriesStatus.FAILED, reason="crawl_error", rows=0))
        return []

    series_info = series_mapping[series_key]
    all_players_data: list[dict] = []  # List of dicts
    unique_players: set[int | tuple[int, str | None]] = set()  # Track by ID or team split

    policy = RequestPolicy()

    with _season_player_resolver(year) as resolver:
        execution = BattingSeriesExecutionContext(
            browser=request.browser,
            year=year,
            series_key=series_key,
            series_info=series_info,
            limit=limit,
            save_to_db=save_to_db,
            by_team=by_team,
            preserve_team_splits=preserve_team_splits,
            policy=policy,
            unique_players=unique_players,
            all_players_data=all_players_data,
            recorder=recorder,
            resolver=resolver,
        )

        if request.browser is not None:
            _execute_batting_crawl(execution)
        else:
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(headless=headless)
                try:
                    execution.browser = browser
                    _execute_batting_crawl(execution)
                finally:
                    browser.close()

    all_players_data = _finalize_batting_summary(execution.all_players_data, series_info)
    _save_batting_if_needed(all_players_data, save_to_db=save_to_db)
    return all_players_data


def _finalize_batting_summary(
    all_players_data: list[dict],
    series_info: dict,
) -> list[dict]:
    logger.info("-" * 60)
    logger.info("✅ %s 크롤링 완료! 총 %s명 수집", series_info["name"], len(all_players_data))
    summary, valid_players_data = build_batting_crawl_summary(all_players_data)
    if summary["filtered_rows"]:
        logger.warning("⚠️ 타자 시즌 row 필터링: %s건 (%s)", summary["filtered_rows"], summary["failure_counts"])
    return valid_players_data


def _save_batting_if_needed(all_players_data: list[dict], *, save_to_db: bool) -> None:
    if save_to_db and all_players_data:
        logger.info("\n💾 타자 데이터 DB 저장 시작 (외래키 제약조건 임시 비활성화)...")
        try:
            saved_count = save_batting_stats_safe(all_players_data)
            logger.info("✅ 타자 데이터 저장 완료: %s명", saved_count)
        except DB_SAVE_EXCEPTIONS:
            logger.exception("❌ 타자 데이터 저장 실패")


BATTING_SERIES_CRAWLER_NAME = "player_batting_all_series"
BATTING_SERIES_TARGET_TYPE = "player_season_series"
BATTING_SERIES_PARSER_VERSION = "batting-all-series-v1"
#: Faults the tracked run records instead of propagating. An unknown series key
#: is deliberately absent: that is the caller's mistake and raising it is right.
BATTING_SERIES_FAILURE_EXCEPTIONS = (*CRAWLER_EXCEPTIONS, SQLAlchemyError)


def run_batting_series(
    request: BattingSeriesCrawlRequest,
    *,
    run_spec: CrawlRunSpec | None = None,
    record_dead_letters: bool = True,
) -> list[dict]:
    """Crawl one season and series under a tracked run.

    The unit of work is the season-and-series pair, because that is what the page
    asks for and what a replay has to name to reproduce it. The crawl drives a
    browser synchronously, so this is a plain function rather than a coroutine:
    ``sync_playwright`` refuses to run inside an event loop, and the callers
    already reach it through ``asyncio.to_thread``.

    Args:
        request: Selection and persistence settings.
        run_spec: Optional pre-built ledger spec (replay supplies one).
        record_dead_letters: Whether an unresolved series enqueues a DLQ entry.

    Returns:
        The rows the crawl produced, from the page or from its fallback.

    """
    year = request.year or datetime.now(KST).year

    def crawl(recorder: SeriesReadRecorder) -> list[dict]:
        return crawl_series_batting_stats(request, recorder=recorder)

    return run_series_crawl(
        crawl=crawl,
        crawler=BATTING_SERIES_CRAWLER_NAME,
        target_type=BATTING_SERIES_TARGET_TYPE,
        year=year,
        series_key=request.series_key,
        source_url=HITTER_BASIC1,
        exceptions=BATTING_SERIES_FAILURE_EXCEPTIONS,
        parser_version=BATTING_SERIES_PARSER_VERSION,
        run_spec=run_spec,
        record_dead_letters=record_dead_letters,
    )


def crawl_all_series(
    year: int | None = None,
    limit: int | None = None,
    *,
    save_to_db: bool = False,
    headless: bool = False,
    by_team: bool = True,
) -> dict[str, list[dict]]:
    """모든 시리즈의 타자 기록을 크롤링.

    Args:
        year: Season year.
        limit: Limit.
        save_to_db: Save To Db.
        headless: Whether to run the browser in headless mode.
        by_team: By Team (기본값 True: 10개 구단 순회로 규정타석 미달 선수도 누락 없이 수집).

    Returns:
        시리즈별 수집된 데이터 딕셔너리

    """
    year = year or datetime.now(KST).year

    policy = RequestPolicy()
    series_mapping = get_series_mapping()
    all_series_data = {}

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=headless)
        try:
            for series_key, series_info in series_mapping.items():
                logger.info("\n🚀 %s 시작...", series_info["name"])
                series_data = crawl_series_batting_stats(
                    BattingSeriesCrawlRequest(
                        year=year,
                        series_key=series_key,
                        limit=limit,
                        save_to_db=save_to_db,
                        headless=headless,
                        by_team=by_team,
                        browser=browser,
                    ),
                )
                all_series_data[series_key] = series_data
                policy.delay()
        finally:
            browser.close()

    return all_series_data


def main() -> None:
    """Run the main entry point for this CLI command."""
    parser = argparse.ArgumentParser(description="KBO 전체 시리즈 타자 기록 크롤러")

    parser.add_argument("--year", type=int, default=datetime.now(KST).year, help="시즌 연도 (기본값: 당해 연도)")
    parser.add_argument("--series", type=str, help="특정 시리즈만 크롤링 (regular, exhibition, wildcard, etc.)")
    parser.add_argument("--limit", type=int, help="수집할 선수 수 제한")
    parser.add_argument("--save", action="store_true", help="DB에 저장")
    parser.add_argument("--headless", action="store_true", help="헤드리스 모드로 실행")
    parser.add_argument(
        "--by-team",
        action="store_true",
        default=True,
        help="팀별로 순회하여 모든 선수(비규정타석 포함) 수집 (기본값: True)",
    )
    parser.add_argument(
        "--no-by-team",
        action="store_false",
        dest="by_team",
        help="팀별 순회 해제 (규정타석 충족 선수만 수집)",
    )

    args = parser.parse_args()

    if args.series:
        # 특정 시리즈만 크롤링
        crawl_series_batting_stats(
            BattingSeriesCrawlRequest(
                year=args.year,
                series_key=args.series,
                limit=args.limit,
                save_to_db=args.save,
                headless=args.headless,
                by_team=args.by_team,
            ),
        )
    else:
        # 모든 시리즈 크롤링
        all_data = crawl_all_series(
            args.year,
            args.limit,
            save_to_db=args.save,
            headless=args.headless,
            by_team=args.by_team,
        )

        # 전체 요약
        logger.info("%s", "\n" + "=" * 60)
        logger.info("📈 전체 수집 요약 (%s년)", args.year)
        logger.info("%s", "=" * 60)
        for series_key, data in all_data.items():
            series_name = get_series_mapping()[series_key]["name"]
            logger.info("  %s: %s명", series_name, len(data))

        total_players = sum(len(data) for data in all_data.values())
        logger.info("\n총 수집 선수: %s명", total_players)


if __name__ == "__main__":
    main()
