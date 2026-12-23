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
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from playwright.sync_api import Browser, Page, sync_playwright
from sqlalchemy.exc import SQLAlchemyError

from src.aggregators.season_stat_aggregator import SeasonStatAggregator
from src.constants import KST
from src.crawlers.player_all_series_common import (
    CRAWLER_EXCEPTIONS,
    DB_SAVE_EXCEPTIONS,
    build_crawl_summary_dict,
    get_team_options,
    report_series_fallback,
    select_team_if_needed,
)
from src.crawlers.player_all_series_common import (
    go_to_next_page as _common_go_to_next_page,
)
from src.crawlers.player_all_series_common import (
    season_player_resolver as _season_player_resolver,
)
from src.crawlers.player_batting_all_series_parser import (
    _BATTING_IDENTITY_FIELDS,
    BattingRowData,
    LegacyRowContext,
    _build_batting_data,
    _extract_basic2_stat_by_header,
    _extract_player_id_from_href,
    _is_basic2_headers,
    get_series_mapping,
    merge_batting_layout_fields,
    safe_parse_number,
)
from src.crawlers.player_batting_all_series_parser import (
    _parse_basic2_header_data_fast as _parser_parse_basic2_header_data_fast,
)
from src.crawlers.player_batting_all_series_parser import (
    _parse_basic2_header_data_legacy as _parser_parse_basic2_header_data_legacy,
)
from src.crawlers.player_batting_all_series_parser import (
    _parse_batting_stats_table_fast as _parser_parse_batting_stats_table_fast,
)
from src.crawlers.player_batting_all_series_parser import (
    _parse_batting_stats_table_legacy as _parser_parse_batting_stats_table_legacy,
)
from src.crawlers.player_batting_all_series_parser import (
    _parse_fast_row as _parser_parse_fast_row,
)
from src.crawlers.player_batting_all_series_parser import (
    _parse_legacy_row as _parser_parse_legacy_row,
)
from src.crawlers.player_batting_all_series_parser import (
    parse_basic2_header_data as _parser_parse_basic2_header_data,
)
from src.crawlers.player_batting_all_series_parser import (
    parse_batting_stats_table as _parser_parse_batting_stats_table,
)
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
    from src.repositories.crawl_execution_repository import CrawlRunSpec
    from src.services.player_id_resolver import PlayerIdResolver

logger = logging.getLogger(__name__)

#: Parser symbols kept importable from this module for existing callers.
__all__ = [
    "BattingRowData",
    "_build_batting_data",
    "_extract_basic2_stat_by_header",
    "_extract_player_id_from_href",
    "_is_basic2_headers",
    "safe_parse_number",
]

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


def build_batting_crawl_summary(rows: list[dict]) -> tuple[dict[str, object], list[dict]]:
    """Build batting summary.

    Args:
        rows: Rows.
        rows: Rows.

    Returns:
        Tuple result.

    """
    valid_rows, failure_counts = filter_valid_season_stat_payloads(rows, stat_type="batting")

    summary = build_crawl_summary_dict(len(rows), len(valid_rows), failure_counts)
    return summary, valid_rows


def go_to_next_page(page: Page, current_page_num: int, policy: RequestPolicy | None = None) -> bool:
    """다음 페이지로 이동 (1→2,3,4,5→다음→6,7,8,9,10→다음 반복)."""
    return _common_go_to_next_page(page, current_page_num, policy)


def _parse_batting_stats_table_fast(
    page: Page, series_key: str, year: int | None = None, *, resolver: PlayerIdResolver | None = None
) -> list[dict]:
    return _parser_parse_batting_stats_table_fast(
        page,
        series_key,
        year,
        resolver=resolver,
        get_team_mapping_for_year_fn=get_team_mapping_for_year,
        resolve_team_code_fn=resolve_team_code,
    )


def _parse_batting_stats_table_legacy(
    page: Page, series_key: str, year: int | None = None, *, resolver: PlayerIdResolver | None = None
) -> list[dict]:
    return _parser_parse_batting_stats_table_legacy(
        page,
        series_key,
        year,
        resolver=resolver,
        get_team_mapping_for_year_fn=get_team_mapping_for_year,
        resolve_team_code_fn=resolve_team_code,
    )


def parse_batting_stats_table(
    page: Page,
    series_key: str,
    year: int | None = None,
    *,
    use_fast: bool | None = None,
    resolver: PlayerIdResolver | None = None,
) -> list[dict]:
    """Parse batting stats table."""
    return _parser_parse_batting_stats_table(
        page,
        series_key,
        year,
        use_fast=use_fast,
        resolver=resolver,
        get_team_mapping_for_year_fn=get_team_mapping_for_year,
        resolve_team_code_fn=resolve_team_code,
    )


def _parse_legacy_row(ctx: LegacyRowContext) -> tuple[int, dict] | None:
    return _parser_parse_legacy_row(ctx, get_team_code_fn=get_team_code)


def _parse_basic2_header_data_legacy(
    page: Page,
    current_header: str,
    description: str,
    year: int | None = None,
) -> dict[int, dict]:
    return _parser_parse_basic2_header_data_legacy(
        page,
        current_header,
        description,
        year,
        get_team_mapping_for_year_fn=get_team_mapping_for_year,
        get_team_code_fn=get_team_code,
    )


def _parse_fast_row(
    row: dict,
    current_header: str,
    year: int,
    team_mapping: dict[str, str],
) -> tuple[int, dict] | None:
    return _parser_parse_fast_row(row, current_header, year, team_mapping, get_team_code_fn=get_team_code)


def _parse_basic2_header_data_fast(
    page: Page,
    current_header: str,
    description: str,
    year: int | None = None,
) -> dict[int, dict]:
    return _parser_parse_basic2_header_data_fast(
        page,
        current_header,
        description,
        year,
        get_team_mapping_for_year_fn=get_team_mapping_for_year,
        extract_rows_fast_fn=extract_rows_fast,
        get_team_code_fn=get_team_code,
    )


def parse_basic2_header_data(
    page: Page,
    current_header: str,
    description: str,
    year: int | None = None,
    *,
    use_fast: bool | None = None,
) -> dict[int, dict]:
    """Parse basic2 header data."""
    return _parser_parse_basic2_header_data(
        page,
        current_header,
        description,
        year,
        use_fast=use_fast,
        get_team_mapping_for_year_fn=get_team_mapping_for_year,
        extract_rows_fast_fn=extract_rows_fast,
        get_team_code_fn=get_team_code,
    )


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
    return get_team_options(page, by_team=by_team)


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
    return select_team_if_needed(
        page,
        tm,
        by_team=by_team,
        policy=policy,
        team_selector=BATTING_TEAM_SELECTOR,
        refresh_script=BATTING_TEAM_REFRESH_SCRIPT,
        refresh_wait_ms=TEAM_FILTER_REFRESH_WAIT_MS,
        timeout_ms=NAV_TIMEOUT,
        wait_before_networkidle=False,
    )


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
    report_series_fallback(ctx.recorder, len(ctx.all_players_data), reason_key)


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
