"""KBO 전체 시리즈 투수 기록 크롤러.

요구사항 요약:
1. https://www.koreabaseball.com/Record/Player/PitcherBasic/Basic1.aspx 페이지에서
   - 시즌/시리즈 선택 후 `G`(경기) 헤더를 클릭하여 정렬
   - 모든 페이지를 순회하며 정규시즌 투수 기본 기록 수집
2. https://www.koreabaseball.com/Record/Player/PitcherBasic/Basic2.aspx 페이지에서
   - `CG, SHO, QS, BSV, TBF, NP, AVG, 2B, 3B, SAC, SF, IBB, WP, BK` 헤더를 순서대로 클릭
   - 각 정렬마다 전체 페이지를 순회하며 추가 지표 수집 및 기존 데이터 업데이트
3. Docs/schema/KBO_시즌별 투수기록 테이블.csv에 정의된 스키마에 맞춰 데이터 정리
4. 수집 결과를 PostgreSQL에 UPSERT 저장 (season_id + player_id 기준)

Usage:
    python -m src.crawlers.player_pitching_all_series_crawler --year 2025 --series regular --save

"""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass
from datetime import datetime

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page, sync_playwright
from playwright.sync_api import TimeoutError as PlaywrightTimeout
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
from src.crawlers.player_pitching_all_series_parser import (
    Basic2PageContext,
    PitcherStats,
    _extract_basic2_row_info,
    _update_pitcher_basic2_stats,
    extract_player_id,
    normalize_header,
)
from src.crawlers.player_pitching_all_series_parser import (
    _map_pitcher_basic1_stats as _parser_map_pitcher_basic1_stats,
)
from src.crawlers.player_pitching_all_series_parser import (
    parse_basic1_page as _parser_parse_basic1_page,
)
from src.crawlers.player_pitching_all_series_parser import (
    parse_basic2_page as _parser_parse_basic2_page,
)
from src.crawlers.season_series_outcome import (
    SeriesRead,
    SeriesReadRecorder,
    SeriesStatus,
    run_series_crawl,
)
from src.db.engine import SessionLocal
from src.models.game import Game, GamePitchingStat
from src.models.player import PlayerBasic
from src.models.season import KboSeason
from src.repositories.player_season_pitching_repository import save_pitching_stats_to_db
from src.utils.compliance import compliance
from src.utils.crawler_failure_logger import record_crawl_failure
from src.utils.fallback_monitor import FallbackMonitor
from src.utils.player_season_stat_validation import filter_valid_season_stat_payloads
from src.utils.player_stats_helpers import extract_rows_fast
from src.utils.playwright_blocking import install_sync_resource_blocking
from src.utils.playwright_retry import LONG_TIMEOUT, NAV_TIMEOUT, SEL_TIMEOUT, retry_wait_for_selector
from src.utils.request_policy import RequestPolicy
from src.utils.team_codes import resolve_team_code
from src.utils.team_mapping import get_team_mapping_for_year

logger = logging.getLogger(__name__)

#: Parser symbols kept importable from this module for existing callers.
__all__ = [
    "Basic2PageContext",
    "PitcherStats",
    "_extract_basic2_row_info",
    "_update_pitcher_basic2_stats",
    "extract_player_id",
    "normalize_header",
]

# ---------------------------------------------------------------------------
# Constants & configuration
# ---------------------------------------------------------------------------

from typing import TYPE_CHECKING, Any

from src.urls import PITCHER_BASIC1, PITCHER_BASIC2

if TYPE_CHECKING:
    from src.repositories.crawl_execution_repository import CrawlRunSpec
    from src.services.player_id_resolver import PlayerIdResolver

BASIC1_URL = PITCHER_BASIC1
BASIC2_URL = PITCHER_BASIC2
PITCHER_TEAM_SELECTOR = 'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlTeam$ddlTeam"]'
PITCHER_TEAM_REFRESH_SCRIPT = """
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
        return rows.length > 0 && rows.every(row => row.textContent.includes(label));
    }
"""

BASIC1_SORT_CODE = "G_CN"  # 'G' (경기) 헤더
TEAM_FILTER_REFRESH_WAIT_MS = 3000

# 정규시즌 Basic2에서는 NP(투구수)만 수집
BASIC2_SORT_SEQUENCE = [
    ("NP", "PIT_CN"),  # 투구수
]


@dataclass
class PitcherBasic1Context:
    """PitcherBasic1Context class."""

    page: Page
    year: int
    league_name: str
    iteration_targets: list[dict]
    by_team: bool
    limit: int | None
    policy: RequestPolicy
    pitchers: dict[int | tuple[int, str | None], PitcherStats]
    preserve_team_splits: bool = False
    resolver: PlayerIdResolver | None = None


@dataclass
class Basic2AdditionalContext:
    """Basic2AdditionalContext class."""

    page: Page
    year: int
    league_name: str
    series_info: dict
    limit: int | None
    policy: RequestPolicy
    pitchers: dict[int | tuple[int, str | None], PitcherStats]
    resolver: PlayerIdResolver | None = None


SERIES_MAPPING: dict[str, dict[str, str]] = {
    "regular": {
        "name": "KBO 정규시즌",
        "value": "0",
        "league": "REGULAR",
    },
    "exhibition": {
        "name": "KBO 시범경기",
        "value": "1",
        "league": "EXHIBITION",
    },
    "wildcard": {
        "name": "KBO 와일드카드",
        "value": "4",
        "league": "WILDCARD",
    },
    "semi_playoff": {
        "name": "KBO 준플레이오프",
        "value": "3",
        "league": "SEMI_PLAYOFF",
    },
    "playoff": {
        "name": "KBO 플레이오프",
        "value": "5",
        "league": "PLAYOFF",
    },
    "korean_series": {
        "name": "KBO 한국시리즈",
        "value": "7",
        "league": "KOREAN_SERIES",
    },
}

PRIMARY_SORT_CONFIG = {
    "regular": {"label": "G", "sort_code": "G_CN"},
    "default": {"label": "G", "sort_code": "G_CN"},
}

# ---------------------------------------------------------------------------
# Helper utilities
# ---------------------------------------------------------------------------


def wait_for_table(page: Page, timeout: int = 30000) -> None:
    """Handle the wait for table operation.

    Args:
        page: Page.
        timeout: Timeout.
        page: Page.
        timeout: Timeout in seconds.

    """
    try:
        page.wait_for_selector(
            "table.tData01 tbody tr",
            timeout=timeout,
            state="attached",
        )
    except PlaywrightTimeout:
        logger.exception("   ⚠️  테이블 행이 표시되지 않았습니다. (데이터 없음 가능성)")
    finally:
        page.wait_for_timeout(500)


def go_to_next_page(page: Page, current_page: int, policy: RequestPolicy | None = None) -> bool:
    """다음 페이지로 이동 (1→2,3,4,5→다음→6,7,8,9,10→다음 반복)."""
    return _common_go_to_next_page(page, current_page, policy, post_navigation_wait=wait_for_table)


def _map_pitcher_basic1_stats(  # noqa: PLR0913
    row: dict,
    season: int,
    league: str,
    pitchers: dict[int | tuple[int, str | None], PitcherStats],
    max_players: int | None,
    *,
    preserve_team_splits: bool = False,
    resolver: PlayerIdResolver | None = None,
) -> bool:
    return _parser_map_pitcher_basic1_stats(
        row,
        season,
        league,
        pitchers,
        max_players,
        preserve_team_splits=preserve_team_splits,
        resolver=resolver,
        resolve_team_code_fn=resolve_team_code,
    )


def parse_basic1_page(  # noqa: PLR0913
    page: Page,
    season: int,
    league: str,
    pitchers: dict[int | tuple[int, str | None], PitcherStats],
    max_players: int | None = None,
    *,
    preserve_team_splits: bool = False,
    resolver: PlayerIdResolver | None = None,
) -> int:
    """Parse basic1 page."""
    return _parser_parse_basic1_page(
        page,
        season,
        league,
        pitchers,
        max_players,
        preserve_team_splits=preserve_team_splits,
        resolver=resolver,
        get_team_mapping_for_year_fn=get_team_mapping_for_year,
        resolve_team_code_fn=resolve_team_code,
    )


def parse_basic2_page(ctx: Basic2PageContext) -> int:
    """Parse basic2 page."""
    return _parser_parse_basic2_page(
        ctx,
        retry_wait_for_selector_fn=retry_wait_for_selector,
        get_team_mapping_for_year_fn=get_team_mapping_for_year,
        extract_rows_fast_fn=extract_rows_fast,
        resolve_team_code_fn=resolve_team_code,
    )


def _apply_sort_by_code(
    page: Page,
    sort_code: str,
    policy: RequestPolicy | None = None,
) -> bool:
    selector = f"a[href=\"javascript:sort('{sort_code}');\"]"
    try:
        page.wait_for_selector(selector, timeout=SEL_TIMEOUT)
        anchor = page.query_selector(selector)
        if anchor:
            if policy:
                policy.delay()
            anchor.click()
            page.wait_for_load_state("networkidle", timeout=LONG_TIMEOUT)
            if policy:
                policy.delay()
            return True
    except PlaywrightError, PlaywrightTimeout:
        logger.warning("Sort toggle click failed, falling back to JS execution")

    has_sort_fn = page.evaluate("typeof sort === 'function'")
    if has_sort_fn:
        if policy:
            policy.delay()
        page.evaluate(f"sort('{sort_code}')")
        page.wait_for_load_state("networkidle", timeout=LONG_TIMEOUT)
        if policy:
            policy.delay()
        return True
    return False


def _apply_sort_by_label(page: Page, header_label: str) -> bool:
    anchors = page.query_selector_all("table.tData01 thead a")
    for anchor in anchors:
        if not anchor.is_visible():
            continue

        label = normalize_header(anchor.text_content() or "")
        if label == header_label:
            anchor.click()
            page.wait_for_load_state("networkidle", timeout=LONG_TIMEOUT)
            page.wait_for_timeout(800)
            return True
    return False


def apply_sort(
    page: Page,
    header_label: str,
    sort_code: str | None = None,
    policy: RequestPolicy | None = None,
) -> bool:
    """Handle the apply sort operation.

    Args:
        page: Page.
        header_label: Header Label.
        sort_code: Sort Code.
        policy: Policy.
        page: Page.
        header_label: Header Label.
        sort_code: Sort Code.
        policy: Policy.

    Returns:
        True if successful, False otherwise.

    """
    try:
        if sort_code and _apply_sort_by_code(page, sort_code, policy):
            return True
        return _apply_sort_by_label(page, header_label)
    except CRAWLER_EXCEPTIONS:
        logger.exception("⚠️ 정렬 적용 실패")
        return False


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Parsing helpers
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Crawling logic
# ---------------------------------------------------------------------------


def setup_pitcher_page(page: Page, url: str, year: int, series_value: str, policy: RequestPolicy | None = None) -> bool:
    """Set up pitcher page.

    Args:
        page: Page.
        url: Url.
        year: Season year.
        series_value: Series Value.
        policy: Policy.
        page: Page.
        url: Url.
        year: Season year.
        series_value: Series Value.
        policy: Policy.

    Returns:
        True if successful, False otherwise.

    """
    if policy:
        policy.delay(host="www.koreabaseball.com")

    logger.info("   🌐 Navigating to %s...", url)
    try:
        page.goto(url, wait_until="networkidle", timeout=LONG_TIMEOUT)
    except CRAWLER_EXCEPTIONS:
        logger.exception("   ❌ %s 페이지 로딩 실패", url)
        return False

    if policy:
        policy.delay()

    try:
        season_selector = 'select[name*="ddlSeason"]'
        series_selector = 'select[name*="ddlSeries"]'

        logger.info("   ⚙️  Selecting Season %s...", year)
        page.select_option(season_selector, str(year))
        page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)
        if policy:
            policy.delay()

        logger.info("   ⚙️  Selecting Series %s...", series_value)
        page.select_option(series_selector, value=series_value)
        page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)
        if policy:
            policy.delay()

        # KBO 페이지 에러 감지 (500 에러 등)
        title = page.title()
        if "에러" in title or "Error" in title:
            logger.error("   ❌ KBO 페이지 에러 감지: %s", title)
            return False

    except CRAWLER_EXCEPTIONS:
        logger.exception("   ⚠️ 페이지 설정 중 오류")
        return False
    else:
        return True


def build_pitching_crawl_summary(stats_list: list[PitcherStats]) -> tuple[dict[str, object], list[PitcherStats]]:
    """Build pitching summary.

    Args:
        stats_list: Stats List.
        stats_list: Stats List.

    Returns:
        Tuple result.

    """
    payloads = [stat.to_repository_payload() for stat in stats_list]

    valid_payloads, failure_counts = filter_valid_season_stat_payloads(payloads, stat_type="pitching")
    valid_ids = {payload["player_id"] for payload in valid_payloads}
    valid_stats = [stat for stat in stats_list if stat.player_id in valid_ids]
    summary = build_crawl_summary_dict(len(stats_list), len(valid_stats), failure_counts)
    return summary, valid_stats


# ---------------------------------------------------------------------------
# Fallback logic
# ---------------------------------------------------------------------------


def fallback_pitching_from_db(year: int, series_key: str, reason: str = "Manual Trigger") -> list[PitcherStats]:
    """KBO 페이지 장애 시 로컬 DB의 상세 기록을 합산하여 투수 시즌 기록을 생성합니다.

    Args:
        year: Season year.
        series_key: Series Key.
        reason: Reason.

    """
    FallbackMonitor.log_fallback(year, series_key, "PITCHING", reason)

    logger.info("🔄 로컬 DB 기반 투수 기록 집계 시작 (연도: %s, 시리즈: %s)...", year, series_key)
    pitchers: dict[int, PitcherStats] = {}

    with SessionLocal() as session:
        # 1. 벌크 집계 데이터 가져오기
        bulk_stats = SeasonStatAggregator.aggregate_pitching_season_bulk(session, year, series_key)
        if not bulk_stats:
            logger.info("✅ DB 집계 완료: 총 0명")
            return []

        player_ids = [s["player_id"] for s in bulk_stats if s.get("player_id")]
        logger.info("🔍 DB에서 %s명의 투수를 발견했습니다.", len(player_ids))

        # 2. 선수 기본 정보 벌크 로드
        players = (
            session.query(PlayerBasic.player_id, PlayerBasic.name).filter(PlayerBasic.player_id.in_(player_ids)).all()
        )
        player_name_map = {p.player_id: p.name for p in players}

        # 3. 최근 소속팀 매핑 벌크 로드 (N+1 방지)
        recent_games = (
            session.query(GamePitchingStat.player_id, GamePitchingStat.team_code, Game.game_date)
            .join(Game, GamePitchingStat.game_id == Game.game_id)
            .join(KboSeason, Game.season_id == KboSeason.season_id)
            .filter(GamePitchingStat.player_id.in_(player_ids))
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

        series_info = SERIES_MAPPING.get(series_key, {})
        league_name = series_info.get("league", "REGULAR")

        # 4. PitcherStats 생성 및 데이터 매핑
        for agg_data in bulk_stats:
            pid = agg_data["player_id"]
            stats = PitcherStats(
                player_id=pid,
                season=year,
                league=league_name,
                source="FALLBACK",
                player_name=player_name_map.get(pid) or agg_data.get("player_name") or f"Player_{pid}",
            )

            # 데이터 매핑
            for key, value in agg_data.items():
                if hasattr(stats, key):
                    setattr(stats, key, value)

            # 최근 팀 보정
            if pid in player_team_map:
                stats.team_code = player_team_map[pid]

            pitchers[pid] = stats

    logger.info("✅ DB 집계 완료: 총 %s명", len(pitchers))
    return list(pitchers.values())


def _handle_pitching_fallback(
    year: int,
    series_key: str,
    reason: str,
    *,
    save_to_db: bool,
) -> list[PitcherStats]:
    stats_list = fallback_pitching_from_db(year, series_key, reason=reason)
    for s in stats_list:
        s.source = "FALLBACK_AUTO"

    FallbackMonitor.log_fallback(
        year,
        series_key,
        "PITCHING",
        f"Fallback completed via {reason}",
        player_count=len(stats_list),
    )
    if save_to_db and stats_list:
        payloads = [stat.to_repository_payload() for stat in stats_list]
        save_pitching_stats_to_db(payloads)
    return stats_list


def _pitching_compliance_fallback(
    year: int,
    series_key: str,
    *,
    save_to_db: bool,
) -> list[PitcherStats] | None:
    """Return DB fallback data when the KBO pitching page is blocked."""
    if compliance.is_allowed_sync(BASIC1_URL):
        return None
    reason = "KBO robots.txt blocked"
    logger.info("[COMPLIANCE] Navigation to %s aborted.", BASIC1_URL)
    return _handle_pitching_fallback(year, series_key, reason, save_to_db=save_to_db)


def _report_pitching_fallback(
    recorder: SeriesReadRecorder | None,
    stats_list: list[PitcherStats],
    reason_key: str,
) -> None:
    """Report a fallback whose cause is only known at the call site.

    The fallback helper fetches rows; why they were needed is the caller's
    knowledge, so the classification is made where the cause is visible rather
    than threaded through the helper as another argument.
    """
    report_series_fallback(recorder, len(stats_list), reason_key)


def _get_pitcher_team_options(page: Page, *, by_team: bool) -> list[dict]:
    return get_team_options(page, by_team=by_team, team_selector=PITCHER_TEAM_SELECTOR, check_selector_exists=True)


def _select_pitcher_team_if_needed(page: Page, tm: dict, *, by_team: bool, policy: RequestPolicy) -> bool:
    return select_team_if_needed(
        page,
        tm,
        by_team=by_team,
        policy=policy,
        team_selector=PITCHER_TEAM_SELECTOR,
        refresh_script=PITCHER_TEAM_REFRESH_SCRIPT,
        refresh_wait_ms=TEAM_FILTER_REFRESH_WAIT_MS,
        timeout_ms=LONG_TIMEOUT,
        wait_before_networkidle=True,
    )


def _reset_pitcher_pagination(page: Page, current_page: int, policy: RequestPolicy | None = None) -> None:
    if current_page <= 1:
        return

    selector = 'a[href*="btnNo1"]'
    try:
        button = page.query_selector(selector)
        if not button:
            return
        if policy:
            policy.delay()
        page.click(selector, timeout=SEL_TIMEOUT)
        page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)
        wait_for_table(page)
    except CRAWLER_EXCEPTIONS:
        logger.exception("❌ 첫 페이지 복귀 실패")


def _collect_pitcher_basic1_loop(ctx: PitcherBasic1Context) -> None:
    for tm in ctx.iteration_targets:
        ctx.policy.delay()
        if not _select_pitcher_team_if_needed(ctx.page, tm, by_team=ctx.by_team, policy=ctx.policy):
            continue

        wait_for_table(ctx.page)

        page_number = 1
        while True:
            parsed = parse_basic1_page(
                ctx.page,
                season=ctx.year,
                league=ctx.league_name,
                pitchers=ctx.pitchers,
                max_players=ctx.limit,
                preserve_team_splits=ctx.preserve_team_splits,
                resolver=ctx.resolver,
            )
            logger.info("   ▶ Basic1 %s페이지: %s명 처리 (누적 %s명)", page_number, parsed, len(ctx.pitchers))

            if ctx.limit and len(ctx.pitchers) >= ctx.limit:
                logger.info("   🎯 수집 제한에 도달했습니다.")
                return

            if not go_to_next_page(ctx.page, page_number, policy=ctx.policy):
                break
            page_number += 1

        _reset_pitcher_pagination(ctx.page, page_number, policy=ctx.policy)


def _collect_pitcher_basic2_additional(ctx: Basic2AdditionalContext) -> None:
    if not setup_pitcher_page(ctx.page, BASIC2_URL, ctx.year, ctx.series_info["value"], policy=ctx.policy):
        logger.warning("⚠️  Basic2 페이지 설정 실패. 추가 지표 없이 종료합니다.")
        return

    league = ctx.series_info.get("league", ctx.league_name)

    for display_name, sort_code in BASIC2_SORT_SEQUENCE:
        if not apply_sort(ctx.page, display_name, sort_code, policy=ctx.policy):
            continue
        wait_for_table(ctx.page)

        page_ctx = Basic2PageContext(
            page=ctx.page,
            season=ctx.year,
            league=league,
            pitchers=ctx.pitchers,
            sort_key=display_name,
            max_players=ctx.limit,
            resolver=ctx.resolver,
        )

        page_number = 1
        total_processed = 0

        while True:
            processed = parse_basic2_page(page_ctx)
            total_processed += processed

            if not go_to_next_page(ctx.page, page_number, policy=ctx.policy):
                break
            page_number += 1

        logger.info("   ✅ Basic2 %s 정렬 처리: %s행", display_name, total_processed)


@dataclass(frozen=True, slots=True)
class PitchingSeriesCrawlRequest:
    """Selection and persistence settings for a series pitching crawl."""

    year: int
    series_key: str
    limit: int | None = None
    headless: bool = True
    save_to_db: bool = False
    by_team: bool = True
    preserve_team_splits: bool = False


def crawl_pitcher_series(
    request: PitchingSeriesCrawlRequest,
    *,
    recorder: SeriesReadRecorder | None = None,
) -> list[PitcherStats]:
    """Crawl pitcher series.

    Args:
        request: Selection and persistence settings.
        recorder: Where an outcome the rows cannot express is reported.

    Returns:
        List of results.

    """
    year = request.year
    series_key = request.series_key
    limit = request.limit
    headless = request.headless
    save_to_db = request.save_to_db
    by_team = request.by_team
    preserve_team_splits = request.preserve_team_splits or by_team
    if series_key not in SERIES_MAPPING:
        msg = f"지원하지 않는 시리즈 키: {series_key}"
        if recorder is not None:
            recorder(SeriesRead(status=SeriesStatus.FAILED, reason="crawl_error", rows=0))
        raise ValueError(msg)

    league_name = (series_info := SERIES_MAPPING[series_key]).get("league", "REGULAR")
    logger.info("\n📊 %s년 %s 수집 시작 (by_team=%s)", year, series_info["name"], by_team)

    pitchers: dict[int | tuple[int, str | None], PitcherStats] = {}
    policy = RequestPolicy()

    if (
        compliance_fallback := _pitching_compliance_fallback(
            year,
            series_key,
            save_to_db=save_to_db,
        )
    ) is not None:
        _report_pitching_fallback(recorder, compliance_fallback, "compliance_blocked")
        return compliance_fallback

    with sync_playwright() as playwright, _season_player_resolver(year) as resolver:
        browser = playwright.chromium.launch(headless=headless)
        # Apply UA rotation via context
        context = browser.new_context(**policy.build_context_kwargs(locale="ko-KR"))
        install_sync_resource_blocking(context)
        page = context.new_page()
        page.set_default_timeout(60000)

        # Step 1: Basic1 - 시리즈별 정렬 후 전체 페이지 수집
        if not setup_pitcher_page(page, BASIC1_URL, year, series_info["value"], policy=policy):
            reason = "Basic1 page setup failed (possible KBO site error)"
            logger.error("❌ Basic1 페이지 설정 실패. %s. DB에서 직접 집계하여 폴백(Fallback)을 시도합니다.", reason)
            record_crawl_failure("player_pitching_series", f"{year}_{series_key}", BASIC1_URL, reason)
            browser.close()
            stats = _handle_pitching_fallback(year, series_key, reason, save_to_db=save_to_db)
            _report_pitching_fallback(recorder, stats, "page_setup_failed")
            return stats

        # 순회 대상 설정 (팀 옵션이 있으면 팀별, 없으면 전체 1회)
        team_options = _get_pitcher_team_options(page, by_team=by_team)
        _collect_pitcher_basic1_loop(
            PitcherBasic1Context(
                page=page,
                year=year,
                league_name=league_name,
                iteration_targets=team_options,
                by_team=by_team,
                limit=limit,
                policy=policy,
                pitchers=pitchers,
                preserve_team_splits=preserve_team_splits,
                resolver=resolver,
            ),
        )

        logger.info("✅ Basic1 수집 완료: 총 %s명", len(pitchers))

        # basic2 is a column source, not a team-split decision: parse_basic2_page
        # only enriches players whose collected row is the whole season, so it is
        # safe to run whether or not splits are preserved (batting parity).
        if series_key == "regular":
            _collect_pitcher_basic2_additional(
                Basic2AdditionalContext(
                    page=page,
                    year=year,
                    league_name=league_name,
                    series_info=series_info,
                    limit=limit,
                    policy=policy,
                    pitchers=pitchers,
                    resolver=resolver,
                ),
            )

        browser.close()

    return _finalize_pitching_series(pitchers, series_info, limit=limit, save_to_db=save_to_db)


def _finalize_pitching_series(
    pitchers: dict[int | tuple[int, str | None], PitcherStats],
    series_info: dict[str, str],
    *,
    limit: int | None,
    save_to_db: bool,
) -> list[PitcherStats]:
    """Validate the collected pitchers and store them when asked to."""
    stats_list = list(pitchers.values())
    if limit:
        stats_list = stats_list[:limit]

    logger.info("✅ %s 크롤링 완료: %s명", series_info["name"], len(stats_list))
    summary, valid_stats_list = build_pitching_crawl_summary(stats_list)
    if summary["filtered_rows"]:
        logger.warning("⚠️ 투수 시즌 row 필터링: %s건 (%s)", summary["filtered_rows"], summary["failure_counts"])
    stats_list = valid_stats_list

    # 투수 전용 테이블에 저장
    if save_to_db and stats_list:
        logger.info("\n💾 투수 데이터 저장 시작 (player_season_pitching 테이블)...")
        try:
            payloads = [stat.to_repository_payload() for stat in stats_list]
            saved_count = save_pitching_stats_to_db(payloads)
            logger.info("✅ 투수 데이터 저장 완료: %s명", saved_count)
        except DB_SAVE_EXCEPTIONS:
            logger.exception("❌ 투수 데이터 저장 실패")

    return stats_list


PITCHING_SERIES_CRAWLER_NAME = "player_pitching_all_series"
PITCHING_SERIES_TARGET_TYPE = "player_season_series"
PITCHING_SERIES_PARSER_VERSION = "pitching-all-series-v1"
#: Faults the tracked run records instead of propagating. An unknown series key
#: is deliberately absent: that is the caller's mistake and raising it is right.
PITCHING_SERIES_FAILURE_EXCEPTIONS = (*CRAWLER_EXCEPTIONS, SQLAlchemyError)


def run_pitching_series(
    request: PitchingSeriesCrawlRequest,
    *,
    run_spec: CrawlRunSpec | None = None,
    record_dead_letters: bool = True,
) -> list[PitcherStats]:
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
    year = request.year

    def crawl(recorder: SeriesReadRecorder) -> list[PitcherStats]:
        return crawl_pitcher_series(request, recorder=recorder)

    return run_series_crawl(
        crawl=crawl,
        crawler=PITCHING_SERIES_CRAWLER_NAME,
        target_type=PITCHING_SERIES_TARGET_TYPE,
        year=year,
        series_key=request.series_key,
        source_url=BASIC1_URL,
        exceptions=PITCHING_SERIES_FAILURE_EXCEPTIONS,
        parser_version=PITCHING_SERIES_PARSER_VERSION,
        run_spec=run_spec,
        record_dead_letters=record_dead_letters,
    )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_arguments() -> argparse.Namespace:
    """Parse arguments.

    Returns:
        The result of the operation.

    """
    parser = argparse.ArgumentParser(description="KBO 투수 기록 크롤러 (Basic1/Basic2)")

    parser.add_argument("--year", type=int, default=datetime.now(KST).year, help="시즌 연도 (기본: 당해 연도)")
    parser.add_argument(
        "--series",
        type=str,
        choices=list(SERIES_MAPPING.keys()),
        help="특정 시리즈만 수집 (기본값: 전체 시리즈)",
    )
    parser.add_argument("--limit", type=int, help="수집할 선수 수 제한 (디버깅용)")
    parser.add_argument("--headless", action="store_true", help="헤드리스 모드 사용")
    parser.add_argument(
        "--save",
        action="store_true",
        help="DB에 저장",
    )
    parser.add_argument(
        "--by-team",
        action="store_true",
        default=True,
        help="팀별로 순회하여 모든 선수(비규정이닝 포함) 수집 (기본값: True)",
    )
    parser.add_argument(
        "--no-by-team",
        action="store_false",
        dest="by_team",
        help="팀별 순회 해제 (규정이닝 충족 선수만 수집)",
    )
    return parser.parse_args()


def main() -> None:
    """Run the main entry point for this CLI command."""
    args = parse_arguments()
    policy = RequestPolicy()

    if args.series:
        # 특정 시리즈만 크롤링
        crawl_pitcher_series(
            PitchingSeriesCrawlRequest(
                year=args.year,
                series_key=args.series,
                limit=args.limit,
                headless=args.headless,
                save_to_db=args.save,
                by_team=args.by_team,
            ),
        )
    else:
        # 모든 시리즈 크롤링 (타자 크롤러와 동일한 패턴)
        all_data = {}
        for series_key, series_info in SERIES_MAPPING.items():
            logger.info("\n🚀 %s 시작...", series_info["name"])
            series_data = crawl_pitcher_series(
                PitchingSeriesCrawlRequest(
                    year=args.year,
                    series_key=series_key,
                    limit=args.limit,
                    headless=args.headless,
                    save_to_db=args.save,
                    by_team=args.by_team,
                ),
            )
            all_data[series_key] = series_data
            policy.delay()

        # 전체 요약
        logger.info("%s", "\n" + "=" * 60)
        logger.info("📈 전체 수집 요약 (%s년)", args.year)
        logger.info("%s", "=" * 60)
        total_players = 0
        for series_key, data in all_data.items():
            series_name = SERIES_MAPPING[series_key]["name"]
            logger.info("  %s: %s명", series_name, len(data))
            total_players += len(data)

        logger.info("\n총 수집 선수: %s명", total_players)


if __name__ == "__main__":
    main()
