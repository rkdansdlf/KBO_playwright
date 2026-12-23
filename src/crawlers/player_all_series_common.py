"""Shared utilities for the KBO all-series batting and pitching crawlers.

The two crawlers drive the same record pages with the same pagination,
team-filter and season-resolver mechanics. Only the table selectors, refresh
scripts and timeouts differ, so those are parameters here rather than copies
in each crawler.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
from sqlalchemy.exc import SQLAlchemyError

from src.crawlers.season_series_outcome import SeriesRead, SeriesReadRecorder, SeriesStatus
from src.db.engine import SessionLocal
from src.utils.playwright_retry import NAV_TIMEOUT, SEL_TIMEOUT

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping

    from src.services.player_id_resolver import PlayerIdResolver
    from src.utils.request_policy import RequestPolicy

logger = logging.getLogger(__name__)

TEAM_SELECTOR = 'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlTeam$ddlTeam"]'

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

FIRST_PLAYER_ROW_JS = """() => {
    const row = document.querySelector('table.tData01 tbody tr');
    if (!row) return '';
    const link = row.querySelector('a');
    if (link) return link.getAttribute('href') || link.textContent.trim();
    const cell = row.querySelector('td:nth-child(2)');
    return cell ? (cell.textContent || '').trim() : '';
}"""

NEXT_PAGE_REFRESH_JS = """({ prevPlayer }) => {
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
}"""


def resolve_season_player_id(  # noqa: PLR0913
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
    canonical one. Any abstention or failure keeps the href id, so behaviour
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
def season_player_resolver(year: int) -> Iterator[PlayerIdResolver | None]:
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


def build_crawl_summary_dict(
    processed_rows: int,
    valid_rows: int,
    failure_counts: Mapping[str, int],
) -> dict[str, object]:
    """Build the standard crawl validation summary dictionary."""
    return {
        "processed_rows": processed_rows,
        "valid_rows": valid_rows,
        "filtered_rows": processed_rows - valid_rows,
        "failure_counts": dict(failure_counts),
    }


def report_series_fallback(
    recorder: SeriesReadRecorder | None,
    row_count: int,
    reason_key: str,
) -> None:
    """Report a series fallback whose cause is known at the call site."""
    if recorder is not None:
        recorder(SeriesRead(status=SeriesStatus.FALLBACK, reason=reason_key, rows=row_count))


def go_to_next_page(
    page: Page,
    current_page: int,
    policy: RequestPolicy | None = None,
    *,
    post_navigation_wait: Callable[[Page], Any] | None = None,
) -> bool:
    """다음 페이지로 이동 (1→2,3,4,5→다음→6,7,8,9,10→다음 반복)."""
    try:
        if current_page % 5 == 0:  # 5페이지마다 "다음" 버튼 클릭
            selector = 'a[href*="btnNext"]'
            desc = f"다음 버튼 클릭 ({current_page}페이지 후)"
        else:  # 개별 페이지 번호 클릭
            next_page = current_page + 1
            relative = ((next_page - 1) % 5) + 1
            selector = f'a[href*="btnNo{relative}"]'
            desc = f"{next_page}페이지로 이동 (btnNo{relative})"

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
        prev_first_player = page.evaluate(FIRST_PLAYER_ROW_JS)

        page.click(selector, timeout=SEL_TIMEOUT)
        page.wait_for_load_state("networkidle", timeout=NAV_TIMEOUT)

        # 다음 페이지 번호 클릭 후 표 첫 번째 행의 선수 데이터가 달라질 때까지 Explicit Wait (행 갱신 필수 검증)
        try:
            page.wait_for_function(
                NEXT_PAGE_REFRESH_JS,
                arg={"prevPlayer": prev_first_player},
                timeout=SEL_TIMEOUT,
            )
        except PlaywrightTimeoutError:
            logger.warning("페이지 이동 후 테이블 갱신 대기 타임아웃 (%sp -> next), 계속 진행합니다", current_page)

        # 페이지 이동 후 테이블 대기 (크롤러별 선택 단계)
        if post_navigation_wait is not None:
            post_navigation_wait(page)
    except CRAWLER_EXCEPTIONS:
        logger.exception("❌ 페이지 이동 실패 (%sp -> next)", current_page)
        return False
    else:
        logger.info("➡️ %s", desc)
        return True


def get_team_options(
    page: Page,
    *,
    by_team: bool,
    team_selector: str = TEAM_SELECTOR,
    check_selector_exists: bool = False,
) -> list[dict[str, str]]:
    """Extract team dropdown options when iterating per team."""
    if not by_team:
        return [{"value": "", "text": "전체"}]
    try:
        if check_selector_exists and not page.query_selector(team_selector):
            logger.warning("⚠️ 팀 선택 드롭다운을 찾을 수 없습니다. 전체 모드로 진행.")
            return [{"value": "", "text": "전체"}]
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


def select_team_if_needed(  # noqa: PLR0913
    page: Page,
    tm: dict[str, Any],
    *,
    by_team: bool,
    policy: RequestPolicy,
    team_selector: str = TEAM_SELECTOR,
    refresh_script: str,
    refresh_wait_ms: int,
    timeout_ms: int = NAV_TIMEOUT,
    wait_before_networkidle: bool = False,
) -> bool:
    """Select a team filter option and wait until table rows refresh."""
    if not (by_team and tm["value"]):
        return True
    logger.info("🔍 팀 선택: %s (%s)", tm["text"], tm["value"])
    try:
        prev_first_player = page.evaluate(FIRST_PLAYER_ROW_JS)
        page.select_option(team_selector, tm["value"])
        if wait_before_networkidle:
            page.wait_for_timeout(refresh_wait_ms)
            page.wait_for_load_state("networkidle", timeout=timeout_ms)
        else:
            page.wait_for_load_state("networkidle", timeout=timeout_ms)
            page.wait_for_timeout(refresh_wait_ms)
        page.wait_for_function(
            refresh_script,
            arg={"value": tm["value"], "label": tm["text"].strip(), "prevPlayer": prev_first_player},
            timeout=timeout_ms,
        )
        policy.delay()
    except CRAWLER_EXCEPTIONS:
        logger.exception("⚠️ 팀 선택 실패 (%s)", tm["text"])
        return False
    else:
        return True
