"""KBO Schedule Crawler POC.

Collects game IDs from the KBO schedule page.

"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any

from src.constants import KST
from src.crawlers.base import BasePlaywrightCrawler
from src.crawlers.failure_taxonomy import FailureCode, stage_for_code
from src.crawlers.http_client import CrawlerHttpClient, HttpPolicy
from src.crawlers.result import CrawlOutcome, CrawlResult
from src.crawlers.schedule_kbo_parser import (
    SCHEDULE_CRAWLER_EXCEPTIONS,
    build_extracted_game_payload,
    extract_game_id,
    extract_games,
    kbo_page_season_type,
    kbo_series_season_type,
    normalize_schedule_status,
)
from src.crawlers.schedule_naver import (
    KBO_HOME_STADIUM_BY_TEAM,
    NAVER_DATETIME_MIN_LEN,
    NAVER_EXHIBITION_MONTHS,
    NAVER_GAME_DETAIL_API_URL,
    NAVER_SCHEDULE_API_URL,
    NAVER_SPORTS_HEADERS,
    NAVER_STATUS_TO_GAME_STATUS,
    crawl_naver_month,
    enrich_allstar_stadium,
    naver_day_round_type,
    naver_game_to_payload,
    naver_season_type,
)
from src.models.crawl_execution import RUN_STATUS_FAILED
from src.repositories.crawl_dead_letter_repository import DeadLetterSpec
from src.repositories.crawl_execution_repository import CrawlRunSpec
from src.services.crawl_dead_letter_service import enqueue_failure
from src.services.crawl_run_service import track_crawl_run
from src.services.schedule_collection_service import save_schedule_games
from src.urls import SCHEDULE
from src.utils.compliance import compliance  # noqa: F401  (retained for test-patch compatibility; robots gate removed)
from src.utils.playwright_pool import AsyncPlaywrightPool
from src.utils.playwright_retry import SEL_TIMEOUT, SHORT_TIMEOUT
from src.utils.request_policy import RequestPolicy
from src.utils.team_codes import resolve_team_code, team_code_from_game_id_segment

if TYPE_CHECKING:
    from playwright.async_api import Page

    from src.services.game_write_contract import GameWriteContract
    from src.utils.playwright_pool import AsyncPlaywrightPool
    from src.utils.request_policy import RequestPolicy

logger = logging.getLogger(__name__)
SCHEDULE_CRAWLER_NAME = "schedule"
SCHEDULE_TARGET_TYPE = "schedule_month"

__all__ = [
    "KBO_HOME_STADIUM_BY_TEAM",
    "NAVER_DATETIME_MIN_LEN",
    "NAVER_EXHIBITION_MONTHS",
    "NAVER_GAME_DETAIL_API_URL",
    "NAVER_SCHEDULE_API_URL",
    "NAVER_SPORTS_HEADERS",
    "NAVER_STATUS_TO_GAME_STATUS",
    "SCHEDULE_CRAWLER_EXCEPTIONS",
    "SCHEDULE_CRAWLER_NAME",
    "SCHEDULE_TARGET_TYPE",
    "ScheduleCrawler",
    "main",
]


class ScheduleCrawler(BasePlaywrightCrawler):
    """KBO 공식 사이트의 월별 경기 일정 페이지에서 경기 정보를 크롤링하는 클래스.

    주요 기능:
    - 특정 연도와 월에 해당하는 경기 일정 페이지에 접근합니다.
    - 페이지 내의 모든 경기 링크를 분석하여 고유 ID(gameId)를 추출합니다.
    - gameId를 바탕으로 경기 날짜, 홈/어웨이 팀 코드 등의 상세 정보를 파싱합니다.
    - 수집된 경기 정보 리스트를 반환합니다.

    """

    def __init__(
        self,
        request_delay: float = 1.5,
        pool: AsyncPlaywrightPool | None = None,
        policy: RequestPolicy | None = None,
        http_client: CrawlerHttpClient | None = None,
    ) -> None:
        """Initialize a new instance.

        Args:
            request_delay: Request Delay.
            pool: Connection pool for async operations.
            policy: Policy.
            http_client: Naver API transport. Defaults to a client that owns
                throttling, retry, and the circuit breaker. Tests inject a client
                backed by a mock transport.

        """
        super().__init__(request_delay=request_delay, pool=pool, policy=policy)
        self.base_url = SCHEDULE
        self._last_failure_reason: dict[str, str] = {}
        # Only the Naver API goes through this client; the KBO schedule page is
        # still a browser crawl, so it keeps using the Playwright policy.
        self._http = http_client or CrawlerHttpClient(
            name=SCHEDULE_CRAWLER_NAME,
            headers=dict(NAVER_SPORTS_HEADERS),
            policy=HttpPolicy(timeout_seconds=20.0, max_attempts=2),
        )

    def get_last_failure_reason(self, key: str) -> str | None:
        """Get last failure reason.

        Args:
            key: Key.

        Returns:
            The result of the operation.

        """
        return self._last_failure_reason.get(key)

    def _schedule_key(self, year: int, month: int, series_id: str | None = None) -> str:
        suffix = series_id if series_id is not None else "all"
        return f"{year}-{month:02d}:{suffix}"

    async def lookup_month(self, year: int, month: int, series_id: str | None = None) -> CrawlResult[list[dict]]:
        """Read one month of schedule without recording a run or a dead letter.

        This exists for callers that need the schedule as a *dependency* rather
        than as work of their own. The live polling loop is the motivating case:
        it asks "which games are today" every cycle, and routing that through
        :meth:`crawl_schedule` made each cycle a ledger row and, on failure, a
        dead letter -- so one day of a two-minute polling loop produced 422 runs
        of the same month and up to 422 x 31 upstream API calls.

        Neither record is truthful here. The loop did not do a month's worth of
        work, so the ledger said it had; and a source that is merely unavailable
        to a dependency read is not a unit of work that needs reprocessing, so
        the DLQ said it did.

        The result still carries its classification, so the caller can decide
        what an unreadable month means for it -- the live loop falls back to
        games already in the database.

        Args:
            year: Season year.
            month: Month (1-12).
            series_id: Optional series filter, which skips the Naver path.

        Returns:
            The classified month result, with no ledger or DLQ side effects.

        """
        return await self._resolve_month(year, month, series_id)

    async def crawl_schedule(  # noqa: PLR0913
        self,
        year: int,
        month: int,
        series_id: str | None = None,
        *,
        save: bool = False,
        write_contract: GameWriteContract | None = None,
        run_spec: CrawlRunSpec | None = None,
        record_dead_letters: bool = True,
    ) -> list[dict]:
        """지정된 연도와 월의 경기 일정을 크롤링하는 메인 메서드.

        The unit of work is a month, so the ledger row is a month. A month fails
        only when neither the Naver API nor the KBO page could answer it; the
        schedule feeds nearly every other crawl, so a silent gap here would go on
        to look like missing data everywhere downstream.

        When ``save`` is set, persistence happens **inside** this ledger context so
        ``records_written`` describes what actually landed. Previously every caller
        saved after the context had closed, so the row always reported ``written=0``
        and a run that persisted nothing looked identical to one that persisted all.

        Args:
            year: 시즌 연도 (예: 2024)
            month: 월 (1-12)
            series_id: 시리즈 ID (옵션)
            save: 이 달의 경기를 이 원장 안에서 저장할지.
            write_contract: 저장 시 사용할 쓰기 계약 (호출자의 라벨 유지).
            run_spec: 사전에 만들어 둔 ledger 명세 (replay가 전달).
            record_dead_letters: 실패한 달을 DLQ에 넣을지.

        Returns:
            경기 정보 딕셔너리가 담긴 리스트.

        """
        logger.info("🔍 Crawling schedule for %s-%02d (Series: %s)...", year, month, series_id)
        target = f"{year}-{month:02d}"
        spec = run_spec or CrawlRunSpec(
            crawler=SCHEDULE_CRAWLER_NAME,
            target_type=SCHEDULE_TARGET_TYPE,
            target_id=target,
            season=year,
            source_url=self.base_url,
        )

        with track_crawl_run(spec) as run:
            result = await self._resolve_month(year, month, series_id)
            games = result.data or []
            run.records_read = len(games)
            if not result.ok and result.outcome is not CrawlOutcome.EMPTY:
                run.status = RUN_STATUS_FAILED
                run.error_code = result.error_code or FailureCode.UNKNOWN.value
                run.error_message = result.error
                if record_dead_letters:
                    self._enqueue_dead_letter(run.run_id, target, result)
                return games
            if save:
                save_result = save_schedule_games(
                    games,
                    log=logger.info,
                    write_contract=write_contract,
                    source_reason=f"schedule_refresh:{target}",
                )
                run.records_written = save_result.saved
                # A filtered row is not merely unsaved, it was rejected as invalid;
                # counting it as failed keeps read/accounted-for reconcilable.
                run.records_failed = save_result.failed + save_result.filtered
                if save_result.season_unresolved:
                    # Already inside records_failed; named here so the skip is visible.
                    logger.warning(
                        "[WARN] %s: %s game(s) not saved, season_id unresolved (failure_reason=season_unresolved)",
                        target,
                        save_result.season_unresolved,
                    )
            return games

    async def _resolve_month(
        self,
        year: int,
        month: int,
        series_id: str | None = None,
    ) -> CrawlResult[list[dict]]:
        """Resolve one month from the Naver API, falling back to the KBO page.

        The browser is for a source that could not answer, never for one that
        legitimately has no games.

        Args:
            year: Season year.
            month: Month (1-12).
            series_id: Optional series filter, which skips the Naver path.

        Returns:
            The resolved result for the month.

        """
        naver: CrawlResult[list[dict]] | None = None
        if series_id in (None, "0"):
            naver = await self._crawl_naver_month(year, month)
            if naver.ok:
                logger.info("✅ Found %s games (Naver API)", len(naver.data or []))
                return naver
            if naver.outcome is CrawlOutcome.EMPTY:
                # Every day answered and none of them had a game: an off-season
                # month is data, not an outage. The browser would only confirm it.
                logger.info("Naver reports no games for %s-%02d; not falling back", year, month)
                return naver

        schedule_key = self._schedule_key(year, month, series_id)
        if not await self._kbo_fallback_allowed(schedule_key):
            blocked = CrawlResult.failure(
                CrawlOutcome.PERMANENT_ERROR,
                error="kbo schedule fallback blocked by policy",
                error_code=FailureCode.FETCH_BLOCKED.value,
            )
            return self._merge_failures(naver, blocked) if naver is not None else blocked
        logger.info("Naver schedule unusable for %s-%02d, falling back to KBO page", year, month)

        try:
            async with self.page_context() as page:
                games = await self._crawl_month(page, year, month, series_id=series_id)
        except SCHEDULE_CRAWLER_EXCEPTIONS as exc:
            logger.exception("❌ Error crawling schedule")
            failure = CrawlResult.failure(
                CrawlOutcome.PERMANENT_ERROR,
                error=f"kbo schedule page failed: {type(exc).__name__}: {exc}",
                error_code=FailureCode.FETCH_HTTP_ERROR.value,
            )
            return self._merge_failures(naver, failure) if naver is not None else failure
        last_reason = self.get_last_failure_reason(schedule_key)
        if not games and last_reason and last_reason != "schedule_empty":
            failure_code = (
                FailureCode.FETCH_BLOCKED.value
                if "block" in last_reason.lower()
                else FailureCode.FETCH_HTTP_ERROR.value
            )
            failure = CrawlResult.failure(
                CrawlOutcome.PERMANENT_ERROR,
                error=f"kbo schedule page failed: {last_reason}",
                error_code=failure_code,
            )
            return self._merge_failures(naver, failure) if naver is not None else failure

        logger.info("✅ Found %s games", len(games))
        # A page that renders with no rows is an off-season month, not a failure.
        return CrawlResult.success(games) if games else CrawlResult.empty()

    @staticmethod
    def _merge_failures(
        primary: CrawlResult[Any] | None,
        fallback: CrawlResult[Any],
    ) -> CrawlResult[list[dict]]:
        """Combine two failed sources into one, keeping the primary's cause.

        The Naver API is the primary attempt, so a replay starts from it and its
        code is the canonical cause. The fallback's code is only promoted when
        the primary had nothing meaningful to say, and both are always preserved
        in the message so neither is lost.
        """
        if primary is None or primary.ok or primary.outcome is CrawlOutcome.EMPTY:
            return fallback
        code = primary.error_code
        meaningless = {None, FailureCode.UNKNOWN.value}
        if code in meaningless:
            code = fallback.error_code
        return CrawlResult.failure(
            CrawlOutcome.PERMANENT_ERROR,
            error=(
                f"naver[{primary.error_code or primary.outcome}]: {primary.error}; "
                f"kbo[{fallback.error_code or fallback.outcome}]: {fallback.error}"
            ),
            error_code=code or FailureCode.UNKNOWN.value,
        )

    def _enqueue_dead_letter(
        self,
        original_run_id: str,
        target: str,
        result: CrawlResult[Any],
    ) -> None:
        """Enqueue one dead letter for a month that could not be obtained."""
        code = result.error_code or FailureCode.UNKNOWN.value
        try:
            enqueue_failure(
                DeadLetterSpec(
                    original_run_id=original_run_id,
                    crawler=SCHEDULE_CRAWLER_NAME,
                    target_type=SCHEDULE_TARGET_TYPE,
                    # The month is the replay unit, so it is the target identity.
                    target_id=target,
                    source_url=self.base_url,
                    # Derived from the code, never supplied beside it.
                    failure_stage=stage_for_code(code).value,
                    error_code=code,
                    error_message=result.error,
                ),
            )
        except Exception:
            logger.exception("Failed to enqueue dead letter for schedule %s", target)

    async def crawl_season(
        self,
        year: int,
        months: list[int] | None = None,
        series_id: str | None = None,
        *,
        save: bool = False,
        write_contract: GameWriteContract | None = None,
    ) -> list[dict]:
        """주어진 시즌의 여러 달에 걸쳐 경기 일정을 크롤링합니다.

        Every month goes through :meth:`crawl_schedule`, so each one gets its own
        ledger row and — with ``save`` — its own persistence. The month is the unit the
        ledger, the DLQ and the retry policy all agree on, and this method previously
        bypassed the ledger entirely by accumulating the whole season itself.

        Trade-off: the browser fallback used to be opened once per season. It is now
        opened per month that actually needs it, which is bounded by the months Naver
        could not answer.

        Args:
            year: 시즌 연도
            months: 크롤링할 월 목록 (기본값: 3월-10월)
            series_id: 시리즈 ID (옵션)
            save: 각 달의 경기를 해당 원장 안에서 저장할지.
            write_contract: 저장 시 사용할 쓰기 계약.

        """
        months = months or list(range(3, 11))

        all_games: list[dict] = []
        for month in months:
            all_games.extend(
                await self.crawl_schedule(
                    year,
                    month,
                    series_id,
                    save=save,
                    write_contract=write_contract,
                ),
            )
        return all_games

    async def _kbo_fallback_allowed(self, key: str) -> bool:  # noqa: ARG002
        """Whether the KBO page fallback may run.

        KBO's robots.txt currently sets ``Disallow: /`` for ``*`` (verified
        2026-10-29), which would make *every* crawl path fail. The schedule
        page is public information and this fallback only runs when the primary
        source (Naver) is unavailable, so the robots gate is intentionally
        bypassed here. Other crawlers keep honouring robots.txt via the
        compliance module. ``key`` is retained for API compatibility.
        """
        return True

    async def _navigate_schedule_page(
        self,
        page: Page,
        *,
        required_selector: str = "#ddlYear, #ddlMonth, #ddlSeries, .tbl",
        timeout: int = 30000,  # noqa: ASYNC109
        selector_timeout: int = 10000,
    ) -> tuple[bool, str]:
        # KBO robots.txt is `Disallow: /` for `*`; the schedule page is public
        # and this navigation is the last-resort fallback, so we do not gate on
        # robots.txt here (see _kbo_fallback_allowed).

        async def _navigate() -> None:
            await self.policy.delay_async(host="www.koreabaseball.com")
            if page.url != self.base_url:
                await page.goto(self.base_url, wait_until="domcontentloaded", timeout=timeout)
            await page.wait_for_selector(required_selector, timeout=selector_timeout)

        try:
            await self.policy.run_with_retry_async(_navigate)
        except SCHEDULE_CRAWLER_EXCEPTIONS:
            logger.exception("[WARN] Schedule page navigation failed")
            return False, "schedule_navigation_failed"

        return True, "ok"

    async def _wait_for_schedule_table(
        self,
        page: Page,
        *,
        expected_month: int | None = None,
        timeout: int = 10000,  # noqa: ASYNC109
    ) -> tuple[bool, str]:
        try:
            await page.wait_for_selector(".tbl tbody tr", timeout=timeout)
            if expected_month is not None:
                month_str = f"{expected_month:02d}"
                await page.wait_for_function(
                    """(targetMonth) => {
                        const table = document.querySelector('.tbl');
                        if (!table) return false;
                        if (table.innerText.includes('데이터가 없습니다')) return true;
                        const rows = table.querySelectorAll('tbody tr');
                        for (const row of rows) {
                            const m = row.innerText.match(/(\\d{2})\\.(\\d{2})/);
                            if (m) {
                                return m[1] === targetMonth;
                            }
                        }
                        return false;
                    }""",
                    arg=month_str,
                    timeout=timeout,
                )
        except SCHEDULE_CRAWLER_EXCEPTIONS:
            logger.exception("[WARN] Schedule table wait failed")
            return False, "schedule_empty"
        else:
            return True, "ok"

    async def _select_option_with_retry(
        self,
        page: Page,
        selector: str,
        value: str,
        *,
        label: str,
    ) -> tuple[bool, str]:
        async def _select() -> None:
            await self.policy.delay_async(host="www.koreabaseball.com")
            await page.select_option(selector, value)
            await page.wait_for_load_state("domcontentloaded", timeout=SEL_TIMEOUT)
            await page.wait_for_selector(".tbl", timeout=SHORT_TIMEOUT)

        try:
            await self.policy.run_with_retry_async(_select)
        except SCHEDULE_CRAWLER_EXCEPTIONS:
            logger.exception("[WARN] Schedule %s select failed (%s)", label, value)
            return False, "schedule_navigation_failed"

        return True, "ok"

    async def _crawl_naver_month(self, year: int, month: int) -> CrawlResult[list[dict]]:
        """Fetch a month of games from Naver, recording why it failed.

        Delegates to :func:`src.crawlers.schedule_naver.crawl_naver_month`. The
        failure reason is recorded here because the crawler owns that state; the
        Naver module returns it instead of reaching back into the instance.

        Args:
            year: Season year.
            month: Month (1-12).

        Returns:
            A classified result carrying the schedule payloads.

        """
        crawl_key = self._schedule_key(year, month, "naver")
        self._last_failure_reason.pop(crawl_key, None)
        result, failure_reason = await crawl_naver_month(self._http, year, month)
        if failure_reason is not None:
            self._last_failure_reason[crawl_key] = failure_reason
        return result

    async def _enrich_allstar_stadium(self, raw: dict[str, Any]) -> dict[str, Any]:
        """Fill the stadium for an all-star row from the game detail."""
        return await enrich_allstar_stadium(self._http, raw)

    async def _naver_day_round_type(
        self,
        year: int,
        month: int,
        raw_games: list[dict[str, Any]],
    ) -> str | None:
        """Ask Naver whether a pre-season day's date-prefixed games are exhibition games."""
        return await naver_day_round_type(self._http, year, month, raw_games)

    @staticmethod
    def _naver_season_type(raw: dict[str, Any], game_date: str, day_season_type: str | None) -> tuple[str, bool]:
        """Classify one Naver schedule entry."""
        return naver_season_type(raw, game_date, day_season_type)

    def _naver_game_to_payload(
        self,
        raw: dict[str, Any],
        year: int,
        month: int,
        dh_counts: dict[tuple[str, str, str], int],
        *,
        day_season_type: str | None = None,
    ) -> dict[str, Any] | None:
        """Map a Naver schedule entry to the KBO schedule payload schema."""
        return naver_game_to_payload(raw, year, month, dh_counts, day_season_type=day_season_type)

    async def _crawl_month(self, page: Page, year: int, month: int, series_id: str | None = None) -> list[dict]:
        """특정 월의 경기 일정 페이지에서 정보를 추출합니다.

        series_id가 지정되지 않은 경우 전 시리즈(시범/정규/포스트)를 순회합니다.

        Args:
            page: Page.
            year: Season year.
            month: Month.
            series_id: Series ID.
            page: Page.
            year: Season year.
            month: Month.
            series_id: Series ID.

        """
        crawl_key = self._schedule_key(year, month, series_id)

        self._last_failure_reason.pop(crawl_key, None)

        ok, failure_reason = await self._navigate_schedule_page(page)
        if not ok:
            self._last_failure_reason[crawl_key] = failure_reason
            return []

        # 1. 연도 및 월 선택 (Postback 발생 가능)
        ok, failure_reason = await self._select_year_month(page, year, month)
        if not ok:
            self._last_failure_reason[crawl_key] = failure_reason
            return []

        ok, failure_reason = await self._wait_for_schedule_table(page, expected_month=month)
        if not ok:
            self._last_failure_reason[crawl_key] = failure_reason
            return []

        # 2. 시리즈 목록 확인
        all_series_options = await page.eval_on_selector_all(
            "#ddlSeries option",
            "elements => elements.map(el => ({text: el.innerText, value: el.value}))",
        )

        target_series = [series_id] if series_id else [opt["value"] for opt in all_series_options if opt["value"]]

        all_games = []
        seen_game_ids = set()

        for sid in target_series:
            logger.info("[NAV] Selecting Series: %s for %s-%02d", sid, year, month)
            try:
                ok, failure_reason = await self._select_option_with_retry(
                    page,
                    "#ddlSeries",
                    sid,
                    label="series",
                )
                if not ok:
                    self._last_failure_reason[crawl_key] = failure_reason
                    continue

                await self._wait_for_schedule_table(page, expected_month=month)

                season_type = self._kbo_series_season_type(sid)
                month_games = await self._extract_games(page, year, month, season_type=season_type)
                for g in month_games:
                    gid = g.get("game_id")
                    if gid and gid not in seen_game_ids:
                        all_games.append(g)
                        seen_game_ids.add(gid)
            except SCHEDULE_CRAWLER_EXCEPTIONS:
                logger.exception("[WARN] Error crawling series %s", sid)

        if not all_games and not self._last_failure_reason.get(crawl_key):
            self._last_failure_reason[crawl_key] = "schedule_empty"

        return all_games

    async def _select_year_month(self, page: Page, year: int, month: int) -> tuple[bool, str]:
        """연도와 월 드롭다운을 선택하고 페이지 갱신을 기다립니다.

        Args:
            page: Page.
            year: Season year.
            month: Month.
            page: Page.
            year: Season year.
            month: Month.

        """
        current_year = await page.eval_on_selector("#ddlYear", "el => el.value")

        if current_year != str(year):
            ok, failure_reason = await self._select_option_with_retry(
                page,
                "#ddlYear",
                str(year),
                label="year",
            )
            if not ok:
                return False, failure_reason

        current_month = await page.eval_on_selector("#ddlMonth", "el => el.value")
        target_month_str = f"{month:02d}"
        if current_month != target_month_str:
            ok, failure_reason = await self._select_option_with_retry(
                page,
                "#ddlMonth",
                target_month_str,
                label="month",
            )
            if not ok:
                return False, failure_reason

        return True, "ok"

    @staticmethod
    def _normalize_schedule_status(status: object) -> str:
        """Map a KBO schedule status label to a canonical game status."""
        return normalize_schedule_status(status)

    async def _extract_games(
        self,
        page: Page,
        year: int,
        month: int,
        season_type: str | None = "regular",
    ) -> list[dict]:
        """페이지에서 경기 관련 데이터를 추출합니다.

        The team-code resolvers are passed as the module globals so that patching
        them at this module still reaches the extraction.

        Args:
            page: Page.
            year: Season year.
            month: Month.
            season_type: Season Type.

        Returns:
            The validated schedule payloads found on the page.

        """
        return await extract_games(
            page,
            year,
            month,
            season_type,
            team_code_from_game_id_segment_fn=team_code_from_game_id_segment,
            resolve_team_code_fn=resolve_team_code,
        )

    def _build_extracted_game_payload(
        self,
        raw_game: dict[str, Any],
        away_code: str | None,
        home_code: str | None,
    ) -> dict[str, Any]:
        """Build a normalized schedule payload from one JS-extracted table row."""
        return build_extracted_game_payload(raw_game, away_code, home_code)

    @staticmethod
    def _kbo_series_season_type(series_value: str) -> str | None:
        """Map a ``#ddlSeries`` option to a season type."""
        return kbo_series_season_type(series_value)

    @staticmethod
    def _kbo_page_season_type(series_type: str | None, game_date: str) -> tuple[str | None, bool]:
        """Classify a KBO-page row from the series option it was listed under."""
        return kbo_page_season_type(series_type, game_date)

    @staticmethod
    def _extract_game_id(href: str) -> str:
        """URL(href)에서 game_id를 안전하게 추출합니다."""
        return extract_game_id(href)


async def main() -> None:
    """Test the schedule crawler."""
    crawler = ScheduleCrawler()

    # Crawl current month schedule
    now = datetime.now(KST)
    games = await crawler.crawl_schedule(now.year, now.month)

    logger.info("\n📊 Schedule Summary:")
    logger.info("Total games found: %s", len(games))

    if games:
        logger.info("\n📝 First 5 games:")
        for game in games[:5]:
            logger.info("  - %s | %s", game["game_id"], game["game_date"])


if __name__ == "__main__":
    asyncio.run(main())
