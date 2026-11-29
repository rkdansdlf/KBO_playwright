"""GameCenter box score crawler with structured outputs.

Source routing, compliance checks, and browser fallback orchestration live in
this module; Naver parsing, KBO DOM boxscore/batting/pitching parsing, and
integrity validation are decomposed under ``src.crawlers.game_detail``.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
from typing import TYPE_CHECKING, Any

from playwright.async_api import Error as PlaywrightError

from src.crawlers.game_detail.batting_parser import BattingParserMixin
from src.crawlers.game_detail.box_score_parser import BoxScoreParserMixin
from src.crawlers.game_detail.models import (
    _KBO_SOURCE,
    _MALFORMED_ENVELOPE,
    _NAVER_SOURCE,
    _PRIMARY_REASONS,
    DETAIL_CRAWLER_EXCEPTIONS,
    DURATION_PART_COUNT,
    HITTER_FLOAT_KEYS,
    HITTER_HEADER_MAP,
    LG_LEE_BYUNGKYU_JR_ID,
    LG_LEE_BYUNGKYU_VET_ID,
    MIN_SCOREBOARD_CELL_COUNT,
    MIN_SCOREBOARD_TEAM_ROWS,
    NAVER_BATTER_STARTER_MAX_ORDER,
    NAVER_RECORD_API_URL,
    NAVER_SCHEDULE_API_URL,
    NAVER_SPORTS_HEADERS,
    NAVER_TRANSPORT_NAME,
    PARK_JUNYOUNG_ERA_THRESHOLD,
    PARK_JUNYOUNG_RESOLUTION_ROW_THRESHOLD,
    PARK_JUNYOUNG_SPECIAL_SEASON,
    PITCHER_FLOAT_KEYS,
    PITCHER_HEADER_MAP,
    RHE_COLUMN_COUNT,
    RHE_ERRORS_INDEX,
    RHE_HITS_INDEX,
    SCHEDULE_RESOLUTION_WINDOW_DAYS,
    TEAM_CODE_TO_NAME,
    BoxscoreCrawlContext,
    HitterPayloadContext,
    PitcherPayloadContext,
    PitcherResolutionContext,
    PlayerIdResolver,
    _as_int,
    _naver_rate_to_float,
    _naver_record_data,
    _season_detail_team_code,
    _team_code_to_name,
)
from src.crawlers.game_detail.naver_parser import NaverRecordMixin
from src.crawlers.game_detail.pitching_parser import PitchingParserMixin
from src.crawlers.game_detail.validator import BoxScoreValidatorMixin
from src.crawlers.game_detail_outcome import (
    GameDetailAttempt,
    GameDetailSources,
    resolve_attempt,
)
from src.crawlers.http_client import CrawlerHttpClient, HttpPolicy
from src.crawlers.result import CrawlOutcome, CrawlResult
from src.crawlers.selectors import GAME_DETAIL
from src.db.engine import SessionLocal
from src.repositories.crawl_execution_repository import MAX_SOURCE_URLS
from src.urls import GAME_CENTER
from src.utils.compliance import compliance
from src.utils.crawler_failure_logger import record_crawl_failure
from src.utils.playwright_pool import AsyncPlaywrightPool
from src.utils.playwright_retry import NAV_TIMEOUT, SEL_TIMEOUT
from src.utils.request_policy import RequestPolicy
from src.utils.team_codes import normalize_kbo_game_id, to_kbo_site_game_id

if TYPE_CHECKING:
    from playwright.async_api import Page

logger = logging.getLogger(__name__)

__all__ = [
    "DETAIL_CRAWLER_EXCEPTIONS",
    "DURATION_PART_COUNT",
    "HITTER_FLOAT_KEYS",
    "HITTER_HEADER_MAP",
    "LG_LEE_BYUNGKYU_JR_ID",
    "LG_LEE_BYUNGKYU_VET_ID",
    "MIN_SCOREBOARD_CELL_COUNT",
    "MIN_SCOREBOARD_TEAM_ROWS",
    "NAVER_BATTER_STARTER_MAX_ORDER",
    "NAVER_RECORD_API_URL",
    "NAVER_SCHEDULE_API_URL",
    "NAVER_SPORTS_HEADERS",
    "NAVER_TRANSPORT_NAME",
    "PARK_JUNYOUNG_ERA_THRESHOLD",
    "PARK_JUNYOUNG_RESOLUTION_ROW_THRESHOLD",
    "PARK_JUNYOUNG_SPECIAL_SEASON",
    "PITCHER_FLOAT_KEYS",
    "PITCHER_HEADER_MAP",
    "RHE_COLUMN_COUNT",
    "RHE_ERRORS_INDEX",
    "RHE_HITS_INDEX",
    "SCHEDULE_RESOLUTION_WINDOW_DAYS",
    "TEAM_CODE_TO_NAME",
    "_MALFORMED_ENVELOPE",
    "BoxscoreCrawlContext",
    "GameDetailCrawler",
    "HitterPayloadContext",
    "PitcherPayloadContext",
    "PitcherResolutionContext",
    "PlayerIdResolver",
    "_as_int",
    "_naver_rate_to_float",
    "_naver_record_data",
    "_season_detail_team_code",
    "_team_code_to_name",
    "main",
]


class GameDetailCrawler(
    NaverRecordMixin,
    BoxScoreParserMixin,
    BattingParserMixin,
    PitchingParserMixin,
    BoxScoreValidatorMixin,
):
    """Crawl KBO GameCenter review pages and Naver record APIs for structured box scores."""

    def __init__(
        self,
        request_delay: float | None = None,
        resolver: PlayerIdResolver | None = None,
        pool: AsyncPlaywrightPool | None = None,
        naver_http: CrawlerHttpClient | None = None,
    ) -> None:
        """Initialize the crawler with rate-limiting policy, optional resolver, and transports."""
        self.base_url = GAME_CENTER
        self.policy = RequestPolicy.with_delay(request_delay)
        self.resolver = resolver
        self.pool = pool
        self._last_failure_reason: dict[str, str] = {}
        self._naver_http = naver_http or CrawlerHttpClient(
            name=NAVER_TRANSPORT_NAME,
            headers=dict(NAVER_SPORTS_HEADERS),
            policy=HttpPolicy(timeout_seconds=20.0),
        )
        self._naver_outcomes: dict[str, CrawlResult[dict[str, Any]]] = {}
        self._requested_urls: dict[str, list[str]] = {}

    def get_requested_urls(self, game_id: str) -> tuple[str, ...]:
        """Return the URLs this crawler requested for ``game_id`` in request order."""
        return tuple(self._requested_urls.get(normalize_kbo_game_id(game_id), ()))

    def _note_requested_url(self, game_id: str, url: str) -> None:
        """Record that one game's attempt is asking for a URL."""
        normalized = normalize_kbo_game_id(game_id)
        recorded = self._requested_urls.setdefault(normalized, [])
        if not url or url in recorded:
            return
        if len(recorded) >= MAX_SOURCE_URLS:
            logger.debug("Request record for %s is full; %s not recorded", normalized, url)
            return
        recorded.append(url)

    def forget_requested_urls(self, game_id: str) -> None:
        """Drop one game's request record before a fresh attempt starts."""
        self._requested_urls.pop(normalize_kbo_game_id(game_id), None)

    def get_last_failure_reason(self, game_id: str) -> str | None:
        """Return the last classified failure reason for ``game_id``, if any."""
        return self._last_failure_reason.get(game_id)

    async def close(self) -> None:
        """Close the owned Playwright pool if active."""
        if self.pool:
            await self.pool.close()
            self.pool = None

    def _section_url(self, game_id: str, game_date: str, section: str) -> str:
        """Build a KBO GameCenter URL for the given section."""
        site_game_id = to_kbo_site_game_id(game_id)
        return f"{self.base_url}?gameDate={game_date}&gameId={site_game_id}&section={section}"

    async def _navigate_section(
        self,
        ctx: BoxscoreCrawlContext,
        section: str,
        *,
        required_selector: str | None = None,
        selector_timeout: int = 15000,
    ) -> tuple[bool, str, str]:
        """Navigate to a GameCenter section with compliance and retry checks."""
        if ctx.game_id is None or ctx.game_date is None:
            msg = "ctx.game_id and ctx.game_date required"
            raise ValueError(msg)
        url = self._section_url(ctx.game_id, ctx.game_date, section)
        if not await compliance.is_allowed(url):
            logger.error("❌ BLOCKED by compliance policy: %s", url)
            return False, "blocked", url

        async def _navigate() -> None:
            await self.policy.delay_async(host="www.koreabaseball.com")
            await ctx.page.goto(url, wait_until="domcontentloaded", timeout=30000)
            if required_selector:
                await ctx.page.wait_for_selector(required_selector, timeout=selector_timeout)

        try:
            await self.policy.run_with_retry_async(_navigate)
        except DETAIL_CRAWLER_EXCEPTIONS:
            logger.exception("❌ Failed to navigate %s for %s", section, ctx.game_id)
            return False, "navigation_error", url
        return True, "ok", url

    async def crawl_game(self, game_id: str, game_date: str, *, lightweight: bool = False) -> dict[str, Any] | None:
        """Crawl a single game's detail payload, creating a temporary resolver if needed."""
        game_id = normalize_kbo_game_id(game_id)
        self._last_failure_reason.pop(game_id, None)

        if not self.resolver:
            from src.services.player_id_resolver import PlayerIdResolver as DbPlayerIdResolver

            with SessionLocal() as session:
                self.resolver = DbPlayerIdResolver(
                    session,
                    strict_game_resolution=True,
                    allow_auto_register=False,
                )
                try:
                    result = await self.crawl_games(
                        [{"game_id": game_id, "game_date": game_date}],
                        lightweight=lightweight,
                    )
                finally:
                    self.resolver = None
            return result[0] if result else None

        result = await self.crawl_games([{"game_id": game_id, "game_date": game_date}], lightweight=lightweight)
        return result[0] if result else None

    async def crawl_game_attempts(
        self,
        games: list[dict[str, str]],
        concurrency: int | None = None,
        *,
        lightweight: bool = False,
    ) -> list[GameDetailAttempt]:
        """Crawl games and report a durable :class:`GameDetailAttempt` per target."""
        return [
            resolve_attempt(
                game_id=entry["game_id"],
                payload=payload,
                sources=self._sources_for(entry["game_id"], payload),
                lightweight=lightweight,
            )
            for entry, payload in await self._crawl_game_payloads(
                games,
                concurrency=concurrency,
                lightweight=lightweight,
            )
        ]

    def _sources_for(self, game_id: str, payload: dict[str, Any] | None) -> GameDetailSources:
        """Bundle primary and fallback source outcomes for one game."""
        primary = self._naver_outcomes.get(game_id)
        if payload is None:
            source = None
        elif primary is not None and primary.ok:
            source = _NAVER_SOURCE
        else:
            source = _KBO_SOURCE
        return GameDetailSources(
            primary=primary,
            fallback_reason=self._last_failure_reason.get(game_id),
            source=source,
        )

    async def crawl_games(
        self,
        games: list[dict[str, str]],
        concurrency: int | None = None,
        *,
        lightweight: bool = False,
    ) -> list[dict[str, Any]]:
        """Crawl games and return successfully extracted payloads."""
        attempts = await self._crawl_game_payloads(games, concurrency=concurrency, lightweight=lightweight)
        return [payload for _, payload in attempts if payload]

    async def _crawl_game_payloads(
        self,
        games: list[dict[str, str]],
        *,
        concurrency: int | None,
        lightweight: bool,
    ) -> list[tuple[dict[str, str], dict[str, Any] | None]]:
        """Crawl games concurrently while preserving input order."""
        if not games:
            return []

        max_concurrency = concurrency or int(os.getenv("KBO_GAME_DETAIL_CONCURRENCY", "3"))
        max_concurrency = max(1, min(max_concurrency, len(games)))

        pool = self.pool or AsyncPlaywrightPool(max_pages=max_concurrency)
        owns_pool = self.pool is None
        if self.pool:
            max_concurrency = min(max_concurrency, self.pool.max_pages)

        results: list[dict[str, Any] | None] = [None] * len(games)
        normalized: list[dict[str, str]] = [dict(entry) for entry in games]
        await pool.start()
        try:
            queue: asyncio.Queue[tuple[int, dict[str, str]] | None] = asyncio.Queue()
            for idx, entry in enumerate(games):
                normalized_entry = normalized[idx]
                normalized_entry["game_id"] = normalize_kbo_game_id(entry["game_id"])
                queue.put_nowait((idx, normalized_entry))
            for _ in range(max_concurrency):
                queue.put_nowait(None)

            workers = [
                asyncio.create_task(self._crawl_game_worker(pool, queue, results, lightweight=lightweight))
                for _ in range(max_concurrency)
            ]
            await asyncio.gather(*workers, return_exceptions=True)
        finally:
            if owns_pool:
                await pool.close()

        return list(zip(normalized, results, strict=True))

    async def _crawl_game_worker(
        self,
        pool: AsyncPlaywrightPool,
        queue: asyncio.Queue[tuple[int, dict[str, str]] | None],
        results: list[dict[str, Any] | None],
        *,
        lightweight: bool,
    ) -> None:
        """Process queued games via Naver primary API with KBO GameCenter fallback."""
        page = await pool.acquire()
        try:
            while True:
                item = await queue.get()
                if item is None:
                    queue.task_done()
                    break
                idx, entry = item
                game_id = entry["game_id"]
                game_date = entry["game_date"]
                try:
                    naver = await self._crawl_naver_single(game_id, game_date)
                    self._naver_outcomes[game_id] = naver
                    payload = naver.data if naver.ok else None
                    if payload is None and await self._kbo_fallback_allowed(game_id, game_date):
                        max_retries = 3
                        for attempt in range(1, max_retries + 1):
                            payload = await self._crawl_single(page, game_id, game_date, lightweight=lightweight)
                            if payload is not None:
                                break
                            if attempt < max_retries:
                                logger.warning("⚠️ 재시도 중 (%s/%s회): %s", attempt, max_retries, game_id)
                                await asyncio.sleep(1.0 * attempt)
                    results[idx] = payload
                    self._attribute_final_outcome(game_id, payload, naver)
                    if payload is None:
                        fail_reason = self._last_failure_reason.get(game_id, "crawl_failed")
                        fail_url = self._section_url(game_id, game_date, "REVIEW")
                        record_crawl_failure(
                            "game",
                            game_id,
                            fail_url,
                            fail_reason,
                            retry_count=3,
                            crawler="GameDetailCrawler",
                        )
                except DETAIL_CRAWLER_EXCEPTIONS as exc:  # pragma: no cover - resilience path
                    self._last_failure_reason[game_id] = "exception"
                    logger.exception("❌ Error crawling %s", game_id)
                    fail_url = self._section_url(game_id, game_date, "REVIEW")
                    record_crawl_failure(
                        "game",
                        game_id,
                        fail_url,
                        "exception",
                        retry_count=3,
                        error=exc,
                        crawler="GameDetailCrawler",
                    )
                finally:
                    queue.task_done()
        finally:
            await pool.release(page)

    def _attribute_final_outcome(
        self,
        game_id: str,
        payload: dict[str, Any] | None,
        naver: CrawlResult[dict[str, Any]],
    ) -> None:
        """Record the canonical failure reason after both sources have spoken."""
        fallback_reason = self._last_failure_reason.get(game_id)
        self._last_failure_reason.pop(game_id, None)
        if payload is not None:
            return
        primary_reason = _PRIMARY_REASONS.get(naver.error_code or "")
        if not naver.ok and naver.outcome is not CrawlOutcome.EMPTY and primary_reason:
            self._last_failure_reason[game_id] = primary_reason
            return
        self._last_failure_reason[game_id] = fallback_reason or "exception"

    async def _kbo_fallback_allowed(self, game_id: str, game_date: str) -> bool:
        """Check whether the KBO detail fallback is permitted by robots policy."""
        url = self._section_url(game_id, game_date, "REVIEW")
        if await compliance.is_allowed(url):
            return True
        self._last_failure_reason[game_id] = "kbo_robots_blocked"
        logger.info("[COMPLIANCE] KBO detail fallback blocked for %s", game_id)
        return False

    async def _crawl_single(
        self,
        page: Page,
        game_id: str,
        game_date: str,
        *,
        lightweight: bool = False,
    ) -> dict[str, Any] | None:
        """Crawl one game from KBO GameCenter REVIEW/LINEUP pages."""
        review_url = self._section_url(game_id, game_date, "REVIEW")
        self._note_requested_url(game_id, review_url)
        logger.info("📡 Navigating to REVIEW: %s", review_url)

        nav_ctx = BoxscoreCrawlContext(page=page, game_id=game_id, game_date=game_date)
        ok, reason, _ = await self._navigate_section(nav_ctx, "REVIEW")
        if not ok:
            self._last_failure_reason[game_id] = reason
            return None

        is_ready, failure_reason = await self._wait_for_boxscore(page, game_id=game_id, lightweight=lightweight)
        if not is_ready:
            if lightweight:
                logger.warning(
                    "⚠️ Boxscore presence check failed in lightweight mode for %s: %s. "
                    "Proceeding with partial extraction...",
                    game_id,
                    failure_reason,
                )
            else:
                self._last_failure_reason[game_id] = failure_reason
                return None

        roster_map = await self._load_roster_map_from_lineup(
            page,
            game_id,
            game_date,
            review_url,
            lightweight=lightweight,
        )
        season_year = self._parse_season_year(game_date)
        team_info = await self._extract_team_info(page, game_id, season_year)
        metadata = await self._extract_metadata(page)
        game_summary = await self._extract_game_summary(page)

        lifecycle_state: str | None = None
        hitters: dict[str, list[dict[str, Any]]] = {"away": [], "home": []}
        pitchers: dict[str, list[dict[str, Any]]] = {"away": [], "home": []}
        if lightweight:
            live_scores = await self._extract_live_scores(page)
            if live_scores and (
                live_scores.get("away", {}).get("score") is not None
                or live_scores.get("home", {}).get("score") is not None
            ):
                lifecycle_state = "running"
        else:
            detail_ctx = BoxscoreCrawlContext(
                page=page,
                game_id=game_id,
                game_date=game_date,
                team_info=team_info,
                metadata=metadata,
                season_year=season_year,
                roster_map=roster_map,
            )
            detailed_stats = await self._extract_detailed_stats(detail_ctx)
            if detailed_stats is None:
                return None
            hitters, pitchers = detailed_stats

        game_data: dict[str, Any] = {
            "game_id": game_id,
            "game_date": game_date,
            "metadata": metadata,
            "summary": game_summary,
            "teams": team_info,
            "home_team_code": team_info["home"]["code"],
            "away_team_code": team_info["away"]["code"],
            "hitters": hitters,
            "pitchers": pitchers,
            "lifecycle_state": lifecycle_state,
        }
        source_capture = await self._capture_rendered_source(page, review_url)
        if source_capture is not None:
            game_data["_source_capture"] = source_capture

        self._last_failure_reason.pop(game_id, None)
        if not lightweight:
            self._log_unresolved_player_ids(game_id, hitters, pitchers)
        return game_data

    async def _capture_rendered_source(self, page: Page, source_url: str) -> dict[str, object] | None:
        """Capture the rendered DOM used by extraction when the browser exposes it."""
        content_method = getattr(page, "content", None)
        if not callable(content_method):
            return None
        try:
            content = await content_method()
        except PlaywrightError, RuntimeError, TypeError:
            logger.warning("Could not capture rendered source for %s", source_url)
            return None
        if not isinstance(content, str) or not content:
            return None
        return {
            "body": content,
            "url": source_url,
            "content_type": "text/html;rendered-dom",
            "capture_mode": "rendered_dom",
        }

    async def _click_review_tab_if_present(self, page: Page) -> None:
        """Click the REVIEW tab when present on the GameCenter page."""
        try:
            review_tab = await page.query_selector(GAME_DETAIL.review_tab)
            if review_tab:
                await review_tab.click()
                await asyncio.sleep(0.5)
        except PlaywrightError:
            logger.debug("Review tab not clickable for game")

    async def _extract_hitter_pair(
        self,
        page: Page,
        team_info: dict[str, dict[str, Any]],
        season_year: int | None,
        roster_map: dict[str, list[dict[str, Any]]] | None,
    ) -> tuple[dict[str, list[dict[str, Any]]], dict[str, dict[str, Any]]]:
        """Extract away and home hitter tables plus team totals."""
        ctx = BoxscoreCrawlContext(
            page=page,
            team_info=team_info,
            season_year=season_year,
            roster_map=roster_map,
        )
        away_hitters, away_total = await self._extract_hitters(ctx, "away", team_info["away"]["code"])
        home_hitters, home_total = await self._extract_hitters(ctx, "home", team_info["home"]["code"])
        return {"away": away_hitters, "home": home_hitters}, {"away": away_total, "home": home_total}

    async def _extract_pitcher_pair(
        self,
        page: Page,
        team_info: dict[str, dict[str, Any]],
        season_year: int | None,
        roster_map: dict[str, list[dict[str, Any]]] | None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Extract away and home pitcher tables."""
        ctx = BoxscoreCrawlContext(
            page=page,
            team_info=team_info,
            season_year=season_year,
            roster_map=roster_map,
        )
        return {
            "away": await self._extract_pitchers(ctx, "away", team_info["away"]["code"]),
            "home": await self._extract_pitchers(ctx, "home", team_info["home"]["code"]),
        }

    async def _retry_missing_boxscore_sections(
        self,
        ctx: BoxscoreCrawlContext,
        hitters: dict[str, list[dict[str, Any]]],
        hitter_totals: dict[str, dict[str, Any]],
        pitchers: dict[str, list[dict[str, Any]]],
    ) -> tuple[dict[str, list[dict[str, Any]]], dict[str, dict[str, Any]], dict[str, list[dict[str, Any]]]]:
        """Retry missing hitter or pitcher sections via dedicated GameCenter tabs."""
        max_attempts = max(1, int(os.getenv("GAMEDETAIL_SECTION_FALLBACK_ATTEMPTS", "2")))
        for attempt in range(1, max_attempts + 1):
            if self._stats_complete(hitters, pitchers) or attempt >= max_attempts:
                break
            logger.warning(
                "⚠️  Incomplete stats on REVIEW for %s. Trying HITTER/PITCHER tabs (attempt %s/%s)...",
                ctx.game_id,
                attempt,
                max_attempts,
            )
            hitters, hitter_totals = await self._recover_hitter_section_if_missing(ctx, hitters, hitter_totals)
            pitchers = await self._recover_pitcher_section_if_missing(ctx, pitchers)
            await asyncio.sleep(0.4)
        return hitters, hitter_totals, pitchers

    async def _recover_hitter_section_if_missing(
        self,
        ctx: BoxscoreCrawlContext,
        hitters: dict[str, list[dict[str, Any]]],
        hitter_totals: dict[str, dict[str, Any]],
    ) -> tuple[dict[str, list[dict[str, Any]]], dict[str, dict[str, Any]]]:
        """Navigate to HITTER section when either team's hitter table is missing."""
        if bool(hitters["away"]) and bool(hitters["home"]):
            return hitters, hitter_totals
        ok, reason, _ = await self._navigate_section(
            ctx,
            "HITTER",
            required_selector=GAME_DETAIL.hitter_fallback,
            selector_timeout=SEL_TIMEOUT,
        )
        if ok and ctx.team_info:
            return await self._extract_hitter_pair(ctx.page, ctx.team_info, ctx.season_year, ctx.roster_map)
        logger.warning("⚠️ HITTER section navigation failed for %s: %s", ctx.game_id, reason)
        return hitters, hitter_totals

    async def _recover_pitcher_section_if_missing(
        self,
        ctx: BoxscoreCrawlContext,
        pitchers: dict[str, list[dict[str, Any]]],
    ) -> dict[str, list[dict[str, Any]]]:
        """Navigate to PITCHER section when either team's pitcher table is missing."""
        if bool(pitchers["away"]) and bool(pitchers["home"]):
            return pitchers
        ok, reason, _ = await self._navigate_section(
            ctx,
            "PITCHER",
            required_selector=GAME_DETAIL.pitcher_fallback,
            selector_timeout=SEL_TIMEOUT,
        )
        if ok and ctx.team_info:
            return await self._extract_pitcher_pair(ctx.page, ctx.team_info, ctx.season_year, ctx.roster_map)
        logger.warning("⚠️ PITCHER section navigation failed for %s: %s", ctx.game_id, reason)
        return pitchers

    async def _extract_detailed_stats(
        self,
        ctx: BoxscoreCrawlContext,
    ) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]]] | None:
        """Extract, recover, and validate hitter and pitcher tables for a game."""
        await self._click_review_tab_if_present(ctx.page)
        if ctx.team_info is None or ctx.metadata is None or ctx.game_id is None:
            msg = "Missing required context for extraction"
            raise RuntimeError(msg)

        team_info = ctx.team_info
        hitters, hitter_totals = await self._extract_hitter_pair(ctx.page, team_info, ctx.season_year, ctx.roster_map)
        pitchers = await self._extract_pitcher_pair(ctx.page, team_info, ctx.season_year, ctx.roster_map)
        hitters, hitter_totals, pitchers = await self._retry_missing_boxscore_sections(
            ctx,
            hitters,
            hitter_totals,
            pitchers,
        )
        if not any((hitters["away"], hitters["home"], pitchers["away"], pitchers["home"])):
            if not self._has_partial_recovery_anchor(team_info, ctx.metadata):
                self._last_failure_reason[ctx.game_id] = "incomplete_detail"
                return None
            logger.info(
                "[info] No box scores found for %s, but scoreboard/metadata available. "
                "Proceeding with partial recovery.",
                ctx.game_id,
            )
        if not self._validate_line_score_totals(team_info):
            self._last_failure_reason[ctx.game_id] = "inning_score_mismatch"
            return None
        if not await self._validate_hitter_totals(ctx.page, ctx.game_id, hitters, hitter_totals):
            self._last_failure_reason[ctx.game_id] = "hitter_totals_mismatch"
            return None
        return hitters, pitchers

    async def _wait_for_boxscore(self, page: Page, *, game_id: str, lightweight: bool = False) -> tuple[bool, str]:
        """Wait for boxscore DOM selectors with fast-fail for cancelled games."""
        if await self._is_cancelled_boxscore_page(page):
            return False, "cancelled"

        selectors = list(GAME_DETAIL.boxscore_presence_selectors)
        if lightweight:
            selectors.extend(["#tblScordboard1", "#tblScoreboard1", "#tblScordboard2", "#tblScoreboard2"])

        try:
            await page.wait_for_selector(", ".join(selectors), timeout=SEL_TIMEOUT)
            if not lightweight:
                try:
                    await page.wait_for_function(
                        """() => {
                            const sel = '#tblAwayHitter1 tbody tr, #tblHomeHitter1 tbody tr, ' +
                                        'table.tData01 tbody tr, #tblScordboard1 tbody tr';
                            const rows = document.querySelectorAll(sel);
                            return rows.length > 0 &&
                                Array.from(rows).some(r => r.querySelectorAll('td, th').length > 1);
                        }""",
                        timeout=SEL_TIMEOUT,
                    )
                except PlaywrightError:
                    logger.debug("Table rows dynamic wait timed out (proceeding with selector presence)")
        except PlaywrightError:
            logger.warning("⚠️ Timeout waiting for boxscore selectors. Page URL: %s", page.url)
            if await self._is_cancelled_boxscore_page(page):
                return False, "cancelled"
            debug_path = self._boxscore_timeout_debug_path(game_id, lightweight=lightweight)
            await self._save_boxscore_timeout_screenshot(page, debug_path)
            return False, "timeout"
        else:
            return True, "ok"

    async def _load_roster_map_from_lineup(
        self,
        page: Page,
        game_id: str,
        game_date: str,
        review_url: str,
        *,
        lightweight: bool = False,
    ) -> dict[str, list[dict[str, Any]]]:
        """Load roster name-to-ID map from ENTRY/LINEUP pages and return to REVIEW."""
        roster_map: dict[str, list[dict[str, Any]]] = {}
        for section in ("ENTRY", "LINEUP"):
            lineup_url = f"{self.base_url}?gameDate={game_date}&gameId={game_id}&section={section}"
            self._note_requested_url(game_id, lineup_url)

            async def _navigate_lineup(_url: str = lineup_url) -> None:
                await self.policy.delay_async()
                await page.goto(_url, wait_until="domcontentloaded", timeout=NAV_TIMEOUT)
                with contextlib.suppress(PlaywrightError, TimeoutError):
                    await page.wait_for_selector(GAME_DETAIL.lineup_link, timeout=SEL_TIMEOUT)

            try:
                await self.policy.run_with_retry_async(_navigate_lineup)
                roster_map = await self._extract_roster_from_lineup(page)
                if roster_map:
                    break
            except DETAIL_CRAWLER_EXCEPTIONS:
                logger.exception("⚠️  Failed lineup roster crawl for %s (%s)", game_id, section)

        if lightweight:
            return roster_map

        try:

            async def _navigate_back() -> None:
                await self.policy.delay_async()
                await page.goto(review_url, wait_until="domcontentloaded", timeout=NAV_TIMEOUT)

            await self.policy.run_with_retry_async(_navigate_back)
            await self._wait_for_boxscore(page, game_id=game_id)
        except DETAIL_CRAWLER_EXCEPTIONS:
            logger.exception("⚠️  Failed to return to review page for %s", game_id)
        return roster_map


async def main() -> None:  # pragma: no cover
    """Run one-off game detail crawl CLI."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--game_id", help="KBO Game ID (e.g., 20251013SKSS0)")
    parser.add_argument("--date", help="Game Date (YYYYMMDD)")
    parser.add_argument("--save", action="store_true", help="Save to local database")
    args = parser.parse_args()

    if not args.game_id:
        logger.info("Usage: python3 -m src.crawlers.game_detail_crawler --game_id <ID> [--date <YYYYMMDD>] [--save]")
        return

    game_id = normalize_kbo_game_id(args.game_id)
    game_date = args.date or game_id[:8]
    logger.info("🚀 Starting crawl for game %s (%s)...", game_id, game_date)
    crawler = GameDetailCrawler()
    game_data = await crawler.crawl_game(game_id, game_date)
    if game_data and args.save:
        logger.info(
            "Direct --save is intended for one-off parser checks. "
            "Operational collection should use src.cli.collect_games or src.cli.run_daily_update.",
        )
        from src.repositories.game_repository import save_game_detail

        success = await asyncio.to_thread(save_game_detail, game_data)
        if success:
            logger.info("✅ Successfully saved and triggered sync for %s", game_id)
        else:
            logger.error("❌ Failed to save %s", game_id)
    elif not game_data:
        logger.error("❌ Failed to crawl %s", game_id)
    else:
        logger.info(game_data)


if __name__ == "__main__":  # pragma: no cover
    asyncio.run(main())
