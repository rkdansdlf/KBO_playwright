"""Crawler for Player Movement (Trade, FA, Waiver, etc.).

Source: https://www.koreabaseball.com/Player/Trade.aspx.

"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from playwright.async_api import Error as PlaywrightError
from playwright.async_api import Page
from playwright.async_api import TimeoutError as PlaywrightTimeoutError
from sqlalchemy.exc import SQLAlchemyError
from tenacity import AsyncRetrying, retry_if_exception_type, stop_after_attempt, wait_exponential

from src.crawlers.failure_taxonomy import classify_failure, stage_for_code
from src.crawlers.player_movement_outcome import (
    CONTROLS_MISSING_REASON,
    PlayerMovementPageRead,
    PlayerMovementStatus,
    classify_page_failure,
)
from src.db.engine import SessionLocal
from src.models.crawl_execution import RUN_STATUS_FAILED, RUN_STATUS_PARTIAL
from src.repositories.crawl_dead_letter_repository import DeadLetterSpec
from src.repositories.crawl_execution_repository import CrawlRunSpec
from src.repositories.source_registry_repository import save_raw_snapshots
from src.services.crawl_dead_letter_service import enqueue_failure
from src.services.crawl_run_service import track_crawl_run
from src.utils.compliance import compliance, log_source_limited
from src.utils.playwright_pool import AsyncPlaywrightPool
from src.utils.playwright_retry import NAV_TIMEOUT

logger = logging.getLogger(__name__)

PLAYER_MOVEMENT_SOURCE_KEY = "kbo_player_movement"

PLAYER_MOVEMENT_CRAWLER_NAME = "player_movement"
PLAYER_MOVEMENT_TARGET_TYPE = "player_movement"

PLAYER_MOVEMENT_CRAWL_EXCEPTIONS = (
    PlaywrightError,
    PlaywrightTimeoutError,
    TimeoutError,
    RuntimeError,
    ValueError,
    TypeError,
    KeyError,
    IndexError,
    OSError,
)
PLAYER_MOVEMENT_SAVE_EXCEPTIONS = (SQLAlchemyError, RuntimeError, ValueError, TypeError, OSError)


class PlayerMovementCrawler:
    """Crawl player status changes (Trade, FA, Waiver, etc.)."""

    def __init__(self, request_delay: float = 1.0, pool: AsyncPlaywrightPool | None = None) -> None:
        """Initialize a new instance.

        Args:
            request_delay: Request Delay.
            pool: Connection pool for async operations.

        """
        self.base_url = "https://www.koreabaseball.com/Player/Trade.aspx"

        self.request_delay = request_delay
        self.pool = pool
        self._raw_pages: list[dict[str, object]] = []
        self._last_failure_reason: str | None = None
        #: Years that failed inside :meth:`crawl_years`, kept so the run ledger and
        #: dead letter queue can see them instead of only the log.
        self._year_failures: list[tuple[int, BaseException]] = []
        #: Years whose page answered but was no longer the document the crawl asks
        #: for. Kept apart from ``_year_failures`` because nothing was raised, and
        #: a drifted year is terminal rather than retryable.
        self._year_reads: dict[int, PlayerMovementPageRead] = {}
        self._policy_resumable = False

    def get_last_failure_reason(self) -> str | None:
        """Return the latest crawl failure reason, if any."""
        return self._last_failure_reason

    async def crawl_years(
        self,
        start_year: int,
        end_year: int,
        *,
        save_snapshots: bool = False,
    ) -> list[dict[str, Any]]:
        """Crawl data for a range of years.

        Args:
            start_year: Start Year.
            end_year: End Year.
            save_snapshots: Save Snapshots.

        """
        results = []

        policy = await compliance.check_url(self.base_url)
        if not policy.allowed:
            self._last_failure_reason = log_source_limited(
                "player_movement",
                self.base_url,
                reason=policy.reason or "compliance_blocked",
            )
            return []
        self._policy_resumable = self._policy_resumable or policy.policy_resumable
        self._last_failure_reason = None
        self._year_failures = []
        self._year_reads = {}

        pool = self.pool or AsyncPlaywrightPool(max_pages=1)
        owns_pool = self.pool is None
        await pool.start()
        try:
            page = await pool.acquire()
            try:
                # Initial load with Exponential Backoff
                async for attempt in AsyncRetrying(
                    stop=stop_after_attempt(3),
                    wait=wait_exponential(multiplier=1, min=2, max=10),
                    retry=retry_if_exception_type(PlaywrightTimeoutError),
                ):
                    with attempt:
                        await page.goto(self.base_url, wait_until="networkidle", timeout=NAV_TIMEOUT)
                await self._capture_snapshot(page, self.base_url)

                for year in range(start_year, end_year + 1):
                    year_data = await self._crawl_year(page, year)
                    results.extend(year_data)
            finally:
                await pool.release(page)
        finally:
            if owns_pool:
                await pool.close()
        if save_snapshots:
            self._save_snapshots()
        return results

    async def run(
        self,
        start_year: int,
        end_year: int,
        *,
        save_snapshots: bool = True,
        run_spec: CrawlRunSpec | None = None,
        record_dead_letters: bool = True,
    ) -> list[dict[str, Any]]:
        """Crawl a year range under one tracked run.

        A year is the replay unit. ``_crawl_year`` deliberately keeps going after a
        year fails, so each failed year gets its own dead letter and the run is
        marked ``partial`` -- otherwise the failure only ever existed as a log
        line and the year silently contributed nothing to the daily pipeline.

        Args:
            start_year: First year to crawl.
            end_year: Last year to crawl (inclusive).
            save_snapshots: Persist the captured raw pages.
            run_spec: Optional pre-built ledger spec (replay supplies one).
            record_dead_letters: Whether failures enqueue DLQ entries.

        Returns:
            The collected movement rows, or an empty list when the range failed.

        """
        target_id = str(start_year) if start_year == end_year else f"{start_year}-{end_year}"
        spec = run_spec or CrawlRunSpec(
            crawler=PLAYER_MOVEMENT_CRAWLER_NAME,
            target_type=PLAYER_MOVEMENT_TARGET_TYPE,
            target_id=target_id,
            source_url=self.base_url,
        )

        with track_crawl_run(spec) as run:
            self._policy_resumable = False
            try:
                data = await self.crawl_years(start_year, end_year, save_snapshots=save_snapshots)
            except PLAYER_MOVEMENT_CRAWL_EXCEPTIONS as exc:
                stage, code = classify_failure(exc)
                logger.exception("[PLAYER_MOVEMENT] crawl failed (%s/%s)", stage.value, code.value)
                run.status = RUN_STATUS_FAILED
                run.error_code = code.value
                run.error_message = str(exc)
                if record_dead_letters:
                    self._enqueue_dead_letter(run.run_id, target_id, code.value, str(exc), season=start_year)
                return []

            run.records_read = len(data)
            if self._last_failure_reason:
                run.checkpoint = {
                    "outcome": "source_limited",
                    "reason": self._last_failure_reason,
                    "source_url": self.base_url,
                }
                logger.info("[PLAYER_MOVEMENT] skipped: %s", self._last_failure_reason)
                return data

            if self._policy_resumable:
                run.checkpoint = {"policy_transition": "resumable", "source_url": self.base_url}

            drifted_years = {
                year for year, read in self._year_reads.items() if read.status is PlayerMovementStatus.SCHEMA_CHANGED
            }
            if self._year_failures or drifted_years:
                failed_years = sorted({year for year, _ in self._year_failures} | drifted_years)
                run.status = RUN_STATUS_PARTIAL
                run.error_message = f"years failed: {failed_years}"
                logger.warning("[PLAYER_MOVEMENT] partial run, failed years: %s", failed_years)
                if record_dead_letters:
                    for year, failure in self._year_failures:
                        _, code = classify_failure(failure)
                        self._enqueue_dead_letter(run.run_id, str(year), code.value, str(failure), season=year)
                    # A drifted year is classified by the page read rather than by
                    # an exception, because nothing was raised: the page answered
                    # and what it answered was no longer the document.
                    for year in drifted_years:
                        code_value, _terminal = classify_page_failure(CONTROLS_MISSING_REASON)
                        self._enqueue_dead_letter(
                            run.run_id,
                            str(year),
                            code_value,
                            "the results table is gone; the page is not the document the crawl asks for",
                            season=year,
                        )
            return data

    def _enqueue_dead_letter(
        self,
        original_run_id: str,
        target_id: str,
        error_code: str,
        error_message: str | None,
        *,
        season: int | None = None,
    ) -> None:
        """Enqueue one dead letter for a year that could not be obtained."""
        try:
            enqueue_failure(
                DeadLetterSpec(
                    original_run_id=original_run_id,
                    crawler=PLAYER_MOVEMENT_CRAWLER_NAME,
                    target_type=PLAYER_MOVEMENT_TARGET_TYPE,
                    target_id=target_id,
                    season=season,
                    source_url=self.base_url,
                    # Derived from the code, never supplied beside it.
                    failure_stage=stage_for_code(error_code).value,
                    error_code=error_code,
                    error_message=error_message,
                ),
            )
        except Exception:
            logger.exception("Failed to enqueue dead letter for player movement %s", target_id)

    async def _crawl_year(self, page: Page, year: int) -> list[dict[str, Any]]:
        logger.info("🔄 Crawling Player Movements for Year: %s...", year)
        results = []

        # Select Year
        try:
            # 1. Select Year
            await page.select_option("#selYear", str(year))

            # 3. Trigger Search
            try:
                # Expect AJAX update or just wait for network idle
                # The page might not reload URL, just DOM update.
                await page.click("#btnSearch")
            except TimeoutError:
                logger.exception("⚠️ Search click timeout - Page might have updated without reload or network is slow.")

            await page.wait_for_load_state("networkidle")
            await page.wait_for_timeout(1000)
            await self._capture_snapshot(page, f"{self.base_url}?year={year}")

            # 4. Iterate Pagination
            page_num = 1
            prev_page_data_str = ""

            while True:
                logger.info("   PAGE %s: Extracting...", page_num)

                # Extract current page rows
                read = await self._extract_table(page)
                if read.status is PlayerMovementStatus.SCHEMA_CHANGED:
                    # The table is gone: paging on would walk the same wrong
                    # document, and the year is recorded as drift rather than as
                    # a year that happened to record nothing.
                    self._year_reads[year] = read
                    break
                if not read.rows:
                    logger.warning("   ⚠️ No data found on this page.")

                # Check for duplicates (Stop infinite loop)
                current_data_str = str(read.rows)
                if current_data_str == prev_page_data_str:
                    logger.info("   🛑 Duplicate data detected (Same as Page %s). Stopping.", page_num - 1)
                    break
                prev_page_data_str = current_data_str

                results.extend(read.rows)

                # --- Pagination Logic ---
                # Check for Current Page + 1 link
                next_page_num = page_num + 1
                next_page_link = page.get_by_role("link", name=str(next_page_num), exact=True)

                clicked = False

                if await next_page_link.count() > 0 and await next_page_link.is_visible():
                    # Click specific number
                    await next_page_link.click()
                    clicked = True
                else:
                    next_arrow = page.locator("a.pg_next")

                    if await next_arrow.count() > 0 and await next_arrow.is_visible():
                        # Check if it looks disabled (sometimes images are different)
                        # But simpler is to rely on duplicate data check if it fails to advance.
                        await next_arrow.click()
                        clicked = True
                    else:
                        # Try 'next block' if `pg_next` is hidden but `pg_last` exists?
                        # Usually `pg_next` should be available if there is a next page.
                        pass

                if not clicked:
                    logger.info("   ✅ Finished Year %s. No more next pages.", year)
                    break

                # Wait for table update
                await page.wait_for_load_state("networkidle")
                await page.wait_for_timeout(800)

                # Verify we actually moved?
                # Optional: Check `.paging a.on` text.
                # But duplicates check covers most cases.

                page_num += 1

        except PLAYER_MOVEMENT_CRAWL_EXCEPTIONS as exc:
            logger.exception("⚠️ Error processing year %s", year)
            self._year_failures.append((year, exc))

        logger.info("✅ Year %s: Collected %s records.", year, len(results))
        return results

    async def _capture_snapshot(self, page: Page, url: str) -> None:
        self._raw_pages.append(
            {
                "source_key": PLAYER_MOVEMENT_SOURCE_KEY,
                "url": url,
                "html": await page.content(),
                "status_code": 200,
            },
        )

    def _save_snapshots(self) -> None:
        if not self._raw_pages:
            return
        with SessionLocal() as session:
            try:
                saved = save_raw_snapshots(session, list(self._raw_pages))
                session.commit()
                logger.info("[PLAYER_MOVEMENT] Saved %s raw snapshots.", saved)
            except PLAYER_MOVEMENT_SAVE_EXCEPTIONS:
                session.rollback()
                logger.exception("[PLAYER_MOVEMENT] Failed to save raw snapshots")
                raise
            finally:
                self._raw_pages.clear()

    async def _extract_table(self, page: Page) -> PlayerMovementPageRead:
        """Read one page of the results table into a typed outcome.

        The table's *absence* is returned rather than raised, because a year that
        recorded no transfers and a page that stopped being the document the
        crawl asks for both arrive as "no rows". Only the second one should cost
        a dead letter, and only the first one is routine.
        """
        script = """
        () => {
            const table = document.querySelector('.tbl-type02');
            if (!table) {
                return { 'table_present': false, 'rows': [] };
            }
            const results = [];
            const rows = table.querySelectorAll('tbody tr');

            rows.forEach(tr => {
                const cells = tr.querySelectorAll('td');
                if (cells.length < 5) return;

                // Columns: Date, Section, Team, Player, Remarks
                const dateRaw = cells[0].innerText.trim();
                const section = cells[1].innerText.trim();
                const team = cells[2].innerText.trim();
                const player = cells[3].innerText.trim();
                const remarks = cells[4].innerText.trim();

                if (!dateRaw) return; // Empty row?

                results.push({
                    'date': dateRaw,
                    'section': section,
                    'team_code': team,
                    'player_name': player,
                    'remarks': remarks
                });
            });

            return { 'table_present': true, 'rows': results };
        }
        """
        payload = await page.evaluate(script)

        if not payload.get("table_present"):
            return PlayerMovementPageRead(status=PlayerMovementStatus.SCHEMA_CHANGED, reason=CONTROLS_MISSING_REASON)

        # Post-process (Validate Key fields)
        rows = [item for item in payload["rows"] if item["date"] and item["section"]]
        if not rows:
            return PlayerMovementPageRead(status=PlayerMovementStatus.EMPTY)
        return PlayerMovementPageRead(status=PlayerMovementStatus.SUCCESS, rows=rows)


async def main() -> None:
    # Test run
    """Run the main entry point for this CLI command."""
    crawler = PlayerMovementCrawler()
    data = await crawler.crawl_years(2023, 2023)
    logger.info("Total collected: %s", len(data))
    for d in data[:5]:
        logger.info(d)


if __name__ == "__main__":
    asyncio.run(main())
