"""Boxscore completeness checks, total reconciliation, and cancellation diagnostics."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from playwright.async_api import Error as PlaywrightError

from src.constants import KST
from src.crawlers.selectors import GAME_DETAIL

if TYPE_CHECKING:
    from playwright.async_api import Page

logger = logging.getLogger(__name__)


class BoxScoreValidatorMixin:
    """Mixin handling boxscore integrity checks, diagnostics, and cancel detection."""

    @staticmethod
    def _stats_complete(hitters: dict[str, list[dict[str, Any]]], pitchers: dict[str, list[dict[str, Any]]]) -> bool:
        """Return True when both sides carry non-empty hitter and pitcher tables."""
        return bool(hitters["away"]) and bool(hitters["home"]) and bool(pitchers["away"]) and bool(pitchers["home"])

    @staticmethod
    def _has_partial_recovery_anchor(team_info: dict[str, dict[str, Any]], metadata: dict[str, Any]) -> bool:
        """Return whether a boxscore-less page still carries scoreboard or metadata anchors."""
        return bool(
            team_info.get("away", {}).get("line_score")
            or team_info.get("home", {}).get("line_score")
            or metadata.get("stadium")
            or metadata.get("attendance"),
        )

    async def _validate_hitter_totals(
        self,
        page: Page,
        game_id: str,
        hitters: dict[str, list[dict[str, Any]]],
        hitter_totals: dict[str, dict[str, Any]],
    ) -> bool:
        """Verify summed player H/AB/R match the page's team total row."""
        is_valid = True
        for side, player_list in hitters.items():
            total_row = hitter_totals.get(side)
            if not total_row:
                continue
            sum_hits = sum(player["stats"].get("hits", 0) for player in player_list)
            sum_ab = sum(player["stats"].get("at_bats", 0) for player in player_list)
            sum_runs = sum(player["stats"].get("runs", 0) for player in player_list)
            runs_match = total_row.get("runs") is None or sum_runs == total_row.get("runs")
            if sum_hits == total_row.get("hits") and sum_ab == total_row.get("at_bats") and runs_match:
                continue
            is_valid = False
            logger.warning(
                "⚠️ Integrity check FAILED for %s (%s): Players Sum(%sR, %sH, %sAB) != Team Total(%sR, %sH, %sAB)",
                game_id,
                side,
                sum_runs,
                sum_hits,
                sum_ab,
                total_row.get("runs"),
                total_row.get("hits"),
                total_row.get("at_bats"),
            )
            await page.screenshot(path=f"data/integrity_warning_{game_id}_{side}.png")
        return is_valid

    @staticmethod
    def _validate_line_score_totals(team_info: dict[str, dict[str, Any]]) -> bool:
        """Return whether available line scores equal the captured team scores."""
        for info in team_info.values():
            score = info.get("score")
            line_score = info.get("line_score") or []
            if score is None or not line_score:
                continue
            if sum(int(run or 0) for run in line_score) != score:
                return False
        return True

    async def _is_cancelled_boxscore_page(self, page: Page) -> bool:
        """Inspect KBO GameCenter UI indicators for a cancelled game."""
        for selector in GAME_DETAIL.status_selectors:
            status_el = await page.query_selector(selector)
            if not status_el:
                continue
            try:
                txt = (await status_el.text_content() or "").strip()
            except PlaywrightError:
                continue
            if any(cancel_word in txt for cancel_word in ["경기취소", "취소", "우천취소"]):
                logger.info("[info] Game %s is marked as CANCELLED in UI: '%s'", page.url, txt)
                return True
        try:
            content_area = await page.query_selector(GAME_DETAIL.content_boxscore_area)
            if content_area:
                txt = (await content_area.text_content() or "").strip()
                return "취소" in txt
        except PlaywrightError:
            logger.debug("Cancellation check after timeout failed")
        return False

    @staticmethod
    def _boxscore_timeout_debug_path(game_id: str, *, lightweight: bool) -> str:
        """Build a timestamped screenshot path for boxscore wait timeouts."""
        prefix = "lightweight_timeout" if lightweight else "timeout"
        return f"data/{prefix}_{game_id}_{datetime.now(KST).strftime('%Y%m%d_%H%M%S')}.png"

    async def _save_boxscore_timeout_screenshot(self, page: Page, debug_path: str) -> None:
        """Capture a screenshot on boxscore timeout without failing the crawl loop."""
        await asyncio.to_thread(Path("data").mkdir, parents=True, exist_ok=True)
        try:
            await page.screenshot(path=debug_path)
            logger.warning("📸 Boxscore timeout debug screenshot saved to: %s", debug_path)
        except PlaywrightError:
            logger.exception("⚠️ Failed to save timeout debug screenshot for %s", page.url)

    @staticmethod
    def _log_unresolved_player_ids(
        game_id: str,
        hitters: dict[str, list[dict[str, Any]]],
        pitchers: dict[str, list[dict[str, Any]]],
    ) -> None:
        """Log all hitter and pitcher entries whose player ID remained unresolved."""
        unresolved: list[tuple[str | None, str | None, str | None]] = []
        for team_side in ("away", "home"):
            unresolved.extend(
                (row.get("player_name"), row.get("team_code"), row.get("uniform_no"))
                for row in hitters.get(team_side, [])
                if row.get("player_name") and not row.get("player_id")
            )
            unresolved.extend(
                (row.get("player_name"), row.get("team_code"), row.get("uniform_no"))
                for row in pitchers.get(team_side, [])
                if row.get("player_name") and not row.get("player_id")
            )
        if not unresolved:
            return
        logger.warning("⚠️  Unresolved player_id entries for %s: %s", game_id, len(unresolved))
        for name, team_code, uniform_no in unresolved:
            logger.info("   - name=%s, team_code=%s, uniform_no=%s", name, team_code or "N/A", uniform_no or "N/A")
