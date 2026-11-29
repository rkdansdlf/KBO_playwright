"""Hitter table parsing, inning-cell derivation, and player resolution helpers."""

from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING, Any

from src.constants import MAX_INNINGS
from src.crawlers.game_detail.models import (
    HITTER_FLOAT_KEYS,
    HITTER_HEADER_MAP,
    LG_LEE_BYUNGKYU_JR_ID,
    LG_LEE_BYUNGKYU_VET_ID,
    BoxscoreCrawlContext,
    HitterPayloadContext,
    PlayerIdResolver,
)
from src.crawlers.selectors import GAME_DETAIL
from src.utils.inning_cells import classify_base_hit_token, derive_hitter_stats_from_inning_cells
from src.utils.type_helpers import safe_int_or_none

if TYPE_CHECKING:
    from playwright.async_api import Page

logger = logging.getLogger(__name__)


class BattingParserMixin:
    """Mixin handling KBO GameCenter hitter boxscore extraction and parsing."""

    resolver: PlayerIdResolver | None

    if TYPE_CHECKING:

        async def _extract_table_rows(self, page: Page, selector: str) -> list[dict[str, Any]]: ...

    @staticmethod
    def _parse_name_and_uniform(player_name: str, cells: dict[str, Any]) -> tuple[str, str | None]:
        """Split a display name and optional parenthesized uniform number."""
        uniform_no = cells.get("등번호")
        match = re.search(r"\(([^)]+)\)", player_name)
        if not match:
            return player_name, uniform_no

        suffix = match.group(1).strip()
        clean_name = re.sub(r"\s*\([^)]*\)\s*$", "", player_name).strip()
        if suffix.isdigit():
            uniform_no = suffix
        return clean_name, uniform_no

    @staticmethod
    def _resolve_from_roster_map(
        roster_map: dict[str, list[dict[str, Any]]] | None,
        player_name: str,
        uniform_no: str | None,
    ) -> tuple[int | None, str | None]:
        """Resolve a player ID from the LINEUP roster map when unique or matched by uniform."""
        if not roster_map or player_name not in roster_map:
            return None, uniform_no
        candidates = roster_map[player_name]
        if len(candidates) == 1:
            return candidates[0]["id"], uniform_no or candidates[0]["uniform"]
        if uniform_no:
            for candidate in candidates:
                if candidate["uniform"] == str(uniform_no):
                    return candidate["id"], uniform_no
        return None, uniform_no

    @staticmethod
    def _classify_base_hit_token(token: str) -> str | None:
        """Classify one inning cell token as doubles, triples, or home runs."""
        return classify_base_hit_token(token)

    @staticmethod
    def _derive_hitter_stats_from_inning_cells(cells: dict[str, str]) -> dict[str, int]:
        """Count stats from inning breakdown cells (e.g. '삼진', '4구', '좌2')."""
        return derive_hitter_stats_from_inning_cells(cells)

    @staticmethod
    def _populate_hitter_stats(stats: dict[str, Any], extras: dict[str, Any], cells: dict[str, str]) -> None:
        """Populate typed batting stat fields and preserve unmapped cells in ``extras``."""
        for header, value in cells.items():
            key = HITTER_HEADER_MAP.get(header)
            if not key:
                extras.setdefault(header, value)
                continue
            if value in ("", "-", None):
                continue
            if key in HITTER_FLOAT_KEYS:
                try:
                    stats[key] = float(value)
                except ValueError:
                    continue
            else:
                stats[key] = safe_int_or_none(value)

    @staticmethod
    def _parse_batting_order(cells: dict[str, str]) -> int | None:
        """Parse batting order integer from a row's header map."""
        for key in ("타순", "NO", "No", "순", "타순(교체)", "COL_0"):
            if key in cells:
                value = re.search(r"\d+", cells[key])
                if value:
                    return int(value.group())
        return None

    @staticmethod
    def _parse_position(cells: dict[str, str]) -> str | None:
        """Parse defensive position string from a row's header map."""
        for key in ("POS", "포지션", "수비위치", "COL_1"):
            if key in cells:
                return cells[key] or None
        return None

    def _resolve_hitter_id(
        self,
        player_name: str,
        team_code: str | None,
        season_year: int | None,
        uniform_no: str | None,
        *,
        position: str | None = None,
    ) -> int | None:
        """Resolve a hitter's player ID through the configured resolver."""
        if not (self.resolver and team_code and season_year):
            return None
        p_id = self.resolver.resolve_id(
            player_name,
            team_code,
            season_year,
            uniform_no=uniform_no,
            is_pitcher=False,
            position=position,
        )
        if p_id:
            logger.info("   [RESOLVED] %s (%s, pos=%s) -> %s", player_name, team_code, position, p_id)
        return p_id

    @staticmethod
    def _select_hitter_extra_row(
        *,
        extra_has_names: bool,
        extra_map: dict[str, dict[str, Any]],
        extra_rows: list[dict[str, Any]],
        player_name: str,
        idx: int,
    ) -> dict[str, Any] | None:
        """Match a hitter's secondary stats row by name or positional index."""
        if extra_has_names:
            return extra_map.get(player_name)
        base_idx = idx - 1
        return extra_rows[base_idx] if base_idx < len(extra_rows) else None

    @classmethod
    def _apply_hitter_inning_derivatives(
        cls,
        stats: dict[str, Any],
        inning_rows: list[dict[str, Any]],
        idx: int,
    ) -> None:
        """Fill missing batting counts from inning-by-inning cell descriptions."""
        if not inning_rows or idx - 1 >= len(inning_rows):
            return
        derived = cls._derive_hitter_stats_from_inning_cells(inning_rows[idx - 1]["cells"])
        for key, value in derived.items():
            if stats.get(key) in (0, None):
                stats[key] = value

    @staticmethod
    def _backfill_hitter_plate_appearances(stats: dict[str, Any]) -> None:
        """Backfill ``plate_appearances`` from AB+BB+HBP+SH+SF when missing."""
        if stats.get("plate_appearances") not in (0, None):
            return
        stats["plate_appearances"] = (
            (stats.get("at_bats") or 0)
            + (stats.get("walks") or 0)
            + (stats.get("hbp") or 0)
            + (stats.get("sacrifice_hits") or 0)
            + (stats.get("sacrifice_flies") or 0)
        )

    @classmethod
    def _build_hitter_payload(cls, ctx: HitterPayloadContext) -> dict[str, Any]:
        """Build a normalized hitter record dict for downstream storage."""
        batting_order = cls._parse_batting_order(ctx.row["cells"])
        position = cls._parse_position(ctx.row["cells"])
        return {
            "player_id": ctx.p_id,
            "player_name": ctx.player_name,
            "uniform_no": ctx.uniform_no,
            "team_code": ctx.team_code,
            "team_side": ctx.team_side,
            "batting_order": batting_order,
            "position": position,
            "is_starter": batting_order is not None and batting_order <= MAX_INNINGS,
            "appearance_seq": ctx.idx,
            "stats": ctx.stats,
            "extras": ctx.extras or None,
        }

    @staticmethod
    def _disambiguate_lg_lee_byungkyu(
        results: list[dict[str, Any]],
        player_name: str,
        team_code: str | None,
        p_id: int | None,
    ) -> int | None:
        """Disambiguate LG Lee Byung-kyu (76100 vs 97109) when both appear in one game."""
        if player_name != "이병규" or team_code != "LG":
            return p_id
        assigned = {
            h.get("player_id")
            for h in results
            if h.get("player_name") == "이병규"
            and h.get("player_id") in (LG_LEE_BYUNGKYU_JR_ID, LG_LEE_BYUNGKYU_VET_ID)
        }
        if LG_LEE_BYUNGKYU_VET_ID in assigned:
            return LG_LEE_BYUNGKYU_JR_ID
        if LG_LEE_BYUNGKYU_JR_ID in assigned:
            return LG_LEE_BYUNGKYU_VET_ID
        return p_id

    async def _extract_hitters(
        self,
        ctx: BoxscoreCrawlContext,
        team_side: str,
        team_code: str | None,
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        """Extract away or home hitter rows and team totals from KBO GameCenter."""
        season_year = ctx.season_year
        roster_map = ctx.roster_map
        page = ctx.page
        selectors = (
            [GAME_DETAIL.away_hitter_primary, GAME_DETAIL.away_hitter_extra]
            if team_side == "away"
            else [GAME_DETAIL.home_hitter_primary, GAME_DETAIL.home_hitter_extra]
        )
        tables = []
        for selector in selectors:
            table_rows = await self._extract_table_rows(page, selector)
            if table_rows:
                tables.append(table_rows)

        base_rows = tables[0] if tables else []
        inning_rows = await self._extract_table_rows(
            page,
            GAME_DETAIL.away_hitter_inning if team_side == "away" else GAME_DETAIL.home_hitter_inning,
        )
        extra_rows = tables[1] if len(tables) > 1 else []
        extra_has_names = any(r.get("playerName") for r in extra_rows)
        extra_map = {row["playerName"]: row for row in extra_rows if row["playerName"]} if extra_has_names else {}

        results: list[dict[str, Any]] = []
        team_total_stats: dict[str, Any] = {}

        for idx, row in enumerate(base_rows, start=1):
            player_name = row["playerName"]
            if not player_name:
                continue
            if player_name in {"합계", "팀합계"}:
                self._populate_hitter_stats(team_total_stats, {}, row["cells"])
                continue

            player_name, uniform_no = self._parse_name_and_uniform(player_name, row.get("cells", {}))
            p_id = safe_int_or_none(row.get("playerId"))

            stats: dict[str, Any] = {}
            extras: dict[str, Any] = {}
            self._populate_hitter_stats(stats, extras, row["cells"])
            self._apply_hitter_inning_derivatives(stats, inning_rows, idx)

            position = self._parse_position(row["cells"])
            if p_id is None:
                p_id = self._resolve_hitter_id(player_name, team_code, season_year, uniform_no, position=position)

            extra_row = self._select_hitter_extra_row(
                extra_has_names=extra_has_names,
                extra_map=extra_map,
                extra_rows=extra_rows,
                player_name=player_name,
                idx=idx,
            )
            if extra_row:
                self._populate_hitter_stats(stats, extras, extra_row["cells"])

            self._backfill_hitter_plate_appearances(stats)

            if not p_id:
                p_id, uniform_no = self._resolve_from_roster_map(roster_map, player_name, uniform_no)

            p_id = self._disambiguate_lg_lee_byungkyu(results, player_name, team_code, p_id)

            payload = self._build_hitter_payload(
                HitterPayloadContext(
                    row=row,
                    idx=idx,
                    player_name=player_name,
                    p_id=p_id,
                    uniform_no=uniform_no,
                    team_code=team_code,
                    team_side=team_side,
                    stats=stats,
                    extras=extras,
                ),
            )
            results.append(payload)

        return results, team_total_stats
