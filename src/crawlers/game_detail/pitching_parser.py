"""Pitcher table parsing, decision normalization, and player resolution helpers."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from src.crawlers.game_detail.models import (
    PARK_JUNYOUNG_ERA_THRESHOLD,
    PARK_JUNYOUNG_RESOLUTION_ROW_THRESHOLD,
    PARK_JUNYOUNG_SPECIAL_SEASON,
    PITCHER_FLOAT_KEYS,
    PITCHER_HEADER_MAP,
    BoxscoreCrawlContext,
    PitcherPayloadContext,
    PitcherResolutionContext,
    PlayerIdResolver,
)
from src.crawlers.selectors import GAME_DETAIL
from src.utils.type_helpers import parse_innings_to_outs, safe_int_or_none

if TYPE_CHECKING:
    from playwright.async_api import Page

logger = logging.getLogger(__name__)


class PitchingParserMixin:
    """Mixin handling KBO GameCenter pitcher boxscore extraction and parsing."""

    resolver: PlayerIdResolver | None

    if TYPE_CHECKING:

        async def _extract_table_rows(self, page: Page, selector: str) -> list[dict[str, Any]]: ...

        @staticmethod
        def _parse_name_and_uniform(player_name: str, cells: dict[str, Any]) -> tuple[str, str | None]: ...

        @staticmethod
        def _resolve_from_roster_map(
            roster_map: dict[str, list[dict[str, Any]]] | None,
            player_name: str,
            uniform_no: str | None,
        ) -> tuple[int | None, str | None]: ...

    @staticmethod
    def _populate_pitcher_stats(stats: dict[str, Any], extras: dict[str, Any], cells: dict[str, str]) -> None:
        """Populate typed pitching stat fields and preserve unmapped cells in ``extras``."""
        for header, value in cells.items():
            key = PITCHER_HEADER_MAP.get(header)
            if not key:
                extras.setdefault(header, value)
                continue
            if value in ("", "-", None):
                continue
            if key in PITCHER_FLOAT_KEYS:
                try:
                    stats[key] = float(value)
                except ValueError:
                    continue
            elif key == "innings":
                stats["innings_outs"] = parse_innings_to_outs(value)
            else:
                stats[key] = safe_int_or_none(value)

    @staticmethod
    def _parse_decision(text: str | None) -> str | None:
        """Normalize Korean/English pitcher decision labels into W/L/S/H."""
        if not text:
            return None
        cleaned = text.strip()
        result = None
        if "승" in cleaned:
            result = "W"
        elif "패" in cleaned:
            result = "L"
        elif "세" in cleaned:
            result = "S"
        elif "홀드" in cleaned or "H" in cleaned:
            result = "H"
        return result if result in ("W", "L", "S", "H") else None

    @staticmethod
    def _resolve_hanwha_park_junyoung(row: dict[str, Any], rows: list[dict[str, Any]], idx: int) -> int:
        """Disambiguate the two 2026 Hanwha pitchers named Park Jun-young."""
        matching_rows = [candidate for candidate in rows if candidate.get("playerName") == "박준영"]
        if len(matching_rows) > 1:
            try:
                rel_idx = [candidate["playerName"] for candidate in rows].index("박준영")
            except ValueError:
                return 56709 if idx > PARK_JUNYOUNG_RESOLUTION_ROW_THRESHOLD else 52731
            else:
                return 52731 if idx == rel_idx + 1 else 56709

        era_val = 5.0
        try:
            era_str = row["cells"].get("평균자책점") or row["cells"].get("ERA")
            if era_str:
                era_val = float(era_str)
        except ValueError:
            pass
        return 56709 if era_val < PARK_JUNYOUNG_ERA_THRESHOLD else 52731

    def _resolve_pitcher_from_resolver(self, ctx: PitcherResolutionContext) -> int | None:
        """Resolve a pitcher's ID using special-case disambiguation or the resolver."""
        if not (self.resolver and ctx.team_code and ctx.season_year):
            return None
        if ctx.player_name == "박준영" and ctx.team_code == "HH" and ctx.season_year == PARK_JUNYOUNG_SPECIAL_SEASON:
            return self._resolve_hanwha_park_junyoung(ctx.row, ctx.rows, ctx.idx)
        return self.resolver.resolve_id(
            ctx.player_name,
            ctx.team_code,
            ctx.season_year,
            uniform_no=ctx.uniform_no,
            is_pitcher=True,
        )

    async def _search_and_register_pitcher(self, player_name: str, team_code: str | None) -> int | None:
        """Search KBO for an unknown pitcher when resolver auto-registration is enabled."""
        if not self.resolver:
            return None
        can_register_from_search = not getattr(self.resolver, "strict_game_resolution", False) and getattr(
            self.resolver,
            "allow_auto_register",
            True,
        )
        if not can_register_from_search:
            return None

        logger.info("🔍 Unknown player '%s' (%s) found. Searching KBO...", player_name, team_code)
        from src.crawlers.player_search_crawler import PlayerSearchCrawler

        search_crawler = PlayerSearchCrawler()
        new_profiles = await search_crawler.search_player(player_name)
        for profile in new_profiles:
            if profile.get("name") != player_name:
                continue
            p_id = int(profile["player_id"])
            from src.repositories.player_basic_repository import save_player_basic

            save_player_basic(profile)
            logger.info("✅ Registered new player: %s (%s)", player_name, p_id)
            return p_id
        return None

    async def _resolve_pitcher_id(self, ctx: PitcherResolutionContext) -> int | None:
        """Resolve pitcher ID via resolver first, then optional search fallback."""
        p_id = self._resolve_pitcher_from_resolver(ctx)
        if p_id is None:
            p_id = await self._search_and_register_pitcher(ctx.player_name, ctx.team_code)
        if p_id:
            logger.info("   [RESOLVED] %s (%s) -> %s", ctx.player_name, ctx.team_code, p_id)
        return p_id

    @classmethod
    def _build_pitcher_payload(cls, ctx: PitcherPayloadContext) -> dict[str, Any]:
        """Build a normalized pitcher record dict for downstream storage."""
        stats: dict[str, Any] = {}
        extras: dict[str, Any] = {}
        cls._populate_pitcher_stats(stats, extras, ctx.row["cells"])

        innings_text = ctx.row["cells"].get("이닝") or ctx.row["cells"].get("IP")
        innings_outs = parse_innings_to_outs(innings_text)

        result_text = ctx.row["cells"].get("결과") or ctx.row["cells"].get("결")
        decision = cls._parse_decision(result_text)
        if decision:
            stats["decision"] = decision

        return {
            "player_id": ctx.p_id,
            "player_name": ctx.player_name,
            "uniform_no": ctx.uniform_no,
            "team_code": ctx.team_code,
            "team_side": ctx.team_side,
            "is_starting": ctx.idx == 1,
            "appearance_seq": ctx.idx,
            "stats": {**stats, "innings_outs": innings_outs},
            "extras": extras or None,
        }

    async def _extract_pitchers(
        self,
        ctx: BoxscoreCrawlContext,
        team_side: str,
        team_code: str | None,
    ) -> list[dict[str, Any]]:
        """Extract away or home pitcher rows from KBO GameCenter."""
        page = ctx.page
        season_year = ctx.season_year
        roster_map = ctx.roster_map
        selectors = (
            [
                GAME_DETAIL.away_pitcher_primary,
                GAME_DETAIL.away_pitcher_alt,
                GAME_DETAIL.away_pitcher_alt2,
            ]
            if team_side == "away"
            else [
                GAME_DETAIL.home_pitcher_primary,
                GAME_DETAIL.home_pitcher_alt,
                GAME_DETAIL.home_pitcher_alt2,
            ]
        )
        rows = []
        for selector in selectors:
            table_rows = await self._extract_table_rows(page, selector)
            if table_rows:
                rows = table_rows
                break

        results: list[dict[str, Any]] = []
        for idx, row in enumerate(rows, start=1):
            player_name = row["playerName"]
            if not player_name or player_name in {"합계", "팀합계"}:
                continue

            player_name, uniform_no = self._parse_name_and_uniform(player_name, row.get("cells", {}))
            p_id = safe_int_or_none(row.get("playerId"))

            if p_id is None:
                p_id = await self._resolve_pitcher_id(
                    PitcherResolutionContext(
                        row=row,
                        rows=rows,
                        idx=idx,
                        player_name=player_name,
                        team_code=team_code,
                        season_year=season_year,
                        uniform_no=uniform_no,
                    ),
                )

            if not p_id:
                p_id, uniform_no = self._resolve_from_roster_map(roster_map, player_name, uniform_no)

            payload = self._build_pitcher_payload(
                PitcherPayloadContext(
                    row=row,
                    idx=idx,
                    player_name=player_name,
                    p_id=p_id,
                    uniform_no=uniform_no,
                    team_code=team_code,
                    team_side=team_side,
                ),
            )
            results.append(payload)

        return results
