"""Pure parsing helpers for the KBO all-series pitching crawler.

Everything here works on a page or a row plus the values it needs; the
crawler module owns the Playwright orchestration and injects the functions
whose patch points are part of its contract.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from playwright.sync_api import ElementHandle, Page
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import TimeoutError as PlaywrightTimeout

from src.crawlers.player_all_series_common import CRAWLER_EXCEPTIONS, resolve_season_player_id
from src.utils.playwright_retry import NAV_TIMEOUT, SEL_TIMEOUT
from src.utils.type_helpers import (
    parse_innings,
    parse_innings_to_outs,
    safe_float_or_none,
    safe_int_or_none,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from src.services.player_id_resolver import PlayerIdResolver

logger = logging.getLogger(__name__)


@dataclass
class PitcherStats:
    """PitcherStats class."""

    player_id: int
    season: int
    league: str
    level: str = "KBO1"
    source: str = "CRAWLER"
    player_name: str | None = None
    team_name: str | None = None
    team_code: str | None = None
    games: int | None = None
    games_started: int | None = None
    wins: int | None = None
    losses: int | None = None
    saves: int | None = None
    holds: int | None = None
    innings_pitched: float | None = None
    innings_outs: int | None = None
    hits_allowed: int | None = None
    runs_allowed: int | None = None
    earned_runs: int | None = None
    home_runs_allowed: int | None = None
    walks_allowed: int | None = None
    intentional_walks: int | None = None
    hit_batters: int | None = None
    strikeouts: int | None = None
    wild_pitches: int | None = None
    balks: int | None = None
    era: float | None = None
    whip: float | None = None
    fip: float | None = None
    k_per_nine: float | None = None
    bb_per_nine: float | None = None
    kbb: float | None = None
    extra_stats: dict[str, object] = field(default_factory=lambda: {"rankings": {}})

    def to_repository_payload(self) -> dict[str, Any]:
        """타자 크롤러 방식의 단순 데이터 구조."""
        data: dict[str, Any] = {
            "player_id": self.player_id,
            "player_name": self.player_name,
            "season": self.season,
            "league": self.league,
            "level": self.level,
            "source": self.source,
            "team_code": self.team_code,
            # 투수 기본 스탯
            "games": self.games,
            "games_started": self.games_started,
            "wins": self.wins,
            "losses": self.losses,
            "saves": self.saves,
            "holds": self.holds,
            "innings_pitched": self.innings_pitched,  # 타자처럼 단순 필드명
            "innings_outs": self.innings_outs,
            "hits_allowed": self.hits_allowed,
            "runs_allowed": self.runs_allowed,
            "earned_runs": self.earned_runs,
            "home_runs_allowed": self.home_runs_allowed,
            "walks_allowed": self.walks_allowed,
            "intentional_walks": self.intentional_walks,
            "hit_batters": self.hit_batters,
            "strikeouts": self.strikeouts,
            "wild_pitches": self.wild_pitches,
            "balks": self.balks,
            "era": self.era,
            "whip": self.whip,
            "fip": self.fip,
            "k_per_nine": self.k_per_nine,
            "bb_per_nine": self.bb_per_nine,
            "kbb": self.kbb,
            "extra_stats": self.extra_stats,
        }
        # innings_outs를 extra_stats에 따로 저장
        if self.innings_outs is not None:
            data.setdefault("extra_stats", {})
            if isinstance(data["extra_stats"], dict):
                data["extra_stats"]["innings_outs"] = self.innings_outs
        return data


@dataclass
class Basic2PageContext:
    """Basic2PageContext class."""

    page: Page
    season: int
    league: str
    pitchers: dict[int | tuple[int, str | None], PitcherStats]
    sort_key: str
    max_players: int | None = None
    resolver: PlayerIdResolver | None = None


def normalize_header(text: str) -> str:
    """Normalize header.

    Args:
        text: Text.
        text: Text.

    Returns:
        String result.

    """
    if text is None:
        return ""
    cleaned = text.replace("\xa0", " ").strip()
    if "\n" in cleaned:
        cleaned = cleaned.split("\n")[0].strip()
    parts = cleaned.split()
    if len(parts) > 1:
        cleaned = parts[0]
    return cleaned


def extract_player_id(href: str | None) -> int | None:
    """Extract player id.

    Args:
        href: Href.
        href: Href.

    Returns:
        The result of the operation.

    """
    if not href:
        return None
    match = re.search(r"playerId=(\d+)", href)
    return int(match.group(1)) if match else None


def _get_and_validate_basic1_headers(page: Page) -> dict[str, int] | None:
    try:
        page.wait_for_selector("table.tData01", timeout=SEL_TIMEOUT)
    except PlaywrightError, PlaywrightTimeout:
        logger.warning("기록 테이블을 찾을 수 없습니다. (타임아웃)")
        return None

    page.wait_for_timeout(2000)

    headers = page.evaluate("""
        () => {
            const table = document.querySelector('table.tData01');
            if (!table) return [];
            const ths = table.querySelectorAll('thead th');
            return Array.from(ths).map(th => th.textContent.trim());
        }
    """)
    headers = [normalize_header(h) for h in headers]
    header_index = {name: idx for idx, name in enumerate(headers)}

    core_headers = ["선수명", "팀명", "IP", "G", "ERA"]
    missing_core = [h for h in core_headers if h not in header_index]
    if missing_core:
        logger.warning("   ⚠️  Basic1 테이블 헤더에 필수 컬럼이 없습니다: %s", ", ".join(missing_core))
        headers = page.evaluate("""
            () => Array.from(document.querySelectorAll('table.tData01 thead th')).map(th => th.textContent.trim())
        """)
        headers = [normalize_header(h) for h in headers]
        header_index = {name: idx for idx, name in enumerate(headers)}
        if any(h not in header_index for h in core_headers):
            return None

    return header_index


def _apply_basic1_counting_stats(stats: PitcherStats, raw: dict[str, str]) -> None:
    stats.games = safe_int_or_none(raw.get("G")) if "G" in raw else stats.games
    stats.games_started = (
        safe_int_or_none(raw.get("GS") or raw.get("선발")) if "GS" in raw or "선발" in raw else stats.games_started
    )
    stats.wins = safe_int_or_none(raw.get("W")) if "W" in raw else stats.wins
    stats.losses = safe_int_or_none(raw.get("L")) if "L" in raw else stats.losses
    stats.saves = safe_int_or_none(raw.get("SV")) if "SV" in raw else stats.saves
    stats.holds = safe_int_or_none(raw.get("HLD")) if "HLD" in raw else stats.holds

    if "IP" in raw:
        stats.innings_pitched = parse_innings(raw.get("IP"))
        stats.innings_outs = parse_innings_to_outs(raw.get("IP"))

    stats.hits_allowed = safe_int_or_none(raw.get("H")) if "H" in raw else stats.hits_allowed
    stats.home_runs_allowed = safe_int_or_none(raw.get("HR")) if "HR" in raw else stats.home_runs_allowed
    stats.walks_allowed = safe_int_or_none(raw.get("BB")) if "BB" in raw else stats.walks_allowed
    stats.hit_batters = safe_int_or_none(raw.get("HBP")) if "HBP" in raw else stats.hit_batters
    stats.strikeouts = safe_int_or_none(raw.get("SO")) if "SO" in raw else stats.strikeouts
    stats.runs_allowed = safe_int_or_none(raw.get("R")) if "R" in raw else stats.runs_allowed
    stats.earned_runs = safe_int_or_none(raw.get("ER")) if "ER" in raw else stats.earned_runs
    stats.era = safe_float_or_none(raw.get("ERA")) if "ERA" in raw else stats.era
    stats.whip = safe_float_or_none(raw.get("WHIP")) if "WHIP" in raw else stats.whip


def _apply_basic1_extra_stats(stats: PitcherStats, raw: dict[str, str]) -> None:
    def get_val(key: str) -> str | None:
        return raw.get(key)

    if "metrics" not in stats.extra_stats:
        stats.extra_stats["metrics"] = {}
    metrics: dict[str, Any] = stats.extra_stats["metrics"]  # type: ignore[assignment]
    for header, key in [("CG", "complete_games"), ("SHO", "shutouts"), ("TBF", "tbf")]:
        if header in raw:
            val = safe_int_or_none(get_val(header))
            if val is not None:
                metrics[key] = val

    rank_value = safe_int_or_none(get_val("순위")) if "순위" in raw else None
    win_pct = safe_float_or_none(get_val("WPCT")) if "WPCT" in raw else None

    if "rankings" not in stats.extra_stats:
        stats.extra_stats["rankings"] = {}
    rankings: dict[str, Any] = stats.extra_stats["rankings"]  # type: ignore[assignment]
    rankings["basic1"] = rank_value
    if stats.era is not None:
        metrics["era"] = stats.era
    if win_pct is not None:
        metrics["win_pct"] = win_pct


def _map_pitcher_basic1_stats(  # noqa: PLR0913
    row: dict,
    season: int,
    league: str,
    pitchers: dict[int | tuple[int, str | None], PitcherStats],
    max_players: int | None,
    *,
    preserve_team_splits: bool = False,
    resolver: PlayerIdResolver | None = None,
    resolve_team_code_fn: Callable[[str, int], str | None],
) -> bool:
    player_name = row["player_name"]
    team_name = row["team_name"]
    raw = row["raw"]

    team_code = resolve_team_code_fn(team_name, season) or team_name
    player_id = resolve_season_player_id(resolver, row["player_id"], player_name, team_code, season, is_pitcher=True)
    if max_players and player_id not in pitchers and len(pitchers) >= max_players:
        return False

    key: int | tuple[int, str | None] = (player_id, team_code) if preserve_team_splits else player_id

    stats = pitchers.get(key)
    if not stats:
        stats = PitcherStats(player_id=player_id, season=season, league=league)
        pitchers[key] = stats

    stats.player_name = player_name
    stats.team_name = team_name
    stats.team_code = team_code

    _apply_basic1_counting_stats(stats, raw)
    _apply_basic1_extra_stats(stats, raw)

    return True


def parse_basic1_page(  # noqa: PLR0913
    page: Page,
    season: int,
    league: str,
    pitchers: dict[int | tuple[int, str | None], PitcherStats],
    max_players: int | None = None,
    *,
    preserve_team_splits: bool = False,
    resolver: PlayerIdResolver | None = None,
    get_team_mapping_for_year_fn: Callable[[int], object],
    resolve_team_code_fn: Callable[[str, int], str | None],
) -> int:
    """Parse basic1 page.

    Args:
        page: Page.
        season: Season year.
        league: League.
        pitchers: Pitchers.
        max_players: Max Players.
        preserve_team_splits: Preserve Team Splits.
        resolver: Optional PlayerIdResolver for canonical ids.
        get_team_mapping_for_year_fn: Loader for the season team mapping.
        resolve_team_code_fn: Resolves a team name to its season code.
        page: Page.
        season: Season year.
        league: League.
        pitchers: Pitchers.
        max_players: Max Players.

    Returns:
        Integer result.

    """
    header_index = _get_and_validate_basic1_headers(page)

    if not header_index:
        return 0

    extraction_script = """
    () => {
        const rows = document.querySelectorAll('table.tData01 tbody tr');
        if (rows.length === 0) return [];

        const headers = Array.from(document.querySelectorAll('table.tData01 thead th')).map(
            th => th.textContent.trim()
        );
        const headerIndex = {};
        headers.forEach((h, i) => headerIndex[h] = i);

        const results = [];

        rows.forEach(row => {
            const cells = Array.from(row.querySelectorAll('td'));
            if (cells.length < headers.length) return;

            // Player Info (Assuming "선수명" is present)
            let nameIndex = headerIndex["선수명"];
            if (nameIndex === undefined) return;

            const nameCell = cells[nameIndex];
            const link = nameCell.querySelector('a');
            if (!link) return; // Should have link

            const href = link.getAttribute('href');
            const idMatch = href.match(/playerId=(\\d+)/);
            if (!idMatch) return;

            const player_id = parseInt(idMatch[1]);
            const player_name = link.textContent.trim();
            const team_name = cells[headerIndex["팀명"]].textContent.trim();

            // Extract raw text for mapping in Python
            const raw = {};
            for (const [key, idx] of Object.entries(headerIndex)) {
                raw[key] = cells[idx].textContent.trim();
            }

            results.push({ player_id, player_name, team_name, raw });
        });
        return results;
    }
    """

    try:
        extracted_rows = page.evaluate(extraction_script)
        get_team_mapping_for_year_fn(season)
        processed = 0

        for row in extracted_rows:
            if _map_pitcher_basic1_stats(
                row,
                season,
                league,
                pitchers,
                max_players,
                preserve_team_splits=preserve_team_splits,
                resolver=resolver,
                resolve_team_code_fn=resolve_team_code_fn,
            ):
                processed += 1

    except CRAWLER_EXCEPTIONS:
        logger.exception("❌ Basic1 파싱 오류 (JS)")
        return 0
    else:
        return processed


def _extract_basic2_row_info(
    row: ElementHandle | dict,
    header_index: dict[str, int],
    *,
    use_fast: bool,
) -> tuple[int | None, Callable[[int], str | None]] | None:
    if use_fast:
        cells = row.get("cells") or []  # type: ignore[union-attr]
        if len(cells) < len(header_index):
            return None
        link_href = row.get("linkHref")  # type: ignore[union-attr]
        player_id = extract_player_id(link_href)
        if not player_id:
            return None

        def cell_text_fast(idx: int) -> str | None:
            """Handle the cell text fast operation.

            Args:
                idx: Idx.
                idx: Idx.

            Returns:
                The result of the operation.

            """
            return cells[idx] if len(cells) > idx else None

        return player_id, cell_text_fast

    cells = row.query_selector_all("td")  # type: ignore[union-attr]
    if len(cells) < len(header_index):
        return None
    link = cells[header_index["선수명"]].query_selector("a")
    player_id = extract_player_id(link.get_attribute("href") if link else None)
    if not player_id:
        return None

    def cell_text_slow(idx: int) -> str | None:
        """Handle the cell text slow operation.

        Args:
            idx: Idx.
            idx: Idx.

        Returns:
            The result of the operation.

        """
        return cells[idx].text_content() if len(cells) > idx else None

    return player_id, cell_text_slow


def _update_pitcher_basic2_stats(
    stats: PitcherStats,
    header_index: dict[str, int],
    cell_text_fn: Callable[[int], str | None],
    sort_key: str,
) -> None:
    metrics = stats.extra_stats.setdefault("metrics", {})

    metric_mapping = {
        "CG": ("complete_games", safe_int_or_none),
        "SHO": ("shutouts", safe_int_or_none),
        "QS": ("quality_starts", safe_int_or_none),
        "BSV": ("blown_saves", safe_int_or_none),
        "TBF": ("tbf", safe_int_or_none),
        "NP": ("np", safe_int_or_none),
        "AVG": ("avg_against", safe_float_or_none),
        "2B": ("doubles_allowed", safe_int_or_none),
        "3B": ("triples_allowed", safe_int_or_none),
        "SAC": ("sacrifices_allowed", safe_int_or_none),
        "SF": ("sacrifice_flies_allowed", safe_int_or_none),
    }

    for header_name, (key, caster) in metric_mapping.items():
        if header_name in header_index:
            value = caster(cell_text_fn(header_index[header_name]))
            if value is not None:
                metrics[key] = value  # type: ignore[index]

    single_mapping = {
        "IBB": "intentional_walks",
        "WP": "wild_pitches",
        "BK": "balks",
    }

    for header_name, field_name in single_mapping.items():
        if header_name in header_index:
            val = safe_int_or_none(cell_text_fn(header_index[header_name]))
            if val is not None:
                setattr(stats, field_name, val)

    rank_val = safe_int_or_none(cell_text_fn(header_index.get("순위", 0))) if "순위" in header_index else None
    if rank_val is not None:
        if "rankings" not in stats.extra_stats:
            stats.extra_stats["rankings"] = {}
        rankings = stats.extra_stats["rankings"]
        rankings[sort_key] = rank_val  # type: ignore[index]


def _basic2_targets(
    pitchers: dict[int | tuple[int, str | None], PitcherStats],
) -> dict[int, PitcherStats]:
    """Resolve which collected row a league-wide basic2 total may enrich.

    The basic2 page is collected without a team filter, so it holds **one
    season total per player**. A ``by_team`` sweep instead keeps one row per
    ``(player_id, team_code)``, and for a pitcher traded mid-season each of
    those rows holds only that team's share. Writing the league total onto
    one split row states a number the row never had, so players with more
    than one collected row are excluded rather than guessed at -- the same
    cardinality rule batting applies in ``_merge_basic2_data``.

    Returns:
        ``player_id`` -> the player's only collected row, for unambiguous players.

    """
    targets: dict[int, PitcherStats] = {}
    split: set[int] = set()
    for key, stats in pitchers.items():
        player_id = key[0] if isinstance(key, tuple) else key
        if player_id in split:
            continue
        if player_id in targets:
            split.add(player_id)
            del targets[player_id]
            continue
        targets[player_id] = stats
    return targets


def parse_basic2_page(
    ctx: Basic2PageContext,
    *,
    retry_wait_for_selector_fn: Callable[..., bool],
    get_team_mapping_for_year_fn: Callable[[int], object],
    extract_rows_fast_fn: Callable[..., list | None],
    resolve_team_code_fn: Callable[[str, int], str | None],
) -> int:
    """Parse basic2 page.

    Args:
        ctx: Ctx.
        retry_wait_for_selector_fn: Waiter for the table header selector.
        get_team_mapping_for_year_fn: Loader for the season team mapping.
        extract_rows_fast_fn: Fast row extractor for the table.
        resolve_team_code_fn: Resolves a team name to its season code.

    Returns:
        Integer result.

    """
    if not retry_wait_for_selector_fn(ctx.page, "table.tData01 thead th", timeout=NAV_TIMEOUT):
        logger.warning("⚠️  Basic2 테이블 헤더 파싱 실패 (타임아웃)")
        return 0

    headers = [
        normalize_header(th.text_content() or "") for th in ctx.page.query_selector_all("table.tData01 thead th")
    ]
    header_index = {name: idx for idx, name in enumerate(headers)}
    get_team_mapping_for_year_fn(ctx.season)
    use_fast = os.getenv("KBO_FAST_PARSE", "1") != "0"

    if "선수명" not in header_index or "팀명" not in header_index:
        logger.warning("⚠️  Basic2 테이블 헤더 파싱 실패")
        return 0

    rows_data = extract_rows_fast_fn(ctx.page, selector="table.tData01", link_query="a") if use_fast else None
    rows = rows_data if rows_data is not None else ctx.page.query_selector_all("table.tData01 tbody tr")
    processed = 0
    # Collected keys may be (player_id, team_code) tuples in by_team mode, so a
    # plain int lookup always misses. Resolve unambiguous players once per page
    # instead of writing the league total onto a team-split row.
    targets = _basic2_targets(ctx.pitchers)

    for row in rows:
        res = _extract_basic2_row_info(row, header_index, use_fast=rows_data is not None)
        if not res:
            continue

        player_id, cell_text_fn = res
        if player_id is None:
            continue

        if ctx.resolver is not None:
            name_idx = header_index.get("선수명")
            team_idx = header_index.get("팀명")
            resolved_name = (cell_text_fn(name_idx) or "").strip() if name_idx is not None else ""
            resolved_team_name = (cell_text_fn(team_idx) or "").strip() if team_idx is not None else ""
            resolved_team_code = resolve_team_code_fn(resolved_team_name, ctx.season) or resolved_team_name
            player_id = resolve_season_player_id(
                ctx.resolver, player_id, resolved_name, resolved_team_code, ctx.season, is_pitcher=True
            )

        if ctx.max_players and player_id not in targets and len(ctx.pitchers) >= ctx.max_players:
            continue

        stats = targets.get(player_id)
        if not stats:
            continue

        _update_pitcher_basic2_stats(stats, header_index, cell_text_fn, ctx.sort_key)
        processed += 1

    return processed
