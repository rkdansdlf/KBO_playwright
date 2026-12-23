"""Parsing models, series mapping, and table parsers for KBO all-series batting crawler."""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from src.constants import KST
from src.crawlers.player_all_series_common import CRAWLER_EXCEPTIONS, resolve_season_player_id

if TYPE_CHECKING:
    from collections.abc import Callable

    from playwright.sync_api import ElementHandle, Page

    from src.services.player_id_resolver import PlayerIdResolver

logger = logging.getLogger(__name__)

MIN_BATTING_TABLE_CELLS = 10
MIN_LEGACY_ROW_CELLS = 5
PLAYER_NAME_CELL_INDEX = 1
TEAM_NAME_CELL_INDEX = 2
DEBUG_ROW_LIMIT = 3

#: Fields that identify a row rather than measure it. A later page restating
#: these is the same player, so a differing value there is a disagreement to
#: resolve elsewhere, not a reading to replace.
_BATTING_IDENTITY_FIELDS = frozenset(
    {
        "player_id",
        "player_name",
        "team_code",
        "season",
        "league",
        "level",
        "source",
    },
)


@dataclass
class BattingRowData:
    """BattingRowData class."""

    cells: list[str]
    player_id: int
    player_name: str
    team_code: str
    series_key: str
    is_basic2: bool
    year: int | None = None
    resolver: PlayerIdResolver | None = None


@dataclass
class LegacyRowContext:
    """LegacyRowContext class."""

    row_idx: int
    row: ElementHandle
    current_header: str
    description: str
    year: int
    team_mapping: dict[str, str]


def get_series_mapping() -> dict[str, dict[str, str]]:
    """시리즈 이름과 선택 값 매핑 (실제 페이지에서 확인된 값)."""
    return {
        "regular": {"name": "KBO 정규시즌", "value": "0", "league": "REGULAR"},
        "exhibition": {"name": "KBO 시범경기", "value": "1", "league": "EXHIBITION"},
        "wildcard": {"name": "KBO 와일드카드", "value": "4", "league": "WILDCARD"},
        "semi_playoff": {"name": "KBO 준플레이오프", "value": "3", "league": "SEMI_PLAYOFF"},
        "playoff": {"name": "KBO 플레이오프", "value": "5", "league": "PLAYOFF"},
        "korean_series": {"name": "KBO 한국시리즈", "value": "7", "league": "KOREAN_SERIES"},
    }


def safe_parse_number(value_str: str | None, data_type: type, *, _allow_zero: bool = True) -> int | float | None:
    """안전하게 숫자를 파싱하는 함수."""
    if not value_str:
        return None

    value_str = value_str.strip()
    if not value_str or value_str in ["-", "N/A", ""]:
        return None

    try:
        return data_type(value_str)
    except ValueError, TypeError:
        return None


def _extract_player_id_from_href(href: str | None) -> int | None:
    if not href:
        return None
    match = re.search(r"playerId=(\d+)", href)
    return int(match.group(1)) if match else None


def _is_basic2_headers(headers: list[str]) -> bool:
    basic2_indicators = ["BB", "볼넷", "IBB", "HBP", "SLG", "OBP", "OPS"]
    combined = "".join(headers)
    return any(indicator in combined for indicator in basic2_indicators)


def _build_batting_data(ctx: BattingRowData) -> dict[str, Any]:
    year = ctx.year or datetime.now(KST).year
    player_id = resolve_season_player_id(
        ctx.resolver, ctx.player_id, ctx.player_name, ctx.team_code, year, is_pitcher=False
    )
    series_map = get_series_mapping()
    league_name = series_map.get(ctx.series_key, {}).get("league", "REGULAR")

    def cell(idx: int) -> str | None:
        """Handle the cell operation.

        Args:
            idx: Idx.

        Returns:
            The result of the operation.

        """
        return ctx.cells[idx] if len(ctx.cells) > idx else None

    if ctx.series_key == "regular":
        if ctx.is_basic2:
            return {
                "player_id": player_id,
                "player_name": ctx.player_name,
                "team_code": ctx.team_code,
                "season": year,
                "league": league_name,
                "avg": safe_parse_number(cell(3), float),
                "walks": safe_parse_number(cell(4), int),
                "intentional_walks": safe_parse_number(cell(5), int),
                "hbp": safe_parse_number(cell(6), int),
                "strikeouts": safe_parse_number(cell(7), int),
                "gdp": safe_parse_number(cell(8), int),
                "slg": safe_parse_number(cell(9), float),
                "obp": safe_parse_number(cell(10), float),
                "ops": safe_parse_number(cell(11), float),
                "extra_stats": {
                    "multi_hits": safe_parse_number(cell(12), int),
                    "risp_avg": safe_parse_number(cell(13), float),
                    "pinch_hit_avg": safe_parse_number(cell(14), float),
                },
            }
        return {
            "player_id": player_id,
            "player_name": ctx.player_name,
            "team_code": ctx.team_code,
            "season": year,
            "league": league_name,
            "avg": safe_parse_number(cell(3), float),
            "games": safe_parse_number(cell(4), int),
            "plate_appearances": safe_parse_number(cell(5), int),
            "at_bats": safe_parse_number(cell(6), int),
            "runs": safe_parse_number(cell(7), int),
            "hits": safe_parse_number(cell(8), int),
            "doubles": safe_parse_number(cell(9), int),
            "triples": safe_parse_number(cell(10), int),
            "home_runs": safe_parse_number(cell(11), int),
            "total_bases": safe_parse_number(cell(12), int),
            "rbi": safe_parse_number(cell(13), int),
            "sacrifice_hits": safe_parse_number(cell(14), int),
            "sacrifice_flies": safe_parse_number(cell(15), int),
        }

    return {
        "player_id": player_id,
        "player_name": ctx.player_name,
        "team_code": ctx.team_code,
        "season": year,
        "league": league_name,
        "avg": safe_parse_number(cell(3), float),
        "games": safe_parse_number(cell(4), int),
        "plate_appearances": safe_parse_number(cell(5), int),
        "at_bats": safe_parse_number(cell(6), int),
        "hits": safe_parse_number(cell(7), int),
        "doubles": safe_parse_number(cell(8), int),
        "triples": safe_parse_number(cell(9), int),
        "home_runs": safe_parse_number(cell(10), int),
        "rbi": safe_parse_number(cell(11), int),
        "stolen_bases": safe_parse_number(cell(12), int),
        "caught_stealing": safe_parse_number(cell(13), int),
        "walks": safe_parse_number(cell(14), int),
        "hbp": safe_parse_number(cell(15), int),
        "strikeouts": safe_parse_number(cell(16), int),
        "gdp": safe_parse_number(cell(17), int),
        "extra_stats": {"errors": safe_parse_number(cell(18), int)},
    }


def _parse_batting_stats_table_fast(  # noqa: PLR0913
    page: Page,
    series_key: str,
    year: int | None = None,
    *,
    resolver: PlayerIdResolver | None = None,
    get_team_mapping_for_year_fn: Callable[[int], Any],
    resolve_team_code_fn: Callable[[str, int], str | None],
) -> list[dict]:
    """Parse batting table using JS extraction for reduced RPC."""
    year = year or datetime.now(KST).year

    get_team_mapping_for_year_fn(year)

    extraction_script = r"""
    () => {
        const table = document.querySelector('table.tData01.tt');
        if (!table) return null;
        const rows = table.querySelectorAll('tbody tr');
        if (rows.length === 0) return null;

        const headers = Array.from(document.querySelectorAll('table thead th')).map(th => th.textContent.trim());
        const basic2_indicators = ['BB', '볼넷', 'IBB', 'HBP', 'SLG', 'OBP', 'OPS'];
        const is_basic2 = basic2_indicators.some(ind => headers.join('').includes(ind));

        const results = [];
        rows.forEach(row => {
            const cells = Array.from(row.querySelectorAll('td'));
            if (cells.length < 10) return;

            const nameLink = cells[1].querySelector('a');
            if (!nameLink) return;

            const playerName = nameLink.textContent.trim();
            const href = nameLink.getAttribute('href');
            const idMatch = href ? href.match(/playerId=(\d+)/) : null;
            if (!idMatch) return;
            const playerId = parseInt(idMatch[1], 10);

            const teamName = cells[2].textContent.trim();
            results.push({
                player_id: playerId,
                player_name: playerName,
                team_name: teamName,
                raw_cells: cells.map(c => c.textContent.trim()),
            });
        });
        return { is_basic2, results };
    }
    """

    try:
        js_result = page.evaluate(extraction_script)
        if not js_result or not isinstance(js_result, dict) or not js_result.get("results"):
            return []

        extracted_rows = js_result["results"]
        is_basic2 = js_result.get("is_basic2", False)

        players_data = []
        for row in extracted_rows:
            player_id = row["player_id"]
            player_name = row["player_name"]
            team_name = row["team_name"]
            cells = row["raw_cells"]

            team_code = resolve_team_code_fn(team_name, year) or team_name

            batting_data = _build_batting_data(
                BattingRowData(
                    cells=cells,
                    player_id=player_id,
                    player_name=player_name,
                    team_code=team_code,
                    series_key=series_key,
                    is_basic2=is_basic2,
                    year=year,
                    resolver=resolver,
                ),
            )
            players_data.append(batting_data)

    except CRAWLER_EXCEPTIONS:
        logger.exception("❌ 테이블 파싱 오류 (JS)")
        return []
    else:
        return players_data


def _parse_batting_stats_table_legacy(  # noqa: PLR0913
    page: Page,
    series_key: str,
    year: int | None = None,
    *,
    resolver: PlayerIdResolver | None = None,
    get_team_mapping_for_year_fn: Callable[[int], Any],
    resolve_team_code_fn: Callable[[str, int], str | None],
) -> list[dict]:
    year = year or datetime.now(KST).year
    get_team_mapping_for_year_fn(year)
    try:
        table = page.query_selector("table")
        if not table:
            return []

        thead = table.query_selector("thead")
        headers = []
        if thead:
            header_cells = thead.query_selector_all("th")
            headers = [(cell.text_content() or "").strip() for cell in header_cells]
        is_basic2 = _is_basic2_headers(headers) if headers else False

        tbody = table.query_selector("tbody")
        rows = tbody.query_selector_all("tr") if tbody else table.query_selector_all("tr")
        if not rows:
            return []

        players_data = []
        for row in rows:
            cell_nodes = row.query_selector_all("td")
            if len(cell_nodes) < MIN_BATTING_TABLE_CELLS:
                continue

            cells = [(cell.text_content() or "").strip() for cell in cell_nodes]
            name_link = cell_nodes[PLAYER_NAME_CELL_INDEX].query_selector("a")
            href = name_link.get_attribute("href") if name_link else None
            player_id = _extract_player_id_from_href(href)
            if not player_id:
                continue

            player_name = (
                (name_link.text_content() or "").strip()
                if name_link
                else (cells[PLAYER_NAME_CELL_INDEX] if len(cells) > PLAYER_NAME_CELL_INDEX else "")
            )
            team_name = cells[TEAM_NAME_CELL_INDEX] if len(cells) > TEAM_NAME_CELL_INDEX else ""
            team_code = resolve_team_code_fn(team_name, year) or team_name

            batting_data = _build_batting_data(
                BattingRowData(
                    cells=cells,
                    player_id=player_id,
                    player_name=player_name,
                    team_code=team_code,
                    series_key=series_key,
                    is_basic2=is_basic2,
                    year=year,
                    resolver=resolver,
                ),
            )
            players_data.append(batting_data)

    except CRAWLER_EXCEPTIONS:
        logger.exception("❌ 테이블 파싱 오류 (Legacy)")
        return []
    else:
        return players_data


def parse_batting_stats_table(  # noqa: PLR0913
    page: Page,
    series_key: str,
    year: int | None = None,
    *,
    use_fast: bool | None = None,
    resolver: PlayerIdResolver | None = None,
    get_team_mapping_for_year_fn: Callable[[int], Any],
    resolve_team_code_fn: Callable[[str, int], str | None],
) -> list[dict]:
    """Parse batting stats table."""
    year = year or datetime.now(KST).year

    if use_fast is None:
        use_fast = os.getenv("KBO_FAST_PARSE", "1") != "0"
    if use_fast:
        return _parse_batting_stats_table_fast(
            page,
            series_key,
            year,
            resolver=resolver,
            get_team_mapping_for_year_fn=get_team_mapping_for_year_fn,
            resolve_team_code_fn=resolve_team_code_fn,
        )
    return _parse_batting_stats_table_legacy(
        page,
        series_key,
        year,
        resolver=resolver,
        get_team_mapping_for_year_fn=get_team_mapping_for_year_fn,
        resolve_team_code_fn=resolve_team_code_fn,
    )


def merge_batting_layout_fields(target: dict, incoming: dict) -> None:
    """Fold one layout's row into another without letting absence overwrite.

    ``None`` therefore never overwrites, and a reported zero still does.
    Identity fields are left to the first row that established them.
    """
    for key, value in incoming.items():
        if value is None or key in _BATTING_IDENTITY_FIELDS:
            continue
        target[key] = value


def _extract_basic2_stat_by_header(
    current_header: str,
    cells: list[str],
    batting_data: dict[str, Any],
) -> None:
    """Basic2 테이블의 헤더(BB, IBB, HBP 등)에 맞춰 데이터를 파싱하여 batting_data에 추가합니다."""
    mapping = {
        "BB": (4, int, "walks"),
        "IBB": (5, int, "intentional_walks"),
        "HBP": (6, int, "hbp"),
        "SO": (7, int, "strikeouts"),
        "GDP": (8, int, "gdp"),
        "SLG": (9, float, "slg"),
        "OBP": (10, float, "obp"),
        "OPS": (11, float, "ops"),
    }

    if current_header in mapping:
        idx, data_type, key = mapping[current_header]
        if len(cells) > idx:
            batting_data[key] = safe_parse_number(cells[idx], data_type)
        return

    extra_mapping = {
        "MH": (12, int, "multi_hits"),
        "RISP": (13, float, "risp_avg"),
        "PH-BA": (14, float, "pinch_hit_avg"),
    }

    if current_header in extra_mapping:
        idx, data_type, key = extra_mapping[current_header]
        if len(cells) > idx:
            batting_data.setdefault("extra_stats", {})
            batting_data["extra_stats"][key] = safe_parse_number(cells[idx], data_type)


def _log_debug_legacy_table(page: Page, rows: list, description: str) -> None:
    thead = page.query_selector("thead")
    if thead:
        header_cells = thead.query_selector_all("th")
        headers = [(cell.text_content() or "").strip() for cell in header_cells]
        logger.info("      🔍 %s 기준 테이블 헤더: %s", description, headers)

    if len(rows) > 0:
        first_row_cells = rows[0].query_selector_all("td")
        logger.info("      🔍 %s 기준 첫 행 데이터 (%s개 컬럼):", description, len(first_row_cells))
        for i, cell in enumerate(first_row_cells[:10]):
            content = cell.text_content().strip()
            logger.info("         [%s]: '%s'", i, content)


def _log_first_rows_basic2_legacy(
    row_idx: int,
    player_name: str,
    team_name: str,
    current_header: str,
    batting_data: dict[str, Any],
) -> None:
    if row_idx < DEBUG_ROW_LIMIT:
        sort_value = "N/A"
        if current_header in ["BB", "IBB", "HBP", "SO", "GDP", "SLG", "OBP", "OPS"]:
            sort_value = batting_data.get(current_header.lower(), "N/A")
        elif current_header in ["MH", "RISP", "PH-BA"]:
            sort_value = batting_data.get("extra_stats", {}).get(
                current_header.lower().replace("-", "_"),
                "N/A",
            )
        logger.info("      ✅ %s (%s) - %s: %s", player_name, team_name, current_header, sort_value)


def _parse_legacy_row(
    ctx: LegacyRowContext,
    *,
    get_team_code_fn: Callable[[str, int], str | None],
) -> tuple[int, dict] | None:
    cells = ctx.row.query_selector_all("td")
    if len(cells) < MIN_LEGACY_ROW_CELLS:
        return None

    try:
        name_cell = cells[PLAYER_NAME_CELL_INDEX]
        name_link = name_cell.query_selector("a")
        if not name_link:
            return None

        player_name = (name_link.text_content() or "").strip()
        href = name_link.get_attribute("href")
        player_id = _extract_player_id_from_href(href)
        if not player_id:
            return None

        team_name = (cells[TEAM_NAME_CELL_INDEX].text_content() or "").strip()
        team_code = get_team_code_fn(team_name, ctx.year)
        if not team_code:
            team_code = ctx.team_mapping.get(team_name, team_name)
            logger.warning("⚠️ %s년 '%s' 팀 매핑 실패, 폴백: %s", ctx.year, team_name, team_code)

        batting_data = {
            "player_id": player_id,
            "player_name": player_name,
            "team_code": team_code,
        }

        cell_texts = [(c.text_content() or "").strip() for c in cells]
        _extract_basic2_stat_by_header(ctx.current_header, cell_texts, batting_data)

        _log_first_rows_basic2_legacy(ctx.row_idx, player_name, team_name, ctx.current_header, batting_data)
    except ValueError, AttributeError:
        logger.exception("      ⚠️ %s 행 파싱 오류", ctx.description)
        return None
    else:
        return player_id, batting_data


def _parse_basic2_header_data_legacy(  # noqa: PLR0913
    page: Page,
    current_header: str,
    description: str,
    year: int | None = None,
    *,
    get_team_mapping_for_year_fn: Callable[[int], dict[str, str]],
    get_team_code_fn: Callable[[str, int], str | None],
) -> dict[int, dict]:
    """Basic2 페이지에서 특정 헤더 클릭 후 데이터 파싱."""
    year = year or datetime.now(KST).year

    players_data: dict[int, dict] = {}
    team_mapping = get_team_mapping_for_year_fn(year)

    try:
        table = page.query_selector("table")
        if not table:
            return players_data

        tbody = table.query_selector("tbody")
        rows = tbody.query_selector_all("tr") if tbody else table.query_selector_all("tr")

        if len(rows) == 0:
            return players_data

        _log_debug_legacy_table(page, rows, description)

        for row_idx, row in enumerate(rows):
            res = _parse_legacy_row(
                LegacyRowContext(
                    row_idx=row_idx,
                    row=row,
                    current_header=current_header,
                    description=description,
                    year=year,
                    team_mapping=team_mapping,
                ),
                get_team_code_fn=get_team_code_fn,
            )
            if res:
                player_id, batting_data = res
                players_data[player_id] = batting_data

    except CRAWLER_EXCEPTIONS:
        logger.exception("      ❌ %s 테이블 파싱 오류", description)

    return players_data


def _log_debug_fast_table(rows_data: list[dict], description: str, thead_node: ElementHandle | None) -> None:
    if thead_node:
        header_cells = thead_node.query_selector_all("th")
        headers = [(cell.text_content() or "").strip() for cell in header_cells]
        logger.info("      🔍 %s 기준 테이블 헤더: %s", description, headers)

    if rows_data:
        first_row = rows_data[0]
        cells = first_row.get("cells") or []
        logger.info("      🔍 %s 기준 첫 행 데이터 (%s개 컬럼):", description, len(cells))
        for idx, value in enumerate(cells[:10]):
            logger.info("         [%s]: '%s'", idx, value)


def _parse_fast_row(
    row: dict,
    current_header: str,
    year: int,
    team_mapping: dict[str, str],
    *,
    get_team_code_fn: Callable[[str, int], str | None],
) -> tuple[int, dict] | None:
    cells = row.get("cells") or []
    if len(cells) < MIN_LEGACY_ROW_CELLS:
        return None

    href = row.get("linkHref")
    player_id = _extract_player_id_from_href(href)
    if not player_id:
        return None

    player_name = (
        row.get("linkText") or (cells[PLAYER_NAME_CELL_INDEX] if len(cells) > PLAYER_NAME_CELL_INDEX else "")
    ).strip()
    team_name = cells[TEAM_NAME_CELL_INDEX] if len(cells) > TEAM_NAME_CELL_INDEX else ""
    team_code = get_team_code_fn(team_name, year)
    if not team_code:
        team_code = team_mapping.get(team_name, team_name)

    batting_data = {
        "player_id": player_id,
        "player_name": player_name,
        "team_code": team_code,
    }

    _extract_basic2_stat_by_header(current_header, cells, batting_data)
    return player_id, batting_data


def _parse_basic2_header_data_fast(  # noqa: PLR0913
    page: Page,
    current_header: str,
    description: str,
    year: int | None = None,
    *,
    get_team_mapping_for_year_fn: Callable[[int], dict[str, str]],
    extract_rows_fast_fn: Callable[..., Any],
    get_team_code_fn: Callable[[str, int], str | None],
) -> dict[int, dict]:
    year = year or datetime.now(KST).year
    players_data: dict[int, dict] = {}
    team_mapping = get_team_mapping_for_year_fn(year)

    rows_data = extract_rows_fast_fn(page)
    if not rows_data:
        return players_data

    thead = page.query_selector("thead")
    _log_debug_fast_table(rows_data, description, thead)

    for row in rows_data:
        res = _parse_fast_row(row, current_header, year, team_mapping, get_team_code_fn=get_team_code_fn)
        if res:
            player_id, batting_data = res
            players_data[player_id] = batting_data

    return players_data


def parse_basic2_header_data(  # noqa: PLR0913
    page: Page,
    current_header: str,
    description: str,
    year: int | None = None,
    *,
    use_fast: bool | None = None,
    get_team_mapping_for_year_fn: Callable[[int], dict[str, str]],
    extract_rows_fast_fn: Callable[..., Any],
    get_team_code_fn: Callable[[str, int], str | None],
) -> dict[int, dict]:
    """Parse basic2 header data."""
    year = year or datetime.now(KST).year

    if use_fast is None:
        use_fast = os.getenv("KBO_FAST_PARSE", "1") != "0"
    if use_fast:
        return _parse_basic2_header_data_fast(
            page,
            current_header,
            description,
            year,
            get_team_mapping_for_year_fn=get_team_mapping_for_year_fn,
            extract_rows_fast_fn=extract_rows_fast_fn,
            get_team_code_fn=get_team_code_fn,
        )
    return _parse_basic2_header_data_legacy(
        page,
        current_header,
        description,
        year,
        get_team_mapping_for_year_fn=get_team_mapping_for_year_fn,
        get_team_code_fn=get_team_code_fn,
    )
