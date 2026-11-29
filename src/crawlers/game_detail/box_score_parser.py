"""KBO GameCenter scoreboard, metadata, table-row, summary, and lineup DOM parsers."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
from typing import TYPE_CHECKING, Any

from playwright.async_api import Error as PlaywrightError

from src.constants import GAME_ID_FULL_LEN, GAME_ID_MIN_LEN, GAME_ID_YEAR_LEN
from src.crawlers.game_detail.models import (
    DETAIL_CRAWLER_EXCEPTIONS,
    DURATION_PART_COUNT,
    MIN_SCOREBOARD_CELL_COUNT,
    MIN_SCOREBOARD_TEAM_ROWS,
    RHE_COLUMN_COUNT,
    RHE_ERRORS_INDEX,
    RHE_HITS_INDEX,
    _season_detail_team_code,
    _team_code_to_name,
)
from src.crawlers.selectors import GAME_DETAIL
from src.urls import GAME_CENTER
from src.utils.playwright_retry import NAV_TIMEOUT
from src.utils.team_codes import resolve_team_code, team_code_from_game_id_segment
from src.utils.type_helpers import safe_int_or_none

if TYPE_CHECKING:
    from playwright.async_api import Page

logger = logging.getLogger(__name__)


class BoxScoreParserMixin:
    """Mixin handling KBO GameCenter DOM extraction for scoreboard, metadata, and tables."""

    @staticmethod
    def _empty_metadata() -> dict[str, Any]:
        """Return an empty game metadata scaffold."""
        return {
            "stadium": None,
            "attendance": None,
            "start_time": None,
            "end_time": None,
            "game_time": None,
            "duration_minutes": None,
        }

    @staticmethod
    def _parse_metadata_info_text(metadata: dict[str, Any], text: str) -> None:
        """Extract stadium, attendance, and start/end/game time from KBO info text."""
        stadium_match = re.search(r"구장\s*[:\uff1a]\s*([^\s]+)", text)
        if stadium_match:
            metadata["stadium"] = stadium_match.group(1).strip()

        attendance_match = re.search(r"관중\s*[:\uff1a]\s*([\d,]+)", text)
        if attendance_match:
            with contextlib.suppress(ValueError):
                metadata["attendance"] = int(attendance_match.group(1).replace(",", "").strip())

        for key, pattern in (
            ("start_time", r"개시\s*[:\uff1a]\s*([\d:]+)"),
            ("end_time", r"종료\s*[:\uff1a]\s*([\d:]+)"),
            ("game_time", r"경기시간\s*[:\uff1a]\s*([\d:]+)"),
        ):
            match = re.search(pattern, text)
            if match:
                metadata[key] = match.group(1).strip()

    @staticmethod
    def _parse_duration_minutes(duration: str | None) -> int | None:
        """Convert an ``HH:MM`` game duration string into total minutes."""
        if not duration:
            return None
        parts = duration.strip().split(":")
        if len(parts) != DURATION_PART_COUNT:
            return None
        try:
            hours = int(parts[0])
            minutes = int(parts[1])
        except ValueError:
            return None
        else:
            return hours * 60 + minutes

    @staticmethod
    def _parse_season_year(game_date: str) -> int | None:
        """Extract the four-digit season year from a date string."""
        digits = "".join(ch for ch in str(game_date) if ch.isdigit())
        if len(digits) >= GAME_ID_YEAR_LEN:
            try:
                return int(digits[:GAME_ID_YEAR_LEN])
            except ValueError:
                return None
        return None

    async def _extract_metadata(self, page: Page) -> dict[str, Any]:
        """Extract stadium, attendance, and timing metadata from a GameCenter page."""
        metadata = self._empty_metadata()
        try:
            stadium_el = await page.query_selector(GAME_DETAIL.stadium)
            if stadium_el:
                metadata["stadium"] = (await stadium_el.text_content() or "").replace("구장 :", "").strip()

            crowd_el = await page.query_selector(GAME_DETAIL.crowd)
            if crowd_el:
                try:
                    val = (await crowd_el.text_content() or "").replace("관중 :", "").replace(",", "").strip()
                    metadata["attendance"] = int(val)
                except ValueError, TypeError:
                    logger.debug("Failed to parse attendance value from %s", GAME_DETAIL.crowd)

            info_area = await page.query_selector(GAME_DETAIL.info_area)
            if not info_area:
                return metadata

            text = (await info_area.text_content() or "").replace("\n", " ")
            self._parse_metadata_info_text(metadata, text)
            if metadata["game_time"]:
                metadata["duration_minutes"] = self._parse_duration_minutes(metadata["game_time"])
        except DETAIL_CRAWLER_EXCEPTIONS:  # pragma: no cover - resilience path
            logger.exception("⚠️  Error extracting metadata")
        return metadata

    async def _extract_live_scores(self, page: Page) -> dict[str, dict[str, Any]] | None:
        """Extract live score container values when review scoreboard tables are absent."""
        try:
            data = await page.evaluate("""
            (function() {
                var selected = document.querySelector('li.game-cont.on');
                if (!selected) return null;
                var info = selected.querySelector('.info');
                if (!info) return null;
                var teams = info.querySelectorAll('[class*="team"]');
                if (teams.length < 2) return null;
                var away = teams[0];
                var home = teams[1];
                var awayScore = away.querySelector('.score');
                var homeScore = home.querySelector('.score');
                var awayName = away.querySelector('img');
                var homeName = home.querySelector('img');
                return {
                    away: {
                        code: awayName ? (awayName.alt || '').toUpperCase() : '',
                        name: awayName ? (awayName.alt || '') : '',
                        score: awayScore ? parseInt(awayScore.innerText.trim(), 10) : null,
                    },
                    home: {
                        code: homeName ? (homeName.alt || '').toUpperCase() : '',
                        name: homeName ? (homeName.alt || '') : '',
                        score: homeScore ? parseInt(homeScore.innerText.trim(), 10) : null,
                    }
                };
            })()
            """)
            if not data or not data.get("away") or not data.get("home"):
                return None
            if data["away"]["score"] is None and data["home"]["score"] is None:
                return None
            return {
                "away": {
                    "code": data["away"]["code"],
                    "name": data["away"]["name"],
                    "score": data["away"]["score"],
                    "hits": None,
                    "errors": None,
                    "line_score": [],
                },
                "home": {
                    "code": data["home"]["code"],
                    "name": data["home"]["name"],
                    "score": data["home"]["score"],
                    "hits": None,
                    "errors": None,
                    "line_score": [],
                },
            }
        except PlaywrightError, ValueError, TypeError:
            return None

    async def _fetch_scoreboard_inning_scores(
        self,
        page: Page,
        game_id: str,
        away_code: str,
        home_code: str,
    ) -> dict[str, dict[str, Any]] | None:
        """Query the standalone ScoreBoard.aspx page as a line-score fallback."""
        scoreboard_url = f"{GAME_CENTER}?gameDate={game_id[:8]}".replace(
            "/Schedule/GameCenter/Main.aspx",
            "/Schedule/ScoreBoard.aspx",
        )
        review_url = f"{GAME_CENTER}?gameDate={game_id[:8]}&gameId={game_id}&section=REVIEW"

        try:
            await page.goto(scoreboard_url, wait_until="domcontentloaded", timeout=NAV_TIMEOUT)
            await asyncio.sleep(1.0)

            tables = await page.query_selector_all("table.tScore")
            if not tables:
                return None

            away_name = _team_code_to_name(away_code)
            home_name = _team_code_to_name(home_code)

            for table in tables:
                rows = await table.query_selector_all("tbody tr")
                if len(rows) < MIN_SCOREBOARD_TEAM_ROWS:
                    continue

                first_row_cells = await rows[0].query_selector_all("th, td")
                first_cell_text = ""
                if first_row_cells:
                    first_cell_text = (await first_row_cells[0].text_content() or "").strip()
                if first_cell_text not in (away_name, home_name):
                    continue

                team_data = {}
                for side, row in zip(("away", "home"), rows, strict=True):
                    parsed = await self._parse_scoreboard_row_cells(row, side, away_code, home_code)
                    if parsed:
                        team_data[side] = parsed
                if "away" in team_data and "home" in team_data:
                    return team_data
            return None
        finally:
            await page.goto(review_url, wait_until="domcontentloaded", timeout=NAV_TIMEOUT)

    @staticmethod
    def _build_line_score(cell_values: list[str]) -> list[int | None]:
        """Parse inning-by-inning numeric run counts from scoreboard cell text."""
        line_score: list[int | None] = []
        for val in cell_values[1:13]:
            if val in {"-", ""}:
                line_score.append(None)
            else:
                try:
                    line_score.append(int(val))
                except ValueError, TypeError:
                    line_score.append(None)
        return line_score

    @staticmethod
    def _extract_rhe(cell_values: list[str]) -> tuple[int | None, int | None, int | None]:
        """Extract trailing (R, H, E) integer totals from scoreboard cells."""
        r_val = None
        h_val = None
        e_val = None
        for idx in range(len(cell_values) - 1, 0, -1):
            val = cell_values[idx]
            if val in {"-", ""}:
                continue
            try:
                num = int(val)
            except ValueError, TypeError:
                continue
            if e_val is None:
                e_val = num
            elif h_val is None:
                h_val = num
            elif r_val is None:
                r_val = num
                break
        return r_val, h_val, e_val

    @classmethod
    async def _parse_scoreboard_row_cells(
        cls,
        row: Any,  # noqa: ANN401
        side: str,
        away_code: str,
        home_code: str,
    ) -> dict[str, Any] | None:
        """Parse a single ScoreBoard.aspx table row into team line-score info."""
        cells = await row.query_selector_all("th, td")
        cell_values = [(await c.text_content() or "").strip() for c in cells]
        if len(cell_values) < MIN_SCOREBOARD_CELL_COUNT:
            return None
        line_score = cls._build_line_score(cell_values)
        r_val, h_val, e_val = cls._extract_rhe(cell_values)
        return {
            "code": away_code if side == "away" else home_code,
            "name": cell_values[0],
            "score": r_val,
            "hits": h_val,
            "errors": e_val,
            "line_score": line_score,
        }

    def _parse_scoreboard_row(
        self,
        headers: list[str],
        row: list[str],
        season_year: int | None = None,
    ) -> dict[str, Any]:
        """Parse one GameCenter scoreboard row with R/H/E validation."""
        if not row:
            return {
                "name": None,
                "code": None,
                "line_score": [],
                "score": None,
                "hits": None,
                "errors": None,
            }

        name = row[0]
        if name:
            name = name.replace("승", "").replace("패", "").replace("무", "").replace("세", "").strip()

        if headers and len(headers) >= MIN_SCOREBOARD_CELL_COUNT and len(headers) == len(row):
            _last3 = [h.upper() for h in headers[-RHE_COLUMN_COUNT:]]
            if _last3[0] not in ("R", "RUN", "득점", "R/H/E"):
                logger.debug("Unexpected scoreboard header before R: %s", headers[-3])
            if _last3[1] not in ("H", "HIT", "안타"):
                logger.debug("Unexpected scoreboard header before H: %s", headers[-2])
            if _last3[2] not in ("E", "ERR", "실책", "E/H"):
                logger.debug("Unexpected scoreboard header before E: %s", headers[-1])

        line = row[1:-RHE_COLUMN_COUNT] if len(row) > MIN_SCOREBOARD_CELL_COUNT else []
        totals = row[-RHE_COLUMN_COUNT:] if len(row) >= RHE_COLUMN_COUNT else []
        return {
            "name": name,
            "code": resolve_team_code(name, season_year),
            "line_score": [safe_int_or_none(item) for item in line],
            "score": safe_int_or_none(totals[0]) if totals else None,
            "hits": safe_int_or_none(totals[RHE_HITS_INDEX]) if len(totals) > RHE_HITS_INDEX else None,
            "errors": safe_int_or_none(totals[RHE_ERRORS_INDEX]) if len(totals) > RHE_ERRORS_INDEX else None,
        }

    async def _extract_team_info(self, page: Page, game_id: str, season_year: int | None) -> dict[str, dict[str, Any]]:
        """Extract away/home scoreboard info with live-score, ScoreBoard, and game-ID fallbacks."""
        script = r"""
        () => {
            const getRows = (t, extractTh) => Array.from(t.querySelectorAll('tbody tr')).map(tr =>
                Array.from(tr.querySelectorAll(extractTh ? 'td, th' : 'td')).map(td => {
                    const img = td.querySelector('img');
                    if (img && img.alt) return img.alt;
                    if (img && img.src && img.src.includes('team')) {
                        const match = img.src.match(/\/([A-Z]{2})\.png/i);
                        if (match) return match[1];
                    }
                    const clone = td.cloneNode(true);
                    Array.from(clone.querySelectorAll('span, em, strong, p')).forEach(el => {
                        const txt = (el.textContent || '').trim();
                        if (['승', '패', '무', '세'].includes(txt)) {
                            el.remove();
                        }
                    });
                    let text = (clone.textContent || '').replace(/\u00a0/g, ' ').trim();
                    text = text.replace(/^[승패무세]\s*/, '').replace(/\s*[승패무세]$/, '').trim();
                    text = text.replace(/[\d]+승\s*[\d]+패\s*[\d]+무/, '').trim();
                    return text;
                }).filter(text => text !== '')
            );

            let teamTable = document.getElementById('tblScordboard1') || document.getElementById('tblScoreboard1');
            let inningTable = document.getElementById('tblScordboard2') || document.getElementById('tblScoreboard2');
            let totalTable = document.getElementById('tblScordboard3') || document.getElementById('tblScoreboard3');

            if (teamTable && inningTable && totalTable) {
                const teamRows = getRows(teamTable, true);
                const inningRows = getRows(inningTable, false);
                const totalRows = getRows(totalTable, false);

                if (teamRows.length >= 2 && inningRows.length >= 2 && totalRows.length >= 2) {
                    const headers = [
                        "TEAM", ...Array.from({length: inningRows[0].length}, (_,k)=>String(k+1)),
                        "R", "H", "E"
                    ];
                    const rows = [];
                    for (let i=0; i<2; i++) {
                        const teamName = teamRows[i][0] || "Unknown";
                        const innings = inningRows[i];
                        const totals = totalRows[i].slice(0, 3);
                        rows.push([teamName, ...innings, ...totals]);
                    }
                    return { headers, rows };
                }
            }

            const tables = Array.from(document.querySelectorAll('table'));
            teamTable = null; inningTable = null; totalTable = null;

            for (const table of tables) {
                const headers = Array.from(table.querySelectorAll('thead th')).map(
                    th => (th.textContent || '').replace(/\u00a0/g, ' ').trim().toUpperCase()
                );

                if (!teamTable && (
                    headers.some(h => h.includes('TEAM')) || headers.includes('팀') || headers.includes('\u00a0')
                )) {
                    if (headers.length <= 4) teamTable = table;
                }
                if (!inningTable && headers.includes('1') && headers.includes('2') && headers.includes('3')) {
                    inningTable = table;
                }
                if (!totalTable && headers.includes('R') && headers.includes('H')) totalTable = table;
            }

            if (!teamTable || !inningTable || !totalTable) return null;

            const getRowsFallback = (t) => Array.from(t.querySelectorAll('tbody tr')).map(tr =>
                Array.from(tr.querySelectorAll('td')).map(td => {
                    const img = td.querySelector('img');
                    if (img && img.alt) return img.alt;
                    if (img && img.src && img.src.includes('team')) {
                        const match = img.src.match(/\/([A-Z]{2})\.png/i);
                        if (match) return match[1];
                    }
                    const clone = td.cloneNode(true);
                    Array.from(clone.querySelectorAll('span, em, strong, p')).forEach(el => {
                        const txt = (el.textContent || '').trim();
                        if (['승', '패', '무', '세'].includes(txt)) {
                            el.remove();
                        }
                    });
                    let text = (clone.textContent || '').replace(/\u00a0/g, ' ').trim();
                    if (text.includes('승') && text.includes('패')) {
                         return "";
                    }
                    text = text.replace(/^[승패무세]\s*/, '').replace(/\s*[승패무세]$/, '').trim();
                    return text;
                })
            );

            const teamRows = getRowsFallback(teamTable);
            const inningRows = getRowsFallback(inningTable);
            const totalRows = getRowsFallback(totalTable);

            if (teamRows.length >= 2 && inningRows.length >= 2 && totalRows.length >= 2) {
                const headers = [
                    "TEAM", ...Array.from({length: inningRows[0].length}, (_,k)=>String(k+1)),
                    "R", "H", "E"
                ];
                const rows = [];
                for (let i=0; i<2; i++) {
                    let teamName = teamRows[i][0] || "";
                    if (teamName === "TEAM") teamName = "";
                    const innings = inningRows[i];
                    const totals = totalRows[i].slice(0, 3);
                    rows.push([teamName, ...innings, ...totals]);
                }
                return { headers, rows };
            }
            return null;
        }
        """

        result = await page.evaluate(script)
        away_info: dict[str, Any] | None
        home_info: dict[str, Any] | None

        if result and len(result["rows"]) >= MIN_SCOREBOARD_TEAM_ROWS:
            headers = result["headers"]
            rows = result["rows"]
            away_info = self._parse_scoreboard_row(headers, rows[0], season_year)
            home_info = self._parse_scoreboard_row(headers, rows[1], season_year)
        else:
            away_info = home_info = None

        if not away_info and not home_info:
            live_scores = await self._extract_live_scores(page)
            if live_scores:
                away_code = live_scores["away"]["code"] or game_id[8:10]
                home_code = live_scores["home"]["code"] or game_id[10:12]
                sb_scores = await self._fetch_scoreboard_inning_scores(page, game_id, away_code, home_code)
                if sb_scores:
                    away_info, home_info = sb_scores["away"], sb_scores["home"]
                else:
                    away_info, home_info = live_scores["away"], live_scores["home"]
            else:
                scoreboard = await self._fetch_scoreboard_inning_scores(page, game_id, game_id[8:10], game_id[10:12])
                if scoreboard:
                    away_info, home_info = scoreboard["away"], scoreboard["home"]

        away_segment = game_id[8:10] if len(game_id) >= GAME_ID_MIN_LEN else None
        home_segment = game_id[10:12] if len(game_id) >= GAME_ID_FULL_LEN else None

        if not away_info or not away_info.get("code") or away_info.get("name") in (None, "", "Unknown"):
            away_info = {
                "name": away_info.get("name") if away_info else away_segment,
                "code": team_code_from_game_id_segment(away_segment, season_year),
                "score": away_info.get("score") if away_info else None,
                "hits": away_info.get("hits") if away_info else None,
                "errors": away_info.get("errors") if away_info else None,
                "line_score": away_info.get("line_score") if away_info else [],
            }
        if not home_info or not home_info.get("code") or home_info.get("name") in (None, "", "Unknown"):
            home_info = {
                "name": home_info.get("name") if home_info else home_segment,
                "code": team_code_from_game_id_segment(home_segment, season_year),
                "score": home_info.get("score") if home_info else None,
                "hits": home_info.get("hits") if home_info else None,
                "errors": home_info.get("errors") if home_info else None,
                "line_score": home_info.get("line_score") if home_info else [],
            }

        for info in (away_info, home_info):
            info["code"] = _season_detail_team_code(info.get("code"), season_year) or info.get("code")

        return {"away": away_info, "home": home_info}

    async def _extract_table_rows(self, page: Page, selector: str) -> list[dict[str, Any]]:
        """Extract structured player table rows from a CSS selector."""
        if not selector:
            return []

        script = r"""
        (sel) => {
            const table = document.querySelector(sel);
            if (!table) return [];
            const headers = Array.from(table.querySelectorAll('thead th')).map(th => th.textContent.trim());

            let nameIndex = -1;
            for (let i = 0; i < headers.length; i++) {
                if (headers[i] === '선수명') {
                    nameIndex = i;
                    break;
                }
            }

            return Array.from(table.querySelectorAll('tbody tr')).map((tr, index) => {
                const cells = Array.from(tr.querySelectorAll('th,td'));
                const values = {};
                for (let i = 0; i < cells.length; i++) {
                    const header = headers[i] || `COL_${i}`;
                    values[header] = cells[i].textContent.trim();
                }
                const link = tr.querySelector(
                    'a[href*="playerId="], a[href*="p_id="], a[href*="pCode="], '
                    + 'a[href*="pcode="], a[href*="PlayerDetail"]'
                );
                let playerId = null;
                let playerName = null;
                let uniformNo = null;

                if (cells.length > 0) {
                    const firstVal = cells[0].textContent.trim();
                    if (/^\d+$/.test(firstVal)) {
                        uniformNo = firstVal;
                    }
                }

                if (link) {
                    playerName = link.textContent.trim();
                    const href = link.getAttribute('href');
                    try {
                        const url = new URL(href, window.location.origin);
                        playerId = url.searchParams.get('playerId') ||
                                   url.searchParams.get('p_id') ||
                                   url.searchParams.get('pCode') ||
                                   url.searchParams.get('pcode');
                    } catch (e) {
                        playerId = null;
                    }
                    if (!playerId && href) {
                        const m = href.match(/(?:playerId|p_id|pCode|pcode|id)=(\d+)/i);
                        playerId = m ? m[1] : null;
                    }
                }

                if (!playerName && nameIndex !== -1 && cells.length > nameIndex) {
                    playerName = cells[nameIndex].textContent.trim();
                }

                return { index, cells: values, playerId, playerName, uniformNo };
            });
        }
        """
        return await page.evaluate(script, selector)

    async def _extract_game_summary(self, page: Page) -> list[dict[str, str]]:
        """Extract game summary details from ``#tblEtc``."""
        selector = GAME_DETAIL.etc_table
        if not await page.query_selector(selector):
            return []

        script = r"""
        (sel) => {
            const table = document.querySelector(sel);
            if (!table) return [];
            const results = [];
            const rows = table.querySelectorAll('tbody tr');
            rows.forEach(tr => {
                const th = tr.querySelector('th');
                const td = tr.querySelector('td');
                if (th && td) {
                    const category = (th.textContent || '').trim();
                    const content = (td.textContent || '').trim();
                    if (content && content !== '없음') {
                         results.push({ 'summary_type': category, 'detail_text': content });
                    }
                }
            });
            return results;
        }
        """
        return await page.evaluate(script, selector)

    async def _extract_roster_from_lineup(self, page: Page) -> dict[str, list[dict[str, Any]]]:
        """Extract ``{PlayerName: [{id, uniform}, ...]}`` from the LINEUP/ENTRY page."""
        script = r"""
        () => {
            const map = {};
            const addToMap = (name, id, uniform) => {
                const cleanName = name.trim();
                if (!cleanName) return;
                if (!map[cleanName]) map[cleanName] = [];
                if (!map[cleanName].some(p => p.id === id)) {
                    map[cleanName].push({id, uniform});
                }
            };
            const links = document.querySelectorAll(
                'a[href*="PlayerDetail"], a[href*="playerId="], a[href*="p_id="], '
                + 'a[href*="pCode="], a[href*="pcode="]'
            );
            links.forEach(a => {
                const name = a.textContent.trim();
                const href = a.getAttribute('href');
                if (!href) return;
                const idMatch = href.match(/(?:playerId|p_id|pCode|pcode|id)=(\d+)/i);
                if (name && idMatch) {
                    let uniform = null;
                    const parentLi = a.closest('li');
                    if (parentLi) {
                        const uniMatch = parentLi.textContent.match(/No\.(\d+)/);
                        if (uniMatch) uniform = uniMatch[1];
                    }
                    addToMap(name, idMatch[1], uniform);
                }
            });
            return map;
        }
        """
        try:
            return await page.evaluate(script)
        except PlaywrightError as exc:
            logger.warning("Error executing roster extraction script: %s", exc, exc_info=True)
            return {}
