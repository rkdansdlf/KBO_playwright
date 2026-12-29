"""Naver Sports record API fetching, postseason game-ID resolution, and payload parsing."""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import TYPE_CHECKING, Any

from src.constants import DATE_STR_LEN, GAME_ID_YEAR_LEN, MAX_INNINGS
from src.crawlers.failure_taxonomy import FailureCode
from src.crawlers.game_detail.models import (
    _MALFORMED_ENVELOPE,
    NAVER_BATTER_STARTER_MAX_ORDER,
    NAVER_RECORD_API_URL,
    NAVER_SCHEDULE_API_URL,
    SCHEDULE_RESOLUTION_WINDOW_DAYS,
    _as_int,
    _naver_record_data,
)
from src.crawlers.result import CrawlOutcome, CrawlResult
from src.utils.team_codes import normalize_kbo_game_id, team_code_from_game_id_segment, to_kbo_site_game_id
from src.utils.type_helpers import parse_innings_to_outs

if TYPE_CHECKING:
    from src.crawlers.http_client import CrawlerHttpClient
    from src.crawlers.relay_crawler import RelayCrawler

logger = logging.getLogger(__name__)


def _hit_batters(combined: object, walks: object) -> int | None:
    """Return the hit-by-pitch share of Naver's ``bbhp`` (walks + HBP) column."""
    total = _as_int(combined)
    if total is None:
        return None
    walked = _as_int(walks)
    if walked is None:
        return total
    return max(total - walked, 0)


class NaverRecordMixin:
    """Mixin handling Naver record API fetching and boxscore conversion."""

    _naver_http: CrawlerHttpClient

    if TYPE_CHECKING:

        def forget_requested_urls(self, game_id: str) -> None:
            """Drop recorded URLs for a game."""
            ...

        def _note_requested_url(self, game_id: str, url: str) -> None: ...

        @staticmethod
        def _derive_hitter_stats_from_inning_cells(cells: dict[str, str]) -> dict[str, int]: ...

        @staticmethod
        def _backfill_hitter_plate_appearances(stats: dict[str, Any]) -> None: ...

    async def _crawl_naver_single(self, game_id: str, game_date: str) -> CrawlResult[dict[str, Any]]:
        """Fetch game details from the Naver sports record API."""
        from src.crawlers.relay_crawler import RelayCrawler

        naver_id = RelayCrawler._map_to_naver_id(to_kbo_site_game_id(game_id))  # noqa: SLF001
        url = NAVER_RECORD_API_URL.format(naver_id=naver_id)
        self.forget_requested_urls(game_id)
        self._note_requested_url(game_id, url)
        result = await self._naver_http.fetch_json(url)

        if result.outcome is CrawlOutcome.PERMANENT_ERROR and result.http_status == 404:  # noqa: PLR2004
            resolved_id = await self._resolve_naver_game_id(game_id, game_date)
            if resolved_id and resolved_id != naver_id:
                logger.info("Naver ID resolved via schedule: %s → %s (was %s)", game_id, resolved_id, naver_id)
                naver_id = resolved_id
                url = NAVER_RECORD_API_URL.format(naver_id=naver_id)
                self._note_requested_url(game_id, url)
                result = await self._naver_http.fetch_json(url)

        if result.outcome is CrawlOutcome.EMPTY:
            return result
        if not result.ok:
            logger.debug("Naver record unavailable for %s: %s", game_id, result.error)
            return result

        record = _naver_record_data(result.data)
        if record is _MALFORMED_ENVELOPE:
            return CrawlResult.failure(
                CrawlOutcome.SCHEMA_CHANGED,
                error="naver response is not shaped like a record envelope",
                error_code=FailureCode.PARSE_INVALID_FORMAT.value,
            )
        if not record:
            logger.debug("Naver has no record for %s", game_id)
            return CrawlResult.empty()
        return CrawlResult.success(self._naver_record_to_payload(record, game_id, game_date))

    @staticmethod
    def _naver_team_code_candidates(code: str) -> frozenset[str]:
        """Return every team code Naver may answer with for one KBO code."""
        from src.crawlers.relay_crawler import KBO_TO_NAVER_TEAM_CODE

        raw = str(code or "").strip()
        if not raw:
            return frozenset()
        return frozenset({raw, KBO_TO_NAVER_TEAM_CODE.get(raw, raw)})

    async def _resolve_record_naver_id(self, relay_cls: type[RelayCrawler], game_id: str) -> str:
        """Return the Naver record ID for a game, preferring the schedule lookup."""
        computed_id = relay_cls._map_to_naver_id(game_id)  # noqa: SLF001
        try:
            resolved = await relay_cls()._resolve_naver_game_id(game_id)  # noqa: SLF001
        except Exception:
            logger.exception("Schedule lookup raised for %s; using the computed id", game_id)
            return computed_id
        return resolved or computed_id

    async def _resolve_naver_game_id(self, game_id: str, game_date: str) -> str | None:
        """Resolve the Naver ``gameId`` for a KBO game via the schedule API."""
        date_str = game_date.replace("-", "")[:DATE_STR_LEN]
        if len(date_str) < DATE_STR_LEN or not date_str.isdigit():
            return None

        base = date(int(date_str[:4]), int(date_str[4:6]), int(date_str[6:8]))
        year = date_str[:4]
        away_codes = self._naver_team_code_candidates(game_id[8:10] if len(game_id) >= 12 else "")  # noqa: PLR2004
        home_codes = self._naver_team_code_candidates(game_id[10:12] if len(game_id) >= 12 else "")  # noqa: PLR2004

        scan_dates: list[date] = [base]
        for offset in range(1, SCHEDULE_RESOLUTION_WINDOW_DAYS + 1):
            scan_dates.append(base + timedelta(days=offset))
            scan_dates.append(base - timedelta(days=offset))

        # The last digit of the KBO id is the doubleheader index. Two games of
        # one day share teams and date, so the first team match is not enough to
        # tell them apart: 20241023SSHT1 was collected as the first game twice
        # because Naver plays the postponed game first. The Naver ids of one day
        # sort in DH order, so pick the match at the requested index.
        dh_index = int(game_id[-1]) if game_id and game_id[-1].isdigit() else 0
        for query_date in scan_dates:
            result = await self._naver_http.fetch_json(
                NAVER_SCHEDULE_API_URL,
                params={
                    "sectionId": "kbaseball",
                    "categoryId": "kbo",
                    "seasonYear": year,
                    "date": query_date.isoformat(),
                },
            )
            if not result.ok:
                continue
            games = (result.data.get("result") or {}).get("games") or []
            matches: list[dict[str, object]] = []
            for game in games:
                g_away = str(game.get("awayTeamCode") or "").strip()
                g_home = str(game.get("homeTeamCode") or "").strip()
                g_id = str(game.get("gameId") or "").strip()
                if not g_id:
                    continue
                teams_match = (g_away in away_codes and g_home in home_codes) or (
                    g_away in home_codes and g_home in away_codes
                )
                if teams_match and str(game.get("gameDate") or "").replace("-", "") == date_str:
                    matches.append(game)
            if not matches:
                continue
            matches.sort(key=lambda game: str(game.get("gameId") or ""))
            chosen_id = str(matches[min(dh_index, len(matches) - 1)].get("gameId") or "").strip()
            logger.debug("Schedule resolution: %s matched gameId=%s on %s", game_id, chosen_id, query_date)
            return chosen_id

        logger.debug("Schedule resolution found no match for %s", game_id)
        return None

    def _naver_record_to_payload(self, record: dict[str, Any], game_id: str, game_date: str) -> dict[str, Any]:
        """Convert a Naver record API response into the game detail payload schema."""
        game_info = record.get("gameInfo") or {}
        scoreboard = record.get("scoreBoard") or {}
        rheb = scoreboard.get("rheb") or {}
        inning_scores = scoreboard.get("inn") or {}
        season_year = int(game_id[:4]) if len(game_id) >= GAME_ID_YEAR_LEN and game_id[:4].isdigit() else None

        away_segment = str(game_info.get("aCode") or game_id[8:10])
        home_segment = str(game_info.get("hCode") or game_id[10:12])
        away_code = team_code_from_game_id_segment(away_segment, season_year) or away_segment
        home_code = team_code_from_game_id_segment(home_segment, season_year) or home_segment
        away_score = _as_int(rheb.get("away", {}).get("r"))
        home_score = _as_int(rheb.get("home", {}).get("r"))

        team_info = {
            "away": {
                "code": away_code,
                "name": game_info.get("aName"),
                "score": away_score,
                "line_score": [_as_int(value) for value in (inning_scores.get("away") or [])],
            },
            "home": {
                "code": home_code,
                "name": game_info.get("hName"),
                "score": home_score,
                "line_score": [_as_int(value) for value in (inning_scores.get("home") or [])],
            },
        }

        stadium = str(game_info.get("stadium") or "").strip() or None
        from src.utils.stadium_codes import resolve_stadium_code

        metadata = {
            "stadium": stadium,
            "stadium_code": resolve_stadium_code(stadium) if stadium else None,
            "attendance": None,
            "duration_minutes": None,
            "weather": None,
        }

        batters = record.get("battersBoxscore") or {}
        pitchers = record.get("pitchersBoxscore") or {}
        hitters = {
            "away": self._naver_batters_to_entries(batters.get("away") or [], away_code),
            "home": self._naver_batters_to_entries(batters.get("home") or [], home_code),
        }
        pitcher_entries = {
            "away": self._naver_pitchers_to_entries(pitchers.get("away") or [], away_code),
            "home": self._naver_pitchers_to_entries(pitchers.get("home") or [], home_code),
        }

        starting_codes = {
            "away": str(game_info.get("aPCode") or "").strip(),
            "home": str(game_info.get("hPCode") or "").strip(),
        }
        for side, entries in pitcher_entries.items():
            for entry in entries:
                if entry.get("player_id") == starting_codes.get(side):
                    entry["is_starting"] = True

        return {
            "game_id": normalize_kbo_game_id(game_id),
            "game_date": game_date,
            "metadata": metadata,
            "summary": self._naver_summary_rows(record, team_info),
            "teams": team_info,
            "home_team_code": home_code,
            "away_team_code": away_code,
            "hitters": hitters,
            "pitchers": pitcher_entries,
            "lifecycle_state": None,
            "source": "naver_record",
        }

    def _naver_batters_to_entries(self, rows: list[dict[str, Any]], team_code: str) -> list[dict[str, Any]]:
        """Convert Naver batter rows to the hitter entry schema."""
        entries: list[dict[str, Any]] = []
        for seq, raw in enumerate(rows, start=1):
            name = str(raw.get("name") or "").strip()
            if not name:
                continue
            batting_order = _as_int(raw.get("batOrder"))
            at_bats = _as_int(raw.get("ab"))
            hits = _as_int(raw.get("hit"))
            inning_cells = {key: str(value) for key, value in raw.items() if key.startswith("inn") and value}
            derived = self._derive_hitter_stats_from_inning_cells(inning_cells)
            walks = _as_int(raw.get("bb"))
            if walks in (None, 0):
                walks = derived["walks"]
            strikeouts = _as_int(raw.get("kk"))
            if strikeouts in (None, 0):
                strikeouts = derived["strikeouts"]
            hbp = _as_int(raw.get("hbp"))
            if hbp in (None, 0):
                hbp = derived["hbp"]
            sacrifice_hits = _as_int(raw.get("sacrificeHits"))
            if sacrifice_hits in (None, 0):
                sacrifice_hits = derived["sacrifice_hits"]
            sacrifice_flies = _as_int(raw.get("sacrificeFlies"))
            if sacrifice_flies in (None, 0):
                sacrifice_flies = derived["sacrifice_flies"]
            stats = {
                "plate_appearances": _as_int(raw.get("pa")),
                "at_bats": at_bats,
                "runs": _as_int(raw.get("run")),
                "hits": hits,
                "doubles": derived["doubles"],
                "triples": derived["triples"],
                "home_runs": _as_int(raw.get("hr")),
                "rbi": _as_int(raw.get("rbi")),
                "walks": walks,
                "hbp": hbp,
                "strikeouts": strikeouts,
                "sacrifice_hits": sacrifice_hits,
                "sacrifice_flies": sacrifice_flies,
                "stolen_bases": _as_int(raw.get("sb")),
                "avg": round(hits / at_bats, 3) if at_bats and hits is not None else None,
            }
            self._backfill_hitter_plate_appearances(stats)
            entries.append(
                {
                    "player_name": name,
                    "player_id": str(raw.get("playerCode") or "").strip() or None,
                    "team_code": team_code,
                    "uniform_no": None,
                    "batting_order": batting_order,
                    "is_starter": batting_order is not None and batting_order <= NAVER_BATTER_STARTER_MAX_ORDER,
                    "appearance_seq": seq,
                    "position": None,
                    "stats": stats,
                    "extras": {
                        "source": "naver_record",
                        "inning_results": {
                            f"inn{idx}": str(raw.get(f"inn{idx}") or "") for idx in range(1, MAX_INNINGS + 1)
                        },
                    },
                },
            )
        return entries

    def _naver_pitchers_to_entries(self, rows: list[dict[str, Any]], team_code: str) -> list[dict[str, Any]]:
        """Convert Naver pitcher rows to the pitcher entry schema."""
        entries: list[dict[str, Any]] = []
        for seq, raw in enumerate(rows, start=1):
            name = str(raw.get("name") or "").strip()
            if not name:
                continue
            innings_text = str(raw.get("inn") or "").strip()
            entries.append(
                {
                    "player_name": name,
                    "player_id": str(raw.get("pcode") or "").strip() or None,
                    "team_code": team_code,
                    "uniform_no": None,
                    "is_starting": False,
                    "appearance_seq": seq,
                    "stats": {
                        "innings_outs": parse_innings_to_outs(innings_text) if innings_text else None,
                        "batters_faced": _as_int(raw.get("pa")),
                        "pitches": _as_int(raw.get("bf")),
                        "hits_allowed": _as_int(raw.get("hit")),
                        "runs_allowed": _as_int(raw.get("r")),
                        "earned_runs": _as_int(raw.get("er")),
                        "home_runs_allowed": _as_int(raw.get("hr")),
                        "walks_allowed": _as_int(raw.get("bb")),
                        "strikeouts": _as_int(raw.get("kk")),
                        # ``bbhp`` is walks + hit-by-pitch combined, so the
                        # hit-by-pitch share is what remains after walks.
                        "hit_batters": _hit_batters(raw.get("bbhp"), raw.get("bb")),
                        "wins": _as_int(raw.get("w")),
                        "losses": _as_int(raw.get("l")),
                        "saves": _as_int(raw.get("s")),
                    },
                    "extras": {"source": "naver_record", "decision": raw.get("tb")},
                },
            )
        return entries

    def _naver_summary_rows(
        self,
        record: dict[str, Any],
        team_info: dict[str, dict[str, Any]],
    ) -> list[dict[str, str]]:
        """Build summary rows (winning/losing pitcher and score result) from a Naver record."""
        rows: list[dict[str, str]] = []
        pitching_result = record.get("pitchingResult") or []
        for entry in pitching_result:
            wls = str(entry.get("wls") or "").strip()
            label = {"W": "승리투수", "L": "패전투수", "S": "세이브투수", "H": "홀드투수"}.get(wls)
            name = str(entry.get("name") or "").strip()
            if label and name:
                rows.append({"summary_type": label, "detail_text": name})
        result = self._score_result_row(team_info)
        if result is not None:
            rows.append(result)
        return rows

    @staticmethod
    def _score_result_row(team_info: dict[str, dict[str, Any]]) -> dict[str, str] | None:
        """Return the result line the scores state, or None when one side is unscored."""
        away_score = team_info.get("away", {}).get("score")
        home_score = team_info.get("home", {}).get("score")
        if away_score is None or home_score is None:
            return None
        if home_score == away_score:
            return {"summary_type": "경기결과", "detail_text": "무승부"}
        away_code = team_info.get("away", {}).get("code")
        home_code = team_info.get("home", {}).get("code")
        winner = home_code if home_score > away_score else away_code
        if not winner:
            return None
        return {"summary_type": "경기결과", "detail_text": f"{winner} 승"}
