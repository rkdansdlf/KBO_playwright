"""Schedule matching and Naver game ID mapping for the relay crawler.

These functions decide which Naver schedule entry corresponds to a KBO game.
They hold no crawler state and make no requests: the caller supplies the
candidate games, and the window and stadium/time hints are arguments rather than
attributes. ``RelayCrawler`` keeps thin delegating methods so existing callers
and tests see the same names.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta
from typing import Any

from src.constants import DATE_STR_LEN, GAME_ID_YEAR_LEN, KST
from src.crawlers.relay_models import (
    KBO_TO_NAVER_TEAM_CODE,
    RECENT_RELAY_DELAY_MINUTES,
    STALE_RELAY_DELAY_MINUTES,
    GameMatchContext,
)
from src.utils.date_helpers import parse_date_str
from src.utils.team_codes import normalize_kbo_game_id

__all__ = [
    "_time_diff_score",
    "expected_match_values",
    "game_time_mins",
    "is_team_in_id",
    "map_to_naver_id",
    "match_schedule_game",
    "naver_team_code",
    "resolve_dh_no",
    "schedule_game_has_team_match",
    "schedule_query_context",
    "schedule_query_dates",
    "score_date_match",
    "score_doubleheader",
    "score_stadium_match",
    "score_suffix_match",
    "score_team_match",
    "score_time_match",
]

logger = logging.getLogger(__name__)


def map_to_naver_id(kbo_game_id: str) -> str:
    """Convert KBO game ID (e.g., 20260412SKLG0) to Naver ID (e.g., 20260412SKLG02026).

    Args:
        kbo_game_id: Kbo Game ID.

    """
    year = kbo_game_id[:4]

    return f"{kbo_game_id}{year}"


def schedule_query_context(
    kbo_game_id: str | None = None,
    *,
    query_date: str | None = None,
) -> dict[str, str]:
    """Build the schedule lookup parameters for a game ID or an explicit date."""
    if kbo_game_id and len(kbo_game_id) >= DATE_STR_LEN:
        date_part = kbo_game_id[:8]
        year_part = date_part[:4]
    else:
        date_part = (query_date or "").replace("-", "")
        year_part = date_part[:4] if len(date_part) >= GAME_ID_YEAR_LEN else str(datetime.now(KST).year)

    query_date_str = query_date or f"{date_part[:4]}-{date_part[4:6]}-{date_part[6:8]}"
    if "20241110" <= date_part <= "20241124":
        return {
            "sectionId": "worldbaseball",
            "categoryId": "premier12",
            "seasonYear": year_part,
            "date": query_date_str,
        }
    return {
        "sectionId": "kbaseball",
        "categoryId": "kbo",
        "seasonYear": year_part,
        "date": query_date_str,
    }


def naver_team_code(code: str) -> str:
    """Translate a KBO team code to the code Naver uses."""
    return KBO_TO_NAVER_TEAM_CODE.get(str(code or "").strip(), str(code or "").strip())


def expected_match_values(kbo_game_id: str) -> tuple[str, str, str, str, str]:
    """Derive date, team codes, doubleheader number and season year from a game ID."""
    kbo_game_id = normalize_kbo_game_id(kbo_game_id)
    game_date = kbo_game_id[:8]
    away_code = naver_team_code(kbo_game_id[8:10])
    home_code = naver_team_code(kbo_game_id[10:12])
    doubleheader_no = kbo_game_id[-1] if kbo_game_id[-1:].isdigit() else "0"
    season_year = kbo_game_id[:4]
    return game_date, away_code, home_code, doubleheader_no, season_year


def schedule_game_has_team_match(game: dict[str, Any], away_code: str, home_code: str) -> bool:
    """Return whether a schedule entry names the expected away and home teams."""
    away_field = str(game.get("awayTeamCode") or "").strip()
    home_field = str(game.get("homeTeamCode") or "").strip()
    if not away_field and not home_field:
        return True
    return away_field == away_code and home_field == home_code


def schedule_query_dates(kbo_game_id: str, *, window_days: int) -> list[str]:
    """List the game date and the surrounding days to ask the schedule API about."""
    base_date = parse_date_str(kbo_game_id[:8])
    query_dates = [base_date.isoformat()]
    for offset in range(1, window_days + 1):
        query_dates.append((base_date + timedelta(days=offset)).isoformat())
        query_dates.append((base_date - timedelta(days=offset)).isoformat())
    return query_dates


def score_suffix_match(game_id: str, suffixes: dict) -> int:
    """Score how well a Naver game ID ends with the expected suffixes."""
    if game_id.endswith(suffixes["exact"]):
        return 100
    if game_id.endswith(suffixes["legacy"]):
        return 90
    if game_id.endswith(suffixes["team"]):
        return 80
    if suffixes["id_has_teams"] and suffixes["dh_no"] in game_id:
        return 20
    return 0


def score_team_match(g_away: str, g_home: str, away_code: str, home_code: str) -> tuple[int, bool]:
    """Score a candidate's team codes against the expected pairing."""
    teams_match = g_away == away_code and g_home == home_code
    if teams_match:
        return 50, True
    score = 0
    if g_away == away_code or g_home == home_code:
        score += 10
    if (g_away and g_away != away_code) or (g_home and g_home != home_code):
        score -= 150
    return score, False


def resolve_dh_no(
    ctx: GameMatchContext,
    dh_no_val: object,
) -> str:
    """Work out which game of a doubleheader this entry is."""
    dh_no_str = str(dh_no_val or "").strip()
    if dh_no_str in {"1", "2"}:
        return dh_no_str
    same_team_games = []
    for g in ctx.games:
        g_away_t = naver_team_code(str(g.get("awayTeamCode") or "").strip())
        g_home_t = naver_team_code(str(g.get("homeTeamCode") or "").strip())
        if (g_away_t == ctx.away_code and g_home_t == ctx.home_code) or (
            g_away_t == ctx.home_code and g_home_t == ctx.away_code
        ):
            g_date = str(g.get("gameDate") or "").replace("-", "").strip()
            if not g_date:
                g_id_temp = str(g.get("gameId") or "").strip()
                if len(g_id_temp) >= DATE_STR_LEN:
                    date_match = re.search(r"(\d{8})", g_id_temp)
                    if date_match:
                        g_date = date_match.group(1)
            if g_date == ctx.game_date_str:
                same_team_games.append(g)
    if len(same_team_games) > 1:
        same_team_games.sort(key=game_time_mins)
        try:
            return str(same_team_games.index(ctx.game) + 1)
        except ValueError:
            return "1"
    return "1"


def score_doubleheader(
    ctx: GameMatchContext,
    dh_no: str,
) -> int:
    """Score whether a candidate is the doubleheader game being looked for."""

    def is_dh_truthy(v: object) -> bool:
        """Return whether the dh truthy.

        Args:
            v: V.

        Returns:
            True if successful, False otherwise.

        """
        if isinstance(v, bool):
            return v
        if v is None:
            return False
        return str(v).strip().lower() in {"true", "y", "yes", "1", "2"}

    dh_val = ctx.game.get("doubleHeader")
    dh_no_val = ctx.game.get("doubleHeaderNo")
    is_dh = is_dh_truthy(dh_val) or is_dh_truthy(dh_no_val)

    g_dh = "0"
    if is_dh:
        g_dh = resolve_dh_no(ctx, dh_no_val)

    if g_dh == dh_no:
        return 30
    return -50


def score_date_match(game: dict, game_id: str, game_date_str: str) -> int:
    """Score a candidate on how closely its date matches the game date."""
    g_date = str(game.get("gameDate") or "").replace("-", "").strip()
    if not g_date and len(game_id) >= DATE_STR_LEN:
        date_match = re.search(r"(\d{8})", game_id)
        if date_match:
            g_date = date_match.group(1)
    if g_date == game_date_str:
        return 30
    if g_date and g_date[4:8] == game_date_str[4:8]:
        return 10
    return 0


def score_time_match(game: dict, game_time: str | None) -> int:
    """Score a candidate on how close its start time is to the expected one."""
    if not game_time:
        return 0
    g_start_time = str(game.get("gameStartTime") or game.get("startTime") or "").strip()
    if not g_start_time:
        return 0
    try:
        k_time_clean = re.sub(r"[^\d:]", "", game_time)
        g_time_clean = re.sub(r"[^\d:]", "", g_start_time)
        if ":" not in k_time_clean or ":" not in g_time_clean:
            return 0
        k_hours, k_mins = map(int, k_time_clean.split(":"))
        g_hours, g_mins = map(int, g_time_clean.split(":"))
    except ValueError, TypeError:
        logger.warning("Failed to compute time diff score")
        return 0
    else:
        diff_mins = abs((k_hours * 60 + k_mins) - (g_hours * 60 + g_mins))
        return _time_diff_score(diff_mins)


def score_stadium_match(game: dict, stadium: str | None) -> int:
    """Score a candidate on whether its stadium matches."""
    if not stadium:
        return 0
    g_stadium = str(game.get("stadium") or game.get("place") or "").strip().lower()
    if g_stadium == stadium.strip().lower():
        return 30
    return 0


def game_time_mins(game: dict) -> int:
    """Read a start time as minutes after midnight, or 0 when absent."""
    t = str(game.get("gameStartTime") or game.get("startTime") or "").strip()
    t_clean = re.sub(r"[^\d:]", "", t)
    if ":" in t_clean:
        try:
            h, m = map(int, t_clean.split(":"))
            return h * 60 + m
        except ValueError, TypeError:
            pass
    return 0


def match_schedule_game(
    kbo_game_id: str,
    games: list[dict[str, Any]],
    *,
    allow_team_fallback: bool = True,
    stadium: str | None = None,
    game_time: str | None = None,
) -> dict[str, Any] | None:
    """Match a KBO game ID to a Naver schedule game object using a scoring system.

    Args:
        kbo_game_id: Kbo Game ID.
        games: Games.
        allow_team_fallback: Allow Team Fallback.
        stadium: Stadium.
        game_time: Game Time.

    """
    game_date_str, away_code, home_code, dh_no, season_year = expected_match_values(kbo_game_id)

    exact_suffix = f"{game_date_str[4:8]}{away_code}{home_code}{dh_no}{season_year}"
    team_suffix = f"{away_code}{home_code}{dh_no}{season_year}"
    legacy_suffix = f"{game_date_str[4:8]}{away_code}{home_code}{dh_no}"

    candidates = []
    for game in games:
        game_id = str(game.get("gameId") or "").strip()
        g_away_raw = naver_team_code(str(game.get("awayTeamCode") or "").strip())
        g_home_raw = naver_team_code(str(game.get("homeTeamCode") or "").strip())
        is_reversed = bool(game.get("reversedHomeAway"))
        has_response_teams = bool(g_away_raw and g_home_raw)
        any_full_team_match = False

        best_iter_score = -1000
        for swapped in [False, True]:
            score = 0
            g_away = g_home_raw if swapped else g_away_raw
            g_home = g_away_raw if swapped else g_home_raw

            cur_exact = f"{game_date_str[4:8]}{home_code}{away_code}{dh_no}{season_year}" if swapped else exact_suffix
            cur_legacy = f"{game_date_str[4:8]}{home_code}{away_code}{dh_no}" if swapped else legacy_suffix
            suffixes = {
                "exact": cur_exact,
                "legacy": cur_legacy,
                "team": team_suffix,
                "id_has_teams": is_team_in_id(away_code, game_id) and is_team_in_id(home_code, game_id),
                "dh_no": dh_no,
            }
            score += score_suffix_match(game_id, suffixes)

            team_score, teams_match = score_team_match(g_away, g_home, away_code, home_code)
            score += team_score
            any_full_team_match = any_full_team_match or teams_match

            if swapped == is_reversed and teams_match:
                score += 10

            best_iter_score = max(best_iter_score, score)

        score = best_iter_score
        if has_response_teams and not any_full_team_match:
            score -= 200

        if len(game_id) >= DATE_STR_LEN:
            g_mmdd = game_id[4:8]
            k_mmdd = game_date_str[4:8]
            if g_mmdd.isdigit() and g_mmdd != k_mmdd:
                score -= 100

        match_ctx = GameMatchContext(
            game=game,
            games=games,
            away_code=away_code,
            home_code=home_code,
            game_date_str=game_date_str,
        )
        score += score_doubleheader(match_ctx, dh_no)
        score += score_date_match(game, game_id, game_date_str)
        score += score_time_match(game, game_time)
        score += score_stadium_match(game, stadium)

        candidates.append((game, score))

    if not candidates:
        return None

    best_game, best_score = max(candidates, key=lambda x: x[1])
    threshold = 80 if allow_team_fallback else 120
    if best_score < threshold:
        logger.info(
            "Scores for %s: best=%s, score=%d, below threshold=%d",
            kbo_game_id,
            best_game.get("gameId"),
            best_score,
            threshold,
        )
        return None

    logger.info("Matched %s to Naver gameId=%s score=%d", kbo_game_id, best_game.get("gameId"), best_score)
    return best_game


def is_team_in_id(team_code: str, game_id: str) -> bool:
    """Check if a team code (modern or legacy) is present in the game ID string.

    Args:
        team_code: Team Code.
        game_id: Game ID.

    """
    if team_code in game_id:
        return True
    # Check for legacy equivalents commonly found in Naver IDs
    legacy_map = {"KIA": "HT", "SSG": "SK", "WO": "KH", "DO": "OB", "KH": "WO"}
    legacy = legacy_map.get(team_code)
    return bool(legacy and legacy in game_id)


def _time_diff_score(diff_mins: int) -> int:
    if diff_mins == 0:
        return 25
    if diff_mins <= RECENT_RELAY_DELAY_MINUTES:
        return 15
    if diff_mins > STALE_RELAY_DELAY_MINUTES:
        return -30
    return -10
