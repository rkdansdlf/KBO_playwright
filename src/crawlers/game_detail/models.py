"""Shared models, constants, and coercion helpers for GameDetailCrawler."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from playwright.async_api import Error as PlaywrightError

from src.crawlers.failure_taxonomy import FailureCode
from src.utils.team_codes import VALID_TEAM_CODES, resolve_team_code, season_team_code

if TYPE_CHECKING:
    from playwright.async_api import Page

MIN_SCOREBOARD_TEAM_ROWS = 2
RHE_COLUMN_COUNT = 3
MIN_SCOREBOARD_CELL_COUNT = RHE_COLUMN_COUNT + 1
RHE_HITS_INDEX = 1
RHE_ERRORS_INDEX = 2
DURATION_PART_COUNT = 2
PARK_JUNYOUNG_RESOLUTION_ROW_THRESHOLD = 4
PARK_JUNYOUNG_ERA_THRESHOLD = 3.0
PARK_JUNYOUNG_SPECIAL_SEASON = 2026
LG_LEE_BYUNGKYU_VET_ID = 97109
LG_LEE_BYUNGKYU_JR_ID = 76100

NAVER_RECORD_API_URL = "https://api-gw.sports.naver.com/schedule/games/{naver_id}/record"
#: Circuit-breaker name for the Naver record transport.
NAVER_TRANSPORT_NAME = "game_detail_naver"
NAVER_SPORTS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.0 Mobile/15E148 Safari/604.1",
    "Origin": "https://m.sports.naver.com",
    "Referer": "https://m.sports.naver.com/",
}
NAVER_BATTER_STARTER_MAX_ORDER = 9
NAVER_SCHEDULE_API_URL = "https://api-gw.sports.naver.com/schedule/today-games"
#: How many days around the game date to scan when the direct Naver ID fails.
SCHEDULE_RESOLUTION_WINDOW_DAYS = 3

HITTER_HEADER_MAP = {
    "타석": "plate_appearances",
    "타수": "at_bats",
    "득점": "runs",
    "안타": "hits",
    "2루타": "doubles",
    "3루타": "triples",
    "홈런": "home_runs",
    "타점": "rbi",
    "볼넷": "walks",
    "고의4구": "intentional_walks",
    "사구": "hbp",
    "삼진": "strikeouts",
    "도루": "stolen_bases",
    "도실": "caught_stealing",
    "희타": "sacrifice_hits",
    "희비": "sacrifice_flies",
    "병살": "gdp",
    "타율": "avg",
    "출루율": "obp",
    "장타율": "slg",
    "OPS": "ops",
    "ISO": "iso",
    "BABIP": "babip",
}

PITCHER_HEADER_MAP = {
    "이닝": "innings",
    "타자": "batters_faced",
    "투구수": "pitches",
    "피안타": "hits_allowed",
    "실점": "runs_allowed",
    "자책": "earned_runs",
    "피홈런": "home_runs_allowed",
    "홈런": "home_runs_allowed",
    "볼넷": "walks_allowed",
    "4사구": "walks_allowed",
    "사사구": "walks_allowed",
    "삼진": "strikeouts",
    "사구": "hit_batters",
    "폭투": "wild_pitches",
    "보크": "balks",
    "승": "wins",
    "패": "losses",
    "세": "saves",
    "홀드": "holds",
    "ERA": "era",
    "평균자책점": "era",
    "WHIP": "whip",
    "K/9": "k_per_nine",
    "BB/9": "bb_per_nine",
    "K/BB": "kbb",
}

HITTER_FLOAT_KEYS = {"avg", "obp", "slg", "ops", "iso", "babip"}
PITCHER_FLOAT_KEYS = {"era", "whip", "fip", "k_per_nine", "bb_per_nine", "kbb"}
DETAIL_CRAWLER_EXCEPTIONS = (
    PlaywrightError,
    TimeoutError,
    RuntimeError,
    ValueError,
    TypeError,
    KeyError,
    IndexError,
    OSError,
)

TEAM_CODE_TO_NAME: dict[str, str] = {
    "KIA": "KIA",
    "HT": "KIA",
    "OB": "두산",
    "DB": "두산",
    "SS": "삼성",
    "LT": "롯데",
    "LG": "LG",
    "KT": "KT",
    "NC": "NC",
    "KH": "키움",
    "WO": "키움",
    "HH": "한화",
    "SSG": "SSG",
    "SK": "SSG",
}

#: Payload source labels, so a consumer can tell which path answered.
_NAVER_SOURCE = "naver_record_api"
_KBO_SOURCE = "kbo_gamecenter"

#: Sentinel for a response that is not shaped like a Naver record envelope.
_MALFORMED_ENVELOPE: Any = object()

#: Primary-source codes expressed in the reason vocabulary used by game_collection_service.
_PRIMARY_REASONS: dict[str, str] = {
    FailureCode.FETCH_TIMEOUT.value: "timeout",
    FailureCode.FETCH_HTTP_ERROR.value: "naver_record_unavailable",
    FailureCode.FETCH_RATE_LIMITED.value: "naver_rate_limited",
    FailureCode.FETCH_NOT_FOUND.value: "naver_record_unavailable",
    FailureCode.FETCH_BLOCKED.value: "kbo_robots_blocked",
    FailureCode.PARSE_INVALID_FORMAT.value: "naver_record_malformed",
}


def _as_int(value: object) -> int | None:
    """Coerce a value to int or None."""
    if value is None:
        return None
    try:
        return int(str(value).strip())
    except TypeError, ValueError:
        return None


def _naver_rate_to_float(value: object) -> float | None:
    """Coerce a Naver rate string (e.g. '0.286') to float or None."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _team_code_to_name(code: str) -> str:
    return TEAM_CODE_TO_NAME.get(code.upper(), code)


def _season_detail_team_code(code: object, season_year: int | None) -> str | None:
    """Return the season code for a team token from any detail-page source."""
    if code is None or not str(code).strip():
        return None
    raw = str(code).strip()
    if raw.upper() in VALID_TEAM_CODES:
        return season_team_code(raw, season_year)
    return resolve_team_code(raw, season_year) or season_team_code(raw, season_year)


def _naver_record_data(payload: Any) -> Any:  # noqa: ANN401 - untrusted JSON
    """Return the ``recordData`` of a Naver record response."""
    if not isinstance(payload, dict):
        return _MALFORMED_ENVELOPE
    result = payload.get("result")
    if result is None:
        return {}
    if not isinstance(result, dict):
        return _MALFORMED_ENVELOPE
    record = result.get("recordData")
    if record is None:
        return {}
    if not isinstance(record, dict):
        return _MALFORMED_ENVELOPE
    return record


class PlayerIdResolver(Protocol):
    """Protocol for player identity lookup used during boxscore extraction."""

    def resolve_id(  # noqa: PLR0913 - matches PlayerIdResolver service contract
        self,
        player_name: str,
        team_code: str,
        season_year: int,
        *,
        uniform_no: str | None = None,
        is_pitcher: bool = False,
        position: str | None = None,
    ) -> int | None:
        """Resolve player ID from name and team information."""
        ...


@dataclass
class BoxscoreCrawlContext:
    """State bundle shared across GameCenter boxscore extraction methods."""

    page: Page
    game_id: str | None = None
    game_date: str | None = None
    team_info: dict[str, dict[str, Any]] | None = None
    season_year: int | None = None
    roster_map: dict[str, list[dict[str, Any]]] | None = None
    metadata: dict[str, Any] | None = None


@dataclass
class HitterPayloadContext:
    """Inputs for assembling a normalized hitter row payload."""

    row: dict[str, Any]
    idx: int
    player_name: str
    p_id: int | None
    uniform_no: str | None
    team_code: str | None
    team_side: str
    stats: dict[str, Any]
    extras: dict[str, Any]


@dataclass
class PitcherResolutionContext:
    """Inputs for resolving a pitcher's player ID from a boxscore table row."""

    row: dict[str, Any]
    rows: list[dict[str, Any]]
    idx: int
    player_name: str
    team_code: str | None
    season_year: int | None
    uniform_no: str | None


@dataclass
class PitcherPayloadContext:
    """Inputs for assembling a normalized pitcher row payload."""

    row: dict[str, Any]
    idx: int
    player_name: str
    p_id: int | None
    uniform_no: str | None
    team_code: str | None
    team_side: str
