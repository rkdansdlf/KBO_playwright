"""constants 모듈."""

from __future__ import annotations

from http import HTTPStatus
from zoneinfo import ZoneInfo

HTTP_OK = HTTPStatus.OK

KST = ZoneInfo("Asia/Seoul")

DATE_STR_LEN = 8
SHA256_HEX_LEN = 64
RAG_EMBEDDING_DIMENSION = 1536

#: The pgvector type the dense search casts to. It is also the type the physical
#: index must cover: pgvector matches an index to a query by *expression*, so a
#: cast applied to the indexed column is a different shape from the bare column
#: and neither index can serve the other. The shape has been swapped three times
#: -- plain ``vector`` until 2026-12-07, ``halfvec`` while a halfvec HNSW index
#: existed, plain ``vector`` again after the 2026-12-13 restore -- and each swap
#: left the code and the catalog disagreeing in silence, visible only as a
#: sequential scan. Both the expression builder and the index audit read this
#: declaration so they cannot disagree with each other.
RAG_DENSE_VECTOR_TYPE = "vector"

#: The distance operator the dense search orders by. The metric it names decides
#: which operator class an index needs, so the class is derived from it below
#: instead of restated: an operator swapped without its index shape is the same
#: silent sequential scan approached from the other side.
RAG_DENSE_DISTANCE_OPERATOR = "<=>"

#: The operator class suffix pgvector uses for each distance operator.
RAG_DENSE_OPCLASS_BY_OPERATOR: dict[str, str] = {
    "<=>": "cosine_ops",
    "<->": "l2_ops",
    "<#>": "ip_ops",
}

#: The operator class an index needs to answer the query above.
RAG_DENSE_INDEX_OPERATOR_CLASS = f"{RAG_DENSE_VECTOR_TYPE}_{RAG_DENSE_OPCLASS_BY_OPERATOR[RAG_DENSE_DISTANCE_OPERATOR]}"

GAME_ID_YEAR_START = 0
GAME_ID_YEAR_END = 4
GAME_ID_YEAR_LEN = 4
GAME_ID_MIN_LEN = 10
GAME_ID_FULL_LEN = 12

KBO_FOUNDING_YEAR = 1982
KBO_EARLY_ERA_END = 1985
KBO_MID_80S_ERA_END = 1988
KBO_MID_90S_ERA_END = 1995
KBO_90S_ERA_END = 1999
KBO_MILLENNIUM_ERA_END = 2000
KBO_2000S_ERA_END = 2001
#: First season whose game bodies (boxscores, play-by-play) were collected.
#: Seasons before it hold a score and no body, so anything that needs per-game
#: counts for them must read the schedule instead.
KBO_COLLECTED_START_YEAR = 2001
KBO_PLAYOFF_ERA_END = 2006
KBO_SEMI_PLAYOFF_ERA_END = 2014
KBO_QUALITY_AUDIT_START_YEAR = 2020
#: Oldest season with no published boxscore bodies. Those rows carry a score
#: and no body, and a date-ordered crawl sweep rewrote ``game_status`` on
#: them, so ``game_status`` no longer says which games were played.
KBO_SOURCE_LIMITED_START_YEAR = 1982
#: Automatic jobs must never write games before this year. Older rows require
#: an explicit operator run with game IDs (see auto-healer historical guard).
AUTO_HEAL_HISTORY_FLOOR_YEAR = 2001
KBO_MAX_VALID_SEASON = 2030
KBO_MAX_GAMES_PER_SEASON = 165
KBO_MAX_HOME_RUNS_PER_SEASON = 65
KBO_MAX_WINS_PER_SEASON = 35

MIN_KBO_PLAYER_ID = 10_000

MAX_INNINGS = 9
MAX_OUTS = 3

BOXSCORE_TEAM_ROWS = 2

SURROGATE_PLAYER_ID_BOUNDARY = 900000

BASE_STATE_FIRST = 1
BASE_STATE_SECOND = 2
BASE_STATE_THIRD = 4

#: Game.stadium venue label -> stadiums.stadium_id (best effort; labels vary).
VENUE_TO_STADIUM_ID: dict[str, str] = {
    "잠실": "JAMSIL",
    "문학": "MUNHAK",
    "인천": "MUNHAK",
    "고척": "GOCHEOK",
    "수원": "SUWON",
    "사직": "SAJIK",
    "부산": "SAJIK",
    "대구": "DAEGU",
    "창원": "CHANGWON",
    "마산": "CHANGWON",
    "광주": "GWANGJU",
    "대전": "HANBAT",
    "한화생명볼파크": "HANBAT",
}

IP_FRAC_THIRD = 33
IP_FRAC_TWO_THIRDS = 66

#: The row the relay feed writes to close a finished game.
#:
#: It is the strongest local evidence that a game was played to the end: the feed
#: itself says so, whatever the stored innings or the status column claim. Two
#: readers depend on it -- the relay completion judge, and the status derivation
#: that would otherwise call a relay-only game cancelled -- so the literal lives
#: here rather than in either of them. Copies drift; a shared constant cannot.
#:
#: It also separates a game that stopped early from one whose
#: ``game_inning_scores`` carry trailing zero innings: every 2025-03-22 game is
#: recorded to the 12th inning while its play-by-play ends at the 9th with this
#: marker, so an inning-count test alone calls 736 healthy 2025 games incomplete.
FINAL_PBP_MARKER = "====================================="
