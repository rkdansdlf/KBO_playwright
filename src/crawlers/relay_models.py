"""Constants and context value objects shared by the relay crawler and its parsers."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from sqlalchemy.exc import SQLAlchemyError

if TYPE_CHECKING:
    from src.crawlers.relay_outcome import InningStop

__all__ = [
    "KBO_TO_NAVER_TEAM_CODE",
    "PARSER_VERSION",
    "RECENT_RELAY_DELAY_MINUTES",
    "RELAY_CRAWL_EXCEPTIONS",
    "RELAY_HTTP_TIMEOUT_SECONDS",
    "RELAY_TRANSPORT_NAME",
    "SOURCE_SCHEMA_VERSION",
    "STALE_RELAY_DELAY_MINUTES",
    "GameMatchContext",
    "NaverEventContext",
    "NaverHeaderRowContext",
    "NaverPbpRowContext",
    "NaverSegmentIdentity",
    "_InningFetch",
]


RECENT_RELAY_DELAY_MINUTES = 30
STALE_RELAY_DELAY_MINUTES = 120

PARSER_VERSION = "2026-05-31-v1"
SOURCE_SCHEMA_VERSION = "naver-relay-v1"


#: Circuit-breaker registry name for this crawler's Naver transport.
RELAY_TRANSPORT_NAME = "relay_naver"

#: Per-request timeout for both Naver endpoints this crawler uses.
RELAY_HTTP_TIMEOUT_SECONDS = 10.0

RELAY_CRAWL_EXCEPTIONS = (
    json.JSONDecodeError,
    SQLAlchemyError,
    RuntimeError,
    ValueError,
    TypeError,
    KeyError,
    IndexError,
    OSError,
)


KBO_TO_NAVER_TEAM_CODE = {
    "PA": "PN",  # Panama -> PN (Naver)
    "DB": "DO",  # Doosan (OB) -> DO (Naver)
    "KH": "WO",  # Kiwoom -> WO (Naver uses WO for Heroes franchise)
    "NX": "WO",  # Nexen -> WO
    "HT": "KIA",  # KIA (HT) -> KIA (Naver)
    "SK": "SSG",  # SSG (SK) -> SSG (Naver)
    "DR": "DREAM",  # Dream All-Star
    "NA": "NANUM",  # Nanum All-Star
    "KR": "KOREA",  # National Team
}


@dataclass
class GameMatchContext:
    """GameMatchContext class."""

    game: dict[str, Any]
    games: list[dict[str, Any]]
    away_code: str
    home_code: str
    game_date_str: str


@dataclass
class NaverSegmentIdentity:
    """NaverSegmentIdentity class."""

    payload_hash: str
    inning: int | None
    half: str | None
    segment_index: int
    log_index: int
    text: str


@dataclass
class NaverHeaderRowContext:
    """NaverHeaderRowContext class."""

    payload_hash: str
    inning: int
    half: str
    segment_index: int
    segment_title: str
    row_index: int


@dataclass
class NaverPbpRowContext:
    """NaverPbpRowContext class."""

    payload_hash: str
    inning: int
    half: str
    segment_index: int
    log_index: int
    description: str
    pitcher_name: str | None
    batter_name: str | None
    row_index: int


@dataclass
class NaverEventContext:
    """NaverEventContext class."""

    sequence: int
    inning: int
    half: str
    description: str
    batter_name: str | None
    pitcher_name: str | None
    home_score: int
    away_score: int
    base_state: int
    outs: int
    provider_log_id: str
    source_row_index: int
    balls: int
    strikes: int


@dataclass(frozen=True)
class _InningFetch:
    """What one pass over innings 1..15 produced, and why it stopped.

    `innings_fetched` is what makes an empty inning interpretable: zero means the
    first inning was empty, which is an absence, while a larger count means the
    game simply ended.
    """

    relays: list[dict[str, Any]]
    stop: InningStop
    failure_reason: str | None = None
    innings_fetched: int = 0
    naver_game_id: str | None = None
    resolution_attempted: bool = False
