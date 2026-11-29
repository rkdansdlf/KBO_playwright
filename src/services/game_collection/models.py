"""Models, protocols, constants, and pure helpers for game collection services."""

from __future__ import annotations

import asyncio
import inspect
import logging
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import TYPE_CHECKING, Any, Protocol, cast

from sqlalchemy.exc import SQLAlchemyError

from src.constants import DATE_STR_LEN
from src.crawlers.failure_taxonomy import FailureCode
from src.crawlers.game_detail_outcome import (
    PARTIAL_DETAIL_REASON,
    GameDetailAttempt,
    GameDetailStatus,
    has_full_detail_rows,
    has_partial_detail_anchor,
)
from src.repositories.crawl_execution_repository import join_source_urls
from src.utils.game_status import GAME_STATUS_CANCELLED, GAME_STATUS_POSTPONED

if TYPE_CHECKING:
    from collections.abc import Callable

    from src.services.game_write_contract import GameWriteContract, GameWriteSource

logger = logging.getLogger(__name__)

#: Everything a database write can raise, whatever the driver happens to use.
GAME_SAVE_EXCEPTIONS = (SQLAlchemyError, TimeoutError, OSError, RuntimeError, ValueError, TypeError)
LAST_MONTH_OF_YEAR = 12
DETAIL_IMPOSSIBLE_STATUSES = (GAME_STATUS_CANCELLED, GAME_STATUS_POSTPONED)
ROW_FIELD_COUNT = 2

DETAIL_COLLECTION_FAILURE_REASONS_RETRYABLE = {
    "naver_rate_limited",
    "no_detail_payload",
    "incomplete_detail",
    "navigation_error",
    "timeout",
    "exception",
    "missing",
    PARTIAL_DETAIL_REASON,
    "hitter_totals_mismatch",
    "inning_score_mismatch",
}
DETAIL_COLLECTION_FAILURE_REASONS_NON_RETRYABLE = {
    "naver_record_unavailable",
    "naver_record_malformed",
    "filtered",
    "save_failed",
    "detail_payload_filtered",
    "detail_save_failed",
    "cancelled",
}


class DetailCrawler(Protocol):
    """Protocol for game detail crawlers consumed by collection orchestration."""

    async def crawl_games(
        self,
        games: list[dict[str, str]],
        concurrency: int | None = None,
        *,
        lightweight: bool = False,
    ) -> list[dict[str, Any]]:
        """Crawl game details for the given game list."""
        ...

    async def close(self) -> None:
        """Close the crawler."""
        ...


class RelayCrawler(Protocol):
    """Protocol for play-by-play relay crawlers consumed by collection orchestration."""

    async def crawl_game_events(self, game_id: str) -> dict[str, Any] | None:
        """Crawl game events for a given game ID."""
        ...

    async def close(self) -> None:
        """Close the crawler."""
        ...


@dataclass(frozen=True)
class GameCollectionTarget:
    """Normalized game target (game_id + compact game_date)."""

    game_id: str
    game_date: str

    def as_crawler_input(self) -> dict[str, str]:
        """Convert to the dict shape expected by detail crawlers."""
        return {"game_id": self.game_id, "game_date": self.game_date}


@dataclass(frozen=True)
class ExistingGameData:
    """Presence flags for already-stored detail and relay datasets."""

    has_detail: bool = False
    has_relay: bool = False


@dataclass
class GameCollectionItemResult:
    """Per-game status record populated during a collection run."""

    game_id: str
    game_date: str
    detail_status: str = "pending"
    relay_status: str = "not_requested"
    detail_saved: bool = False
    relay_rows_saved: int = 0
    failure_reason: str | None = None


@dataclass
class GameCollectionResult:
    """Aggregate counters and per-game outcomes for a collection run."""

    total_targets: int = 0
    detail_targets: int = 0
    detail_saved: int = 0
    detail_failed: int = 0
    detail_skipped_existing: int = 0
    runs_unopened: int = 0
    runs_unfinalized: int = 0
    relay_targets: int = 0
    relay_saved_games: int = 0
    relay_rows_saved: int = 0
    relay_runs_unopened: int = 0
    relay_runs_unfinalized: int = 0
    relay_missing: int = 0
    relay_skipped_existing: int = 0
    processed_game_ids: list[str] = field(default_factory=list)
    items: dict[str, GameCollectionItemResult] = field(default_factory=dict)


@dataclass
class GameCollectionConfig:
    """Runtime options for detail and relay collection workflows."""

    relay_crawler: RelayCrawler | None = None
    force: bool = False
    concurrency: int | None = None
    relay_requires_detail: bool = True
    should_save_detail: Callable[[dict[str, Any]], bool] | None = None
    pause_every: int | None = None
    pause_seconds: float = 0.0
    log: Callable[[str], None] = logger.info
    write_contract: GameWriteContract | None = None
    source_stage: str = "detail"
    source_crawler: str | None = None
    source_reason: str = "detail_recovery"
    relay_source_reason: str = "relay_recovery"


@dataclass
class DetailProcessingContext:
    """Shared context threaded across detail collection helpers."""

    detail_crawler: DetailCrawler
    contract: GameWriteContract
    detail_source: GameWriteSource
    cfg: GameCollectionConfig
    result: GameCollectionResult
    detail_ready: set[str]


@dataclass
class RelayProcessingContext:
    """Shared context threaded across relay collection helpers."""

    relay_crawler: RelayCrawler
    contract: GameWriteContract
    cfg: GameCollectionConfig
    result: GameCollectionResult


@dataclass(frozen=True)
class RelaySaveOutcome:
    """Outcome of one relay persistence attempt, separating empty vs DB error."""

    rows: int
    error_code: str | None = None
    error_message: str | None = None


def build_game_id_range(year: int, month: int | None) -> tuple[str, str]:
    """Return inclusive-start, exclusive-end YYYYMMDD bounds for a year or month."""
    if month:
        start = date(year, month, 1)
        end = date(year + 1, 1, 1) if month == LAST_MONTH_OF_YEAR else date(year, month + 1, 1)
    else:
        start = date(year, 1, 1)
        end = date(year + 1, 1, 1)
    return start.strftime("%Y%m%d"), end.strftime("%Y%m%d")


def accepts_lightweight(crawl: object) -> bool:
    """Return whether ``crawl`` accepts a ``lightweight`` keyword parameter."""
    if not callable(crawl):
        return False
    try:
        return "lightweight" in inspect.signature(crawl).parameters
    except TypeError, ValueError:
        return False


def is_full_success(attempt: GameDetailAttempt | None, payload: dict[str, Any]) -> bool:
    """Return whether the stored payload satisfied the requested detail completeness."""
    if attempt is not None:
        return attempt.status == GameDetailStatus.SUCCESS
    return has_full_detail_rows(payload)


def save_failure_cause(persist_cause: tuple[str, str] | None) -> tuple[str, str]:
    """Return the failure code and message for a detail write that did not succeed."""
    if persist_cause is not None:
        return persist_cause
    return (FailureCode.VALIDATION_QUALITY.value, "detail save rejected by quality gate")


def get_value(obj: object, key: str) -> object | None:
    """Read ``key`` from either a dict or an object attribute."""
    if isinstance(obj, dict):
        return obj.get(key)
    return getattr(obj, key, None)


def format_game_date(value: object, *, fallback_game_id: str) -> str:
    """Normalize a date/datetime/string into compact ``YYYYMMDD``."""
    if isinstance(value, datetime):
        return value.strftime("%Y%m%d")
    if isinstance(value, date):
        return value.strftime("%Y%m%d")
    text = str(value or "").replace("-", "").strip()
    if len(text) == DATE_STR_LEN and text.isdigit():
        return text
    return str(fallback_game_id)[:8]


def get_failure_reason(crawler: object, game_id: str) -> str | None:
    """Read ``get_last_failure_reason`` from a crawler when implemented."""
    getter = getattr(crawler, "get_last_failure_reason", None)
    if not callable(getter):
        return None
    try:
        result = getter(game_id)
        return cast("str | None", result)
    except (RuntimeError, TypeError, ValueError) as exc:
        logger.warning("Failed to get last failure reason from crawler: %s", exc)
        return None


def requested_source_url(crawler: object, game_id: str) -> str | None:
    """Join the URLs requested by ``crawler`` for ``game_id`` into the ledger format."""
    getter = getattr(crawler, "get_requested_urls", None)
    if not callable(getter):
        return None
    try:
        return join_source_urls(getter(game_id))
    except (RuntimeError, TypeError, ValueError) as exc:
        logger.warning("Failed to get requested URLs from crawler: %s", exc)
        return None


def normalize_detail_failure_reason(raw_reason: str | None, *, default: str) -> str:
    """Canonicalize raw crawler/save failure strings into the collection vocabulary."""
    reason = (raw_reason or "").strip().lower()
    if not reason:
        return default
    if reason in DETAIL_COLLECTION_FAILURE_REASONS_NON_RETRYABLE:
        normalized = {
            "filtered": "filtered",
            "detail_payload_filtered": "filtered",
            "save_failed": "save_failed",
            "detail_save_failed": "save_failed",
        }
        return normalized.get(reason, reason)
    if reason in DETAIL_COLLECTION_FAILURE_REASONS_RETRYABLE:
        return reason
    return default


def has_required_detail_rows(payload: dict[str, Any]) -> bool:
    """Return whether a detail payload has full boxscore rows or a partial anchor."""
    return has_full_detail_rows(payload) or has_partial_detail_anchor(payload)


async def maybe_pause(
    index: int,
    pause_every: int | None,
    pause_seconds: float,
    log: Callable[[str], None],
) -> None:
    """Optionally pause every ``pause_every`` items during batch sweeps."""
    if not pause_every or pause_every <= 0 or pause_seconds <= 0:
        return
    if index % pause_every == 0:
        log(f"[PAUSE] Sleeping for {pause_seconds:g}s before continuing...")
        await asyncio.sleep(pause_seconds)
