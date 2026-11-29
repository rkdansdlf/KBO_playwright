"""Modular components for game detail and relay collection workflows."""

from __future__ import annotations

from src.services.game_collection.models import (
    DETAIL_COLLECTION_FAILURE_REASONS_NON_RETRYABLE,
    DETAIL_COLLECTION_FAILURE_REASONS_RETRYABLE,
    DETAIL_IMPOSSIBLE_STATUSES,
    GAME_SAVE_EXCEPTIONS,
    LAST_MONTH_OF_YEAR,
    ROW_FIELD_COUNT,
    DetailCrawler,
    DetailProcessingContext,
    ExistingGameData,
    GameCollectionConfig,
    GameCollectionItemResult,
    GameCollectionResult,
    GameCollectionTarget,
    RelayCrawler,
    RelayProcessingContext,
    RelaySaveOutcome,
    build_game_id_range,
)

__all__ = [
    "DETAIL_COLLECTION_FAILURE_REASONS_NON_RETRYABLE",
    "DETAIL_COLLECTION_FAILURE_REASONS_RETRYABLE",
    "DETAIL_IMPOSSIBLE_STATUSES",
    "GAME_SAVE_EXCEPTIONS",
    "LAST_MONTH_OF_YEAR",
    "ROW_FIELD_COUNT",
    "DetailCrawler",
    "DetailProcessingContext",
    "ExistingGameData",
    "GameCollectionConfig",
    "GameCollectionItemResult",
    "GameCollectionResult",
    "GameCollectionTarget",
    "RelayCrawler",
    "RelayProcessingContext",
    "RelaySaveOutcome",
    "build_game_id_range",
]
