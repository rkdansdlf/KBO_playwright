"""Modular components for GameDetailCrawler (Naver parser, KBO boxscore/batting/pitching parsers, validator)."""

from __future__ import annotations

from src.crawlers.game_detail.batting_parser import BattingParserMixin
from src.crawlers.game_detail.box_score_parser import BoxScoreParserMixin
from src.crawlers.game_detail.models import (
    DETAIL_CRAWLER_EXCEPTIONS,
    HITTER_FLOAT_KEYS,
    HITTER_HEADER_MAP,
    NAVER_RECORD_API_URL,
    NAVER_SCHEDULE_API_URL,
    NAVER_SPORTS_HEADERS,
    NAVER_TRANSPORT_NAME,
    PITCHER_FLOAT_KEYS,
    PITCHER_HEADER_MAP,
    BoxscoreCrawlContext,
    HitterPayloadContext,
    PitcherPayloadContext,
    PitcherResolutionContext,
    PlayerIdResolver,
)
from src.crawlers.game_detail.naver_parser import NaverRecordMixin
from src.crawlers.game_detail.pitching_parser import PitchingParserMixin
from src.crawlers.game_detail.validator import BoxScoreValidatorMixin

__all__ = [
    "DETAIL_CRAWLER_EXCEPTIONS",
    "HITTER_FLOAT_KEYS",
    "HITTER_HEADER_MAP",
    "NAVER_RECORD_API_URL",
    "NAVER_SCHEDULE_API_URL",
    "NAVER_SPORTS_HEADERS",
    "NAVER_TRANSPORT_NAME",
    "PITCHER_FLOAT_KEYS",
    "PITCHER_HEADER_MAP",
    "BattingParserMixin",
    "BoxScoreParserMixin",
    "BoxScoreValidatorMixin",
    "BoxscoreCrawlContext",
    "HitterPayloadContext",
    "NaverRecordMixin",
    "PitcherPayloadContext",
    "PitcherResolutionContext",
    "PitchingParserMixin",
    "PlayerIdResolver",
]
