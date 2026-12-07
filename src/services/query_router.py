"""Route KBO questions to structured retrieval or document retrieval."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from src.services.kbo_entity_resolver import ResolvedKboEntities, resolve_kbo_entities

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from src.utils.kbo_entity_extractor import ExtractedKboEntities


class QueryIntent(StrEnum):
    """Classify the dominant information need in a KBO question."""

    STAT_QUERY = "STAT_QUERY"
    ENTITY_LOOKUP = "ENTITY_LOOKUP"
    GAME_QUERY = "GAME_QUERY"
    RULE_QUERY = "RULE_QUERY"
    HISTORICAL_QUERY = "HISTORICAL_QUERY"
    EXPLANATION_QUERY = "EXPLANATION_QUERY"
    MIXED_QUERY = "MIXED_QUERY"


class RetrievalRoute(StrEnum):
    """Select the source of truth for a query plan."""

    STRUCTURED = "STRUCTURED"
    DOCUMENT = "DOCUMENT"
    MIXED = "MIXED"


#: Explicit source filters the structured retriever can answer from a table.
#: An unrecognized source must not be promoted to STRUCTURED.
STRUCTURED_SOURCE_TABLES: frozenset[str] = frozenset({"awards", "game", "team_history", "teams"})
AWARD_TERMS = ("수상자", "MVP", "골든글러브", "신인상", "수비상")
TEAM_HISTORY_TERMS = ("팀 역사", "역사", "순위와 구장")
TEAM_INFO_TERMS = ("연고지", "홈구장", "구장")
#: "경기 일정" asks for fixtures; the game table holds results. Keep it DOCUMENT.
GAME_RESULT_TERMS = ("결과", "스코어", "대진")
SCHEDULE_TERMS = ("일정",)


def infer_structured_source(
    query: str,
    extracted: ExtractedKboEntities,
    intent: QueryIntent,
) -> str | None:
    """Infer which structured table can answer a natural-language question.

    The signals are deliberately narrow: a dated game, an award winner with a
    season, a season/team history, or a team's ballpark. The 100-case routing
    golden set contains none of them, so this does not change its contract.
    Both the router and the retriever call this one function instead of keeping
    a second copy of the signals.
    """
    # A fixture question ("경기 일정") cannot be answered from completed
    # results; a date alone must not promote it (audit D-5, 2026-12-07).
    if intent is QueryIntent.GAME_QUERY and extracted.game_date and not _has_any(query, SCHEDULE_TERMS):
        return "game"
    if (
        intent is QueryIntent.GAME_QUERY
        and extracted.season_year
        and extracted.team_id
        and _has_any(query, GAME_RESULT_TERMS)
    ):
        return "game"
    if extracted.season_year and _has_any(query, AWARD_TERMS):
        return "awards"
    if extracted.season_year and extracted.team_id and _has_any(query, TEAM_HISTORY_TERMS):
        return "team_history"
    if extracted.team_id and _has_any(query, TEAM_INFO_TERMS):
        return "teams"
    return None


STAT_TERMS = (
    "타율",
    "출루율",
    "장타율",
    "ops",
    "홈런",
    "안타",
    "타점",
    "타격 성적",
    "투구 성적",
    "득점",
    "도루",
    "삼진",
    "볼넷",
    "평균자책점",
    "방어율",
    "평자",
    "승수",
    "세이브",
    "홀드",
    "이닝",
    "순위",
    "승률",
)
RULE_TERMS = (
    "규정",
    "규칙",
    "abs",
    "판정",
    "허용",
    "금지",
    "스트라이크존",
    "주자",
    "베이스",
    "투구",
    "떠나",
    "되나요",
    "되나",
)
EXPLANATION_TERMS = ("왜", "이유", "설명", "분석", "원인")
PROFILE_TERMS = ("프로필", "누구", "정보", "선수")
GAME_TERMS = ("경기", "스코어", "결과", "승부", "대진", "한국시리즈")


@dataclass(frozen=True)
class QueryPlan:
    """Describe routing, resolved entities, and retrieval filters for one query."""

    query: str
    intent: QueryIntent
    route: RetrievalRoute
    entities: ResolvedKboEntities
    stat_type: str | None
    filters: dict[str, Any]
    timings: dict[str, float] = field(default_factory=dict)

    def to_analysis(self) -> dict[str, Any]:
        """Serialize the plan for an internal retrieval trace."""
        extracted = self.entities.extracted
        return {
            "intent": self.intent.value,
            "route": self.route.value,
            "entities": {
                "team_id": extracted.team_id,
                "player_id": self.entities.player_id,
                "player_name": extracted.player_name,
                "season_year": extracted.season_year,
                "stadium": extracted.stadium,
                "stat_type": self.stat_type,
                "category": (
                    None if self.intent in {QueryIntent.STAT_QUERY, QueryIntent.MIXED_QUERY} else extracted.category
                ),
                "ambiguous_player": self.entities.ambiguous_player,
            },
            "filters": self.filters,
        }


def _stat_type(query: str) -> str | None:
    """Extract the canonical statistic requested by a query."""
    lowered = query.lower()
    stat_map = {
        "투구 성적": "era",
        "순위": "rank",
        "승률": "win_pct",
        "홈런": "home_runs",
        "안타": "hits",
        "타점": "rbi",
        "도루": "stolen_bases",
        "타율": "avg",
        "출루율": "obp",
        "장타율": "slg",
        "ops": "ops",
        "평균자책점": "era",
        "방어율": "era",
        "평자": "era",
        "승수": "wins",
        "세이브": "saves",
        "홀드": "holds",
        "이닝": "innings_pitched",
    }
    return next((value for term, value in stat_map.items() if term in lowered), None)


def _has_any(query: str, terms: tuple[str, ...]) -> bool:
    """Return whether a query contains at least one term."""
    lowered = query.lower()
    return any(term in lowered for term in terms)


def _classify(query: str, stat_type: str | None) -> QueryIntent:
    """Classify a query using deterministic domain signals."""
    has_explanation = _has_any(query, EXPLANATION_TERMS)
    has_stat = stat_type is not None or _has_any(query, STAT_TERMS)
    if has_stat and has_explanation:
        return QueryIntent.MIXED_QUERY
    if has_stat:
        return QueryIntent.STAT_QUERY
    return next(
        (
            intent
            for condition, intent in (
                (_has_any(query, RULE_TERMS), QueryIntent.RULE_QUERY),
                (_has_any(query, GAME_TERMS), QueryIntent.GAME_QUERY),
                (has_explanation, QueryIntent.EXPLANATION_QUERY),
                (_has_any(query, PROFILE_TERMS), QueryIntent.ENTITY_LOOKUP),
            )
            if condition
        ),
        QueryIntent.HISTORICAL_QUERY,
    )


class QueryRouter:
    """Build a source-aware retrieval plan without invoking an LLM."""

    def __init__(self, session: Session) -> None:
        """Initialize the router with the structured database session."""
        self.session = session

    def plan(
        self,
        query: str,
        *,
        category: str | None = None,
        filters: dict[str, Any] | None = None,
    ) -> QueryPlan:
        """Build a query plan and resolve entity filters before retrieval."""
        started = time.perf_counter()
        stat_started = time.perf_counter()
        stat_type = _stat_type(query)
        intent = _classify(query, stat_type)
        classify_ms = round((time.perf_counter() - stat_started) * 1000, 3)
        explicit_filters = dict(filters or {})
        resolve_started = time.perf_counter()
        entities = resolve_kbo_entities(
            self.session,
            query,
            explicit_filters,
            extract_player=intent not in {QueryIntent.RULE_QUERY, QueryIntent.EXPLANATION_QUERY},
        )
        resolver_ms = round((time.perf_counter() - resolve_started) * 1000, 3)
        merged_filters = entities.to_filters()
        merged_filters.update(explicit_filters)
        inferred_source = infer_structured_source(query, entities.extracted, intent)
        if inferred_source and "source_table" not in explicit_filters:
            merged_filters["source_table"] = inferred_source

        if category:
            merged_filters["document_type"] = category
        if intent in {QueryIntent.STAT_QUERY, QueryIntent.MIXED_QUERY}:
            merged_filters.pop("document_type", None)
        if intent in {QueryIntent.RULE_QUERY, QueryIntent.EXPLANATION_QUERY}:
            merged_filters.pop("player_name", None)

        has_structured_entity = bool(entities.player_id or entities.extracted.team_id or entities.extracted.season_year)
        if intent in {QueryIntent.STAT_QUERY, QueryIntent.ENTITY_LOOKUP} and has_structured_entity:
            route = RetrievalRoute.STRUCTURED
        elif intent is QueryIntent.MIXED_QUERY and has_structured_entity:
            route = RetrievalRoute.MIXED
        else:
            route = RetrievalRoute.DOCUMENT

        # An explicit or inferred supported source_table is a statement about
        # where the answer lives; free-text intent classification alone cannot
        # see it. Caller-supplied filters always win over the inference.
        if merged_filters.get("source_table") in STRUCTURED_SOURCE_TABLES:
            route = RetrievalRoute.STRUCTURED

        return QueryPlan(
            query=query,
            intent=intent,
            route=route,
            entities=entities,
            stat_type=stat_type,
            filters=merged_filters,
            timings={
                "classifier": classify_ms,
                "resolver": resolver_ms,
                "router": round((time.perf_counter() - started) * 1000, 3),
            },
        )
