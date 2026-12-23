"""Per-source chunk iterators for the RAG index build.

Extracted from :mod:`src.cli.rag.build_rag_index` to keep that entrypoint
readable. The set is closed: nothing here imports the entrypoint back.
"""

from __future__ import annotations

from typing import (
    TYPE_CHECKING,
    Any,
)

from src.cli.rag.build_rag_chunk_formatting import (
    _REGULAR_SEASON_CODE,
)
from src.cli.rag.rag_document_chunk_builders import (
    _DEFAULT_LANGUAGE,
)
from src.services.rag_index_identity import (
    stable_award_source_row_id,
    stable_player_movement_source_row_id,
    stable_team_history_source_row_id,
)

if TYPE_CHECKING:
    from collections.abc import (
        Iterator,
    )

    from sqlalchemy.orm import (
        Session,
    )

    from src.models.game import (
        Game,
    )


def _game_result_text(game: Game) -> str:
    """Say only what the row supports about the result.

    Three states used to arrive as one string. An empty ``winning_team`` was read
    as a draw and the literal " 승" was appended, so 2,713 games whose score this
    database never received (2001~2009; Naver never served those seasons) were
    described as "무승부 승" -- a draw that won, asserting a result nobody
    recorded. They are different claims:

    * a missing score is ``결과 미상`` -- the result is not known;
    * a level score is ``무승부`` -- the result is known and level;
    * a decided score with no winner named is ``결과 미확인`` -- the score decides
      it, but the column that names the winner is empty.

    Args:
        game: The ``Game`` row being rendered.

    Returns:
        The result phrase for the chunk body.

    """
    if game.winning_team:
        return f"{game.winning_team} 승"
    if game.away_score is None or game.home_score is None:
        return "결과 미상"
    if game.away_score == game.home_score:
        return "무승부"
    return "결과 미확인"


#: PBP 문구로 조기 종료를 알리는 낱말. 이닝 수를 도메인보다 짧게 확정할 수 있는 근거다.
#: ``중단``은 넣지 않는다 — 우천으로 멈췄다가 이어서 9회까지 마친 경기 265건에 붙어 있어,
#: 그것을 조기 종료로 읽으면 그 경기들의 이닝을 도리어 깎는다.
_CURTAILED_PBP_KEYWORDS = ("콜드", "순연", "서스펜디드")


def _last_scoring_inning(by_inning: dict[int, dict[str, int]]) -> int:
    """Return the last inning either side scored in, and at least one inning.

    Every inning up to a run that was actually scored was played, so this is a floor
    the index can stand on when the game's length is unknown.
    """
    scored = [inning for inning, halves in by_inning.items() if sum(halves.values()) > 0]
    return max(scored) if scored else 1


def _pbp_inning_evidence(session: Session) -> tuple[dict[str, int], set[str]]:
    """Collect the two play-by-play facts an innings count may lean on.

    ``max(inning)`` also carries the inning header of a game that never got there —
    the closing marker and the winning pitcher are filed under the next inning number —
    so it is only used downwards, where the true last inning cannot be later than the
    last one recorded.
    """
    from sqlalchemy import func, or_

    from src.models.game import GamePlayByPlay

    maxima = {
        game_id: int(inning_max)
        for game_id, inning_max in session.query(GamePlayByPlay.game_id, func.max(GamePlayByPlay.inning)).group_by(
            GamePlayByPlay.game_id
        )
        if inning_max
    }
    curtailed = {
        game_id
        for (game_id,) in session.query(GamePlayByPlay.game_id)
        .filter(or_(*[GamePlayByPlay.play_description.like(f"%{keyword}%") for keyword in _CURTAILED_PBP_KEYWORDS]))
        .distinct()
    }
    return maxima, curtailed


def _game_minutes_by_id(session: Session) -> dict[str, int]:
    """Map ``game_id`` to its recorded running time, where one was recorded."""
    from src.models.game import GameMetadata

    return {
        game_id: int(minutes)
        for game_id, minutes in session.query(GameMetadata.game_id, GameMetadata.game_time_minutes)
        if minutes is not None
    }


def _iter_standings_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """team_standings_daily에서 전체 날짜의 팀 순위 청크를 생성합니다."""
    from sqlalchemy import extract, func

    from src.models.standings import TeamStandingsDaily

    sub = session.query(func.max(TeamStandingsDaily.standings_date)).scalar()
    if not sub:
        return

    query = session.query(TeamStandingsDaily)
    if season:
        query = query.filter(extract("year", TeamStandingsDaily.standings_date) == season)
    query = query.order_by(TeamStandingsDaily.standings_date.desc(), TeamStandingsDaily.rank)
    if limit:
        query = query.limit(limit)

    for row in query.all():
        if row.current_streak > 0:
            streak_str = f"{row.current_streak}연승"
        elif row.current_streak < 0:
            streak_str = f"{abs(row.current_streak)}연패"
        else:
            streak_str = "연속없음"
        content = (
            f"{row.standings_date} 기준 {row.team_code} 팀: "
            f"{row.rank}위, {row.games_played}경기 {row.wins}승 {row.losses}패 {row.draws}무, "
            f"승률 {row.win_pct:.3f}, 게차 {row.games_behind}, 현재 {streak_str}, "
            f"득점 {row.runs_scored} 실점 {row.runs_allowed}"
        )
        yield {
            "source_table": "team_standings_daily",
            "source_row_id": f"{row.standings_date}_{row.team_code}",
            "title": f"{row.standings_date} {row.team_code} 순위",
            "content": content,
            "team_id": row.team_code,
            "player_id": None,
            "season_year": row.standings_date.year if row.standings_date else None,
            "document_type": "standings",
            "game_date": row.standings_date,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": _REGULAR_SEASON_CODE,
            "meta": {
                "rank": row.rank,
                "wins": row.wins,
                "losses": row.losses,
                "win_pct": row.win_pct,
                "games_behind": row.games_behind,
            },
        }


def _iter_event_chunks(session: Session, _season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """team_events에서 구단 이벤트/뉴스 청크를 생성합니다."""
    from src.models.team_event import TeamEvent

    query = session.query(TeamEvent).filter(TeamEvent.title.is_not(None))
    if limit:
        query = query.limit(limit)

    for event in query.yield_per(200):
        parts = [f"이벤트: {event.title}"]
        if event.event_type:
            parts.append(f"유형: {event.event_type}")
        if event.team_id:
            parts.append(f"팀: {event.team_id}")
        if event.description:
            parts.append(f"내용: {event.description[:200]}")
        if event.benefit_text:
            parts.append(f"혜택: {event.benefit_text[:100]}")
        if event.target_audience:
            parts.append(f"대상: {event.target_audience}")
        if event.event_start_at:
            parts.append(f"시작일: {event.event_start_at.strftime('%Y-%m-%d')}")
        if event.status:
            parts.append(f"상태: {event.status}")

        content = " | ".join(parts)
        yield {
            "source_table": "team_events",
            "source_row_id": str(event.id),
            "title": event.title,
            "content": content,
            "team_id": event.team_id,
            "player_id": None,
            "season_year": event.event_start_at.year if event.event_start_at else None,
            "document_type": "team_event",
            "game_date": event.event_start_at.date() if event.event_start_at else None,
            "published_at": event.published_at,
            "source_url": event.source_url,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": _REGULAR_SEASON_CODE,
            "meta": {"event_type": event.event_type, "status": event.status},
        }


def _iter_movement_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """player_movements에서 선수 이동/트레이드 청크를 생성합니다."""
    from src.models.player import PlayerMovement

    query = session.query(PlayerMovement)
    if season:
        from sqlalchemy import extract

        query = query.filter(extract("year", PlayerMovement.movement_date) == season)
    query = query.order_by(PlayerMovement.movement_date.desc())
    if limit:
        query = query.limit(limit)

    for mv in query.yield_per(200):
        date_str = str(mv.movement_date) if mv.movement_date else "날짜불명"
        content = f"{date_str}: {mv.player_name} 선수 {mv.section} (팀: {mv.team_code})"
        if mv.remarks:
            content += f" — {mv.remarks[:150]}"

        yield {
            "source_table": "player_movements",
            "source_row_id": stable_player_movement_source_row_id(
                mv.movement_date,
                mv.canonical_team_id or mv.team_code,
                mv.player_name,
                mv.section,
            ),
            "title": f"{mv.player_name} {mv.section}",
            "content": content,
            "team_id": mv.canonical_team_id or mv.team_code,
            "player_id": str(mv.player_basic_id) if mv.player_basic_id else None,
            "season_year": mv.movement_date.year if mv.movement_date else None,
            "document_type": "player_movement",
            "game_date": mv.movement_date,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": _REGULAR_SEASON_CODE,
            "meta": {"section": mv.section, "team_code": mv.team_code},
        }


def _clean_aliases(aliases: object) -> list[str] | None:
    """teams.aliases는 시드 이슈로 깨진 JSON('["{", "}"]')일 수 있어 실제 별칭만 추출합니다."""
    if isinstance(aliases, str):
        try:
            import json

            parsed = json.loads(aliases)
        except ValueError, TypeError:
            return None
    else:
        parsed = aliases
    if not isinstance(parsed, list):
        return None
    clean = [a for a in parsed if isinstance(a, str) and len(a) > 1 and a not in ("{", "}", ",")]
    return clean or None


def _iter_team_history_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """team_history에서 구단 변천사 청크를 생성합니다 (연도별 1청크)."""
    from src.models.team_history import TeamHistory

    query = session.query(TeamHistory)
    if season:
        query = query.filter(TeamHistory.season == season)
    query = query.order_by(TeamHistory.season.desc())
    if limit:
        query = query.limit(limit)

    for row in query.yield_per(200):
        ranking_str = f"{row.ranking}위" if row.ranking else "순위불명"
        content = (
            f"{row.season}년 {row.team_name} ({row.team_code}): {ranking_str}, "
            f"구장: {row.stadium or '불명'}, 도시: {row.city or '불명'}"
        )
        yield {
            "source_table": "team_history",
            "source_row_id": stable_team_history_source_row_id(row.season, row.team_code),
            "title": f"{row.season} {row.team_name}",
            "content": content,
            "team_id": row.team_code,
            "player_id": None,
            "season_year": row.season,
            "document_type": "team_history",
            "game_date": None,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": _REGULAR_SEASON_CODE,
            "meta": {
                "franchise_id": row.franchise_id,
                "team_name": row.team_name,
                "ranking": row.ranking,
            },
        }


def _iter_award_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """awards에서 KBO 시상 내역 청크를 생성합니다."""
    from src.models.award import Award

    query = session.query(Award)
    if season:
        query = query.filter(Award.year == season)
    query = query.order_by(Award.year.desc())
    if limit:
        query = query.limit(limit)

    for award in query.yield_per(200):
        category_str = f" ({award.category})" if award.category else ""
        content = f"{award.year}시즌 KBO {award.award_type}{category_str}: {award.player_name} ({award.team_name})"
        yield {
            "source_table": "awards",
            "source_row_id": stable_award_source_row_id(
                award.year,
                award.award_type,
                award.category,
                award.player_name,
            ),
            "title": f"{award.year} {award.award_type}{category_str}",
            "content": content,
            "team_id": None,
            "player_id": None,
            "season_year": award.year,
            "document_type": "award",
            "game_date": None,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": _REGULAR_SEASON_CODE,
            "meta": {
                "award_type": award.award_type,
                "category": award.category,
                "player_name": award.player_name,
                "team_name": award.team_name,
            },
        }
