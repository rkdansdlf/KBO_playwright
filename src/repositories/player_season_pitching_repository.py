"""PlayerSeasonPitching 전용 리포지토리.

투수 시즌 데이터를 player_season_pitching 테이블에 올바르게 저장.

"""

from __future__ import annotations

import logging
from collections import Counter
from typing import TYPE_CHECKING, Any

from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError

from src.db.engine import get_database_type, get_db_session
from src.models.player import PlayerSeasonPitching
from src.utils.player_season_stat_validation import filter_valid_season_stat_payloads
from src.utils.team_codes import canonical_team_code_for_save

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)
LAST_FILTER_COUNTS: Counter = Counter()
PITCHING_CONFLICT_KEYS = ["player_id", "season", "league", "level", "team_code"]


def get_last_filter_counts() -> dict[str, int]:
    """Get last counts.

    Returns:
        Dictionary result.

    """
    return dict(LAST_FILTER_COUNTS)


def _prefer_payload_value(
    payload: dict[str, Any],
    metrics: dict[str, Any],
    key: str,
) -> object:
    value = payload.get(key)
    if value is not None:
        return value
    return metrics.get(key)


def save_pitching_stats_to_db(payloads: list[dict[str, Any]], session: Session | None = None) -> int:
    """투수 시즌 통계를 player_season_pitching 테이블에 UPSERT 저장.

    Args:
        payloads: Payloads.
        payloads: Payloads.
        payloads: 투수 데이터 딕셔너리 리스트
        session: Database session.

    Returns:
        저장된 레코드 수

    """
    LAST_FILTER_COUNTS.clear()
    if not payloads:
        return 0

    payloads, filter_counts = filter_valid_season_stat_payloads(
        payloads,
        stat_type="pitching",
    )
    LAST_FILTER_COUNTS.update(filter_counts)
    if not payloads:
        return 0

    def _internal_save(s: Session) -> int:
        db_type = get_database_type()
        saved_count = 0

        for payload in payloads:
            data = _build_pitching_row(payload)
            stmt = _build_pitching_upsert_stmt(data, db_type)
            if stmt is None:
                try:
                    _merge_pitching_row(s, data)
                    saved_count += 1
                except SQLAlchemyError:
                    logger.exception("⚠️ 병합 실패 (player_id=%s)", data.get("player_id"))
                continue

            try:
                s.execute(stmt)
                saved_count += 1
            except SQLAlchemyError:
                logger.exception("⚠️ UPSERT 실패 (player_id=%s)", data.get("player_id"))
                continue

        try:
            s.flush()
            logger.info("✅ 투수 데이터 %s건 저장 완료 (player_season_pitching 테이블)", saved_count)
        except SQLAlchemyError:
            logger.exception("❌ 플러시 실패")
            return 0

        return saved_count

    if session:
        return _internal_save(session)
    with get_db_session() as s:
        return _internal_save(s)


def _build_pitching_row(payload: dict[str, Any]) -> dict[str, Any]:
    extra_stats = payload.get("extra_stats", {})
    metrics = extra_stats.get("metrics", {}) if isinstance(extra_stats, dict) else {}
    if not isinstance(metrics, dict):
        metrics = {}

    canonical_code = canonical_team_code_for_save(
        payload.get("team_code"), payload.get("season"), payload.get("canonical_team_code")
    )
    data = {
        "player_id": payload.get("player_id"),
        "season": payload.get("season"),
        "league": payload.get("league"),
        "level": payload.get("level", "KBO1"),
        "source": payload.get("source", "CRAWLER"),
        "team_code": canonical_code,
        "canonical_team_code": canonical_code,
        "games": payload.get("games"),
        "games_started": payload.get("games_started"),
        "wins": payload.get("wins"),
        "losses": payload.get("losses"),
        "saves": payload.get("saves"),
        "holds": payload.get("holds"),
        "innings_pitched": payload.get("innings_pitched"),
        "innings_outs": _prefer_payload_value(
            payload,
            extra_stats if isinstance(extra_stats, dict) else {},
            "innings_outs",
        ),
        "hits_allowed": payload.get("hits_allowed"),
        "runs_allowed": payload.get("runs_allowed"),
        "earned_runs": payload.get("earned_runs"),
        "home_runs_allowed": payload.get("home_runs_allowed"),
        "walks_allowed": payload.get("walks_allowed"),
        "intentional_walks": payload.get("intentional_walks"),
        "hit_batters": payload.get("hit_batters"),
        "strikeouts": payload.get("strikeouts"),
        "wild_pitches": payload.get("wild_pitches"),
        "balks": payload.get("balks"),
        "era": payload.get("era"),
        "whip": payload.get("whip"),
        "fip": payload.get("fip"),
        "k_per_nine": payload.get("k_per_nine"),
        "bb_per_nine": payload.get("bb_per_nine"),
        "kbb": payload.get("kbb"),
        "complete_games": _prefer_payload_value(payload, metrics, "complete_games"),
        "shutouts": _prefer_payload_value(payload, metrics, "shutouts"),
        "quality_starts": _prefer_payload_value(payload, metrics, "quality_starts"),
        "blown_saves": _prefer_payload_value(payload, metrics, "blown_saves"),
        "tbf": _prefer_payload_value(payload, metrics, "tbf"),
        "np": _prefer_payload_value(payload, metrics, "np"),
        "avg_against": _prefer_payload_value(payload, metrics, "avg_against"),
        "doubles_allowed": _prefer_payload_value(payload, metrics, "doubles_allowed"),
        "triples_allowed": _prefer_payload_value(payload, metrics, "triples_allowed"),
        "sacrifices_allowed": _prefer_payload_value(payload, metrics, "sacrifices_allowed"),
        "sacrifice_flies_allowed": _prefer_payload_value(payload, metrics, "sacrifice_flies_allowed"),
        "extra_stats": extra_stats,
    }
    return {key: value for key, value in data.items() if value is not None}


def _build_pitching_upsert_stmt(data: dict[str, Any], db_type: str) -> object | None:
    if not data.get("team_code"):
        return None
    key_fields = PITCHING_CONFLICT_KEYS
    if db_type == "sqlite":
        stmt = sqlite_insert(PlayerSeasonPitching).values(**data)
        return stmt.on_conflict_do_update(
            index_elements=key_fields,
            set_={key: stmt.excluded[key] for key in data if key not in key_fields},
        )
    if db_type == "mysql":
        stmt = mysql_insert(PlayerSeasonPitching).values(**data)
        return stmt.on_duplicate_key_update({key: stmt.inserted[key] for key in data if key not in key_fields})
    if db_type == "postgresql":
        stmt = postgresql_insert(PlayerSeasonPitching).values(**data)
        return stmt.on_conflict_do_update(
            index_elements=key_fields,
            set_={key: stmt.excluded[key] for key in data if key not in key_fields},
        )
    return None


def _merge_pitching_row(session: Session, data: dict[str, Any]) -> None:
    existing = (
        session.query(PlayerSeasonPitching)
        .filter_by(
            player_id=data["player_id"],
            season=data["season"],
            league=data["league"],
            level=data["level"],
        )
        .filter(
            PlayerSeasonPitching.team_code.is_(None)
            if not data.get("team_code")
            else PlayerSeasonPitching.team_code == data["team_code"],
        )
        .first()
    )

    if existing:
        for key, value in data.items():
            setattr(existing, key, value)
    else:
        session.add(PlayerSeasonPitching(**data))


def get_pitching_stats_count(session: Session | None = None) -> int:
    """투수 테이블의 레코드 수 조회.

    Args:
        session: Session.
        session: Session.

    """
    if session:
        return session.query(PlayerSeasonPitching).count()
    with get_db_session() as new_session:
        return new_session.query(PlayerSeasonPitching).count()


def get_pitching_stats_by_season(season: int, session: Session | None = None) -> list[PlayerSeasonPitching]:
    """시즌별 투수 데이터 조회.

    Args:
        season: Season year.
        session: Session.
        season: Season year.
        session: Session.

    """
    if session:
        return session.query(PlayerSeasonPitching).filter_by(season=season).all()
    with get_db_session() as new_session:
        return new_session.query(PlayerSeasonPitching).filter_by(season=season).all()


def cleanup_invalid_pitching_data(session: Session | None = None) -> int:
    """잘못된 투수 데이터 정리 (예: 필수 필드 누락).

    Args:
        session: Session.
        session: Session.

    """

    def _do_cleanup(s: Session) -> int:
        try:
            deleted = (
                s.query(PlayerSeasonPitching)
                .filter((PlayerSeasonPitching.player_id.is_(None)) | (PlayerSeasonPitching.season.is_(None)))
                .delete()
            )
            s.flush()
        except SQLAlchemyError:
            logger.exception("⚠️ 투수 데이터 정리 실패")
            return 0
        else:
            return deleted

    if session:
        return _do_cleanup(session)
    with get_db_session() as s:
        return _do_cleanup(s)
