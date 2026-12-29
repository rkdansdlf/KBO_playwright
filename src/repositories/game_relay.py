"""Relay data persistence and backfill functions."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from sqlalchemy.exc import SQLAlchemyError

from src.db.engine import get_db_session
from src.models.game import (
    Game,
    GameEvent,
    GamePlayByPlay,
    GameValidationMetrics,
)
from src.repositories import game_relay_repair, game_relay_rows
from src.repositories.crawl_evidence_repository import build_relay_db_projection, record_crawl_evidence
from src.repositories.game_helper_normalization import (
    _resolve_winner,
)
from src.repositories.game_helpers import (
    GAME_STATUS_UNRESOLVED,
    _apply_game_team_identity,
    _canonicalize_game_id,
    _delete_records,
    _enrich_existing_child_team_identity,
    _ensure_game_stub,
    _has_game_child_rows,
    _infer_score_from_children,
    _infer_team_code_from_children,
    _record_game_id_alias,
    _replace_orm_records,
    _resolve_terminal_status,
)
from src.repositories.game_relay_models import (
    _DEFENSIVE_RELAY_ROLE_RE,  # noqa: F401
    _DEFENSIVE_RELAY_TARGET_RE,  # noqa: F401
    _OFFENSIVE_RELAY_ROLE_RE,  # noqa: F401
    _RELAY_DECISION_LABELS,  # noqa: F401
    _RELAY_TURN_NOISE_RE,  # noqa: F401
    PlayerResolutionContext,
    RelayRowReplaceContext,
    RelaySaveOptions,
    RelayValidationInput,
    ValidationMetricsData,
    _coerce_player_id,
    _duplicate_provider_count,
    _relay_player_resolution_context,
    _relay_text_indicates_defense_side,
    _RelayResolutionContext,
    _RelayValidationResult,
)
from src.repositories.game_relay_repair import (
    _apply_repaired_game_pitchers,
    _apply_repaired_game_status,
    _game_date_from_game_id,
    _get_or_create_game_parent,
)
from src.repositories.game_relay_rows import (
    _apply_relay_lifecycle_state,
    _build_player_resolution_payload,
    _build_relay_event_rows,
    _build_relay_pbp_rows,
    _replace_relay_rows,
    _resolve_event_batter,
    _resolve_pbp_player,
    _resolve_relay_validation,
    _upsert_relay_validation_metadata,
    _upsert_validation_metrics,
)
from src.repositories.game_season_resolution import (
    _resolve_game_season_id,
)
from src.services.game_write_contract import GameWriteSource
from src.sources.relay.base import event_to_pbp_row
from src.utils.data_lineage import canonical_json
from src.utils.team_codes import team_code_from_game_id_segment

if TYPE_CHECKING:
    from collections.abc import Iterable
    from datetime import date

    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


__all__ = [
    "GAME_STATUS_UNRESOLVED",
    "GameWriteSource",
    "PlayerResolutionContext",
    "RelayRowReplaceContext",
    "RelaySaveOptions",
    "RelayValidationInput",
    "ValidationMetricsData",
    "_RelayResolutionContext",
    "_RelayValidationResult",
    "_apply_game_team_identity",
    "_apply_relay_lifecycle_state",
    "_apply_repaired_game_fields",
    "_apply_repaired_game_pitchers",
    "_apply_repaired_game_scores",
    "_apply_repaired_game_season",
    "_apply_repaired_game_status",
    "_apply_repaired_game_teams",
    "_build_player_resolution_payload",
    "_build_relay_event_rows",
    "_build_relay_pbp_rows",
    "_canonicalize_game_id",
    "_coerce_player_id",
    "_delete_records",
    "_duplicate_provider_count",
    "_enrich_existing_child_team_identity",
    "_ensure_game_stub",
    "_game_date_from_game_id",
    "_get_or_create_game_parent",
    "_has_game_child_rows",
    "_has_repairable_game_children",
    "_infer_score_from_children",
    "_infer_team_code_from_children",
    "_log_relay_save_result",
    "_record_game_id_alias",
    "_relay_player_resolution_context",
    "_relay_resolution_context",
    "_relay_text_indicates_defense_side",
    "_replace_orm_records",
    "_replace_relay_rows",
    "_resolve_event_batter",
    "_resolve_pbp_player",
    "_resolve_relay_validation",
    "_resolve_terminal_status",
    "_resolve_winner",
    "_upsert_relay_validation_metadata",
    "_upsert_validation_metrics",
    "backfill_game_play_by_play_from_existing_events",
    "backfill_missing_game_stubs_for_relays",
    "derive_play_by_play_rows_from_events",
    "mark_relay_source_unavailable",
    "repair_game_parent_from_existing_children",
    "save_relay_data",
]


def _prepare_relay_payloads(
    events: list[dict[str, Any]] | None,
    raw_pbp_rows: list[dict[str, Any]] | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    return game_relay_rows._prepare_relay_payloads(  # noqa: SLF001
        events,
        raw_pbp_rows,
        derive_play_by_play_rows_from_events_fn=derive_play_by_play_rows_from_events,
    )


def _relay_resolution_context(
    session: Session,
    game_id: str,
) -> _RelayResolutionContext:
    return game_relay_rows._relay_resolution_context(  # noqa: SLF001
        session,
        game_id,
        team_code_from_game_id_segment_fn=team_code_from_game_id_segment,
    )


def _has_repairable_game_children(session: Session, game_id: str) -> bool:
    return game_relay_repair._has_repairable_game_children(  # noqa: SLF001
        session,
        game_id,
        has_game_child_rows_fn=_has_game_child_rows,
    )


def _apply_repaired_game_season(
    session: Session,
    game: Game,
    game_date: date,
    season_year: int,
) -> None:
    return game_relay_repair._apply_repaired_game_season(  # noqa: SLF001
        session,
        game,
        game_date,
        season_year,
        resolve_game_season_id_fn=_resolve_game_season_id,
    )


def _apply_repaired_game_teams(
    session: Session,
    game: Game,
    game_id: str,
    season_year: int,
) -> None:
    return game_relay_repair._apply_repaired_game_teams(  # noqa: SLF001
        session,
        game,
        game_id,
        season_year,
        infer_team_code_from_children_fn=_infer_team_code_from_children,
    )


def _apply_repaired_game_scores(
    session: Session,
    game: Game,
    game_id: str,
) -> None:
    return game_relay_repair._apply_repaired_game_scores(  # noqa: SLF001
        session,
        game,
        game_id,
        infer_score_from_children_fn=_infer_score_from_children,
    )


def _apply_repaired_game_fields(session: Session, game_id: str) -> None:
    return game_relay_repair._apply_repaired_game_fields(  # noqa: SLF001
        session,
        game_id,
        apply_repaired_game_season_fn=_apply_repaired_game_season,
        apply_repaired_game_teams_fn=_apply_repaired_game_teams,
        apply_repaired_game_scores_fn=_apply_repaired_game_scores,
    )


def repair_game_parent_from_existing_children(
    game_id: str,
    session: Session | None = None,
) -> bool:
    """Rebuild/repair one parent `game` row from existing child tables.

    Historical backfills sometimes inserted box-score children before the parent
    `game` row. If those children exist, they are more authoritative than a
    later lightweight crawler miss/cancel signal.

    Args:
        game_id: Game ID.
        session: Session instance.

    """
    if session is None:
        with get_db_session() as s:
            return repair_game_parent_from_existing_children(game_id, session=s)

    game_id, original_game_id = _canonicalize_game_id(game_id)

    if not game_id:
        return False

    try:
        _record_game_id_alias(
            session,
            original_game_id,
            game_id,
            source="parent_repair",
            reason="normalized_to_kbo_legacy_game_id",
        )
        if not _has_repairable_game_children(session, game_id):
            return False

        _apply_repaired_game_fields(session, game_id)
        session.flush()
    except SQLAlchemyError:
        logger.exception("[ERROR] DB Error (Game Parent Repair)")
        return False

    return True


def derive_play_by_play_rows_from_events(events: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deterministically project normalized game_events into lightweight play_by_play rows.

    Args:
        events: Events.
        events: Events.

    """
    return [event_to_pbp_row(event) for event in events]


def backfill_game_play_by_play_from_existing_events(game_id: str, session: Session | None = None) -> int:
    """Regenerate game_play_by_play rows from stored game_events for one game.

    Note: this is a legacy backfill that projects a minimal subset of fields
    (inning, inning_half, batter_name, pitcher_name, play_description,
    event_type, result). Newer fields like at_bat_seq, balls, strikes,
    player_id, resolver_*, and provider_log_id are NOT populated.

    Args:
        game_id: Game ID.
        session: Session instance.

    """
    if session is None:
        with get_db_session() as s:
            return backfill_game_play_by_play_from_existing_events(game_id, session=s)

    game_id, _ = _canonicalize_game_id(game_id)

    if not game_id:
        return 0
    try:
        _ensure_game_stub(session, game_id)
        stored_events = (
            session.query(GameEvent).filter(GameEvent.game_id == game_id).order_by(GameEvent.event_seq.asc()).all()
        )
        if not stored_events:
            return 0

        pbp_mappings = derive_play_by_play_rows_from_events(
            [
                {
                    "inning": event.inning,
                    "inning_half": event.inning_half,
                    "pitcher_name": event.pitcher_name,
                    "batter_name": event.batter_name,
                    "description": event.description,
                    "event_type": event.event_type,
                    "result_code": event.result_code,
                }
                for event in stored_events
            ],
        )
        _delete_records(session, GamePlayByPlay, GamePlayByPlay.game_id == game_id)
        session.add_all(
            [
                GamePlayByPlay(
                    game_id=game_id,
                    inning=row.get("inning"),
                    inning_half=row.get("inning_half"),
                    batter_name=row.get("batter_name"),
                    pitcher_name=row.get("pitcher_name"),
                    play_description=row.get("play_description"),
                    event_type=row.get("event_type"),
                    result=row.get("result"),
                )
                for row in pbp_mappings
            ],
        )
        session.flush()
        return len(pbp_mappings)
    except SQLAlchemyError:
        logger.exception("[ERROR] DB Error (Derived Relay Backfill)")
        return 0


def backfill_missing_game_stubs_for_relays(
    *,
    seasons: Iterable[int] | None = None,
    session: Session | None = None,
) -> int:
    """Ensure a parent `game` row exists for any relay-bearing game_id.

    This repairs local integrity when historical backfills inserted `game_events`
    or `game_play_by_play` before the corresponding `game` row existed.

    Args:
        seasons: Seasons.
        session: Session instance.

    """
    if session is None:
        with get_db_session() as s:
            return backfill_missing_game_stubs_for_relays(seasons=seasons, session=s)

    season_prefixes = {str(season) for season in (seasons or []) if season}

    try:
        event_ids = {row[0] for row in session.query(GameEvent.game_id).distinct().all()}
        pbp_ids = {row[0] for row in session.query(GamePlayByPlay.game_id).distinct().all()}
        candidate_ids = sorted(event_ids | pbp_ids)
        if season_prefixes:
            candidate_ids = [
                game_id for game_id in candidate_ids if any(game_id.startswith(prefix) for prefix in season_prefixes)
            ]

        existing_ids = (
            {row[0] for row in session.query(Game.game_id).filter(Game.game_id.in_(candidate_ids)).all()}
            if candidate_ids
            else set()
        )

        missing_ids = [game_id for game_id in candidate_ids if game_id not in existing_ids]
        for game_id in missing_ids:
            _ensure_game_stub(session, game_id)

        session.flush()
    except SQLAlchemyError:
        logger.exception("[ERROR] DB Error (Game Stub Backfill)")
        return 0

    return len(missing_ids)


def mark_relay_source_unavailable(
    game_id: str,
    *,
    reason: str,
    source_name: str = "none",
    evidence: dict[str, Any] | None = None,
    session: Session | None = None,
) -> bool:
    """Mark a completed game as explainably unrecoverable from public relay sources.

    Args:
        game_id: Game ID.
        reason: Reason.
        source_name: Source Name.
        evidence: Evidence.
        session: Session instance.

    """
    if session is None:
        with get_db_session() as s:
            return mark_relay_source_unavailable(
                game_id,
                reason=reason,
                source_name=source_name,
                evidence=evidence,
                session=s,
            )

    game_id, original_game_id = _canonicalize_game_id(game_id)

    if not game_id:
        return False
    try:
        _ensure_game_stub(session, game_id)
        _record_game_id_alias(
            session,
            original_game_id,
            game_id,
            source="relay_source_unavailable",
            reason="normalized_to_kbo_legacy_game_id",
        )
        from src.repositories.game_helpers import _upsert_metadata
        from src.utils.relay_validation import VALIDATION_SOURCE_UNAVAILABLE, is_trusted_relay_status

        existing_metrics = (
            session.query(GameValidationMetrics).filter(GameValidationMetrics.game_id == game_id).one_or_none()
        )
        if existing_metrics is not None and is_trusted_relay_status(existing_metrics.validation_status):
            existing_evidence = (
                existing_metrics.evidence_json if isinstance(existing_metrics.evidence_json, dict) else {}
            )
            existing_metrics.evidence_json = {
                **existing_evidence,
                "source_unavailable_attempt": {
                    "reason": reason,
                    "source_name": source_name,
                    **(evidence or {}),
                },
            }
            existing_metrics.fallback_trigger_reason = str(reason)[:64]
            session.flush()
            return False

        payload = {
            "pbp_validation_status": VALIDATION_SOURCE_UNAVAILABLE,
            "pbp_validation_error": reason,
            "relay_source_used": source_name,
        }
        _upsert_metadata(session, game_id, payload)
        _upsert_validation_metrics(
            session,
            game_id,
            ValidationMetricsData(
                validation_status=VALIDATION_SOURCE_UNAVAILABLE,
                source_name=source_name,
                error_reason=reason,
                evidence=evidence or {"reason": reason},
            ),
        )
        session.flush()
    except SQLAlchemyError:
        logger.exception("[ERROR] DB Error (Relay Source Unavailable)")
        return False

    return True


def _log_relay_save_result(
    game_id: str,
    events: list[dict[str, Any]],
    valid_event_rows: list[dict[str, Any]],
    event_count: int,
    pbp_count: int,
) -> None:
    if events and not valid_event_rows:
        logger.warning(
            "Relay save for %s: saved_event_rows=0 saved_pbp_rows=%d "
            "skipped_event_rows_reason=insufficient_relay_state",
            game_id,
            pbp_count,
        )
    else:
        logger.info("Relay save for %s: saved_event_rows=%d saved_pbp_rows=%d", game_id, event_count, pbp_count)


def save_relay_data(  # noqa: PLR0913 - keyword-only options are the public contract here
    game_id: str,
    events: list[dict[str, Any]] | None = None,
    raw_pbp_rows: list[dict[str, Any]] | None = None,
    *,
    options: RelaySaveOptions | None = None,
    session: Session | None = None,
    raise_on_error: bool = False,
    **overrides: object,
) -> int:
    """Persist normalized relay data.

    Rules:
    - When normalized events have enough state, persist both game_events and game_play_by_play.
    - When only lightweight play-by-play rows exist, persist game_play_by_play only.
    - Never synthesize game_events if WPA/state coverage is insufficient.

    `0` means two different things, and a caller cannot tell them apart unless it
    asks: a payload with nothing persistable in it, and a database that refused
    the write. Only the second is a persistence failure. `raise_on_error` lets the
    ledger path hold the real exception and classify it at the point it was raised,
    while every other caller keeps the lenient behaviour this function has always
    had.

    Args:
        game_id: Game ID.
        events: Events.
        raw_pbp_rows: Raw Pbp Rows.
        options: Options.
        session: Session instance.
        raise_on_error: Re-raise a persistence failure instead of returning 0.
        overrides: Overrides.
        game_id: Game ID.
        events: Events.
        raw_pbp_rows: Raw Pbp Rows.
        options: Options.
        overrides: Overrides.

    """
    if session is None:
        with get_db_session() as s:
            return save_relay_data(
                game_id,
                events=events,
                raw_pbp_rows=raw_pbp_rows,
                options=options,
                session=s,
                raise_on_error=raise_on_error,
                **overrides,
            )

    opts: RelaySaveOptions = options if options is not None else RelaySaveOptions(**overrides)

    game_id, original_game_id = _canonicalize_game_id(game_id)
    if not game_id:
        return 0
    source = GameWriteSource(opts.source_stage, opts.source_crawler, opts.source_reason)
    if opts.write_contract:
        opts.write_contract.claim_game(game_id, source)

    events, raw_pbp_rows, valid_event_rows = _prepare_relay_payloads(events, raw_pbp_rows)
    if not valid_event_rows and not raw_pbp_rows:
        return 0

    try:
        _ensure_game_stub(session, game_id)
        _record_game_id_alias(
            session,
            original_game_id,
            game_id,
            source="relay",
            reason="normalized_to_kbo_legacy_game_id",
        )

        game_row = session.query(Game).filter(Game.game_id == game_id).first()
        validation = _resolve_relay_validation(
            session,
            game_id,
            RelayValidationInput(
                events=events,
                raw_pbp_rows=raw_pbp_rows,
                valid_event_rows=valid_event_rows,
            ),
            game_row=game_row,
            game_lifecycle_state=opts.game_lifecycle_state,
        )
        _upsert_relay_validation_metadata(
            session,
            game_id,
            validation,
            ValidationMetricsData(
                validation_status=validation.status,
                source_name=opts.source_name,
                error_reason=validation.error_reason,
                events=events,
                raw_pbp_rows=raw_pbp_rows,
                parser_version=opts.parser_version,
                source_schema_version=opts.source_schema_version,
                payload_hash=opts.payload_hash,
                payload_hash_full=opts.payload_hash,
                notes=opts.notes,
                valid_event_rows=valid_event_rows,
                live_warnings=validation.live_warnings,
            ),
        )
        _apply_relay_lifecycle_state(game_row, game_id, opts.game_lifecycle_state)

        resolution = _relay_resolution_context(session, game_id)
        pbp_rows = _build_relay_pbp_rows(game_id, raw_pbp_rows, opts.source_name, resolution)
        event_rows = _build_relay_event_rows(game_id, valid_event_rows, opts.source_name, opts.notes, resolution)
        _replace_relay_rows(
            session,
            game_id,
            ctx=RelayRowReplaceContext(
                pbp_rows=pbp_rows,
                event_rows=event_rows,
                source=source,
                write_contract=opts.write_contract,
            ),
        )
        if opts.source_payload is not None:
            evidence_payload = {"events": events, "raw_pbp_rows": raw_pbp_rows}
            session.flush()
            db_projection = build_relay_db_projection(session, game_id, evidence_payload)
            evidence_record = record_crawl_evidence(
                session,
                entity_type="game",
                entity_id=game_id,
                dataset="relay",
                source_name=opts.source_name or opts.source_crawler,
                parsed_payload=evidence_payload,
                normalized_payload=evidence_payload,
                db_projection=db_projection,
                source_capture={
                    "body": (
                        opts.source_payload
                        if isinstance(opts.source_payload, (str, bytes))
                        else canonical_json(opts.source_payload)
                    ),
                    "content_type": "text/plain" if isinstance(opts.source_payload, str) else "application/json",
                    "capture_mode": "provider-payload",
                },
                parser_version=opts.parser_version,
                normalization_version="relay-normalized-v1",
            )
            metrics = (
                session.query(GameValidationMetrics).filter(GameValidationMetrics.game_id == game_id).one_or_none()
            )
            if metrics is not None:
                existing_evidence = metrics.evidence_json if isinstance(metrics.evidence_json, dict) else {}
                metrics.evidence_json = {
                    **existing_evidence,
                    "crawl_evidence_id": evidence_record.id,
                    "crawl_evidence_raw_hash": evidence_record.raw_hash,
                    "crawl_evidence_normalized_hash": evidence_record.normalized_hash,
                    "crawl_evidence_db_projection_hash": evidence_record.db_projection_hash,
                }
        session.flush()
        _log_relay_save_result(game_id, events, valid_event_rows, len(event_rows), len(pbp_rows))
        return len(event_rows) if event_rows else len(pbp_rows)
    except SQLAlchemyError, RuntimeError, ValueError, TypeError, KeyError:
        if raise_on_error:
            # The caller asked to classify this itself, and it can only do that
            # with the exception in hand. Swallowing it here would hand back a 0
            # that reads exactly like "nothing to persist".
            raise
        logger.exception("[ERROR] DB Error (Relay)")
        return 0
