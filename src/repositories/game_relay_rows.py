"""Relay payload preparation, validation metadata, player resolution, and row builder helpers."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy.exc import SQLAlchemyError

from src.constants import GAME_ID_FULL_LEN, GAME_ID_MIN_LEN, GAME_ID_YEAR_LEN, KST
from src.models.game import Game, GameEvent, GamePlayByPlay, GameValidationMetrics
from src.repositories.game_helpers import RecordReplaceContext, _replace_orm_records
from src.repositories.game_relay_models import (
    PlayerResolutionContext,
    ValidationMetricsData,
    _coerce_player_id,
    _duplicate_provider_count,
    _relay_player_resolution_context,
    _RelayResolutionContext,
    _RelayValidationResult,
)
from src.sources.relay.base import event_has_minimum_state, normalize_pbp_row
from src.utils.team_codes import team_code_from_game_id_segment

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy.orm import Session

    from src.repositories.game_relay_models import RelayRowReplaceContext, RelayValidationInput

logger = logging.getLogger(__name__)

__all__ = [
    "_apply_relay_lifecycle_state",
    "_build_player_resolution_payload",
    "_build_relay_event_rows",
    "_build_relay_pbp_rows",
    "_prepare_relay_payloads",
    "_relay_resolution_context",
    "_replace_relay_rows",
    "_resolve_event_batter",
    "_resolve_pbp_player",
    "_resolve_relay_validation",
    "_upsert_relay_validation_metadata",
    "_upsert_validation_metrics",
]


def _upsert_validation_metrics(
    session: Session,
    game_id: str,
    data: ValidationMetricsData,
) -> GameValidationMetrics:
    from src.utils.relay_validation import VALIDATION_RECOVERED, VALIDATION_VERIFIED

    events_list = list(data.events or [])
    pbp_list = list(data.raw_pbp_rows or [])
    metrics = session.query(GameValidationMetrics).filter(GameValidationMetrics.game_id == game_id).one_or_none()
    if metrics is None:
        metrics = GameValidationMetrics(game_id=game_id, validation_status=data.validation_status)
        session.add(metrics)
    elif metrics.validation_status != data.validation_status:
        metrics.previous_status = metrics.validation_status
        metrics.validation_status = data.validation_status

    metrics.source_used = (data.source_name or metrics.source_used or "unknown")[:16]
    metrics.parser_version = data.parser_version or metrics.parser_version
    metrics.source_schema_version = data.source_schema_version or metrics.source_schema_version
    full_payload_hash = data.payload_hash_full or data.payload_hash
    if full_payload_hash:
        metrics.payload_hash = full_payload_hash[:16]
        metrics.payload_hash_full = full_payload_hash
    metrics.duplicate_event_count = _duplicate_provider_count(events_list, pbp_list)
    metrics.unclassified_event_count = sum(
        1
        for row in [*events_list, *pbp_list]
        if str(row.get("event_type") or "").strip().lower() in {"unknown", "unclassified", "other"}
    )
    if data.error_reason and ("score_mismatch" in data.error_reason or "inning_score_mismatch" in data.error_reason):
        metrics.finish_mismatch_count = (metrics.finish_mismatch_count or 0) + 1
    if data.validation_status in {VALIDATION_VERIFIED, VALIDATION_RECOVERED} and (events_list or pbp_list):
        metrics.last_successful_event_at = datetime.now(KST)
    if data.error_reason:
        metrics.fallback_trigger_reason = str(data.error_reason)[:64]
    if data.evidence:
        existing = metrics.evidence_json if isinstance(metrics.evidence_json, dict) else {}
        merged = dict(existing)
        merged.update(data.evidence)
        metrics.evidence_json = merged
    return metrics


def _prepare_relay_payloads(
    events: list[dict[str, Any]] | None,
    raw_pbp_rows: list[dict[str, Any]] | None,
    *,
    derive_play_by_play_rows_from_events_fn: Callable[[list[dict[str, Any]]], list[dict[str, Any]]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    normalized_events = list(events or [])
    normalized_pbp_rows = [normalize_pbp_row(row) for row in (raw_pbp_rows or [])]
    if normalized_events and not normalized_pbp_rows:
        normalized_pbp_rows = derive_play_by_play_rows_from_events_fn(normalized_events)
    valid_event_rows = (
        normalized_events
        if normalized_events and all(event_has_minimum_state(event) for event in normalized_events)
        else []
    )
    return normalized_events, normalized_pbp_rows, valid_event_rows


def _resolve_relay_validation(
    session: Session,
    game_id: str,
    input_data: RelayValidationInput,
    game_row: Game | None,
    game_lifecycle_state: str | None,
) -> _RelayValidationResult:
    from src.utils.game_status import COMPLETED_LIKE_GAME_STATUSES
    from src.utils.relay_validation import (
        VALIDATION_PENDING_LIVE,
        VALIDATION_PROVISIONALLY_VALID,
        VALIDATION_SOURCE_INCOMPLETE,
        VALIDATION_UNVERIFIED,
        VALIDATION_VERIFIED,
        cross_validate_with_box_score,
        validate_live_events,
        validate_pbp_payload,
    )

    live_warnings = validate_live_events(input_data.events)
    game_status = str(getattr(game_row, "game_status", "") or "").upper()
    is_terminal_game = bool(
        game_lifecycle_state in ("final", "result_pending_stabilization", "cancelled")
        or game_status in COMPLETED_LIKE_GAME_STATUSES,
    )
    if input_data.raw_pbp_rows and not input_data.valid_event_rows and is_terminal_game:
        return _RelayValidationResult(VALIDATION_SOURCE_INCOMPLETE, "raw_pbp_without_valid_event_state", live_warnings)
    if is_terminal_game:
        if live_warnings:
            return _RelayValidationResult(
                VALIDATION_UNVERIFIED,
                "structural_validation_warnings",
                live_warnings,
            )
        is_valid, error_reason = validate_pbp_payload(session, game_id, input_data.events, input_data.raw_pbp_rows)
        if is_valid:
            score_match, score_err = cross_validate_with_box_score(session, game_id, input_data.events)
            is_valid = score_match
            if not score_match:
                error_reason = score_err
        status = VALIDATION_VERIFIED if is_valid else VALIDATION_UNVERIFIED
        return _RelayValidationResult(status, error_reason, live_warnings)

    if live_warnings:
        status = VALIDATION_PENDING_LIVE
    elif input_data.events:
        status = VALIDATION_PROVISIONALLY_VALID
    else:
        status = VALIDATION_PENDING_LIVE
    return _RelayValidationResult(status, None, live_warnings)


def _upsert_relay_validation_metadata(
    session: Session,
    game_id: str,
    validation: _RelayValidationResult,
    data: ValidationMetricsData,
) -> None:
    from src.repositories.game_helpers import _upsert_metadata
    from src.utils.relay_validation import VALIDATION_PENDING_LIVE, VALIDATION_UNVERIFIED

    metadata_payload: dict[str, Any] = {
        "pbp_validation_status": validation.status,
        "pbp_validation_error": validation.error_reason or "none",
    }
    if data.parser_version:
        metadata_payload["parser_version"] = data.parser_version
    if data.source_schema_version:
        metadata_payload["source_schema_version"] = data.source_schema_version
    if data.payload_hash:
        metadata_payload["payload_hash"] = data.payload_hash
    if validation.status in (VALIDATION_UNVERIFIED, VALIDATION_PENDING_LIVE) and validation.error_reason:
        logger.info("[PBP VALIDATION] Game %s status=%s reason=%s", game_id, validation.status, validation.error_reason)

    _upsert_metadata(session, game_id, metadata_payload)

    evidence: dict[str, Any] = {
        "notes": data.notes,
        "live_warnings": validation.live_warnings,
        "valid_event_rows": len(data.valid_event_rows or []),
        "raw_pbp_rows": len(data.raw_pbp_rows or []),
    }
    update_data = ValidationMetricsData(
        validation_status=validation.status,
        source_name=data.source_name,
        error_reason=validation.error_reason,
        events=data.events,
        raw_pbp_rows=data.raw_pbp_rows,
        parser_version=data.parser_version,
        source_schema_version=data.source_schema_version,
        payload_hash=data.payload_hash,
        payload_hash_full=data.payload_hash,
        evidence=evidence,
    )
    _upsert_validation_metrics(session, game_id, update_data)


def _apply_relay_lifecycle_state(game_row: Game | None, game_id: str, game_lifecycle_state: str | None) -> None:
    if not game_lifecycle_state or not game_row:
        return
    from src.utils.game_state import validate_transition

    is_valid_state, _ = validate_transition(game_row.game_lifecycle_state, game_lifecycle_state)
    if is_valid_state:
        game_row.game_lifecycle_state = game_lifecycle_state
    else:
        logger.warning(
            "Invalid lifecycle transition: %s -> %s for %s",
            game_row.game_lifecycle_state,
            game_lifecycle_state,
            game_id,
        )


def _relay_resolution_context(
    session: Session,
    game_id: str,
    *,
    team_code_from_game_id_segment_fn: Callable[..., str | None] = team_code_from_game_id_segment,
) -> _RelayResolutionContext:
    season_year = None
    away_team_code = None
    home_team_code = None
    try:
        season_year = int(game_id[:4]) if len(game_id) >= GAME_ID_YEAR_LEN else None
        away_team_code = (
            team_code_from_game_id_segment_fn(game_id[8:10], season_year) if len(game_id) >= GAME_ID_MIN_LEN else None
        )
        home_team_code = (
            team_code_from_game_id_segment_fn(game_id[10:12], season_year) if len(game_id) >= GAME_ID_FULL_LEN else None
        )
    except ValueError, IndexError:
        logger.debug("Failed to parse team codes from game_id: %s", game_id)

    game_row = session.query(Game).filter(Game.game_id == game_id).one_or_none()
    if game_row is not None:
        away_team_code = game_row.away_team or away_team_code
        home_team_code = game_row.home_team or home_team_code

    try:
        from src.services.player_id_resolver import PlayerIdResolver

        resolver = PlayerIdResolver(session, allow_unknown_registration=False)
    except SQLAlchemyError, RuntimeError, ValueError, TypeError:
        logger.warning("Failed to initialize PlayerIdResolver — player_id resolution will be skipped")
        resolver = None
    return _RelayResolutionContext(resolver, season_year, away_team_code, home_team_code)


def _resolve_pbp_player(
    row: dict[str, Any],
    resolution: _RelayResolutionContext,
) -> tuple[int | None, str | None, str | None, str | None]:
    batter_name = row.get("batter_name")
    pitcher_name = row.get("pitcher_name")
    inning_half = row.get("inning_half")
    play_description = row.get("play_description")
    if (
        resolution.resolver is not None
        and batter_name
        and resolution.season_year
        and resolution.away_team_code
        and resolution.home_team_code
    ):
        batter_context = _relay_player_resolution_context(batter_name, play_description)
        if batter_context is not None:
            resolved_name, side, is_pitcher = batter_context
            batter_team = (
                resolution.offense_team(inning_half) if side == "offense" else resolution.defense_team(inning_half)
            )
            player_id, confidence, reason = resolution.resolve_participant(
                resolved_name,
                batter_team,
                is_pitcher=is_pitcher,
            )
            return player_id, confidence, reason, resolved_name if player_id is None else None
    if resolution.resolver is not None and pitcher_name and resolution.season_year:
        pitcher_team = resolution.defense_team(inning_half)
        player_id, confidence, reason = resolution.resolve_participant(pitcher_name, pitcher_team, is_pitcher=True)
        return player_id, confidence, reason, pitcher_name if player_id is None else None
    return None, None, None, None


def _build_relay_pbp_rows(
    game_id: str,
    raw_pbp_rows: list[dict[str, Any]],
    source_name: str | None,
    resolution: _RelayResolutionContext,
) -> list[GamePlayByPlay]:
    pbp_rows = []
    for row in raw_pbp_rows:
        player_id, resolver_confidence, resolver_reason, unresolved_player_name = _resolve_pbp_player(row, resolution)
        pbp_rows.append(
            GamePlayByPlay(
                game_id=game_id,
                inning=row.get("inning"),
                inning_half=row.get("inning_half"),
                batter_name=row.get("batter_name"),
                pitcher_name=row.get("pitcher_name"),
                play_description=row.get("play_description"),
                event_type=row.get("event_type"),
                result=row.get("result"),
                player_id=player_id,
                resolver_confidence=resolver_confidence,
                resolver_reason=resolver_reason,
                unresolved_player_name=unresolved_player_name,
                provider_log_id=row.get("provider_log_id"),
                source_row_index=row.get("source_row_index"),
                source_name=row.get("source_name") or source_name,
            ),
        )
    return pbp_rows


def _resolve_event_batter(
    batter_name: str | None,
    half: str | None,
    description: str | None,
    resolution: _RelayResolutionContext,
) -> tuple[str | None, str | None, int | None, str | None, str | None]:
    batter_context = _relay_player_resolution_context(batter_name, description)
    if batter_context is None:
        return None, None, None, None, None
    resolved_name, side, is_pitcher = batter_context
    batter_team = resolution.offense_team(half) if side == "offense" else resolution.defense_team(half)
    batter_id, confidence, reason = resolution.resolve_participant(resolved_name, batter_team, is_pitcher=is_pitcher)
    return resolved_name, batter_team, batter_id, confidence, reason


def _build_player_resolution_payload(
    ctx: PlayerResolutionContext,
) -> dict[str, Any]:
    resolver_payload: dict[str, Any] = {}
    if ctx.batter_name and (ctx.resolved_batter_name or ctx.batter_team or ctx.batter_confidence or ctx.batter_reason):
        resolver_payload["batter"] = {
            "name": ctx.resolved_batter_name,
            "team_code": ctx.batter_team,
            "confidence": ctx.batter_confidence,
            "reason": ctx.batter_reason,
        }
    if ctx.pitcher_name and (ctx.pitcher_team or ctx.pitcher_confidence or ctx.pitcher_reason):
        resolver_payload["pitcher"] = {
            "name": ctx.pitcher_name,
            "team_code": ctx.pitcher_team,
            "confidence": ctx.pitcher_confidence,
            "reason": ctx.pitcher_reason,
        }
    return resolver_payload


def _build_relay_event_rows(
    game_id: str,
    valid_event_rows: list[dict[str, Any]],
    source_name: str | None,
    notes: str | None,
    resolution: _RelayResolutionContext,
) -> list[GameEvent]:
    event_rows = []
    for idx, event in enumerate(valid_event_rows, start=1):
        inning = event.get("inning")
        half = event.get("inning_half")
        batter_name = event.get("batter_name") or event.get("batter")
        pitcher_name = event.get("pitcher_name") or event.get("pitcher")
        extra_json = dict(event.get("extra_json") or {})
        if source_name:
            extra_json.setdefault("relay_source", source_name)
        if notes:
            extra_json.setdefault("relay_notes", notes)
        resolved_batter_name, batter_team, batter_id, batter_confidence, batter_reason = _resolve_event_batter(
            batter_name,
            half,
            event.get("description"),
            resolution,
        )
        pitcher_team = resolution.defense_team(half)
        pitcher_id, pitcher_confidence, pitcher_reason = resolution.resolve_participant(
            pitcher_name,
            pitcher_team,
            is_pitcher=True,
        )
        resolver_payload = _build_player_resolution_payload(
            PlayerResolutionContext(
                batter_name=batter_name,
                resolved_batter_name=resolved_batter_name,
                batter_team=batter_team,
                batter_confidence=batter_confidence,
                batter_reason=batter_reason,
                pitcher_name=pitcher_name,
                pitcher_team=pitcher_team,
                pitcher_confidence=pitcher_confidence,
                pitcher_reason=pitcher_reason,
            ),
        )
        if resolver_payload:
            extra_json.setdefault("player_resolution", resolver_payload)
        event_rows.append(
            GameEvent(
                game_id=game_id,
                event_seq=event.get("event_seq") or idx,
                inning=inning,
                inning_half=half,
                outs=event.get("outs"),
                batter_id=batter_id or _coerce_player_id(event.get("batter_id")),
                batter_name=batter_name,
                pitcher_id=pitcher_id or _coerce_player_id(event.get("pitcher_id")),
                pitcher_name=pitcher_name,
                description=event.get("description"),
                event_type=event.get("event_type"),
                result_code=event.get("result_code") or event.get("result"),
                rbi=event.get("rbi"),
                bases_before=event.get("bases_before"),
                bases_after=event.get("bases_after"),
                extra_json=extra_json or None,
                wpa=event.get("wpa"),
                win_expectancy_before=event.get("win_expectancy_before"),
                win_expectancy_after=event.get("win_expectancy_after"),
                score_diff=event.get("score_diff"),
                base_state=event.get("base_state"),
                home_score=event.get("home_score"),
                away_score=event.get("away_score"),
                provider_log_id=event.get("provider_log_id"),
                source_row_index=event.get("source_row_index"),
                at_bat_seq=event.get("at_bat_seq"),
                at_bat_event_role=event.get("at_bat_event_role"),
                at_bat_confidence=event.get("at_bat_confidence"),
                balls=event.get("balls"),
                strikes=event.get("strikes"),
            ),
        )
    return event_rows


def _replace_relay_rows(
    session: Session,
    game_id: str,
    *,
    ctx: RelayRowReplaceContext,
) -> bool:
    changed = False
    if ctx.pbp_rows:
        changed |= _replace_orm_records(
            session,
            GamePlayByPlay,
            game_id,
            ctx.pbp_rows,
            RecordReplaceContext(source=ctx.source, write_contract=ctx.write_contract),
        )
    if ctx.event_rows:
        changed |= _replace_orm_records(
            session,
            GameEvent,
            game_id,
            ctx.event_rows,
            RecordReplaceContext(source=ctx.source, write_contract=ctx.write_contract),
        )
    return changed
