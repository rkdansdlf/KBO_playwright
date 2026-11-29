"""Detail-target preparation, failure classification, and recovery helpers."""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING, Any

from src.constants import DATE_STR_LEN
from src.utils.date_helpers import parse_date_str
from src.utils.game_status import GAME_STATUS_CANCELLED, GAME_STATUS_UNRESOLVED
from src.utils.team_codes import normalize_kbo_game_id

if TYPE_CHECKING:
    import logging

    from src.cli.pipelines.daily_update.models import _RunContext

DETAIL_RECOVERY_ALLOWED_REASONS = frozenset(
    {
        "no_detail_payload",
        "incomplete_detail",
        "timeout",
        "navigation_error",
        "exception",
        "missing",
    }
)


def is_recoverable_detail_reason(reason: str | None) -> bool:
    """Return whether a detail-crawl failure reason qualifies for automatic retry."""
    normalized = (reason or "").strip().lower()
    return normalized in DETAIL_RECOVERY_ALLOWED_REASONS


def failure_status(target_date: str, failure_reason: str | None, today: date) -> str | None:
    """Map a detail-crawl failure reason + target date to a fallback game status."""
    if failure_reason == "cancelled":
        return GAME_STATUS_CANCELLED
    try:
        target_day = parse_date_str(target_date)
    except ValueError:
        return None
    if target_day < today:
        return GAME_STATUS_UNRESOLVED
    return None


def format_target_date(value: object, *, fallback_game_id: str) -> str:
    """Normalize a date object or string into compact ``YYYYMMDD`` form."""
    if isinstance(value, date):
        return value.strftime("%Y%m%d")
    text = str(value or "").replace("-", "")
    if len(text) == DATE_STR_LEN and text.isdigit():
        return text
    return fallback_game_id[:8]


def process_detail_results(
    ctx: _RunContext,
    detail_results_by_game: dict[str, Any],
    processed_game_ids_set: set[str],
) -> None:
    """Update the recovery queue and processed set from per-game detail outcomes."""
    for game_id, item in detail_results_by_game.items():
        reason = item.failure_reason if item else None
        if item.detail_saved:
            processed_game_ids_set.add(game_id)
            ctx.detail_recovery_queue.mark_detail_recovery_success(ctx.target_date, game_id)  # type: ignore[union-attr]
        elif is_recoverable_detail_reason(reason):
            ctx.detail_recovery_queue.mark_detail_recovery_failure(  # type: ignore[union-attr]
                ctx.target_date,
                game_id,
                failure_reason=reason,
            )
        else:
            ctx.detail_recovery_queue.mark_detail_recovery_success(ctx.target_date, game_id)  # type: ignore[union-attr]


def prepare_detail_targets(ctx: _RunContext, *, log: logging.Logger) -> None:
    """Merge today's detail candidates with due recovery-queue game IDs."""
    for game in ctx.detail_games:
        game_id = normalize_kbo_game_id(game.get("game_id"))  # type: ignore[arg-type]
        if not game_id:
            continue
        ctx.detail_games_by_id[game_id] = {
            "game_id": game_id,
            "game_date": str(game.get("game_date") or ctx.target_date),
        }
        ctx.detail_recovery_attempts[game_id] = 0

    queued_recovery_game_count = 0
    for queued_game_id in sorted(ctx.queued_recovery_game_ids):
        if queued_game_id in ctx.detail_games_by_id:
            continue
        if ctx.limit is not None and len(ctx.detail_games_by_id) >= ctx.limit:
            continue
        ctx.detail_games_by_id[queued_game_id] = {
            "game_id": queued_game_id,
            "game_date": ctx.target_date,
        }
        ctx.detail_recovery_attempts[queued_game_id] = 0
        queued_recovery_game_count += 1
    if queued_recovery_game_count > 0:
        log.info(
            "   \u267b\ufe0f Re-prioritizing %s queued detail-recovery game(s)",
            queued_recovery_game_count,
        )
