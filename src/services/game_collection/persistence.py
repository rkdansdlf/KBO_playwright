"""Persistence, run-ledger closing, dead-letter queueing, and SH/SF derivation helpers."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from sqlalchemy.exc import SQLAlchemyError

from src.crawlers.failure_taxonomy import FailureCode, classify_persist_failure
from src.crawlers.game_detail_outcome import (
    PARTIAL_DETAIL_REASON,
    GameDetailAttempt,
    error_code_for_reason,
    has_full_detail_rows,
)
from src.monitoring.crawler_metrics import LEDGER_OPERATION_FINALIZE, record_ledger_failure
from src.services.game_collection.models import (
    GAME_SAVE_EXCEPTIONS,
    DetailCrawler,
    DetailProcessingContext,
    GameCollectionResult,
    GameCollectionTarget,
    RelayProcessingContext,
    RelaySaveOutcome,
    get_failure_reason,
    has_required_detail_rows,
    is_full_success,
    normalize_detail_failure_reason,
    save_failure_cause,
)
from src.services.game_detail_runs import (
    RunCounts,
    TerminalOutcome,
)
from src.services.relay_runs import RELAY_CRAWLER_NAME, RelayOutcome

if TYPE_CHECKING:
    from collections.abc import Callable

    from src.crawlers.relay_outcome import RelayAttempt
    from src.services.game_write_contract import GameWriteSource

logger = logging.getLogger(__name__)


def record_error_outcome(  # noqa: PLR0913 - mirrors ledger terminal transition fields
    run_id: str,
    code: str,
    message: str,
    *,
    counts: RunCounts,
    ledger_fn: Callable[[], Any],
    status: str = "failed",
    source_url: str | None = None,
) -> TerminalOutcome | None:
    """Record a failed or partial terminal transition on the detail run ledger."""
    ledger = ledger_fn()
    if status == "partial":
        recorded = ledger.record_partial(
            run_id,
            error_code=code,
            error_message=message,
            counts=counts,
            source_url=source_url,
        )
    else:
        recorded = ledger.record_failed(
            run_id,
            error_code=code,
            error_message=message,
            counts=counts,
            source_url=source_url,
        )
    if not recorded:
        return None
    return TerminalOutcome(
        status=status,
        error_code=code,
        error_message=message,
        counts=counts,
        run_id=run_id,
    )


def close_saved_run(  # noqa: PLR0913 - terminal transition needs every persisted fact
    run_id: str | None,
    attempt: GameDetailAttempt | None,
    *,
    saved: bool,
    persist_cause: tuple[str, str] | None,
    payload: dict[str, Any],
    ledger_fn: Callable[[], Any],
    source_url: str | None = None,
) -> TerminalOutcome | None:
    """Close a detail run that reached persistence, reporting full, partial, or failed."""
    if not run_id:
        return None
    if not saved:
        code, message = save_failure_cause(persist_cause)
        return record_error_outcome(
            run_id,
            code,
            message,
            counts=RunCounts(read=1, written=0, failed=1),
            ledger_fn=ledger_fn,
            source_url=source_url,
        )
    if is_full_success(attempt, payload):
        if ledger_fn().record_success(run_id, counts=RunCounts(read=1, written=1), source_url=source_url):
            return TerminalOutcome(status="success", counts=RunCounts(read=1, written=1), run_id=run_id)
        return None
    code = attempt.error_code if attempt is not None and attempt.error_code else FailureCode.VALIDATION_QUALITY.value
    return record_error_outcome(
        run_id,
        code,
        PARTIAL_DETAIL_REASON,
        counts=RunCounts(read=1, written=1),
        ledger_fn=ledger_fn,
        status="partial",
        source_url=source_url,
    )


def close_failed_run(  # noqa: PLR0913 - terminal transition needs failure metadata
    run_id: str | None,
    attempt: GameDetailAttempt | None,
    *,
    failure_reason: str,
    extra_reason: str | None,
    ledger_fn: Callable[[], Any],
    source_url: str | None = None,
) -> TerminalOutcome | None:
    """Close a detail run that failed before reaching persistence."""
    if not run_id:
        return None
    code = attempt.error_code if attempt is not None and attempt.error_code else None
    if code is None:
        code = error_code_for_reason(failure_reason)
    return record_error_outcome(
        run_id,
        code,
        extra_reason or failure_reason,
        counts=RunCounts(),
        ledger_fn=ledger_fn,
        source_url=source_url,
    )


def count_unfinalized(ctx: DetailProcessingContext, terminal: TerminalOutcome | None) -> None:
    """Increment ``runs_unfinalized`` when the run ledger declined a terminal transition."""
    if terminal is None:
        ctx.result.runs_unfinalized += 1


def abandon_without_run(
    target: GameCollectionTarget,
    ctx: DetailProcessingContext,
    failure: tuple[str, str],
) -> None:
    """Record a detail target skipped because its crawl run could not be opened."""
    code, message = failure
    ctx.result.runs_unopened += 1
    ctx.result.detail_failed += 1
    item = ctx.result.items.get(target.game_id)
    if item is not None:
        item.detail_status = "run_unopened"
        item.failure_reason = code
    ctx.cfg.log(f"   [ERROR] Could not open crawl run ({code} {message}); {target.game_id} not written")


def abandon_relay_without_run(
    target: GameCollectionTarget,
    ctx: RelayProcessingContext,
    failure: tuple[str, str],
) -> None:
    """Record a relay target skipped because its crawl run could not be opened."""
    code, message = failure
    ctx.result.relay_runs_unopened += 1
    ctx.result.relay_missing += 1
    item = ctx.result.items[target.game_id]
    item.relay_status = "run_unopened"
    item.failure_reason = code
    ctx.cfg.log(f"   [ERROR] Could not open relay run ({code} {message}); {target.game_id} not fetched")


def detail_payload_failure_reason(
    target: GameCollectionTarget,
    payload: dict[str, Any] | None,
    detail_crawler: DetailCrawler,
    should_save_detail: Callable[[dict[str, Any]], bool] | None,
    *,
    validate_fn: Callable[..., tuple[bool, list[str], Any]],
) -> tuple[str, str | None, str] | None:
    """Inspect a crawled detail payload and return failure metadata if it cannot be saved."""
    if not payload:
        return "crawl_failed", get_failure_reason(detail_crawler, target.game_id), "no_detail_payload"
    if not has_required_detail_rows(payload):
        return "filtered", get_failure_reason(detail_crawler, target.game_id), "incomplete_detail"
    if "game_id" in payload or "teams" in payload:
        is_valid, errors, _ = validate_fn(payload, allow_partial=not has_full_detail_rows(payload))
        if not is_valid:
            return "filtered", errors[0] if errors else "detail_payload_invalid", "invalid_detail_payload"
    if should_save_detail and not should_save_detail(payload):
        return "filtered", "detail_payload_filtered", "filtered"
    return None


def mark_detail_failed(
    target: GameCollectionTarget,
    failure: tuple[str, str | None, str],
    result: GameCollectionResult,
    log: Callable[[str], None],
) -> None:
    """Update item/result counters and emit a concise warning for a failed detail target."""
    status, reason, default = failure
    result.detail_failed += 1
    item = result.items[target.game_id]
    item.detail_status = status
    item.failure_reason = normalize_detail_failure_reason(reason, default=default)
    if default == "no_detail_payload":
        log("   [WARN] No detail payload returned")
    elif default == "incomplete_detail":
        log("   [WARN] Detail payload is missing required hitter/pitcher rows")
    else:
        log("   [WARN] Detail payload did not pass save predicate")


def save_detail_payload(
    target: GameCollectionTarget,
    payload: dict[str, Any],
    ctx: DetailProcessingContext,
    *,
    session_factory: Callable[[], Any],
    save_detail_fn: Callable[..., bool],
) -> tuple[bool, tuple[str, str] | None]:
    """Persist one game's detail payload inside an owned transaction boundary."""
    full_detail = has_full_detail_rows(payload)
    with session_factory() as session:
        try:
            saved = save_detail_fn(
                payload,
                allow_partial=not full_detail,
                write_contract=ctx.contract,
                source_stage=ctx.detail_source.stage,
                source_crawler=ctx.detail_source.crawler,
                source_reason=ctx.detail_source.reason,
                session=session,
            )
        except GAME_SAVE_EXCEPTIONS as exc:
            session.rollback()
            _stage, code = classify_persist_failure(exc)
            return False, (code.value, f"{type(exc).__name__}: {exc}")
        if saved:
            session.commit()
        else:
            session.rollback()

    if not saved:
        ctx.result.detail_failed += 1
        item = ctx.result.items[target.game_id]
        item.detail_status = "save_failed"
        item.failure_reason = normalize_detail_failure_reason("detail_save_failed", default="save_failed")
        return False, None
    item = ctx.result.items[target.game_id]
    item.detail_status = "saved" if full_detail else "partial"
    item.detail_saved = full_detail
    if full_detail:
        ctx.result.detail_saved += 1
        ctx.result.processed_game_ids.append(target.game_id)
        ctx.detail_ready.add(target.game_id)
    else:
        item.failure_reason = PARTIAL_DETAIL_REASON
    return True, None


def write_relay(  # noqa: PLR0913 - persistence wrapper with injectable repo/session
    target: GameCollectionTarget,
    ctx: RelayProcessingContext,
    relay_source: GameWriteSource,
    payload: dict[str, Any],
    *,
    session_factory: Callable[[], Any],
    save_relay_fn: Callable[..., int],
) -> RelaySaveOutcome:
    """Persist one game's relay rows and classify any database error in place."""
    try:
        with session_factory() as session:
            rows = save_relay_fn(
                target.game_id,
                list(payload.get("events") or []),
                raw_pbp_rows=list(payload.get("raw_pbp_rows") or []),
                write_contract=ctx.contract,
                source_stage=relay_source.stage,
                source_crawler=relay_source.crawler,
                source_reason=relay_source.reason,
                parser_version=payload.get("parser_version"),
                source_schema_version=payload.get("source_schema_version"),
                payload_hash=payload.get("payload_hash"),
                source_payload=payload.get("source_payload"),
                session=session,
                raise_on_error=True,
            )
        return RelaySaveOutcome(rows=rows)
    except (SQLAlchemyError, RuntimeError, ValueError, TypeError, KeyError, OSError) as exc:
        _stage, code = classify_persist_failure(exc)
        ctx.result.relay_missing += 1
        ctx.result.items[target.game_id].relay_status = "save_failed"
        ctx.result.items[target.game_id].failure_reason = f"{code.value}: {type(exc).__name__}"
        ctx.cfg.log(f"   [ERROR] Relay save failed ({code.value}: {type(exc).__name__})")
        record_ledger_failure(RELAY_CRAWLER_NAME, LEDGER_OPERATION_FINALIZE, code.value)
        return RelaySaveOutcome(rows=0, error_code=code.value, error_message=f"{type(exc).__name__}: {exc}")


def relay_outcome(  # noqa: PLR0913 - outcome constructor fields
    status: str,
    run_id: str,
    *,
    counts: RunCounts,
    recorded: bool,
    error_code: str | None = None,
    error_message: str | None = None,
) -> RelayOutcome | None:
    """Wrap a committed relay ledger transition or return None when rejected."""
    if not recorded:
        return None
    return RelayOutcome(
        status=status,
        error_code=error_code,
        error_message=error_message,
        counts=counts,
        run_id=run_id,
    )


def relay_partial_outcome(
    run_id: str,
    attempt: RelayAttempt,
    counts: RunCounts,
    *,
    ledger_fn: Callable[[], Any],
    source_url: str | None = None,
) -> RelayOutcome | None:
    """Close a relay run whose rows were stored before fetch stopped mid-game."""
    if not ledger_fn().record_partial(
        run_id,
        error_code=attempt.error_code or FailureCode.FETCH_HTTP_ERROR.value,
        error_message=attempt.error_message or "relay fetch stopped mid-game",
        counts=counts,
        source_url=source_url,
    ):
        return None
    return RelayOutcome(
        status="partial",
        error_code=attempt.error_code,
        error_message=attempt.error_message,
        counts=counts,
        run_id=run_id,
    )


def derive_sh_sf_for_results(
    result: GameCollectionResult,
    log: Callable[[str], None],
    *,
    session_factory: Callable[[], Any],
    apply_sh_sf_fn: Callable[[Any, str], int],
) -> None:
    """Derive SH/SF per saved game, isolating each game inside a SAVEPOINT."""
    updated_total = 0
    game_ids = [gid for gid, item in result.items.items() if item.detail_saved]
    if not game_ids:
        return
    with session_factory() as session:
        for game_id in game_ids:
            try:
                with session.begin_nested():
                    updated = apply_sh_sf_fn(session, game_id)
                    session.flush()
                if updated:
                    updated_total += updated
            except SQLAlchemyError, RuntimeError, ValueError, TypeError:
                logger.exception("SH/SF derivation failed for %s", game_id)
        if updated_total:
            session.commit()
            log(f"[SH/SF] Derived {updated_total} SH/SF values from PBP events.")
        else:
            log("[SH/SF] No SH/SF values needed derivation.")
