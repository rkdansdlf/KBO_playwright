"""Shared orchestration helpers for game detail and relay collection workflows."""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

from src.crawlers.failure_taxonomy import FailureCode, stage_for_code
from src.crawlers.game_detail_outcome import (
    GameDetailAttempt,
    attempt_from_result,
)
from src.crawlers.relay_outcome import RelayAttempt, RelayStatus
from src.db.engine import SessionLocal
from src.repositories.crawl_dead_letter_repository import DeadLetterSpec
from src.repositories.game_repository import save_game_detail, save_relay_data
from src.services.crawl_dead_letter_service import enqueue_failure
from src.services.game_collection import persistence as _persistence
from src.services.game_collection import targets as _targets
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
from src.services.game_collection.models import (
    accepts_lightweight as _accepts_lightweight,
)
from src.services.game_collection.models import (
    format_game_date as _format_game_date,
)
from src.services.game_collection.models import (
    get_failure_reason as _get_failure_reason,
)
from src.services.game_collection.models import (
    get_value as _get_value,
)
from src.services.game_collection.models import (
    has_required_detail_rows as _has_required_detail_rows,
)
from src.services.game_collection.models import (
    is_full_success as _is_full_success,
)
from src.services.game_collection.models import (
    maybe_pause as _maybe_pause,
)
from src.services.game_collection.models import (
    normalize_detail_failure_reason as _normalize_detail_failure_reason,
)
from src.services.game_collection.models import (
    requested_source_url as _requested_source_url,
)
from src.services.game_collection.models import (
    save_failure_cause as _save_failure_cause,
)
from src.services.game_collection.persistence import (
    abandon_relay_without_run as _abandon_relay_without_run,
)
from src.services.game_collection.persistence import (
    abandon_without_run as _abandon_without_run,
)
from src.services.game_collection.persistence import (
    count_unfinalized as _count_unfinalized,
)
from src.services.game_collection.persistence import (
    mark_detail_failed as _mark_detail_failed,
)
from src.services.game_collection.persistence import (
    relay_outcome as _relay_outcome,
)
from src.services.game_collection.targets import (
    ids_with_complete_sides as _ids_with_complete_sides,
)
from src.services.game_collection.targets import (
    ids_with_rows as _ids_with_rows,
)
from src.services.game_collection.targets import (
    relay_finished_game_ids,
    settled_game_ids,
    settled_unless_relay_finished,
)
from src.services.game_collection.targets import (
    settled_dead_letter_exists as _settled_dead_letter_exists,
)
from src.services.game_detail_runs import (
    GAME_DETAIL_CRAWLER_NAME,
    GAME_DETAIL_TARGET_TYPE,
    GameDetailRunLedger,
    RunCounts,
    TerminalOutcome,
    game_date_of,
    season_of,
)
from src.services.game_write_contract import GameWriteContract, GameWriteSource
from src.services.pbp_sh_sf_derivation import apply_sh_sf_to_batting_stats
from src.services.relay_runs import (
    RELAY_CRAWLER_NAME,
    RELAY_TARGET_TYPE,
    RelayOutcome,
    RelayRunLedger,
)
from src.utils.team_codes import normalize_kbo_game_id
from src.validators.game_data_validator import validate_game_data

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from sqlalchemy.orm import Session

    from src.repositories.crawl_execution_repository import CrawlRunSpec

logger = logging.getLogger(__name__)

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
    "_abandon_relay_without_run",
    "_abandon_without_run",
    "_accepts_lightweight",
    "_count_unfinalized",
    "_format_game_date",
    "_get_failure_reason",
    "_get_value",
    "_has_required_detail_rows",
    "_ids_with_complete_sides",
    "_ids_with_rows",
    "_is_full_success",
    "_mark_detail_failed",
    "_maybe_pause",
    "_normalize_detail_failure_reason",
    "_relay_outcome",
    "_requested_source_url",
    "_save_failure_cause",
    "_settled_dead_letter_exists",
    "build_game_id_range",
    "crawl_and_save_game_details",
    "inspect_existing_game_data",
    "load_game_targets_by_ids",
    "load_game_targets_from_db",
    "normalize_game_targets",
    "relay_finished_game_ids",
    "replay_single_game_detail",
    "replay_single_relay",
    "settled_game_ids",
    "settled_unless_relay_finished",
]


def load_game_targets_from_db(year: int, month: int | None = None) -> list[GameCollectionTarget]:
    """Load collectible game targets for a year (and optional month)."""
    return _targets.load_game_targets_from_db(
        year,
        month,
        session_factory=SessionLocal,
        normalizer=normalize_kbo_game_id,
    )


def load_game_targets_by_ids(game_ids: list[str]) -> list[GameCollectionTarget]:
    """Load :class:`GameCollectionTarget` items for explicit game IDs."""
    return _targets.load_game_targets_by_ids(
        game_ids,
        session_factory=SessionLocal,
        normalizer=normalize_kbo_game_id,
    )


def normalize_game_targets(games: Iterable[Any]) -> list[GameCollectionTarget]:
    """Normalize and deduplicate raw game dicts or ORM rows into collection targets."""
    return _targets.normalize_game_targets(games, normalizer=normalize_kbo_game_id)


def inspect_existing_game_data(targets: Iterable[GameCollectionTarget]) -> dict[str, ExistingGameData]:
    """Inspect which targets already have complete detail stats and/or relay rows."""
    return _targets.inspect_existing_game_data(targets, session_factory=SessionLocal)


async def crawl_and_save_game_details(
    games: Iterable[Any],
    *,
    detail_crawler: DetailCrawler,
    config: GameCollectionConfig | None = None,
) -> GameCollectionResult:
    """Orchestrate detail crawling, optional relay crawling, and SH/SF derivation."""
    targets = normalize_game_targets(games)

    result = GameCollectionResult(total_targets=len(targets))
    result.items = {
        target.game_id: GameCollectionItemResult(game_id=target.game_id, game_date=target.game_date)
        for target in targets
    }
    if not targets:
        return result

    cfg = config or GameCollectionConfig()
    contract = cfg.write_contract or GameWriteContract(run_label="game_collection", log=cfg.log)
    detail_source = GameWriteSource(
        cfg.source_stage,
        cfg.source_crawler or detail_crawler.__class__.__name__,
        cfg.source_reason,
    )
    for target in targets:
        contract.claim_game(target.game_id, detail_source)

    exist_map = inspect_existing_game_data(targets)
    detail_ctx = DetailProcessingContext(
        detail_crawler=detail_crawler,
        contract=contract,
        detail_source=detail_source,
        cfg=cfg,
        result=result,
        detail_ready=set(),
    )
    detail_ready = await _collect_detail_phase(targets, exist_map, detail_ctx)

    if cfg.relay_crawler:
        relay_ctx = RelayProcessingContext(
            relay_crawler=cfg.relay_crawler,
            contract=contract,
            cfg=cfg,
            result=result,
        )
        await _collect_relay_phase(targets, exist_map, detail_ready, relay_ctx)

    _derive_sh_sf_for_results(result, log=cfg.log)

    if cfg.write_contract is None:
        cfg.log(contract.summary())

    return result


async def _collect_detail_phase(
    targets: list[GameCollectionTarget],
    exist_map: dict[str, ExistingGameData],
    ctx: DetailProcessingContext,
) -> set[str]:
    detail_ready: set[str] = {
        target.game_id for target in targets if exist_map.get(target.game_id, ExistingGameData()).has_detail
    }
    detail_targets = [
        target
        for target in targets
        if ctx.cfg.force or not exist_map.get(target.game_id, ExistingGameData()).has_detail
    ]
    ctx.result.detail_targets = len(detail_targets)
    ctx.result.detail_skipped_existing = len(targets) - len(detail_targets)

    _mark_skipped_detail_targets(targets, exist_map, force=ctx.cfg.force, result=ctx.result, log=ctx.cfg.log)
    if not detail_targets:
        return detail_ready

    batch_size = ctx.cfg.pause_every or 20
    total_batches = (len(detail_targets) + batch_size - 1) // batch_size
    for batch_num, b_idx in enumerate(range(0, len(detail_targets), batch_size), start=1):
        batch = detail_targets[b_idx : b_idx + batch_size]
        await _pause_between_detail_batches(b_idx, ctx.cfg.pause_seconds, ctx.detail_crawler, ctx.cfg.log)
        ctx.cfg.log(f"[*] Processing detail batch {batch_num}/{total_batches} ({len(batch)} games)...")

        opened = _run_ledger().open_runs([target.game_id for target in batch])
        attempts = await _crawl_detail_batch(ctx, batch)

        detail_ctx = DetailProcessingContext(
            detail_crawler=ctx.detail_crawler,
            contract=ctx.contract,
            detail_source=ctx.detail_source,
            cfg=ctx.cfg,
            result=ctx.result,
            detail_ready=detail_ready,
        )
        for index, target in enumerate(batch, start=1):
            _process_detail_target(
                target,
                attempts.get(target.game_id),
                detail_ctx,
                run_id=opened.run_id_for(target.game_id),
                run_open_failure=opened.failure_for(target.game_id),
                global_index=b_idx + index,
                total_targets=len(detail_targets),
            )

    return detail_ready


async def _crawl_detail_batch(
    ctx: DetailProcessingContext,
    batch: list[GameCollectionTarget],
    *,
    lightweight: bool = False,
) -> dict[str, GameDetailAttempt]:
    """Fetch one batch and return a typed outcome per game."""
    inputs = [target.as_crawler_input() for target in batch]
    if callable(getattr(type(ctx.detail_crawler), "crawl_game_attempts", None)):
        # Reached through getattr: the crawler exposes the typed batch method
        # dynamically, so a static attribute lookup cannot see it.
        typed = getattr(ctx.detail_crawler, "crawl_game_attempts")  # noqa: B009 - exposed dynamically
        kwargs: dict[str, Any] = {"concurrency": ctx.cfg.concurrency}
        if _accepts_lightweight(typed):
            kwargs["lightweight"] = lightweight
        return {attempt.game_id: attempt for attempt in await typed(inputs, **kwargs)}

    payloads = await ctx.detail_crawler.crawl_games(inputs, concurrency=ctx.cfg.concurrency)
    synthesized: dict[str, GameDetailAttempt] = {}
    for payload in payloads:
        game_id = payload.get("game_id")
        if not game_id:
            continue
        normalized = normalize_kbo_game_id(str(game_id))
        synthesized[normalized] = attempt_from_result(normalized, payload, lightweight=lightweight)
    for target in batch:
        synthesized.setdefault(
            target.game_id,
            attempt_from_result(target.game_id, None, lightweight=lightweight),
        )
    return synthesized


def _run_ledger(session_factory: Callable[[], Session] | None = None) -> GameDetailRunLedger:
    """Return a detail run ledger bound to the active ``SessionLocal``."""
    return GameDetailRunLedger(session_factory=session_factory or SessionLocal)


def _mark_skipped_detail_targets(
    targets: list[GameCollectionTarget],
    exist_map: dict[str, ExistingGameData],
    *,
    force: bool,
    result: GameCollectionResult,
    log: Callable[[str], None],
) -> None:
    if not result.detail_skipped_existing:
        return
    log(f"[SKIP] Detail already exists for {result.detail_skipped_existing} game(s). Use --force to recrawl.")
    for target in targets:
        if exist_map.get(target.game_id, ExistingGameData()).has_detail and not force:
            result.items[target.game_id].detail_status = "skipped_existing"


async def _pause_between_detail_batches(
    batch_start_index: int,
    pause_seconds: float,
    detail_crawler: DetailCrawler,
    log: Callable[[str], None],
) -> None:
    if batch_start_index <= 0:
        return
    if pause_seconds > 0:
        log(f"   [PAUSE] Sleeping for {pause_seconds}s between batches...")
        await asyncio.sleep(pause_seconds)
    await detail_crawler.close()


def _process_detail_target(  # noqa: PLR0913 - public batch-processing signature
    target: GameCollectionTarget,
    attempt: GameDetailAttempt | None,
    ctx: DetailProcessingContext,
    *,
    run_id: str | None,
    run_open_failure: tuple[str, str] | None = None,
    global_index: int,
    total_targets: int,
) -> None:
    """Validate, persist, close the run ledger, and enqueue dead letters for one game."""
    ctx.cfg.log(f"[DETAIL] {global_index}/{total_targets} {target.game_id}")
    if run_open_failure is not None:
        _abandon_without_run(target, ctx, run_open_failure)
        return
    payload = attempt.payload if attempt is not None else None
    source_url = _requested_source_url(ctx.detail_crawler, target.game_id)
    failure_reason = _detail_payload_failure_reason(target, payload, ctx.detail_crawler, ctx.cfg.should_save_detail)
    if failure_reason is not None:
        _mark_detail_failed(target, failure_reason, ctx.result, ctx.cfg.log)
        terminal = _close_failed_run(
            run_id,
            attempt,
            failure_reason=failure_reason[2],
            extra_reason=failure_reason[1] or None,
            source_url=source_url,
        )
        _count_unfinalized(ctx, terminal)
        _enqueue_for_replay(target, terminal, source_url=source_url)
        return

    saved, persist_cause = _save_detail_payload(target, payload or {}, ctx)
    ctx.cfg.log("   [DB] Detail saved" if saved else "   [ERROR] Detail save failed")
    terminal = _close_saved_run(
        run_id,
        attempt,
        saved=saved,
        persist_cause=persist_cause,
        payload=payload or {},
        source_url=source_url,
    )
    _count_unfinalized(ctx, terminal)
    _enqueue_for_replay(target, terminal, source_url=source_url)


async def replay_single_relay(
    game_id: str,
    spec: CrawlRunSpec,
    *,
    relay_crawler: RelayCrawler,
    config: GameCollectionConfig,
) -> RelayOutcome | None:
    """Re-crawl one game's relay on behalf of a dead letter without queueing another."""
    return await _collect_single_relay(
        game_id,
        spec,
        relay_crawler=relay_crawler,
        config=config,
        record_dead_letters=False,
    )


async def _collect_single_relay(
    game_id: str,
    spec: CrawlRunSpec,
    *,
    relay_crawler: RelayCrawler,
    config: GameCollectionConfig,
    record_dead_letters: bool,
) -> RelayOutcome | None:
    """Fetch, write, and close one relay run under a caller-supplied run identity."""
    target = GameCollectionTarget(game_id=game_id, game_date=game_date_of(game_id))
    relay_source = GameWriteSource("relay", relay_crawler.__class__.__name__, config.relay_source_reason)
    result = GameCollectionResult()
    result.items = {game_id: GameCollectionItemResult(game_id=game_id, game_date=game_date_of(game_id))}
    ctx = RelayProcessingContext(
        relay_crawler=relay_crawler,
        contract=config.write_contract or GameWriteContract(run_label="relay_replay", log=config.log),
        cfg=config,
        result=result,
    )

    opened = _relay_run_ledger().open_run(spec)
    run_id = opened.run_id_for(game_id)
    if opened.failure_for(game_id) is not None:
        _abandon_relay_without_run(target, ctx, opened.failure_for(game_id) or ("", ""))
        return None
    if run_id is None:
        logger.warning("Relay run for %s opened without a run id; leaving it to the next pass", game_id)
        return None

    outcome = await _collect_one_relay(target, ctx, relay_source, run_id)
    if record_dead_letters:
        _enqueue_relay_outcome(
            target,
            outcome,
            source_url=_requested_source_url(ctx.relay_crawler, target.game_id),
        )
    return outcome


async def replay_single_game_detail(
    game_id: str,
    spec: CrawlRunSpec,
    *,
    detail_crawler: DetailCrawler,
    config: GameCollectionConfig,
) -> TerminalOutcome | None:
    """Re-crawl one game's full detail payload on behalf of a dead letter."""
    return await _collect_single_game_detail(
        game_id,
        spec,
        detail_crawler=detail_crawler,
        config=config,
        record_dead_letters=False,
    )


async def _collect_single_game_detail(
    game_id: str,
    spec: CrawlRunSpec,
    *,
    detail_crawler: DetailCrawler,
    config: GameCollectionConfig,
    record_dead_letters: bool,
) -> TerminalOutcome | None:
    """Fetch, write, and close one game detail run under a caller-supplied run identity."""
    target = GameCollectionTarget(game_id=game_id, game_date=game_date_of(game_id))
    result = GameCollectionResult()
    result.items = {game_id: GameCollectionItemResult(game_id=game_id, game_date=game_date_of(game_id))}
    detail_source = GameWriteSource(
        config.source_stage,
        config.source_crawler or detail_crawler.__class__.__name__,
        config.source_reason,
    )
    ctx = DetailProcessingContext(
        detail_crawler=detail_crawler,
        contract=config.write_contract or GameWriteContract(run_label="game_detail_replay", log=config.log),
        detail_source=detail_source,
        cfg=config,
        result=result,
        detail_ready=set(),
    )
    opened = _run_ledger().open_run(spec)
    if opened.failure_for(target.game_id) is not None:
        _abandon_without_run(target, ctx, opened.failure_for(target.game_id) or ("", ""))
        return None
    run_id = opened.run_id_for(target.game_id)
    attempts = await _crawl_detail_batch(ctx, [target], lightweight=False)
    terminal = _process_single_detail_target(target, attempts.get(game_id), ctx, run_id=run_id)
    if record_dead_letters:
        _enqueue_for_replay(
            target,
            terminal,
            source_url=_requested_source_url(ctx.detail_crawler, target.game_id),
        )
    return terminal


def _process_single_detail_target(
    target: GameCollectionTarget,
    attempt: GameDetailAttempt | None,
    ctx: DetailProcessingContext,
    *,
    run_id: str | None,
) -> TerminalOutcome | None:
    """Close one game's run, validating and persisting before recording it."""
    payload = attempt.payload if attempt is not None else None
    source_url = _requested_source_url(ctx.detail_crawler, target.game_id)
    failure_reason = _detail_payload_failure_reason(target, payload, ctx.detail_crawler, ctx.cfg.should_save_detail)
    if failure_reason is not None:
        _mark_detail_failed(target, failure_reason, ctx.result, ctx.cfg.log)
        terminal = _close_failed_run(
            run_id,
            attempt,
            failure_reason=failure_reason[2],
            extra_reason=failure_reason[1] or None,
            source_url=source_url,
        )
        _count_unfinalized(ctx, terminal)
        return terminal
    saved, persist_cause = _save_detail_payload(target, payload or {}, ctx)
    terminal = _close_saved_run(
        run_id,
        attempt,
        saved=saved,
        persist_cause=persist_cause,
        payload=payload or {},
        source_url=source_url,
    )
    _count_unfinalized(ctx, terminal)
    return terminal


def _close_saved_run(  # noqa: PLR0913 - terminal transition mirrors ledger fields
    run_id: str | None,
    attempt: GameDetailAttempt | None,
    *,
    saved: bool,
    persist_cause: tuple[str, str] | None,
    payload: dict[str, Any],
    source_url: str | None = None,
) -> TerminalOutcome | None:
    return _persistence.close_saved_run(
        run_id,
        attempt,
        saved=saved,
        persist_cause=persist_cause,
        payload=payload,
        ledger_fn=_run_ledger,
        source_url=source_url,
    )


def _record_error_outcome(  # noqa: PLR0913 - terminal transition mirrors ledger fields
    run_id: str,
    code: str,
    message: str,
    *,
    counts: RunCounts,
    status: str = "failed",
    source_url: str | None = None,
) -> TerminalOutcome | None:
    return _persistence.record_error_outcome(
        run_id,
        code,
        message,
        counts=counts,
        ledger_fn=_run_ledger,
        status=status,
        source_url=source_url,
    )


def _close_failed_run(
    run_id: str | None,
    attempt: GameDetailAttempt | None,
    *,
    failure_reason: str,
    extra_reason: str | None,
    source_url: str | None = None,
) -> TerminalOutcome | None:
    return _persistence.close_failed_run(
        run_id,
        attempt,
        failure_reason=failure_reason,
        extra_reason=extra_reason,
        ledger_fn=_run_ledger,
        source_url=source_url,
    )


def _enqueue_dead_letter(  # noqa: PLR0913 - mirrors DeadLetterSpec fields
    *,
    target: GameCollectionTarget,
    run_id: str,
    crawler: str,
    target_type: str,
    error_code: str | None,
    error_message: str | None,
    source_url: str | None,
    label: str,
) -> None:
    code = error_code or FailureCode.UNKNOWN.value
    try:
        enqueue_failure(
            DeadLetterSpec(
                original_run_id=run_id,
                crawler=crawler,
                target_type=target_type,
                target_id=target.game_id,
                game_id=target.game_id,
                season=season_of(target.game_id),
                failure_stage=stage_for_code(code).value,
                error_code=code,
                error_message=error_message,
                source_url=source_url,
            ),
        )
    except Exception:
        logger.exception("Failed to enqueue %s dead letter for %s", label, target.game_id)


def _enqueue_for_replay(
    target: GameCollectionTarget,
    terminal: TerminalOutcome | None,
    *,
    source_url: str | None = None,
) -> None:
    if terminal is None or terminal.status == "success" or not terminal.run_id:
        return
    _enqueue_dead_letter(
        target=target,
        run_id=terminal.run_id,
        crawler=GAME_DETAIL_CRAWLER_NAME,
        target_type=GAME_DETAIL_TARGET_TYPE,
        error_code=terminal.error_code,
        error_message=terminal.error_message,
        source_url=source_url,
        label="detail",
    )


def _detail_payload_failure_reason(
    target: GameCollectionTarget,
    payload: dict[str, Any] | None,
    detail_crawler: DetailCrawler,
    should_save_detail: Callable[[dict[str, Any]], bool] | None,
) -> tuple[str, str | None, str] | None:
    return _persistence.detail_payload_failure_reason(
        target,
        payload,
        detail_crawler,
        should_save_detail,
        validate_fn=validate_game_data,
    )


def _save_detail_payload(
    target: GameCollectionTarget,
    payload: dict[str, Any],
    ctx: DetailProcessingContext,
) -> tuple[bool, tuple[str, str] | None]:
    return _persistence.save_detail_payload(
        target,
        payload,
        ctx,
        session_factory=SessionLocal,
        save_detail_fn=save_game_detail,
    )


async def _collect_relay_phase(
    targets: list[GameCollectionTarget],
    exist_map: dict[str, ExistingGameData],
    detail_ready: set[str],
    ctx: RelayProcessingContext,
) -> None:
    relay_source = GameWriteSource("relay", ctx.relay_crawler.__class__.__name__, ctx.cfg.relay_source_reason)
    relay_targets = [
        target
        for target in targets
        if (ctx.cfg.force or not exist_map.get(target.game_id, ExistingGameData()).has_relay)
        and (not ctx.cfg.relay_requires_detail or target.game_id in detail_ready)
    ]
    ctx.result.relay_targets = len(relay_targets)
    ctx.result.relay_skipped_existing = len(targets) - len(relay_targets)
    if ctx.result.relay_skipped_existing:
        ctx.cfg.log(
            f"[SKIP] Relay already exists for {ctx.result.relay_skipped_existing} game(s). Use --force to recrawl.",
        )
        for target in targets:
            item = ctx.result.items[target.game_id]
            has_relay = exist_map.get(target.game_id, ExistingGameData()).has_relay
            if has_relay and not ctx.cfg.force:
                item.relay_status = "skipped_existing"
            elif ctx.cfg.relay_requires_detail and target.game_id not in detail_ready:
                item.relay_status = "skipped_no_detail"

    ledger = _relay_run_ledger()
    opened = ledger.open_runs([target.game_id for target in relay_targets])

    for index, target in enumerate(relay_targets, start=1):
        run_id = opened.run_id_for(target.game_id)
        run_open_failure = opened.failure_for(target.game_id)
        if run_open_failure is not None:
            _abandon_relay_without_run(target, ctx, run_open_failure)
            await _maybe_pause(index, ctx.cfg.pause_every, ctx.cfg.pause_seconds, ctx.cfg.log)
            continue
        if run_id is None:
            logger.warning("Relay run for %s opened without a run id; leaving it to the next pass", target.game_id)
            continue

        ctx.contract.claim_game(target.game_id, relay_source)
        ctx.cfg.log(f"[RELAY] {index}/{len(relay_targets)} {target.game_id}")
        outcome = await _collect_one_relay(target, ctx, relay_source, run_id)
        if outcome is None:
            ctx.result.relay_runs_unfinalized += 1
        _enqueue_relay_outcome(
            target,
            outcome,
            source_url=_requested_source_url(ctx.relay_crawler, target.game_id),
        )
        await _maybe_pause(index, ctx.cfg.pause_every, ctx.cfg.pause_seconds, ctx.cfg.log)


def _relay_run_ledger(session_factory: Callable[[], Session] | None = None) -> RelayRunLedger:
    """Return a relay run ledger bound to the active ``SessionLocal``."""
    return RelayRunLedger(session_factory=session_factory or SessionLocal)


async def _collect_one_relay(
    target: GameCollectionTarget,
    ctx: RelayProcessingContext,
    relay_source: GameWriteSource,
    run_id: str,
) -> RelayOutcome | None:
    """Fetch, persist, and close one game's relay run."""
    item = ctx.result.items[target.game_id]
    attempt = await getattr(ctx.relay_crawler, "crawl_relay_attempt")(target.game_id)  # noqa: B009 - exposed dynamically
    payload = attempt.result or {}
    source_url = _requested_source_url(ctx.relay_crawler, target.game_id)

    has_rows = bool(payload.get("events") or payload.get("raw_pbp_rows"))
    if attempt.status in (RelayStatus.SUCCESS, RelayStatus.PARTIAL) and has_rows:
        return _persist_and_close_relay(target, ctx, relay_source, run_id, attempt, payload, source_url)

    if attempt.status in (RelayStatus.SUCCESS, RelayStatus.NOT_MODIFIED, RelayStatus.EMPTY):
        recorded = _relay_run_ledger().record_success(
            run_id,
            counts=RunCounts(read=1, written=0),
            source_url=source_url,
        )
        if attempt.status is RelayStatus.NOT_MODIFIED:
            item.relay_status = "not_modified"
        else:
            item.relay_status = "empty"
            ctx.result.relay_missing += 1
        ctx.cfg.log(f"   [INFO] No relay to store ({attempt.status.value})")
        return _relay_outcome("success", run_id, counts=RunCounts(read=1, written=0), recorded=recorded)

    code = attempt.error_code or FailureCode.UNKNOWN.value
    message = attempt.error_message or attempt.reason or "relay crawl failed"
    recorded = _relay_run_ledger().record_failed(
        run_id,
        error_code=code,
        error_message=message,
        counts=RunCounts(read=1, written=0, failed=1),
        source_url=source_url,
    )
    ctx.result.relay_missing += 1
    item.relay_status = "failed"
    item.failure_reason = attempt.error_message or attempt.reason or code
    ctx.cfg.log(f"   [WARN] Relay crawl failed ({code})")
    return _relay_outcome(
        "failed",
        run_id,
        error_code=code,
        error_message=message,
        counts=RunCounts(read=1, written=0, failed=1),
        recorded=recorded,
    )


def _persist_and_close_relay(  # noqa: PLR0913 - cohesive persistence/ledger transition helper
    target: GameCollectionTarget,
    ctx: RelayProcessingContext,
    relay_source: GameWriteSource,
    run_id: str,
    attempt: RelayAttempt,
    payload: dict[str, Any],
    source_url: str | None,
) -> RelayOutcome | None:
    item = ctx.result.items[target.game_id]
    save_outcome = _write_relay(target, ctx, relay_source, payload)
    saved_rows = save_outcome.rows
    counts = RunCounts(read=1, written=saved_rows)

    if save_outcome.error_code is not None:
        message = save_outcome.error_message or "relay save failed"
        recorded = _relay_run_ledger().record_failed(
            run_id,
            error_code=save_outcome.error_code,
            error_message=message,
            counts=RunCounts(read=1, written=0, failed=1),
            source_url=source_url,
        )
        item.relay_status = "save_failed"
        item.failure_reason = save_outcome.error_code
        return _relay_outcome(
            "failed",
            run_id,
            error_code=save_outcome.error_code,
            error_message=message,
            counts=RunCounts(read=1, written=0, failed=1),
            recorded=recorded,
        )

    if attempt.status is RelayStatus.PARTIAL:
        partial_outcome = _relay_partial_outcome(run_id, attempt, counts, source_url=source_url)
        item.relay_status = "partial"
        item.relay_rows_saved = saved_rows
        item.failure_reason = attempt.error_message or attempt.reason
        ctx.result.relay_rows_saved += saved_rows
        ctx.cfg.log(f"   [DB] Relay saved ({saved_rows} rows), fetch stopped mid-game")
        return partial_outcome

    if saved_rows:
        recorded = _relay_run_ledger().record_success(run_id, counts=counts, source_url=source_url)
        ctx.result.relay_rows_saved += saved_rows
        ctx.result.relay_saved_games += 1
        item.relay_rows_saved = saved_rows
        item.relay_status = "saved"
        if target.game_id not in ctx.result.processed_game_ids:
            ctx.result.processed_game_ids.append(target.game_id)
        ctx.cfg.log(f"   [DB] Relay saved ({saved_rows} rows)")
        return _relay_outcome("success", run_id, counts=counts, recorded=recorded)

    recorded = _relay_run_ledger().record_failed(
        run_id,
        error_code=FailureCode.VALIDATION_QUALITY.value,
        error_message="relay payload produced no persistable rows",
        counts=RunCounts(read=1, written=0, failed=1),
        source_url=source_url,
    )
    ctx.result.relay_missing += 1
    item.relay_status = "save_failed"
    item.failure_reason = "relay payload produced no persistable rows"
    ctx.cfg.log("   [WARN] Relay save returned 0 rows")
    return _relay_outcome(
        "failed",
        run_id,
        error_code=FailureCode.VALIDATION_QUALITY.value,
        error_message="relay payload produced no persistable rows",
        counts=RunCounts(read=1, written=0, failed=1),
        recorded=recorded,
    )


def _write_relay(
    target: GameCollectionTarget,
    ctx: RelayProcessingContext,
    relay_source: GameWriteSource,
    payload: dict[str, Any],
) -> RelaySaveOutcome:
    return _persistence.write_relay(
        target,
        ctx,
        relay_source,
        payload,
        session_factory=SessionLocal,
        save_relay_fn=save_relay_data,
    )


def _enqueue_relay_outcome(
    target: GameCollectionTarget,
    outcome: RelayOutcome | None,
    *,
    source_url: str | None = None,
) -> None:
    if outcome is None or outcome.status == "success" or not outcome.run_id:
        return
    _enqueue_dead_letter(
        target=target,
        run_id=outcome.run_id,
        crawler=RELAY_CRAWLER_NAME,
        target_type=RELAY_TARGET_TYPE,
        error_code=outcome.error_code,
        error_message=outcome.error_message,
        source_url=source_url,
        label="relay",
    )


def _relay_partial_outcome(
    run_id: str,
    attempt: RelayAttempt,
    counts: RunCounts,
    *,
    source_url: str | None = None,
) -> RelayOutcome | None:
    return _persistence.relay_partial_outcome(
        run_id,
        attempt,
        counts,
        ledger_fn=_relay_run_ledger,
        source_url=source_url,
    )


def _derive_sh_sf_for_results(result: GameCollectionResult, log: Callable[[str], None]) -> None:
    """Derive sacrifice_hits/sacrifice_flies from PBP events for collected games."""
    _persistence.derive_sh_sf_for_results(
        result,
        log,
        session_factory=SessionLocal,
        apply_sh_sf_fn=apply_sh_sf_to_batting_stats,
    )
