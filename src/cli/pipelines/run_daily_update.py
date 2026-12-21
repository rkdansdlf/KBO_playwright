"""KBO Daily Data Update Orchestrator.

This entrypoint is the postgame finalize + daily reconciliation job.
Supporting models, reporting, recovery, and stats-step helpers live in
``src.cli.pipelines.daily_update`` while this module stays the thin DAG
orchestrator and CLI contract facade.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import os
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from playwright.async_api import Error as PlaywrightError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from src.cli.backfill.auto_healer import run_healer_async
from src.cli.pipelines.advanced_daily_steps import (
    aggregate_team_defense_step,
    crawl_baserunning_step,
    crawl_fielding_step,
)
from src.cli.pipelines.daily_update.crawl_steps import (
    run_enrichment_and_audit_step,
    run_p0_non_game_step,
    run_proactive_relay_step,
    run_relay_recovery_step,
    run_rosters_step,
)
from src.cli.pipelines.daily_update.models import (
    DailyUpdateOptions,
    RecoveryConfig,
    StepOutcome,
    StepStatus,
    _RunContext,
    record_step_outcome,
    summarize_step_outcomes,
)
from src.cli.pipelines.daily_update.recovery import (
    DETAIL_RECOVERY_ALLOWED_REASONS,
)
from src.cli.pipelines.daily_update.recovery import (
    failure_status as _failure_status,
)
from src.cli.pipelines.daily_update.recovery import (
    format_target_date as _format_target_date,
)
from src.cli.pipelines.daily_update.recovery import (
    is_recoverable_detail_reason as _is_recoverable_detail_reason,
)
from src.cli.pipelines.daily_update.recovery import (
    prepare_detail_targets as _prepare_detail_targets_impl,
)
from src.cli.pipelines.daily_update.recovery import (
    process_detail_results as _process_detail_results,
)
from src.cli.pipelines.daily_update.reporting import (
    TELEGRAM_FAILURE_TEXT_MAX_LENGTH,
    TELEGRAM_FAILURE_TEXT_PREFIX_LENGTH,
    format_stability_alert_summary,
)
from src.cli.pipelines.daily_update.reporting import (
    build_pbp_failed_details as _build_pbp_failed_details,
)
from src.cli.pipelines.daily_update.reporting import (
    build_stability_summary as _build_stability_summary_impl,
)
from src.cli.pipelines.daily_update.reporting import (
    daily_summary_path as _daily_summary_path_impl,
)
from src.cli.pipelines.daily_update.reporting import (
    failure_reason_summary as _failure_reason_summary,
)
from src.cli.pipelines.daily_update.reporting import (
    finalize_manifest_game_ids as _finalize_manifest_game_ids,
)
from src.cli.pipelines.daily_update.reporting import (
    format_counts as _format_counts,
)
from src.cli.pipelines.daily_update.reporting import (
    format_pbp_recovery_report as _format_pbp_recovery_report,
)
from src.cli.pipelines.daily_update.reporting import (
    load_pbp_attempts_by_game as _load_pbp_attempts_by_game,
)
from src.cli.pipelines.daily_update.reporting import (
    log_dag_stage_failures as _log_dag_stage_failures_impl,
)
from src.cli.pipelines.daily_update.reporting import (
    status_transition_summary as _status_transition_summary,
)
from src.cli.pipelines.daily_update.reporting import (
    write_daily_update_summary as _write_daily_update_summary,
)
from src.cli.pipelines.daily_update.stats_steps import (
    TeamStatsStepDeps,
    run_content_generation_step,
    run_content_history_step,
    run_derived_stats_step,
    run_fielding_baserunning_step,
    run_maintenance_step,
    run_team_defense_aggregate_step,
    run_team_season_stats_step,
    run_tomorrow_preview_step,
)
from src.config.milestone_flags import milestone_crawl_enabled
from src.constants import DATE_STR_LEN
from src.crawlers.game_detail_crawler import GameDetailCrawler
from src.crawlers.player_batting_all_series_crawler import BattingSeriesCrawlRequest, crawl_series_batting_stats
from src.crawlers.player_pitching_all_series_crawler import PitchingSeriesCrawlRequest, crawl_pitcher_series
from src.crawlers.run_origin import RUN_ORIGIN_ENV_VAR, CrawlRunOrigin, use_run_origin
from src.crawlers.schedule_crawler import ScheduleCrawler
from src.crawlers.team_batting_stats_crawler import TeamBattingStatsCrawler
from src.crawlers.team_pitching_stats_crawler import TeamPitchingStatsCrawler
from src.db.engine import SessionLocal
from src.models.game import Game, GamePlayByPlay
from src.notifications.alert_dto import AlertEvent, AlertSeverity, AlertSource
from src.notifications.bridge import apply_incidents
from src.notifications.standalone import send_notification
from src.repositories.game_repository import refresh_game_status_for_date, update_game_status
from src.repositories.game_status import StatusRefreshOptions
from src.services.game_collection_service import (
    GameCollectionConfig,
    GameCollectionItemResult,
    crawl_and_save_game_details,
    settled_game_ids,
    settled_unless_relay_finished,
)
from src.services.game_write_contract import GameWriteContract
from src.services.p0_readiness import P0ReadinessOptions, build_p0_readiness, format_p0_readiness_summary
from src.services.player_id_resolver import PlayerIdResolver
from src.services.postgame_reconciliation_service import (
    ReconciliationRequest,
    format_reconciliation_report,
    reconcile_postgame_range,
)
from src.services.recovery_manager import RecoveryManager
from src.utils.date_helpers import parse_datetime_str
from src.utils.game_status import (
    GAME_STATUS_CANCELLED,
    GAME_STATUS_COMPLETED,
    GAME_STATUS_DRAW,
    GAME_STATUS_POSTPONED,
    GAME_STATUS_SCHEDULED,
    GAME_STATUS_UNRESOLVED,
)
from src.utils.refresh_manifest import write_refresh_manifest
from src.utils.schedule_validation import is_detail_candidate_game
from src.utils.sentry import init_sentry
from src.utils.team_codes import normalize_kbo_game_id

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

    from src.pipeline.dag import PipelineDAG


#: Statuses a failed detail fetch must not overwrite.
STATUS_PRESERVED_ON_DETAIL_FAILURE = frozenset(
    {
        GAME_STATUS_CANCELLED,
        GAME_STATUS_COMPLETED,
        GAME_STATUS_DRAW,
        GAME_STATUS_POSTPONED,
    },
)

#: Recorded on every status change this pipeline writes.
CALLER_DAILY_UPDATE = "run_daily_update"

logger = logging.getLogger(__name__)

KST = ZoneInfo("Asia/Seoul")
PROJECT_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_DAILY_SUMMARY_DIR = PROJECT_ROOT / "logs" / "daily_update_summary"
FAILURE_SAMPLE_LIMIT = 5
DETAIL_RECOVERY_MAX_ROUNDS = int(os.getenv("DETAIL_RECOVERY_MAX_ROUNDS", "3"))
DETAIL_RECOVERY_RETRY_ALERT_THRESHOLD = int(os.getenv("DETAIL_RECOVERY_RETRY_ALERT_THRESHOLD", "2"))
DETAIL_RECOVERY_COOLDOWN_MINUTES = int(os.getenv("DETAIL_RECOVERY_COOLDOWN_MINUTES", "360"))
DETAIL_RECOVERY_QUEUE_PATH = os.getenv("DETAIL_RECOVERY_QUEUE_PATH", "data/recovery/detail_recovery_queue.json")
RECOVERY_LOOKBACK_DAYS = 14
RUNNER_EXCEPTIONS = (subprocess.CalledProcessError, OSError, RuntimeError)
DB_STEP_EXCEPTIONS = (SQLAlchemyError, RuntimeError, ValueError, TypeError)
CRAWLER_STEP_EXCEPTIONS = (
    PlaywrightError,
    TimeoutError,
    RuntimeError,
    ValueError,
    TypeError,
    OSError,
    SQLAlchemyError,
)
DAILY_STEP_EXCEPTIONS = (*CRAWLER_STEP_EXCEPTIONS, subprocess.CalledProcessError)
ALERT_EXCEPTIONS = (RuntimeError, ValueError, TypeError, OSError)
FILE_READ_EXCEPTIONS = (OSError, UnicodeError, csv.Error)
TEAM_STATS_STEP_TIMEOUT_SECONDS = 300

__all__ = [
    "CALLER_DAILY_UPDATE",
    "DEFAULT_DAILY_SUMMARY_DIR",
    "DETAIL_RECOVERY_ALLOWED_REASONS",
    "STATUS_PRESERVED_ON_DETAIL_FAILURE",
    "TELEGRAM_FAILURE_TEXT_MAX_LENGTH",
    "TELEGRAM_FAILURE_TEXT_PREFIX_LENGTH",
    "DailyUpdateOptions",
    "RecoveryConfig",
    "StepOutcome",
    "StepStatus",
    "build_arg_parser",
    "execute_cli",
    "format_stability_alert_summary",
    "main",
    "run_update",
]


def _today_kst() -> date:
    return datetime.now(KST).date()


def _daily_summary_path(target_date: str, summary_dir: str | Path | None = None) -> Path:
    return _daily_summary_path_impl(target_date, summary_dir, default_dir=DEFAULT_DAILY_SUMMARY_DIR)


def _build_stability_summary(ctx: _RunContext, summary_path: Path) -> dict[str, Any]:
    return _build_stability_summary_impl(
        ctx,
        summary_path,
        escalation_threshold=DETAIL_RECOVERY_RETRY_ALERT_THRESHOLD,
    )


def _run_python_step(argv: Sequence[str]) -> None:
    subprocess.run(
        [sys.executable, *argv],
        check=True,
        env={**os.environ, RUN_ORIGIN_ENV_VAR: CrawlRunOrigin.DAILY_UPDATE.value},
    )


def _without_settled_detail_games(game_ids: set[str]) -> set[str]:
    """Drop game IDs whose game_detail dead letter is already settled."""
    if not game_ids:
        return game_ids
    try:
        with SessionLocal() as session:
            settled = settled_game_ids(session, game_ids)
    except SQLAlchemyError:
        logger.exception("   \u26a0\ufe0f Could not check settled dead letters; the queue is kept as it is")
        return game_ids
    if settled:
        logger.info("   \u23ed\ufe0f Skipping %s queued game(s) whose detail dead letter is settled", len(settled))
    return game_ids - settled


def _without_settled_unless_relay_finished(game_ids: list[str]) -> list[str]:
    """Drop audit targets whose game_detail dead letter is settled unless relay finished."""
    if not game_ids:
        return game_ids
    try:
        with SessionLocal() as session:
            blocked = settled_unless_relay_finished(session, set(game_ids))
    except SQLAlchemyError:
        logger.exception("   \u26a0\ufe0f Could not check settled dead letters; keeping every audit target")
        return game_ids
    if blocked:
        logger.info("   \u23ed\ufe0f  Skipping %s audit game(s) whose game_detail dead letter is settled", len(blocked))
    return [game_id for game_id in game_ids if game_id not in blocked]


def _collect_past_scheduled_recovery_targets(today: date) -> list[dict[str, str]]:
    """Capture recent-window auto-healer candidates so repaired past games can be finalized."""
    yesterday = today - timedelta(days=1)
    try:
        lookback_days = max(0, int(os.getenv("RECOVERY_LOOKBACK_DAYS", str(RECOVERY_LOOKBACK_DAYS))))
    except ValueError:
        lookback_days = RECOVERY_LOOKBACK_DAYS
    window_start = today - timedelta(days=lookback_days)

    try:
        with SessionLocal() as session:
            rows = (
                session.query(Game.game_id, Game.game_date)
                .filter(
                    Game.game_status.in_([GAME_STATUS_SCHEDULED, GAME_STATUS_UNRESOLVED]),
                    Game.game_date <= yesterday,
                    Game.game_date >= date(today.year, 1, 1),
                    Game.game_date >= window_start,
                )
                .order_by(Game.game_date.asc(), Game.game_id.asc())
                .all()
            )
    except SQLAlchemyError:
        logger.exception("   \u26a0\ufe0f Could not inspect auto-healer recovery candidates")
        return []

    return [
        {
            "game_id": normalize_kbo_game_id(game_id),
            "game_date": _format_target_date(game_date, fallback_game_id=game_id),
        }
        for game_id, game_date in rows
        if game_id
    ]


async def _step_0_auto_healer(ctx: _RunContext) -> StepOutcome:
    if not ctx.run_auto_healer:
        logger.info("\n\U0001fa7a Step 0: Auto-Healer skipped for scoped backfill run.")
        return record_step_outcome(
            ctx,
            StepOutcome(step="step_0_auto_healer", status=StepStatus.SKIPPED, message="run_auto_healer disabled"),
        )

    logger.info("\n\U0001fa7a Step 0: Running Auto-Healer...")
    ctx.healer_recovery_targets = _collect_past_scheduled_recovery_targets(ctx.today_kst)
    try:
        await run_healer_async(dry_run=False)
    except DAILY_STEP_EXCEPTIONS as exc:
        logger.exception("   \u26a0\ufe0f Auto-Healer encountered an error (continuing anyway)")
        ctx.healer_recovery_targets = []
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_0_auto_healer",
                status=StepStatus.FAILED,
                message="auto-healer error",
                error=str(exc) or type(exc).__name__,
            ),
        )
    if ctx.healer_recovery_targets:
        logger.info("   \u2705 Auto-Healer recovery candidates tracked: %s", len(ctx.healer_recovery_targets))
    return record_step_outcome(
        ctx,
        StepOutcome(
            step="step_0_auto_healer",
            status=StepStatus.SUCCESS,
            details={"recovery_candidates": len(ctx.healer_recovery_targets)},
        ),
    )


async def _step_1_schedule(ctx: _RunContext) -> StepOutcome:
    logger.info("\n\U0001f4c5 Step 1: Crawling + saving monthly schedule...")
    s_crawler = ScheduleCrawler()
    schedule_games = await s_crawler.crawl_schedule(
        ctx.year,
        ctx.month,
        save=True,
        write_contract=ctx.write_contract,
    )
    logger.info(
        "   \u2705 Schedule discovered=%s (persisted inside the month ledger)",
        len(schedule_games),
    )

    daily_games = [g for g in schedule_games if str(g.get("game_date", "")).replace("-", "") == ctx.target_date]
    detail_games = [g for g in daily_games if is_detail_candidate_game(g, today=ctx.today_kst)]
    skipped_detail_games = len(daily_games) - len(detail_games)
    if skipped_detail_games:
        logger.info("   \u2139\ufe0f Skipping %s non-detail schedule games", skipped_detail_games)
    if ctx.limit and len(detail_games) > ctx.limit:
        detail_games = detail_games[: ctx.limit]
        logger.info("   [LIMIT] Restricted to first %s games", ctx.limit)
    logger.info("   \u2705 Found %s games for %s", len(daily_games), ctx.target_date)
    ctx.daily_games = daily_games
    ctx.detail_games = detail_games
    status = StepStatus.EMPTY if not schedule_games else StepStatus.SUCCESS
    return record_step_outcome(
        ctx,
        StepOutcome(
            step="step_1_schedule",
            status=status,
            details={
                "monthly_games": len(schedule_games),
                "daily_games": len(daily_games),
                "detail_candidates": len(detail_games),
            },
        ),
    )


async def _run_detail_recovery_passes(config: RecoveryConfig) -> None:
    for _ in range(config.max_recovery_rounds - 1):
        retry_game_ids = sorted(
            game_id
            for game_id in config.recoverable_failure_ids
            if config.ctx.detail_recovery_attempts.get(game_id, 0) < config.max_recovery_rounds
        )
        if not retry_game_ids:
            break

        config.ctx.detail_recovery_passes += 1
        retry_targets = [
            config.ctx.detail_games_by_id[game_id]
            for game_id in retry_game_ids
            if game_id in config.ctx.detail_games_by_id
        ]
        for game_id in retry_game_ids:
            config.ctx.detail_recovery_attempts[game_id] = config.ctx.detail_recovery_attempts.get(game_id, 0) + 1

        logger.info(
            "   \U0001f501 Detail recovery pass #%s (%s game(s))",
            config.ctx.detail_recovery_passes,
            len(retry_targets),
        )
        retry_result = await crawl_and_save_game_details(
            retry_targets,
            detail_crawler=config.g_crawler,
            config=GameCollectionConfig(
                force=True,
                concurrency=1,
                log=logger.info,
                write_contract=config.ctx.write_contract,
                source_reason=f"postgame_finalize:{config.ctx.target_date}:recovery",
            ),
        )

        for game_id, item in retry_result.items.items():
            normalized_game_id = normalize_kbo_game_id(game_id)
            config.detail_results_by_game[normalized_game_id] = item

            if item.detail_saved:
                if normalized_game_id in config.unrecovered_game_ids:
                    config.unrecovered_game_ids.remove(normalized_game_id)
                    config.ctx.detail_recovered_after_retry += 1
                config.recoverable_failure_ids.discard(normalized_game_id)
            elif not _is_recoverable_detail_reason(item.failure_reason):
                config.unrecovered_game_ids.discard(normalized_game_id)
                config.recoverable_failure_ids.discard(normalized_game_id)


def _prepare_detail_targets(ctx: _RunContext) -> None:
    _prepare_detail_targets_impl(ctx, log=logger)


async def _collect_detail_results(ctx: _RunContext, g_crawler: GameDetailCrawler) -> dict[str, Any]:
    collection_result = await crawl_and_save_game_details(
        list(ctx.detail_games_by_id.values()),
        detail_crawler=g_crawler,
        config=GameCollectionConfig(
            force=True,
            concurrency=1,
            log=logger.info,
            write_contract=ctx.write_contract,
            source_reason=f"postgame_finalize:{ctx.target_date}",
        ),
    )
    detail_results_by_game = dict(collection_result.items)
    for game_id in ctx.detail_games_by_id:
        ctx.detail_recovery_attempts[game_id] = ctx.detail_recovery_attempts.get(game_id, 0) + 1

    unrecovered_game_ids = {
        normalize_kbo_game_id(game_id)
        for game_id, item in detail_results_by_game.items()
        if item and not item.detail_saved
    }
    recoverable_failure_ids = {
        game_id
        for game_id in unrecovered_game_ids
        if _is_recoverable_detail_reason(detail_results_by_game[game_id].failure_reason)
    }
    await _run_detail_recovery_passes(
        RecoveryConfig(
            ctx=ctx,
            g_crawler=g_crawler,
            detail_results_by_game=detail_results_by_game,
            unrecovered_game_ids=unrecovered_game_ids,
            recoverable_failure_ids=recoverable_failure_ids,
            max_recovery_rounds=max(1, int(DETAIL_RECOVERY_MAX_ROUNDS)),
        ),
    )
    return detail_results_by_game


def _apply_detail_failure_fallback(ctx: _RunContext, game_id: str, reason: str | None) -> None:
    fallback = _failure_status(ctx.target_date, reason, ctx.today_kst)
    if not fallback:
        return
    with SessionLocal() as status_check_session:
        current_game = (
            status_check_session.query(Game).filter(Game.game_id == normalize_kbo_game_id(game_id)).one_or_none()
        )
        if (
            current_game
            and current_game.game_status in STATUS_PRESERVED_ON_DETAIL_FAILURE
            and fallback != GAME_STATUS_CANCELLED
        ):
            logger.info(
                "   [info] Preservation: Keeping terminal status '%s' for %s",
                current_game.game_status,
                game_id,
            )
        else:
            update_game_status(
                game_id,
                fallback,
                reason=f"daily_update: 상세 수집 실패 폴백({reason or 'unknown'})",
            )


def _record_detail_result_status(ctx: _RunContext, game_id: str, item: GameCollectionItemResult | None) -> None:
    if item and item.detail_saved:
        logger.info("   \u2705 Successfully saved %s", game_id)
        return

    reason = item.failure_reason if item else "exception"
    if item and item.detail_status == "save_failed":
        logger.error("   \u274c Failed to save details for %s to local DB", game_id)
    else:
        logger.warning("   \u26a0\ufe0f Could not fetch details for %s (reason=%s)", game_id, reason or "unknown")

    ctx.detail_still_missing.add(game_id)
    if ctx.detail_recovery_attempts.get(game_id, 0) >= DETAIL_RECOVERY_RETRY_ALERT_THRESHOLD + 1:
        ctx.detail_retry_escalation_game_ids.append(game_id)
    _apply_detail_failure_fallback(ctx, game_id, reason)


def _send_detail_recovery_escalation_alert(ctx: _RunContext) -> None:
    incident_key = f"recovery:detail:{ctx.target_date}"
    if ctx.detail_retry_escalation_game_ids:
        game_ids = sorted(set(ctx.detail_retry_escalation_game_ids))
        apply_incidents(
            [
                AlertEvent(
                    source=AlertSource.RECOVERY,
                    component="detail_recovery",
                    severity=AlertSeverity.WARNING,
                    title="Detail recovery repeated failures",
                    message=(
                        f"target_date={ctx.target_date} threshold={DETAIL_RECOVERY_RETRY_ALERT_THRESHOLD} "
                        f"game_ids={','.join(game_ids)}"
                    ),
                    incident_key=incident_key,
                    metadata={"target_date": ctx.target_date, "game_ids": game_ids},
                ),
            ],
        )
        return
    if not ctx.detail_still_missing:
        apply_incidents([], resolve_keys=[incident_key])


def _finalize_detail_results(
    ctx: _RunContext,
    detail_results_by_game: dict[str, Any],
    processed_game_ids_set: set[str],
) -> None:
    _process_detail_results(ctx, detail_results_by_game, processed_game_ids_set)
    ctx.processed_game_ids = sorted(processed_game_ids_set)
    ctx.detail_failure_counts, ctx.detail_failure_game_ids = _failure_reason_summary(detail_results_by_game)

    for game_id in sorted(ctx.detail_games_by_id):
        _record_detail_result_status(ctx, game_id, detail_results_by_game.get(game_id))

    logger.info(
        "   \u2705 Detail result success=%s failed=%s recovery_passes=%s",
        len(ctx.processed_game_ids),
        len(ctx.detail_still_missing),
        ctx.detail_recovery_passes,
    )
    if ctx.detail_failure_counts:
        logger.info("   [info] Detail failure reasons: %s", _format_counts(ctx.detail_failure_counts))
    if ctx.detail_recovery_passes:
        logger.info(
            "   [info] Detail recovery recovered_after_retry=%s, still_missing=%s, escalated=%s",
            ctx.detail_recovered_after_retry,
            len(ctx.detail_still_missing),
            len(ctx.detail_retry_escalation_game_ids),
        )
    _send_detail_recovery_escalation_alert(ctx)


async def _run_postgame_reconciliation(ctx: _RunContext, g_crawler: GameDetailCrawler) -> None:
    if not ctx.run_postgame_reconciliation:
        logger.info("\n\U0001f9e9 Step 2.5: Postgame reconciliation skipped.")
        return

    reconcile_start = (
        parse_datetime_str(ctx.target_date) - timedelta(days=max(0, ctx.postgame_reconcile_lookback_days))
    ).strftime("%Y%m%d")
    logger.info(
        "\n\U0001f9e9 Step 2.5: Reconciling recently started games (%s~%s)...",
        reconcile_start,
        ctx.target_date,
    )
    reconciliation_result = await reconcile_postgame_range(
        ReconciliationRequest(
            start_date=reconcile_start,
            end_date=ctx.target_date,
            detail_crawler=g_crawler,
            concurrency=1,
            log=logger.info,
            write_contract=ctx.write_contract,
            source_reason=f"postgame_reconciliation:{reconcile_start}-{ctx.target_date}",
        ),
    )
    ctx.reconciliation_changed_ids = reconciliation_result.changed_game_ids
    ctx.reconciliation_dates = sorted({change.game_date for change in reconciliation_result.changes})
    logger.info(
        "   \u2705 candidates=%s changed=%s",
        reconciliation_result.candidates,
        len(reconciliation_result.changes),
    )
    if reconciliation_result.changes:
        for line in format_reconciliation_report(reconciliation_result.changes).splitlines():
            logger.info("   %s", line)


def _handle_detail_step_exception(ctx: _RunContext) -> None:
    target_game_ids = sorted(ctx.detail_games_by_id)
    if not target_game_ids:
        target_game_ids = sorted(
            {normalized for game in ctx.detail_games if (normalized := normalize_kbo_game_id(game.get("game_id")))},  # type: ignore[arg-type]
        )
    if not target_game_ids:
        return

    ctx.detail_failure_counts["exception"] = ctx.detail_failure_counts.get("exception", 0) + len(target_game_ids)
    ctx.detail_failure_game_ids.setdefault("exception", []).extend(target_game_ids)
    ctx.detail_still_missing.update(target_game_ids)
    for game_id in target_game_ids:
        _apply_detail_failure_fallback(ctx, game_id, "exception")


async def _step_2_detail_crawl(ctx: _RunContext) -> StepOutcome:
    logger.info("\n\U0001f3ae Step 2: Crawling full postgame details...")
    resolver_session = SessionLocal()
    processed_game_ids_set: set[str] = set()
    _prepare_detail_targets(ctx)

    try:
        resolver = PlayerIdResolver(
            resolver_session,
            strict_game_resolution=True,
            allow_auto_register=False,
        )
        resolver.preload_season_index(ctx.year)
        g_crawler = GameDetailCrawler(resolver=resolver)

        detail_results_by_game = await _collect_detail_results(ctx, g_crawler)
        _finalize_detail_results(ctx, detail_results_by_game, processed_game_ids_set)
        await _run_postgame_reconciliation(ctx, g_crawler)
    except DAILY_STEP_EXCEPTIONS as exc:
        logger.exception("   \u274c Error processing daily details")
        _handle_detail_step_exception(ctx)
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_2_detail_crawl",
                status=StepStatus.FAILED,
                message="detail crawl exception",
                error=str(exc) or type(exc).__name__,
            ),
        )
    finally:
        resolver_session.close()

    target_count = len(ctx.detail_games_by_id)
    success_count = len(ctx.processed_game_ids)
    missing_count = len(ctx.detail_still_missing)
    details = {"targets": target_count, "saved": success_count, "still_missing": missing_count}
    if target_count == 0:
        status = StepStatus.EMPTY
    elif missing_count and success_count:
        status = StepStatus.PARTIAL
    elif missing_count:
        status = StepStatus.FAILED
    else:
        status = StepStatus.SUCCESS
    return record_step_outcome(ctx, StepOutcome(step="step_2_detail_crawl", status=status, details=details))


async def _step_3_refresh_status(ctx: _RunContext) -> StepOutcome:
    logger.info("\n\U0001f9ed Step 3: Refreshing game status for target date...")
    status_result = refresh_game_status_for_date(
        ctx.target_date,
        today=ctx.today_kst,
        options=StatusRefreshOptions(caller=CALLER_DAILY_UPDATE),
    )
    ctx.status_refresh_game_ids = [
        normalized for game_id in status_result.get("game_ids", []) if (normalized := normalize_kbo_game_id(game_id))
    ]
    ctx.status_transitions = _status_transition_summary(status_result)
    logger.info(
        "   \u2705 total=%s updated=%s counts=%s transitions=%s",
        status_result.get("total", 0),
        status_result.get("updated", 0),
        status_result.get("status_counts", {}),
        ctx.status_transitions.get("transition_counts", {}),
    )
    if status_result.get("skipped"):
        logger.warning(
            "   [warn] Status write refused for %s (%s); transitions reported only",
            ctx.target_date,
            status_result.get("skip_reason"),
        )
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_3_refresh_status",
                status=StepStatus.SKIPPED,
                message=str(status_result.get("skip_reason") or "write_refused"),
            ),
        )
    status = StepStatus.EMPTY if not status_result.get("total") else StepStatus.SUCCESS
    return record_step_outcome(
        ctx,
        StepOutcome(
            step="step_3_refresh_status",
            status=status,
            details={"total": status_result.get("total", 0), "updated": status_result.get("updated", 0)},
        ),
    )


async def _step_4_relay_recovery(ctx: _RunContext) -> StepOutcome:
    return await run_relay_recovery_step(ctx, step_exceptions=DAILY_STEP_EXCEPTIONS, log=logger)


async def _step_4_5_proactive_relay(ctx: _RunContext) -> StepOutcome:
    return await run_proactive_relay_step(
        ctx,
        session_factory=SessionLocal,
        runner_exceptions=RUNNER_EXCEPTIONS,
        log=logger,
    )


async def _step_5_content_generation(ctx: _RunContext) -> StepOutcome:
    return await run_content_generation_step(
        ctx,
        runner_exceptions=RUNNER_EXCEPTIONS,
        crawler_exceptions=CRAWLER_STEP_EXCEPTIONS,
        log=logger,
    )


async def _step_6_player_stats(ctx: _RunContext) -> StepOutcome:
    logger.info("\n\U0001f4c8 Step 6: Updating cumulative player stats...")
    if ctx.skip_season_stats:
        logger.info("   \u23ed\ufe0f Season stats update skipped by operator flag")
        return record_step_outcome(
            ctx,
            StepOutcome(step="step_6_player_stats", status=StepStatus.SKIPPED, message="skip_season_stats"),
        )

    active_series = sorted({g.get("season_type", "regular") for g in ctx.daily_games if g.get("season_type")})
    if not active_series:
        active_series = ["regular"]

    logger.info("   \U0001f50d Active series detected: %s", active_series)
    try:
        for series_key in active_series:
            logger.info("   [%s] Updating Batting Stats...", series_key)
            await asyncio.to_thread(
                crawl_series_batting_stats,
                BattingSeriesCrawlRequest(
                    year=ctx.year,
                    series_key=series_key,
                    save_to_db=True,
                    headless=ctx.headless,
                    limit=ctx.limit,
                ),
            )
            logger.info("   [%s] Updating Pitching Stats...", series_key)
            await asyncio.to_thread(
                crawl_pitcher_series,
                PitchingSeriesCrawlRequest(
                    year=ctx.year,
                    series_key=series_key,
                    save_to_db=True,
                    headless=ctx.headless,
                    limit=ctx.limit,
                ),
            )
        logger.info("   \u2705 Local cumulative stats for %s %s series updated", ctx.year, active_series)
        return record_step_outcome(
            ctx,
            StepOutcome(step="step_6_player_stats", status=StepStatus.SUCCESS, details={"series": active_series}),
        )
    except RUNNER_EXCEPTIONS as exc:
        logger.exception("   \u274c Error during stats update")
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_6_player_stats",
                status=StepStatus.FAILED,
                message="player season stats update failed",
                error=str(exc) or type(exc).__name__,
            ),
        )


async def _step_6_1_team_season_stats(ctx: _RunContext) -> StepOutcome:
    return await run_team_season_stats_step(
        ctx,
        deps=TeamStatsStepDeps(
            batting_crawler_cls=TeamBattingStatsCrawler,
            pitching_crawler_cls=TeamPitchingStatsCrawler,
            timeout_seconds=TEAM_STATS_STEP_TIMEOUT_SECONDS,
            crawler_exceptions=CRAWLER_STEP_EXCEPTIONS,
            log=logger,
        ),
    )


async def _step_6_2_fielding_baserunning(ctx: _RunContext) -> StepOutcome:
    return await run_fielding_baserunning_step(
        ctx,
        crawl_fielding_fn=crawl_fielding_step,
        crawl_baserunning_fn=crawl_baserunning_step,
        crawler_exceptions=CRAWLER_STEP_EXCEPTIONS,
        log=logger,
    )


async def _step_6_3_team_defense_aggregate(ctx: _RunContext) -> StepOutcome:
    return await run_team_defense_aggregate_step(
        ctx,
        aggregate_fn=aggregate_team_defense_step,
        crawler_exceptions=CRAWLER_STEP_EXCEPTIONS,
        log=logger,
    )


async def _step_6_5_maintenance(ctx: _RunContext) -> StepOutcome:
    return await run_maintenance_step(
        ctx,
        runner_exceptions=RUNNER_EXCEPTIONS,
        crawler_exceptions=CRAWLER_STEP_EXCEPTIONS,
        log=logger,
    )


async def _step_7_rosters(ctx: _RunContext) -> StepOutcome:
    return await run_rosters_step(
        ctx,
        session_factory=SessionLocal,
        crawler_exceptions=CRAWLER_STEP_EXCEPTIONS,
        log=logger,
    )


async def _step_7_5_p0_non_game(ctx: _RunContext) -> StepOutcome:
    return await run_p0_non_game_step(
        ctx,
        crawler_exceptions=CRAWLER_STEP_EXCEPTIONS,
        log=logger,
    )


async def _step_8_derived_stats(ctx: _RunContext) -> StepOutcome:
    return await run_derived_stats_step(ctx, runner_exceptions=RUNNER_EXCEPTIONS, log=logger)


async def _step_10_7_enrichment(ctx: _RunContext) -> StepOutcome:
    return await run_enrichment_and_audit_step(
        ctx,
        filter_heal_targets_fn=_without_settled_unless_relay_finished,
        healer_fn=run_healer_async,
        step_exceptions=DAILY_STEP_EXCEPTIONS,
        log=logger,
    )


async def _step_12_content_history(ctx: _RunContext) -> StepOutcome:
    return await run_content_history_step(
        ctx,
        milestone_enabled_fn=milestone_crawl_enabled,
        runner_exceptions=RUNNER_EXCEPTIONS,
        log=logger,
    )


async def _step_14_tomorrow_preview(ctx: _RunContext) -> StepOutcome:
    return await run_tomorrow_preview_step(ctx, runner_exceptions=RUNNER_EXCEPTIONS, log=logger)


def _build_stability_summary_for_context(ctx: _RunContext, summary_path: Path) -> dict[str, Any]:
    return _build_stability_summary(ctx, summary_path)


def _build_p0_readiness_for_context(ctx: _RunContext) -> dict[str, Any]:
    try:
        with SessionLocal() as p0_session:
            return build_p0_readiness(
                p0_session,
                P0ReadinessOptions(target_date=ctx.target_date, lookback_days=0, lookahead_days=0),
            )
    except DB_STEP_EXCEPTIONS:
        logger.exception("   Error building P0 readiness summary")
        return {
            "target_date": ctx.target_date,
            "schedule": {},
            "pregame": {},
            "live": {},
            "postgame": {},
            "relay": {},
            "roster": {},
            "broadcast": {},
            "failures": [
                {
                    "dataset": "p0_readiness",
                    "game_id": None,
                    "game_date": ctx.target_date,
                    "reason": "readiness_build_failed",
                    "severity": "critical",
                },
            ],
            "summary": {"ok": False, "failure_count": 1, "critical_failure_count": 1, "warning_count": 0},
        }


def _write_finalize_outputs(
    ctx: _RunContext,
    stability_summary: dict[str, Any],
    p0_readiness: dict[str, Any],
    summary_path: Path,
) -> Path:
    manifest_path = write_refresh_manifest(
        phase="postgame_finalize",
        target_date=ctx.target_date,
        game_ids=_finalize_manifest_game_ids(ctx),
        datasets=[
            "game",
            "game_metadata",
            "game_inning_scores",
            "game_lineups",
            "game_events",
            "game_summary",
            "game_play_by_play",
            "team_events",
            "ticket_prices",
            "ticket_open_rules",
            "roster_transactions",
        ],
        derived_refresh=ctx.derived_refresh,
        stability=stability_summary,
        status_transitions=ctx.status_transitions,
    )
    _write_daily_update_summary(
        target_date=ctx.target_date,
        stability=stability_summary,
        p0_readiness=p0_readiness,
        manifest_path=manifest_path,
        summary_path=summary_path,
    )
    return manifest_path


def _log_finalize_summaries(ctx: _RunContext, p0_readiness: dict[str, Any]) -> None:
    logger.info(ctx.write_contract.summary())
    logger.info(
        "Stability summary: detail_failures=%s detail_recovery_passes=%s "
        "detail_recovered_after_retry=%s detail_still_missing=%s relay_targets=%s "
        "p0_non_game=%s",
        _format_counts(ctx.detail_failure_counts),
        ctx.detail_recovery_passes,
        ctx.detail_recovered_after_retry,
        len(ctx.detail_still_missing),
        len(ctx.relay_recovery_target_ids),
        _format_counts(ctx.p0_non_game_counts),
    )
    logger.info("P0 readiness: %s", format_p0_readiness_summary(p0_readiness))


def _send_pbp_recovery_report(ctx: _RunContext) -> None:
    logger.info("\nStep 14: PBP Recovery Alerting...")
    if not ctx.relay_recovery_target_ids:
        logger.info("   No PBP recovery targets for today.")
        return

    try:
        with SessionLocal() as session:
            recovered_pbp_ids = (
                session.execute(
                    select(GamePlayByPlay.game_id)
                    .where(GamePlayByPlay.game_id.in_(list(ctx.relay_recovery_target_ids)))
                    .distinct(),
                )
                .scalars()
                .all()
            )

        failed_ids = set(ctx.relay_recovery_target_ids) - set(recovered_pbp_ids)
        success_count = len(recovered_pbp_ids)
        failed_count = len(failed_ids)
        attempts_by_game = _load_pbp_attempts_by_game(ctx.target_date)
        failed_details = _build_pbp_failed_details(failed_ids, attempts_by_game)
        send_notification(
            f"Daily PBP Recovery Report ({ctx.target_date})",
            _format_pbp_recovery_report(ctx, success_count, failed_count, failed_details),
            notification_type="pbp_recovery",
        )
        logger.info(
            "   Sent PBP recovery summary to Slack (Success: %s, Failed: %s)",
            success_count,
            failed_count,
        )
    except (*DB_STEP_EXCEPTIONS, *ALERT_EXCEPTIONS):
        logger.exception("   Error sending PBP recovery summary")


def _finalize_run_update(ctx: _RunContext) -> dict[str, Any]:
    summary_path = _daily_summary_path(ctx.target_date, ctx.summary_dir)
    stability_summary = _build_stability_summary_for_context(ctx, summary_path)
    p0_readiness = _build_p0_readiness_for_context(ctx)
    manifest_path = _write_finalize_outputs(ctx, stability_summary, p0_readiness, summary_path)
    _log_finalize_summaries(ctx, p0_readiness)
    _send_pbp_recovery_report(ctx)

    logger.info("\n%s", "=" * 60)
    logger.info("Daily Finalize Finished for %s", ctx.target_date)
    logger.info("Refresh Manifest: %s", manifest_path)
    logger.info("Daily Summary: %s", summary_path)
    logger.info("%s\n", "=" * 60)

    step_summary = summarize_step_outcomes(ctx.step_outcomes)
    payload: dict[str, Any] = {
        "phase": "postgame_finalize",
        "target_date": ctx.target_date,
        "manifest_path": str(manifest_path),
        "summary_path": str(summary_path),
        "stability": stability_summary,
        "p0_readiness": p0_readiness,
        "derived_refresh": list(ctx.derived_refresh),
        "step_outcomes": step_summary["steps"],
        "failed_steps": step_summary["failed_steps"],
        "partial_steps": step_summary["partial_steps"],
        "blocked_steps": step_summary["blocked_steps"],
    }
    from src.cli.pipelines.daily_update.models import resolve_daily_update_exit_code

    payload["exit_code"] = resolve_daily_update_exit_code(payload)
    return payload


def _log_dag_stage_failures(
    results: Mapping[str, object],
    *,
    step_outcomes: Mapping[str, StepOutcome] | None = None,
) -> None:
    _log_dag_stage_failures_impl(results, step_outcomes=step_outcomes, log=logger)


def _build_daily_update_dag(ctx: _RunContext) -> PipelineDAG:
    from src.pipeline.dag import PipelineDAG

    dag = PipelineDAG(name=f"daily_update_{ctx.target_date}")
    steps: tuple[tuple[str, Any, set[str] | None], ...] = (
        ("step_0_auto_healer", _step_0_auto_healer, None),
        ("step_1_schedule", _step_1_schedule, {"step_0_auto_healer"}),
        ("step_2_detail_crawl", _step_2_detail_crawl, {"step_1_schedule"}),
        ("step_3_refresh_status", _step_3_refresh_status, {"step_2_detail_crawl"}),
        ("step_4_relay_recovery", _step_4_relay_recovery, {"step_3_refresh_status"}),
        ("step_4_5_proactive_relay", _step_4_5_proactive_relay, {"step_4_relay_recovery"}),
        ("step_5_content_generation", _step_5_content_generation, {"step_4_5_proactive_relay"}),
        ("step_6_player_stats", _step_6_player_stats, {"step_5_content_generation"}),
        ("step_6_1_team_season_stats", _step_6_1_team_season_stats, {"step_6_player_stats"}),
        ("step_6_2_fielding_baserunning", _step_6_2_fielding_baserunning, {"step_6_1_team_season_stats"}),
        ("step_6_3_team_defense_aggregate", _step_6_3_team_defense_aggregate, {"step_6_2_fielding_baserunning"}),
        ("step_6_5_maintenance", _step_6_5_maintenance, {"step_6_3_team_defense_aggregate"}),
        ("step_7_rosters", _step_7_rosters, {"step_6_5_maintenance"}),
        ("step_7_5_p0_non_game", _step_7_5_p0_non_game, {"step_7_rosters"}),
        ("step_8_derived_stats", _step_8_derived_stats, {"step_7_5_p0_non_game"}),
        ("step_10_7_enrichment", _step_10_7_enrichment, {"step_8_derived_stats"}),
        ("step_12_content_history", _step_12_content_history, {"step_10_7_enrichment"}),
        ("step_14_tomorrow_preview", _step_14_tomorrow_preview, {"step_12_content_history"}),
    )

    def _bind_step(
        step: Callable[[_RunContext], Awaitable[StepOutcome]],
    ) -> Callable[[dict[str, Any]], Awaitable[StepOutcome]]:
        """Bind one step and the run context into a DAG task callable."""

        async def _run(_context: dict[str, Any]) -> StepOutcome:
            return await step(ctx)

        return _run

    for task_id, step_fn, deps in steps:
        dag.add_task(task_id, _bind_step(step_fn), dependencies=deps, allow_failure=True)
    return dag


async def run_update(target_date: str, options: DailyUpdateOptions | None = None) -> dict[str, Any]:
    """Handle main orchestration logic for postgame finalize and daily reconciliation."""
    with use_run_origin(CrawlRunOrigin.DAILY_UPDATE):
        return await _run_update(target_date, options)


async def _run_update(target_date: str, options: DailyUpdateOptions | None = None) -> dict[str, Any]:
    options = options or DailyUpdateOptions()
    ctx = _RunContext(
        target_date=target_date,
        year=int(target_date[:4]),
        month=int(target_date[4:6]),
        today_kst=_today_kst(),
        runner=options.step_runner or _run_python_step,
        write_contract=GameWriteContract(run_label=f"daily_update:{target_date}", log=logger.info),
        summary_dir=options.summary_dir,
        seed_tomorrow_preview=options.seed_tomorrow_preview,
        run_auto_healer=options.run_auto_healer,
        run_postgame_reconciliation=options.run_postgame_reconciliation,
        postgame_reconcile_lookback_days=options.postgame_reconcile_lookback_days,
        fix=options.fix,
        skip_season_stats=options.skip_season_stats,
        run_p0_non_game=options.run_p0_non_game,
        headless=options.headless,
        limit=options.limit,
        detail_recovery_queue=RecoveryManager(checkpoint_path=DETAIL_RECOVERY_QUEUE_PATH),
    )
    ctx.detail_recovery_queue.purge_detail_recovery_queue()  # type: ignore[union-attr]
    ctx.queued_recovery_game_ids = _without_settled_detail_games(
        set(
            ctx.detail_recovery_queue.get_due_detail_recovery_targets(  # type: ignore[union-attr]
                target_date,
                cooldown_minutes=DETAIL_RECOVERY_COOLDOWN_MINUTES,
            ),
        ),
    )

    logger.info("\n%s", "=" * 60)
    logger.info("\U0001f680 KBO Daily Finalize Started (DAG Orchestrated) for Date: %s", target_date)
    logger.info("%s", "=" * 60)

    dag = _build_daily_update_dag(ctx)
    dag_results = await dag.execute_async()
    _log_dag_stage_failures(dag_results, step_outcomes=ctx.step_outcomes)
    logger.info("   [DAG] All %d tasks executed through DAG engine.", len(dag_results))

    return _finalize_run_update(ctx)


def build_arg_parser() -> argparse.ArgumentParser:
    """Build argument parser for the daily finalize orchestrator."""
    parser = argparse.ArgumentParser(description="KBO Daily Data Finalize Orchestrator")
    parser.add_argument("--date", type=str, help="Target date in YYYYMMDD format. Defaults to yesterday in KST.")
    parser.add_argument("--headless", action="store_true", default=True, help="Run crawlers with browser headless")
    parser.add_argument("--no-headless", action="store_false", dest="headless", help="Run crawlers with browser UI")
    parser.add_argument("--limit", type=int, help="Limit number of games and players (for testing/debugging)")
    parser.add_argument(
        "--summary-dir",
        type=str,
        help="Directory for daily stability summary JSON. Defaults to logs/daily_update_summary.",
    )
    parser.add_argument(
        "--seed-tomorrow-preview",
        action="store_true",
        help="Optionally seed tomorrow preview data after finalize.",
    )
    parser.add_argument(
        "--skip-auto-healer",
        action="store_true",
        help="Skip global past-game auto-healing for scoped backfill runs.",
    )
    parser.add_argument(
        "--skip-postgame-reconciliation",
        action="store_true",
        help="Skip the recent started-game reconciliation pass.",
    )
    parser.add_argument(
        "--postgame-reconcile-lookback-days",
        type=int,
        default=3,
        help="Number of days before --date to revisit for started-game reconciliation.",
    )
    parser.add_argument(
        "--fix",
        action="store_true",
        help="Enable auto-remediation (self-healing) during season stats audit",
    )
    parser.add_argument(
        "--skip-season-stats",
        action="store_true",
        help="Skip cumulative season stat crawling for scoped P0 recovery/finalize runs.",
    )
    parser.add_argument(
        "--skip-p0-non-game",
        action="store_true",
        help="Skip P0 non-game event/ticket crawlers for scoped historical backfills.",
    )
    return parser


def execute_cli(argv: Sequence[str] | None = None, *, acquire_lock: bool = True) -> dict[str, Any] | None:
    """Parse CLI arguments, guard with ProcessLock, and return the structured run summary."""
    init_sentry()
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    target_date = args.date
    if not target_date:
        target_date = (datetime.now(KST) - timedelta(days=1)).strftime("%Y%m%d")
    elif len(target_date) != DATE_STR_LEN or not target_date.isdigit():
        logger.error("\u274c Invalid date format: %s. Please use YYYYMMDD.", target_date)
        sys.exit(1)

    from src.utils.lock import ProcessLock

    lock = None
    if acquire_lock:
        lock = ProcessLock("daily_update", blocking=False)
        if not lock.acquire():
            logger.warning("\u26a0\ufe0f Another instance of run_daily_update is already running. Exiting.")
            return None

    try:
        return asyncio.run(
            run_update(
                target_date,
                DailyUpdateOptions(
                    headless=args.headless,
                    limit=args.limit,
                    summary_dir=args.summary_dir,
                    seed_tomorrow_preview=args.seed_tomorrow_preview,
                    run_auto_healer=not args.skip_auto_healer,
                    run_postgame_reconciliation=not args.skip_postgame_reconciliation,
                    postgame_reconcile_lookback_days=args.postgame_reconcile_lookback_days,
                    fix=args.fix or os.getenv("DAILY_AUTO_REMEDIATION", "0") == "1",
                    skip_season_stats=args.skip_season_stats,
                    run_p0_non_game=not args.skip_p0_non_game,
                ),
            ),
        )
    finally:
        if lock is not None:
            lock.release()


def main(argv: Sequence[str] | None = None, *, acquire_lock: bool = True) -> int:
    """Run the daily update CLI entrypoint and return a standard integer exit code."""
    from src.cli.pipelines.daily_update.models import resolve_daily_update_exit_code

    result = execute_cli(argv, acquire_lock=acquire_lock)
    if result is None:
        return 1
    if isinstance(result, int):
        return result
    if isinstance(result, dict):
        return resolve_daily_update_exit_code(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
