"""Season-stats, defense, derived-stats, content-history, and preview step implementations."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from src.cli.pipelines.daily_update.models import (
    StepOutcome,
    StepStatus,
    get_step_outcome,
    record_step_outcome,
)
from src.utils.date_helpers import parse_datetime_str

if TYPE_CHECKING:
    import logging
    from collections.abc import Awaitable, Callable

    from src.cli.pipelines.daily_update.models import _RunContext


@dataclass(frozen=True, slots=True)
class TeamStatsStepDeps:
    """Injectable crawlers and policies for the team season stats step."""

    batting_crawler_cls: type[Any]
    pitching_crawler_cls: type[Any]
    timeout_seconds: int
    crawler_exceptions: tuple[type[BaseException], ...]
    log: logging.Logger


def _classify_multi_substep(
    step_name: str,
    succeeded: list[str],
    failed: dict[str, str],
    skipped: list[str] | None = None,
) -> StepOutcome:
    """Map multi-substep execution counts onto the unified ``StepStatus`` enum."""
    skipped_list = skipped or []
    details: dict[str, Any] = {"succeeded": succeeded, "failed": failed}
    if skipped_list:
        details["skipped"] = skipped_list
    if failed and succeeded:
        return StepOutcome(
            step=step_name,
            status=StepStatus.PARTIAL,
            message=f"{len(succeeded)} succeeded, {len(failed)} failed",
            details=details,
            error="; ".join(f"{k}: {v}" for k, v in failed.items()),
        )
    if failed:
        return StepOutcome(
            step=step_name,
            status=StepStatus.FAILED,
            message=f"all {len(failed)} substeps failed",
            details=details,
            error="; ".join(f"{k}: {v}" for k, v in failed.items()),
        )
    if not succeeded and skipped_list:
        return StepOutcome(
            step=step_name,
            status=StepStatus.SKIPPED,
            message="all substeps skipped",
            details=details,
        )
    return StepOutcome(step=step_name, status=StepStatus.SUCCESS, details=details)


async def run_content_generation_step(
    ctx: _RunContext,
    *,
    runner_exceptions: tuple[type[BaseException], ...],
    crawler_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Execute review, highlight, and game-story generation for affected dates."""
    ctx.freshness_dates = sorted(
        {ctx.target_date} | set(ctx.reconciliation_dates) | {item["game_date"] for item in ctx.healer_recovery_targets},
    )
    succeeded: list[str] = []
    failed: dict[str, str] = {}

    log.info("\n\U0001f4dd Step 5: Post-game review/WPA generation...")
    try:
        for f_date in ctx.freshness_dates:
            ctx.runner(["-m", "src.cli.daily_review_batch", "--date", f_date])
        log.info("   \u2705 Review context generation complete")
        succeeded.append("review")
    except runner_exceptions as exc:
        log.exception("   \u274c Error generating review context")
        failed["review"] = str(exc) or type(exc).__name__

    log.info("\n\U0001f3ac Step 5.2: Daily highlight generation...")
    try:
        for f_date in ctx.freshness_dates:
            ctx.runner(["-m", "src.cli.daily_highlight_batch", "--date", f_date])
        log.info("   \u2705 Daily highlight generation complete")
        succeeded.append("highlight")
    except runner_exceptions as exc:
        log.exception("   \u274c Error generating daily highlights")
        failed["highlight"] = str(exc) or type(exc).__name__

    log.info("\n\U0001f4da Step 5.5: LLM-ready game story generation...")
    try:
        for f_date in ctx.freshness_dates:
            ctx.runner(["-m", "src.cli.daily_story_batch", "--date", f_date])
        log.info("   \u2705 Game story generation complete")
        succeeded.append("story")
    except crawler_exceptions as exc:
        log.exception("   \u274c Error generating game stories")
        failed["story"] = str(exc) or type(exc).__name__

    return record_step_outcome(ctx, _classify_multi_substep("step_5_content_generation", succeeded, failed))


async def run_team_season_stats_step(ctx: _RunContext, *, deps: TeamStatsStepDeps) -> StepOutcome:
    """Refresh official team batting and pitching cumulative totals."""
    log = deps.log
    log.info("\n\U0001f3df\ufe0f Step 6.1: Refreshing team season stats...")
    if ctx.skip_season_stats:
        log.info("   \u23ed\ufe0f Team season stats update skipped by operator flag")
        return record_step_outcome(
            ctx,
            StepOutcome(step="step_6_1_team_season_stats", status=StepStatus.SKIPPED, message="skip_season_stats"),
        )

    populated: list[str] = []
    empty: dict[str, str] = {}
    failed: dict[str, str] = {}

    for label, crawler in (("batting", deps.batting_crawler_cls()), ("pitching", deps.pitching_crawler_cls())):
        try:
            stats = await asyncio.wait_for(
                asyncio.to_thread(crawler.crawl, ctx.year, persist=True, headless=ctx.headless),
                timeout=deps.timeout_seconds,
            )
        except deps.crawler_exceptions as exc:
            log.exception("   \u274c Error refreshing team %s stats", label)
            failed[label] = str(exc) or type(exc).__name__
        else:
            if not stats:
                reason = crawler.get_last_failure_reason()
                log.warning(
                    "   \u26a0\ufe0f Team %s stats NOT refreshed (0 records)%s. Season totals may be stale.",
                    label,
                    f" [source_limited: {reason}]" if reason else "",
                )
                empty[label] = str(reason or "empty")
            else:
                log.info("   \u2705 Team %s stats refreshed (%s records)", label, len(stats))
                populated.append(label)

    details = {"populated": populated, "empty": empty, "failed": failed}
    if failed and populated:
        outcome = StepOutcome(
            step="step_6_1_team_season_stats",
            status=StepStatus.PARTIAL,
            message="partial team season refresh",
            details=details,
            error="; ".join(f"{k}: {v}" for k, v in failed.items()),
        )
    elif failed:
        outcome = StepOutcome(
            step="step_6_1_team_season_stats",
            status=StepStatus.FAILED,
            message="team season stats refresh failed",
            details=details,
            error="; ".join(f"{k}: {v}" for k, v in failed.items()),
        )
    elif empty and populated:
        outcome = StepOutcome(
            step="step_6_1_team_season_stats",
            status=StepStatus.PARTIAL,
            message="one team season page returned 0 records",
            details=details,
        )
    elif empty:
        outcome = StepOutcome(
            step="step_6_1_team_season_stats",
            status=StepStatus.EMPTY,
            message="team season stats returned 0 records",
            details=details,
        )
    else:
        outcome = StepOutcome(step="step_6_1_team_season_stats", status=StepStatus.SUCCESS, details=details)
    return record_step_outcome(ctx, outcome)


async def run_fielding_baserunning_step(
    ctx: _RunContext,
    *,
    crawl_fielding_fn: Callable[[int], Awaitable[Any]],
    crawl_baserunning_fn: Callable[[int], Awaitable[Any]],
    crawler_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Refresh player fielding and baserunning inputs used by team defense aggregation."""
    log.info("\n\U0001f9e4 Step 6.2: Refreshing player fielding and baserunning...")
    if ctx.skip_season_stats:
        log.info("   \u23ed\ufe0f Fielding/baserunning update skipped by operator flag")
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_6_2_fielding_baserunning",
                status=StepStatus.SKIPPED,
                message="skip_season_stats",
            ),
        )

    succeeded: list[str] = []
    failed: dict[str, str] = {}
    for label, step in (("fielding", crawl_fielding_fn), ("baserunning", crawl_baserunning_fn)):
        try:
            await step(ctx.year)
            succeeded.append(label)
        except crawler_exceptions as exc:
            log.exception("   \u274c Error refreshing %s stats", label)
            failed[label] = str(exc) or type(exc).__name__

    return record_step_outcome(ctx, _classify_multi_substep("step_6_2_fielding_baserunning", succeeded, failed))


async def run_team_defense_aggregate_step(
    ctx: _RunContext,
    *,
    aggregate_fn: Callable[[int], Awaitable[Any]],
    crawler_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Aggregate team defense when upstream fielding/baserunning inputs did not fully fail.

    Explicit dependency policy:
    - If ``step_6_2_fielding_baserunning`` recorded ``FAILED`` (both pages
      failed), block aggregation rather than silently recomputing stale rows.
    - If ``step_6_2_fielding_baserunning`` recorded ``PARTIAL`` (one page
      refreshed), continue so the refreshed half still updates, and annotate
      the outcome as ``PARTIAL``.
    """
    log.info("\n\U0001f3f0 Step 6.3: Aggregating team defense...")
    if ctx.skip_season_stats:
        log.info("   \u23ed\ufe0f Team defense aggregation skipped by operator flag")
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_6_3_team_defense_aggregate",
                status=StepStatus.SKIPPED,
                message="skip_season_stats",
            ),
        )

    upstream = get_step_outcome(ctx, "step_6_2_fielding_baserunning")
    if upstream is not None and upstream.status == StepStatus.FAILED:
        log.warning(
            "   \u26d4 Skipping team defense aggregation because step_6_2_fielding_baserunning failed (%s)",
            upstream.error or upstream.message,
        )
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_6_3_team_defense_aggregate",
                status=StepStatus.BLOCKED,
                message="blocked_by:step_6_2_fielding_baserunning",
                error=upstream.error,
            ),
        )

    try:
        await aggregate_fn(ctx.year)
    except crawler_exceptions as exc:
        log.exception("   \u274c Error aggregating team defense")
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_6_3_team_defense_aggregate",
                status=StepStatus.FAILED,
                message="team defense aggregation failed",
                error=str(exc) or type(exc).__name__,
            ),
        )

    if upstream is not None and upstream.status == StepStatus.PARTIAL:
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_6_3_team_defense_aggregate",
                status=StepStatus.PARTIAL,
                message="aggregated from partial fielding/baserunning inputs",
            ),
        )
    return record_step_outcome(
        ctx,
        StepOutcome(step="step_6_3_team_defense_aggregate", status=StepStatus.SUCCESS),
    )


async def run_maintenance_step(
    ctx: _RunContext,
    *,
    runner_exceptions: tuple[type[BaseException], ...],
    crawler_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Backfill starting pitchers and run the fallback season stats audit."""
    succeeded: list[str] = []
    failed: dict[str, str] = {}

    log.info("\n\U0001fa79 Step 6.5: Backfilling starting pitchers from stats...")
    try:
        ctx.runner(
            [
                "-m",
                "src.cli.backfill_starting_pitchers_from_stats",
                "--start-date",
                ctx.target_date,
                "--end-date",
                ctx.target_date,
            ]
        )
        log.info("   \u2705 Starting pitcher backfill complete")
        succeeded.append("starting_pitcher_backfill")
    except runner_exceptions as exc:
        log.exception("   \u274c Error during pitcher backfill")
        failed["starting_pitcher_backfill"] = str(exc) or type(exc).__name__

    log.info("\n\U0001f575\ufe0f  Step 6.6: Auditing season stats vs transactional details (Auto-remediation)...")
    try:
        audit_cmd = ["scripts/verification/audit_fallback_stats.py", "--year", str(ctx.year), "--type", "all"]
        if ctx.fix:
            audit_cmd.append("--fix")
        ctx.runner(audit_cmd)
        log.info("   \u2705 Statistical audit and auto-remediation complete")
        succeeded.append("fallback_stats_audit")
    except crawler_exceptions as exc:
        log.exception("   \u26a0\ufe0f Statistical audit/fix found issues (see logs)")
        failed["fallback_stats_audit"] = str(exc) or type(exc).__name__

    return record_step_outcome(ctx, _classify_multi_substep("step_6_5_maintenance", succeeded, failed))


async def run_derived_stats_step(
    ctx: _RunContext,
    *,
    runner_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Recompute standings, matchup splits, stat rankings, and sabermetrics."""
    succeeded: list[str] = []
    failed: dict[str, str] = {}
    substeps = (
        (
            "standings",
            "\n\U0001f4ca Step 8: Rebuilding derived standings...",
            ["-m", "src.cli.calculate_standings", "--year", str(ctx.year)],
            True,
        ),
        (
            "matchups",
            "\n\U0001f9ee Step 9: Recalculating matchup splits...",
            ["-m", "src.cli.calculate_matchups", "--year", str(ctx.year)],
            True,
        ),
        (
            "stat_rankings",
            "\n\U0001f3f7\ufe0f Step 10: Recalculating stat rankings...",
            ["-m", "src.cli.calculate_rankings", "--year", str(ctx.year)],
            True,
        ),
        (
            "sabermetrics",
            "\n\U0001f4c8 Step 10.6: Calculating advanced Sabermetrics (wOBA, wRC+, WAR)...",
            ["-m", "src.cli.calculate_sabermetrics", "--years", str(ctx.year)],
            False,
        ),
    )
    for name, heading, argv, track_derived in substeps:
        log.info(heading)
        try:
            ctx.runner(argv)
            if track_derived:
                ctx.derived_refresh.append(name)
            succeeded.append(name)
            if name != "standings":
                log.info("   \u2705 %s completed successfully", name)
        except runner_exceptions as exc:
            log.exception("   \u274c Error calculating %s", name)
            failed[name] = str(exc) or type(exc).__name__

    return record_step_outcome(ctx, _classify_multi_substep("step_8_derived_stats", succeeded, failed))


async def run_content_history_step(
    ctx: _RunContext,
    *,
    milestone_enabled_fn: Callable[[], bool],
    runner_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Refresh milestone, player split, and draft history datasets."""
    log.info("\n\U0001f4c5 Step 12: Refreshing milestone / split / draft history...")
    succeeded: list[str] = []
    failed: dict[str, str] = {}
    skipped: list[str] = []

    for label, module in (
        ("milestones", "src.cli.crawl_milestones"),
        ("player splits", "src.cli.crawl_player_splits"),
        ("draft history", "src.cli.crawl_player_drafts"),
    ):
        if label == "milestones" and not milestone_enabled_fn():
            log.info("   \u23ed milestones skipped (MILESTONE_CRAWL_ENABLED is off)")
            skipped.append(label)
            continue
        try:
            ctx.runner(["-m", module, "--season", str(ctx.year), "--save"])
        except runner_exceptions as exc:
            log.exception("   \u274c Error refreshing %s", label)
            failed[label] = str(exc) or type(exc).__name__
        else:
            log.info("   \u2705 %s refreshed", label)
            succeeded.append(label)

    return record_step_outcome(
        ctx,
        _classify_multi_substep("step_12_content_history", succeeded, failed, skipped=skipped),
    )


async def run_tomorrow_preview_step(
    ctx: _RunContext,
    *,
    runner_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Optionally seed tomorrow's pregame preview contexts."""
    if not ctx.seed_tomorrow_preview:
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_14_tomorrow_preview",
                status=StepStatus.SKIPPED,
                message="seed_tomorrow_preview disabled",
            ),
        )
    tomorrow_date = (parse_datetime_str(ctx.target_date) + timedelta(days=1)).strftime("%Y%m%d")
    log.info("\n\U0001f52e Step 14: Seeding tomorrow preview contexts (%s)...", tomorrow_date)
    try:
        ctx.runner(["-m", "src.cli.daily_preview_batch", "--date", tomorrow_date])
        log.info("   \u2705 Tomorrow preview seed complete")
    except runner_exceptions as exc:
        log.exception("   \u274c Error generating tomorrow preview seed")
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_14_tomorrow_preview",
                status=StepStatus.FAILED,
                message="tomorrow preview seed failed",
                error=str(exc) or type(exc).__name__,
            ),
        )
    return record_step_outcome(
        ctx,
        StepOutcome(
            step="step_14_tomorrow_preview",
            status=StepStatus.SUCCESS,
            details={"tomorrow_date": tomorrow_date},
        ),
    )
