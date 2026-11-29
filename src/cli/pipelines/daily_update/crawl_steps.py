"""Relay, roster, P0 non-game, and enrichment step implementations for daily updates."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from sqlalchemy import or_, select

from src.cli.pipelines.daily_update.models import StepOutcome, StepStatus, record_step_outcome
from src.crawlers.daily_roster_crawler import DailyRosterCrawler
from src.crawlers.player_movement_crawler import PlayerMovementCrawler
from src.crawlers.roster_transaction_crawler import RosterTransactionCrawler
from src.crawlers.team_event_crawler import TeamEventCrawler
from src.crawlers.ticket_crawler import TicketCrawler
from src.models.game import Game, GameEvent, GamePlayByPlay
from src.repositories.player_repository import PlayerRepository
from src.repositories.team_repository import TeamRepository
from src.utils.date_helpers import parse_datetime_str
from src.utils.game_status import GAME_STATUS_SCHEDULED, GAME_STATUS_UNRESOLVED

if TYPE_CHECKING:
    import logging
    from collections.abc import Awaitable, Callable

    from src.cli.pipelines.daily_update.models import _RunContext

KST = ZoneInfo("Asia/Seoul")


async def run_relay_recovery_step(
    ctx: _RunContext,
    *,
    step_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Fetch play-by-play relays for freshly saved, reconciled, and healer-recovered games."""
    log.info("\n\U0001f4dd Step 4: Relay recovery (events / PBP)...")
    try:
        relay_game_ids = sorted(set(ctx.processed_game_ids) | set(ctx.reconciliation_changed_ids))
        ran_any = False
        if relay_game_ids:
            ran_any = True
            ctx.relay_recovery_target_ids.update(relay_game_ids)
            log.info("   \u2139\ufe0f Relay candidates=%s", len(relay_game_ids))
            ctx.runner(
                [
                    "scripts/fetch_kbo_pbp.py",
                    "--game-ids",
                    ",".join(relay_game_ids),
                    "--include-incomplete",
                    "--report-out",
                    f"logs/daily_update_summary/pbp_report_daily_{ctx.target_date}.csv",
                ],
            )
        else:
            log.info("   \u2139\ufe0f No detail-success relay candidates for target date")

        healer_ids_by_date: dict[str, set[str]] = {}
        for item in ctx.healer_recovery_targets:
            game_id = item["game_id"]
            if game_id in relay_game_ids:
                continue
            healer_ids_by_date.setdefault(item["game_date"], set()).add(game_id)
        for recovery_date in sorted(healer_ids_by_date):
            ran_any = True
            healer_ids = sorted(healer_ids_by_date[recovery_date])
            ctx.relay_recovery_target_ids.update(healer_ids)
            ctx.runner(
                [
                    "scripts/fetch_kbo_pbp.py",
                    "--game-ids",
                    ",".join(healer_ids),
                    "--include-incomplete",
                    "--report-out",
                    f"logs/daily_update_summary/pbp_report_healer_{ctx.target_date}.csv",
                ],
            )
        log.info("   \u2705 Relay recovery complete")
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_4_relay_recovery",
                status=StepStatus.SUCCESS if ran_any else StepStatus.EMPTY,
                details={"target_count": len(ctx.relay_recovery_target_ids)},
            ),
        )
    except step_exceptions as exc:
        log.exception("   \u274c Error generating relay events")
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_4_relay_recovery",
                status=StepStatus.FAILED,
                message="relay recovery failed",
                error=str(exc) or type(exc).__name__,
            ),
        )


async def run_proactive_relay_step(
    ctx: _RunContext,
    *,
    session_factory: Callable[[], Any],
    runner_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Scan the last 30 days for games missing PBP/event/WPA data and recover them."""
    log.info("\n\U0001f50d Step 4.5: Proactive Relay Recovery (Last 30 days)...")
    try:
        with session_factory() as session:
            thirty_days_ago = datetime.now(KST).date() - timedelta(days=30)
            valid_wpa_event_ids = (
                select(GameEvent.game_id)
                .where(
                    GameEvent.wpa.isnot(None),
                    GameEvent.win_expectancy_before.isnot(None),
                    GameEvent.win_expectancy_after.isnot(None),
                    GameEvent.home_score.isnot(None),
                    GameEvent.away_score.isnot(None),
                    GameEvent.outs.isnot(None),
                    or_(GameEvent.base_state.isnot(None), GameEvent.bases_after.isnot(None)),
                )
                .distinct()
            )
            stmt = (
                select(Game.game_id)
                .where(
                    Game.game_date >= thirty_days_ago,
                    Game.game_date <= datetime.now(KST).date(),
                    Game.game_status.in_(["COMPLETED", "DRAW", GAME_STATUS_UNRESOLVED, GAME_STATUS_SCHEDULED]),
                )
                .where(
                    or_(
                        ~Game.game_id.in_(select(GamePlayByPlay.game_id).distinct()),
                        ~Game.game_id.in_(select(GameEvent.game_id).distinct()),
                        ~Game.game_id.in_(valid_wpa_event_ids),
                    ),
                )
            )
            missing_relay_game_ids = session.execute(stmt).scalars().all()

            if not missing_relay_game_ids:
                log.info("   \u2705 No missing PBP/event/WPA data detected in recent games")
                return record_step_outcome(
                    ctx,
                    StepOutcome(step="step_4_5_proactive_relay", status=StepStatus.EMPTY),
                )

            log.info(
                "   \u26a0\ufe0f Found %s games missing PBP/event/WPA data. Attempting recovery...",
                len(missing_relay_game_ids),
            )
            to_recover = [gid for gid in missing_relay_game_ids if gid not in ctx.relay_recovery_target_ids]
            if not to_recover:
                log.info("   \u2139\ufe0f Missing games already covered in Step 4")
                return record_step_outcome(
                    ctx,
                    StepOutcome(
                        step="step_4_5_proactive_relay",
                        status=StepStatus.SKIPPED,
                        message="covered_by_step_4",
                    ),
                )

            ctx.runner(
                [
                    "scripts/fetch_kbo_pbp.py",
                    "--game-ids",
                    ",".join(to_recover),
                    "--include-incomplete",
                    "--report-out",
                    f"logs/daily_update_summary/pbp_report_proactive_{ctx.target_date}.csv",
                ],
            )
            ctx.relay_recovery_target_ids.update(to_recover)
            log.info("   \u2705 Proactive recovery initiated for %s games", len(to_recover))
            return record_step_outcome(
                ctx,
                StepOutcome(
                    step="step_4_5_proactive_relay",
                    status=StepStatus.SUCCESS,
                    details={"recovered_targets": len(to_recover)},
                ),
            )
    except runner_exceptions as exc:
        log.exception("   \u274c Error in proactive relay recovery")
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_4_5_proactive_relay",
                status=StepStatus.FAILED,
                message="proactive relay recovery failed",
                error=str(exc) or type(exc).__name__,
            ),
        )


async def run_rosters_step(
    ctx: _RunContext,
    *,
    session_factory: Callable[[], Any],
    crawler_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Update player movements, daily rosters, and roster transactions."""
    ctx.r_target_date = parse_datetime_str(ctx.target_date).strftime("%Y-%m-%d")
    log.info("\n\U0001f504 Step 7: Updating player movements and daily rosters...")
    try:
        m_crawler = PlayerMovementCrawler()
        movements = await m_crawler.run(ctx.year, ctx.year, save_snapshots=True)
        if movements:
            with session_factory() as session:
                m_count = PlayerRepository(session).save_player_movements(movements)
                session.commit()
            log.info("   \u2705 Saved %s player movements for %s", m_count, ctx.year)

        r_crawler = DailyRosterCrawler()
        rosters = await r_crawler.crawl_date_range(ctx.r_target_date, ctx.r_target_date)
        if rosters:
            with session_factory() as session:
                r_count = TeamRepository(session).save_daily_rosters(rosters)
                log.info("   \u2705 Saved %s daily roster records for %s", r_count, ctx.r_target_date)

        rt_crawler = RosterTransactionCrawler()
        roster_transactions = await rt_crawler.run(save=True, target_date=ctx.r_target_date)
        ctx.p0_non_game_counts["roster_transactions"] = len(roster_transactions)
        log.info(
            "   \u2705 Roster transactions checked for %s: %s rows",
            ctx.r_target_date,
            len(roster_transactions),
        )
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_7_rosters",
                status=StepStatus.SUCCESS,
                details={"roster_transactions": len(roster_transactions)},
            ),
        )
    except crawler_exceptions as exc:
        log.exception("   \u274c Error updating player movements/rosters")
        ctx.p0_non_game_errors["roster_transactions"] = "roster_pipeline_failed"
        return record_step_outcome(
            ctx,
            StepOutcome(
                step="step_7_rosters",
                status=StepStatus.FAILED,
                message="roster pipeline failed",
                error=str(exc) or type(exc).__name__,
            ),
        )


async def run_p0_non_game_step(
    ctx: _RunContext,
    *,
    crawler_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Refresh team events and ticket prices for the active season."""
    log.info("\n\U0001f39f\ufe0f Step 7.5: Updating P0 non-game events and tickets...")
    if not ctx.run_p0_non_game:
        log.info("   \u23ed\ufe0f P0 non-game event/ticket crawlers skipped by operator flag")
        ctx.p0_non_game_counts["skipped"] = 1
        return record_step_outcome(
            ctx,
            StepOutcome(step="step_7_5_p0_non_game", status=StepStatus.SKIPPED, message="run_p0_non_game disabled"),
        )

    succeeded: list[str] = []
    failed: dict[str, str] = {}
    try:
        team_events = await TeamEventCrawler(days_back=3).run(save=True)
        ctx.p0_non_game_counts["team_events"] = len(team_events)
        log.info("   \u2705 Team events checked: %s rows", len(team_events))
        succeeded.append("team_events")
    except crawler_exceptions as exc:
        log.exception("   \u26a0\ufe0f Team event crawler failed")
        err = str(exc) or exc.__class__.__name__
        ctx.p0_non_game_errors["team_events"] = err
        failed["team_events"] = err

    try:
        ticket_prices = await TicketCrawler().run(save=True, season=ctx.year)
        ctx.p0_non_game_counts["ticket_prices"] = len(ticket_prices)
        log.info("   \u2705 Ticket prices checked for %s: %s rows", ctx.year, len(ticket_prices))
        succeeded.append("ticket_prices")
    except crawler_exceptions as exc:
        log.exception("   \u26a0\ufe0f Ticket crawler failed")
        err = str(exc) or exc.__class__.__name__
        ctx.p0_non_game_errors["ticket_prices"] = err
        failed["ticket_prices"] = err

    status = StepStatus.PARTIAL if (failed and succeeded) else (StepStatus.FAILED if failed else StepStatus.SUCCESS)
    return record_step_outcome(
        ctx,
        StepOutcome(
            step="step_7_5_p0_non_game",
            status=status,
            details={"succeeded": succeeded, "failed": failed},
            error="; ".join(f"{k}: {v}" for k, v in failed.items()) or None,
        ),
    )


async def run_enrichment_and_audit_step(
    ctx: _RunContext,
    *,
    filter_heal_targets_fn: Callable[[list[str]], list[str]],
    healer_fn: Callable[..., Awaitable[Any]],
    step_exceptions: tuple[type[BaseException], ...],
    log: logging.Logger,
) -> StepOutcome:
    """Enrich player profiles and run cross-table game logic audit + targeted heal."""
    succeeded: list[str] = []
    failed: dict[str, str] = {}

    log.info("\n\U0001f3ad Step 10.7: Enriching new player profiles (fetching missing photos/details)...")
    try:
        ctx.runner(["scripts/backfill_player_profiles.py", "--limit", "0", "--delay", "1.0"])
        log.info("   \u2705 Player profile enrichment complete")
        succeeded.append("profile_enrichment")
    except step_exceptions as exc:
        log.exception("   \u26a0\ufe0f Profile enrichment found issues (continuing)")
        failed["profile_enrichment"] = str(exc) or type(exc).__name__

    log.info("\n\U0001f575\ufe0f  Step 10.8: Deep statistical logic audit (cross-table invariants)...")
    try:
        from scripts.verification.audit_game_logic import audit_game_logic

        violations = audit_game_logic(year=ctx.year)
        if violations:
            inconsistent_ids = sorted({v["game_id"] for v in violations})
            log.warning(
                "   \u26a0\ufe0f  Audit found %s inconsistencies in %s games.",
                len(violations),
                len(inconsistent_ids),
            )
            heal_ids = filter_heal_targets_fn(inconsistent_ids)
            if heal_ids:
                log.info("   \U0001f680 Triggering targeted self-healing for: %s...", ", ".join(heal_ids[:5]))
                await healer_fn(target_game_ids=heal_ids)
            else:
                log.info(
                    "   \u23ed\ufe0f  No healable target left: every audit game's game_detail dead letter is settled",
                )

            log.info("   \U0001f50d Re-auditing after repair...")
            violations_after = audit_game_logic(year=ctx.year)
            if not violations_after:
                log.info("   \u2705 All inconsistencies resolved automatically.")
                succeeded.append("game_logic_audit")
            else:
                remaining_ids = sorted({v["game_id"] for v in violations_after})
                log.error(
                    "   \u274c %s inconsistencies still remain in %s games.",
                    len(violations_after),
                    len(remaining_ids),
                )
                failed["game_logic_audit"] = f"{len(violations_after)} inconsistencies in {len(remaining_ids)} games"
        else:
            log.info("   \u2705 Deep statistical logic audit complete (No issues found)")
            succeeded.append("game_logic_audit")
    except step_exceptions as exc:
        log.exception("   \u26a0\ufe0f  Deep statistical audit/heal process failed")
        failed["game_logic_audit"] = str(exc) or type(exc).__name__

    status = StepStatus.PARTIAL if (failed and succeeded) else (StepStatus.FAILED if failed else StepStatus.SUCCESS)
    return record_step_outcome(
        ctx,
        StepOutcome(
            step="step_10_7_enrichment",
            status=status,
            details={"succeeded": succeeded, "failed": failed},
            error="; ".join(f"{k}: {v}" for k, v in failed.items()) or None,
        ),
    )
