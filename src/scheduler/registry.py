"""Scheduler registry, job registration, signal handling, and execution orchestrator."""

from __future__ import annotations

import argparse
import functools
import logging
import os
import signal
import sys
import time
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from sqlalchemy.engine import URL

from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED, EVENT_JOB_SUBMITTED
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger

from src.cli.calc.monthly_unified_audit import crawl_monthly_unified_audit_job
from src.crawlers.run_origin import CrawlRunOrigin, use_run_origin
from src.monitoring.crawler_cadence import publish_crawler_cadence
from src.scheduler.cadence import cadence_label, expected_interval_seconds
from src.scheduler.config import (
    KST,
    SCHEDULER_JOB_EXCEPTIONS,
    _env_int,
    milestone_crawl_enabled,
)
from src.scheduler.jobs.alerts import (
    send_milestone_summary_job,
    send_pregame_alerts_job,
)
from src.scheduler.jobs.daily import (
    backfill_missed_daily_crawls,
    crawl_daily_games,
    crawl_futures_schedule_job,
    crawl_kbo_press_releases_job,
    crawl_milestones_job,
    crawl_p0_non_game_job,
    crawl_p1p2_data_job,
    crawl_phase1_extra_job,
    daily_gap_report_job,
    db_reachability_check_job,
    lock_health_check_job,
    rag_vector_backfill_job,
)
from src.scheduler.jobs.live import (
    crawl_live_refresh,
    crawl_pregame_refresh,
)
from src.scheduler.jobs.maintenance import (
    _crawl_team_info_history,
    aggregate_team_defense_job,
    auto_heal_games_job,
    backup_db_job,
    cleanup_stale_data_job,
    compute_park_factor_job,
    compute_rankings_job,
    compute_standings_job,
    crawl_dead_letter_recovery_job,
    crawl_dead_letter_retry_job,
    crawl_fan_culture_job,
    crawl_retired_players_job,
    data_integrity_check_job,
    heal_unverified_pbp_job,
    notification_retention_job,
    rag_identity_drift_job,
    rag_query_log_retention_job,
    recalc_milestones_and_rag_job,
    relay_state_cleanup_job,
    schema_drift_check_job,
    snapshot_drift_check_job,
    source_coverage_job,
    sync_rag_incremental_job,
    trim_scheduler_logs_job,
    verify_stadiums_places_job,
    weekly_sla_report_job,
)
from src.scheduler.jobs.sentinel import (
    heartbeat_ping_job,
    rag_audit_sentinel_job,
    rag_coverage_sentinel_job,
    selector_drift_sentinel_job,
    state_check_weekly_job,
)
from src.scheduler.jobs.stadium import (
    crawl_congestion_job,
    crawl_operation_notices_job,
    crawl_operation_notices_naver_job,
    crawl_transit_time_job,
)
from src.scheduler.locks import (
    _ensure_single_scheduler_instance,
    lock_skip_monitor_job,
)
from src.scheduler.metrics import job_lifecycle_listener
from src.utils.build_info import get_build_info
from src.utils.metrics import (
    KBO_SCHEDULER_JOB_EXPECTED_INTERVAL_SECONDS,
    KBO_SCHEDULER_JOB_LAST_RUN_TIMESTAMP,
    start_metrics_server,
)
from src.utils.sentry import init_sentry

logger = logging.getLogger("src.scheduler.registry")

#: Grace window for the 10s live-refresh ticks. A refresh cycle measures 70-152s
#: (2026-09 logs), so the previous 5s window discarded every tick that landed while a
#: cycle was running -- up to ~15 per cycle -- and the job read as dead whenever the
#: scheduler fell behind. The window only bounds how late a tick may still start.
LIVE_MISFIRE_GRACE_SECONDS = 600

_SCHEDULER_REF: BlockingScheduler | None = None


def build_arg_parser() -> argparse.ArgumentParser:
    """Build command line argument parser for the KBO scheduler."""
    parser = argparse.ArgumentParser(description="APScheduler for KBO daily/futures jobs")
    parser.add_argument(
        "--run-once",
        action="store_true",
        help="Run only one daily update job immediately and exit.",
    )
    parser.add_argument(
        "--run-pregame-once",
        action="store_true",
        help="Run only one pregame refresh job immediately and exit.",
    )
    parser.add_argument(
        "--run-retire-once",
        action="store_true",
        help="Run only one retired player crawl job immediately and exit.",
    )
    parser.add_argument(
        "--run-auto-heal-once",
        action="store_true",
        help="Run only one auto-healer job (stuck/inconsistent games) immediately and exit.",
    )
    parser.add_argument(
        "--run-integrity-check-once",
        action="store_true",
        help="Run only one data integrity check job immediately and exit.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Limit number of players for run-retire-once (useful for testing).",
    )
    parser.add_argument(
        "--no-startup-run",
        action="store_true",
        help="Disable one-time startup run regardless of STARTUP_RUN env.",
    )
    return parser


def _shutdown_handler(signum: int, _frame: object) -> None:
    logger.info("Received signal %s. Stopping scheduler gracefully...", signum)
    if _SCHEDULER_REF is not None:
        try:
            # Wait for an in-flight crawler before launchd starts a replacement
            # process, otherwise both processes can write the same game rows.
            _SCHEDULER_REF.shutdown(wait=True)
        except (OSError, RuntimeError) as e:
            logger.warning("Error during scheduler shutdown: %s", e)
    mod = sys.modules.get("scripts.scheduler") or sys.modules.get("src.scheduler")
    for lock_name in ("LIVE_LOCK", "DAILY_LOCK", "MAINTENANCE_LOCK", "SQLITE_WRITE_LOCK"):
        lock = getattr(mod, lock_name, None) if mod else None
        if lock is None:
            continue
        try:
            lock.release()
        except (OSError, RuntimeError) as e:
            logger.warning("Error releasing lock %s: %s", lock.name, e)
    sys.exit(0)


def _dispatch_single_run(args: argparse.Namespace) -> bool:
    if args.run_once:
        crawl_daily_games()
        return True
    if args.run_pregame_once:
        crawl_pregame_refresh()
        return True
    if args.run_retire_once:
        crawl_retired_players_job(limit=args.limit)
        return True
    if args.run_auto_heal_once:
        auto_heal_games_job()
        return True
    if args.run_integrity_check_once:
        data_integrity_check_job()
        return True
    return False


def job_specs(trigger_cls: type[CronTrigger]) -> list[tuple[Callable[..., object], CronTrigger, str, str, int]]:
    """Return every scheduled job as data, so the schedule can be read.

    Extracted from the registration loop for one reason: the schedule is a
    contract an operator needs to check against reality -- a table updated by
    a daily job being a month old means something different from an annual
    one -- and a list literal inside a function that starts a scheduler can
    only be read by starting it. The loop below still registers; this holds
    the entries.

    Args:
        trigger_cls: The cron trigger class to build. A parameter rather than a
            module reference because `_start_scheduler` resolves it through a
            test seam, and the schedule must be built the same way either side.

    Returns:
        ``(callable, trigger, job_id, name, misfire_grace_seconds)`` tuples.

    """
    specs: list[tuple[Callable[..., object], CronTrigger, str, str, int]] = [
        (
            selector_drift_sentinel_job,
            trigger_cls(hour=5, minute=40),
            "selector_drift_sentinel",
            "Daily Selector Drift Canary Check",
            3600,
        ),
        (
            crawl_daily_games,
            trigger_cls(hour=0, minute=0),
            "crawl_daily_games",
            "Daily Games Crawl (Schedule + Details)",
            7200,
        ),
        (crawl_phase1_extra_job, trigger_cls(hour=6, minute=0), "crawl_phase1_extra", "Phase 1 Extra Crawlers", 7200),
        (
            crawl_p1p2_data_job,
            trigger_cls(hour=6, minute=45),
            "crawl_p1p2_data",
            "P1/P2 Seat/Parking/Food Crawlers",
            7200,
        ),
        (
            lock_health_check_job,
            trigger_cls(hour=7, minute=5),
            "lock_health_check",
            "Scheduler Lock Health Check (post P1/P2)",
            600,
        ),
        (
            db_reachability_check_job,
            trigger_cls(minute="*/15"),
            "db_reachability_check",
            "Primary Database Reachability Check",
            300,
        ),
        (
            heartbeat_ping_job,
            trigger_cls(minute="*/10"),
            "heartbeat_ping",
            "External Dead-man's Switch Heartbeat",
            300,
        ),
        (
            rag_vector_backfill_job,
            trigger_cls(hour=2, minute=30),
            "rag_vector_backfill",
            "RAG Vector Gap Backfill (bounded nightly)",
            3600,
        ),
        (
            crawl_p0_non_game_job,
            trigger_cls(hour=6, minute=20),
            "crawl_p0_non_game",
            "P0 Non-Game Data Crawl (Events/Roster/Tickets)",
            3600,
        ),
        (
            crawl_retired_players_job,
            trigger_cls(day=1, hour=4, minute=15),
            "crawl_retired_players",
            "Monthly Retired Player Crawl",
            3600,
        ),
        (
            crawl_monthly_unified_audit_job,
            trigger_cls(day=1, hour=4, minute=45),
            "crawl_monthly_unified_audit",
            "Monthly Unified Audit (PA + Team Stats)",
            3600,
        ),
        (
            daily_gap_report_job,
            trigger_cls(hour=7, minute=0),
            "daily_gap_report",
            "Daily Gap Report Summary Notification (07:00 KST)",
            3600,
        ),
        (
            crawl_kbo_press_releases_job,
            trigger_cls(hour=6, minute=10),
            "crawl_kbo_press_releases",
            "KBO Official Press Releases Crawl (06:10 KST)",
            3600,
        ),
        (
            crawl_futures_schedule_job,
            trigger_cls(hour=6, minute=30),
            "crawl_futures_schedule",
            "Futures League Schedule Crawl (06:30 KST)",
            3600,
        ),
        (
            recalc_milestones_and_rag_job,
            trigger_cls(hour=7, minute=15),
            "recalc_milestones_and_rag",
            "Milestone Recalculation and RAG Indexing",
            7200,
        ),
        (
            weekly_sla_report_job,
            trigger_cls(day_of_week="mon", hour=6, minute=0),
            "weekly_sla_report",
            "Weekly SLA Report",
            7200,
        ),
        (
            compute_park_factor_job,
            trigger_cls(day_of_week="sun", hour=5, minute=30),
            "compute_park_factor",
            "Weekly Park Factor Computation",
            7200,
        ),
        (
            verify_stadiums_places_job,
            trigger_cls(day_of_week="sun", hour=5, minute=45),
            "verify_stadiums_places",
            "Weekly Stadiums/Places Drift Check",
            7200,
        ),
    ]
    if milestone_crawl_enabled():
        # Milestone crawling is off by default until a real milestone source is available;
        # when enabled, insert right after crawl_futures_schedule (06:40 KST, before recalc at 07:15).
        idx = next((i for i, item in enumerate(specs) if item[2] == "crawl_futures_schedule"), -1)
        entry = (
            crawl_milestones_job,
            trigger_cls(hour=6, minute=40),
            "crawl_milestones",
            "KBO Player Milestone Crawl (06:40 KST)",
            3600,
        )
        if idx != -1:
            specs.insert(idx + 1, entry)
        else:
            specs.append(entry)
    return specs


def _publish_job_cadence_contract(scheduler: object) -> None:
    """Publish each registered job's last-run time and expected interval.

    The listener only creates the last-run series when a job is first submitted,
    so without this a job that never runs again after a restart is *absent* from
    Prometheus rather than *stale* -- and absence is precisely what a staleness
    rule cannot threshold. Seeding from the scheduler's own job list (rather than
    a list restated here) means a job added later is covered by the rule the
    moment it is registered, with no second place to update.
    """
    seeded = time.time()
    get_jobs = getattr(scheduler, "get_jobs", None)
    for job in get_jobs() if callable(get_jobs) else ():
        job_id = str(getattr(job, "id", "") or "")
        if not job_id:
            continue
        KBO_SCHEDULER_JOB_LAST_RUN_TIMESTAMP.labels(job_id=job_id).set(seeded)
        interval = expected_interval_seconds(getattr(job, "trigger", None))
        if interval > 0:
            KBO_SCHEDULER_JOB_EXPECTED_INTERVAL_SECONDS.labels(job_id=job_id).set(interval)


def _scheduled_job(fn: Callable[..., object]) -> Callable[..., object]:
    """Tag every recorded run a scheduled job starts with ``scheduler``.

    Applied when the job is registered rather than as a decorator on each job, so
    a job added later is covered by construction. The claim is scoped to the call
    -- APScheduler reuses worker threads, and a value that outlived its job would
    label the next job scheduled onto the same thread. A job that starts the daily
    pipeline still records ``daily_update`` inside it: the pipeline makes its own
    claim, and the innermost one wins.
    """

    @functools.wraps(fn)
    def _tagged(*args: object, **kwargs: object) -> object:
        with use_run_origin(CrawlRunOrigin.SCHEDULER):
            return fn(*args, **kwargs)

    return _tagged


def _start_scheduler(args: argparse.Namespace) -> None:
    mod = sys.modules.get("scripts.scheduler") or sys.modules.get("src.scheduler")
    scheduler_cls = getattr(mod, "BlockingScheduler", BlockingScheduler) if mod else BlockingScheduler
    trigger_cls = getattr(mod, "CronTrigger", CronTrigger) if mod else CronTrigger

    scheduler = scheduler_cls(timezone="Asia/Seoul")
    global _SCHEDULER_REF  # noqa: PLW0603
    _SCHEDULER_REF = scheduler
    scheduler.add_listener(job_lifecycle_listener, EVENT_JOB_SUBMITTED | EVENT_JOB_EXECUTED | EVENT_JOB_ERROR)

    jobs = job_specs(trigger_cls)
    for fn, trigger, job_id, name, grace in jobs:
        scheduler.add_job(
            _scheduled_job(fn),
            trigger=trigger,
            id=job_id,
            name=name,
            misfire_grace_time=grace,
            max_instances=1,
        )
        logger.info("Registered job: %s", job_id)

    scheduler.add_job(
        _scheduled_job(crawl_pregame_refresh),
        trigger=trigger_cls(hour="10-23", minute="*/15"),
        id="crawl_pregame_refresh",
        name="Pregame Refresh",
        misfire_grace_time=900,
        max_instances=1,
    )
    # Notification dispatch. Both ran only in the manually dispatched ``daily-extras``
    # job, so nothing sent them on a schedule before this.
    scheduler.add_job(
        _scheduled_job(send_milestone_summary_job),
        trigger=trigger_cls(hour=8, minute=30),
        id="send_milestone_summary",
        name="Milestone Summary Dispatch",
        misfire_grace_time=1800,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(send_pregame_alerts_job),
        trigger=trigger_cls(hour=16, minute=0),
        id="send_pregame_alerts",
        name="Pregame Alert Dispatch",
        misfire_grace_time=1800,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(crawl_live_refresh),
        trigger=trigger_cls(hour="12-22", second="*/10"),
        id="crawl_live_refresh_day",
        name="Live Refresh Day Window",
        misfire_grace_time=LIVE_MISFIRE_GRACE_SECONDS,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(crawl_live_refresh),
        trigger=trigger_cls(hour=23, minute="0-30", second="*/10"),
        id="crawl_live_refresh_night",
        name="Live Refresh Night Window",
        misfire_grace_time=LIVE_MISFIRE_GRACE_SECONDS,
        max_instances=1,
    )
    logger.info("Registered job: crawl_live_refresh (Every 10s, 12:00-23:30 KST)")

    # The nightly pipeline starts when the KST day turns over: the 00:00
    # ``crawl_daily_games`` finalizes the previous day's games, the derived
    # aggregates follow it, and the RAG publish/catch-up pair runs last so the
    # index is built from that finalize rather than from a half-written day.
    #
    # The spacing is a serialization contract, not a preference. Almost every
    # job here takes `MAINTENANCE_LOCK`, and a job that cannot get it within 60s
    # is skipped rather than queued -- so overlapping entries do not slow the
    # pipeline down, they drop work. Every entry therefore keeps the gap its
    # predecessor was measured to need (30 min after the daily crawl, 15 min
    # between aggregates, 30 min after the RAG publish).
    #
    # The weekly and monthly maintenance jobs used to occupy 02:00-03:00, ahead
    # of the chain. They moved behind it (Sunday 03:00-04:00, 1st 04:15/04:45)
    # for the same reason: with the chain now filling 00:00-02:40 they would
    # have started while it held the lock and been skipped outright.
    tier2_jobs = [
        (compute_standings_job, trigger_cls(hour=0, minute=30), "compute_standings", 7200),
        (aggregate_team_defense_job, trigger_cls(hour=0, minute=45), "aggregate_team_defense", 7200),
        (compute_rankings_job, trigger_cls(hour=1, minute=0), "compute_rankings", 7200),
        (auto_heal_games_job, trigger_cls(hour=1, minute=15), "auto_heal_games", 7200),
        (heal_unverified_pbp_job, trigger_cls(hour=1, minute=30), "heal_pbp", 7200),
        (data_integrity_check_job, trigger_cls(hour=1, minute=45), "data_integrity_check", 7200),
        (source_coverage_job, trigger_cls(hour=2, minute=10), "source_coverage", 3600),
        (sync_rag_incremental_job, trigger_cls(hour=2, minute=0), "sync_rag_incremental", 7200),
        (rag_audit_sentinel_job, trigger_cls(hour=6, minute=5), "rag_audit_sentinel", 7200),
        (rag_coverage_sentinel_job, trigger_cls(hour=6, minute=20), "rag_coverage_sentinel", 3600),
        (rag_identity_drift_job, trigger_cls(hour=6, minute=25), "rag_identity_drift", 7200),
        (schema_drift_check_job, trigger_cls(hour=6, minute=35), "schema_drift_check", 3600),
        (snapshot_drift_check_job, trigger_cls(hour=6, minute=45), "snapshot_drift_check", 3600),
        (backup_db_job, trigger_cls(day_of_week="sun", hour=3, minute=0), "backup_db_weekly", 7200),
        (
            notification_retention_job,
            trigger_cls(day_of_week="sun", hour=3, minute=45),
            "notification_retention_weekly",
            3600,
        ),
        (
            cleanup_stale_data_job,
            trigger_cls(day_of_week="sun", hour=3, minute=30),
            "cleanup_stale_data_weekly",
            7200,
        ),
        (
            rag_query_log_retention_job,
            trigger_cls(day_of_week="sun", hour=3, minute=50),
            "rag_query_log_retention_weekly",
            3600,
        ),
        (
            trim_scheduler_logs_job,
            trigger_cls(day_of_week="sun", hour=4, minute=0),
            "trim_scheduler_logs_weekly",
            7200,
        ),
        (
            relay_state_cleanup_job,
            trigger_cls(day_of_week="sun", hour=3, minute=15),
            "relay_state_cleanup_weekly",
            7200,
        ),
        (
            state_check_weekly_job,
            trigger_cls(day_of_week="sun", hour=3, minute=55),
            "state_check_weekly",
            3600,
        ),
    ]
    for fn, trigger, job_id, grace in tier2_jobs:
        scheduler.add_job(
            _scheduled_job(fn), trigger=trigger, id=job_id, name=job_id, misfire_grace_time=grace, max_instances=1
        )
        logger.info("Registered job: %s (%s)", job_id, cadence_label(trigger))

    scheduler.add_job(
        _scheduled_job(crawl_dead_letter_recovery_job),
        trigger=trigger_cls(minute="*/30"),
        id="crawl_dead_letter_recovery",
        name="Dead Letter Recovery",
        misfire_grace_time=900,
        max_instances=1,
    )
    logger.info("Registered job: crawl_dead_letter_recovery (Every 30 min)")

    scheduler.add_job(
        _scheduled_job(crawl_dead_letter_retry_job),
        trigger=trigger_cls(minute="*/10"),
        id="crawl_dead_letter_retry",
        name="Dead Letter Retry",
        misfire_grace_time=300,
        max_instances=1,
    )
    logger.info("Registered job: crawl_dead_letter_retry (Every 10 min)")

    scheduler.add_job(
        _scheduled_job(crawl_transit_time_job),
        trigger=trigger_cls(hour="10-23", minute="*/15"),
        id="crawl_transit_time",
        name="Stadium Transit Time Measurement (JAMSIL)",
        misfire_grace_time=600,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(crawl_congestion_job),
        trigger=trigger_cls(hour="10-23", minute="*/5"),
        id="crawl_congestion",
        name="Stadium Congestion Data (JAMSIL)",
        misfire_grace_time=300,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(crawl_operation_notices_job),
        trigger=trigger_cls(hour=9, minute=0),
        id="crawl_operation_notices_morning",
        name="Operation Notices — Morning",
        misfire_grace_time=3600,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(crawl_operation_notices_job),
        trigger=trigger_cls(hour=11, minute=30),
        id="crawl_operation_notices_daygame",
        name="Operation Notices — Day-of-Game",
        misfire_grace_time=3600,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(crawl_operation_notices_naver_job),
        trigger=trigger_cls(hour=9, minute=30),
        id="crawl_naver_notices_morning",
        name="Naver Notice — Morning",
        misfire_grace_time=3600,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(crawl_operation_notices_naver_job),
        trigger=trigger_cls(hour=13, minute=0),
        id="crawl_naver_notices_afternoon",
        name="Naver Notice — Afternoon",
        misfire_grace_time=3600,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(crawl_fan_culture_job),
        trigger=trigger_cls(day_of_week="sat", hour=4, minute=0),
        id="crawl_fan_culture",
        name="Fan Culture Data Crawl",
        misfire_grace_time=7200,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(_crawl_team_info_history),
        trigger=trigger_cls(day_of_week="sun", hour=6, minute=0),
        id="crawl_team_info_history",
        name="Team Info/History Refresh",
        misfire_grace_time=7200,
        max_instances=1,
    )
    scheduler.add_job(
        _scheduled_job(lock_skip_monitor_job),
        trigger=trigger_cls(minute="*/15"),
        id="lock_skip_monitor",
        name="Lock Skip Rate Monitor",
        misfire_grace_time=300,
        max_instances=1,
    )

    if os.getenv("STARTUP_RUN", "1") == "1" and not args.no_startup_run:
        try:
            backfilled = backfill_missed_daily_crawls()
            if backfilled:
                logger.info("Startup backfill completed for dates: %s", backfilled)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Startup backfill failed; scheduler will continue with cron jobs")

    logger.info(
        "\n%s\n KBO Crawler Scheduler Started\n%s\n Timezone: Asia/Seoul\n Start Time: %s\n%s",
        "=" * 60,
        "=" * 60,
        datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        "=" * 60,
    )

    _publish_job_cadence_contract(scheduler)
    publish_crawler_cadence(scheduler)

    signal.signal(signal.SIGTERM, _shutdown_handler)
    signal.signal(signal.SIGINT, _shutdown_handler)
    try:
        scheduler.start()
    except KeyboardInterrupt, SystemExit:
        logger.info("Scheduler stopped by user")


#: Bound the startup connectivity probe so an unreachable host cannot stall the
#: scheduler for minutes (the container runs with ``restart: always``).
DB_STARTUP_PROBE_TIMEOUT_SECONDS = 5


def _masked_database_target(url: str) -> str:
    """Return a connection URL with credentials stripped, safe to log."""
    from sqlalchemy.engine import make_url
    from sqlalchemy.exc import SQLAlchemyError

    try:
        return make_url(url).render_as_string(hide_password=True)
    except ValueError, TypeError, SQLAlchemyError:
        return "<unparseable DATABASE_URL>"


def _resolve_database_url() -> URL | None:
    """Parse ``DATABASE_URL``, returning ``None`` when it is malformed."""
    from sqlalchemy.engine import make_url
    from sqlalchemy.exc import SQLAlchemyError

    from src.db.engine import DATABASE_URL

    try:
        return make_url(DATABASE_URL)
    except ValueError, TypeError, SQLAlchemyError:
        logger.exception("DATABASE_URL could not be parsed; database target unknown")
        return None


def _log_build_provenance() -> None:
    """Log which revision this scheduler process is running.

    Deployment provenance (2026-12-07): the image carries no ``.git``, so
    without a build-time stamp a long-lived scheduler keeps running an old
    revision invisibly. ``get_build_info`` resolves env -> ``BUILD_INFO.json``
    -> git checkout, and reports ``unknown`` rather than guessing.
    """
    info = get_build_info()
    logger.info("Build provenance: git_sha=%s source=%s", info["git_sha"], info["source"])


def _log_resolved_database_target() -> None:
    """Log which database the scheduler resolved, and whether it answers.

    The 2026-09-22 switch moved ``DATABASE_URL`` from Oracle to PostgreSQL while a
    long-lived scheduler kept the engine it had built at import time. Nothing ever
    logged the resolved target, so a scheduler pointing at the wrong database looked
    like a data-quality regression instead. One ``SELECT 1`` on startup makes that
    class of fault visible immediately.

    Deliberately non-fatal: the scheduler must still come up and resume once the
    database recovers, and availability alerting is owned by the Prometheus probe
    rather than the in-process incident ledger.
    """
    from sqlalchemy import create_engine, text
    from sqlalchemy.pool import NullPool

    from src.db.engine import DATABASE_URL, DB_SESSION_EXCEPTIONS

    url = _resolve_database_url()
    if url is None:
        return

    target = _masked_database_target(DATABASE_URL)
    logger.info("Resolved database target: %s", target)

    connect_args = (
        {"connect_timeout": DB_STARTUP_PROBE_TIMEOUT_SECONDS} if url.get_backend_name() == "postgresql" else {}
    )
    try:
        probe_engine = create_engine(url, connect_args=connect_args, poolclass=NullPool)
    except (*DB_SESSION_EXCEPTIONS, OSError) as exc:
        logger.exception(
            "Could not build a probe engine for %s (%s); jobs will fail until it is fixed",
            target,
            type(exc).__name__,
        )
        return

    try:
        with probe_engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except (*DB_SESSION_EXCEPTIONS, OSError) as exc:
        logger.exception(
            "Database target %s did not answer SELECT 1 (%s); jobs will fail until it recovers",
            target,
            type(exc).__name__,
        )
    else:
        logger.info("Database connectivity check passed")
    finally:
        probe_engine.dispose()


def main(argv: Sequence[str] | None = None) -> None:
    """Entry point for KBO scheduler."""
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if _dispatch_single_run(args):
        return
    _ensure_single_scheduler_instance()
    _log_build_provenance()
    _log_resolved_database_target()
    init_sentry()
    start_metrics_server(_env_int("PROMETHEUS_PORT", 8000))
    _start_scheduler(args)
