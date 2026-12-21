"""Maintenance, calculation, audit, and recovery jobs for KBO scheduler."""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from tenacity import retry, retry_if_not_exception_type, stop_after_attempt, wait_exponential

from src.cli.collection.crawl_retire import main as crawl_retire_main
from src.db.engine import SessionLocal, get_db_session
from src.notifications.alert_dto import AlertEvent, AlertSeverity, AlertSource
from src.scheduler.alerting import alert_failure, alert_success, alert_warning
from src.scheduler.config import (
    KST,
    SCHEDULER_JOB_EXCEPTIONS,
    _env_int,
    _scheduler_uses_sqlite_database,
)
from src.scheduler.jobs.live import _previous_day_kst
from src.scheduler.locks import (
    BACKUP_LOCK,
    MAINTENANCE_LOCK,
    _LockSkipped,
    _scheduler_job_lock,
    _with_db_fail_fast_guard,
    _with_lock_skip_guard,
)

logger = logging.getLogger("src.scheduler.jobs.maintenance")

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from sqlalchemy.orm import Session

    from src.services.crawl_dead_letter_stats import DlqStats

#: Runtime import: the sweep's empty result is constructed on the failure path,
#: not merely annotated, so this cannot live in the TYPE_CHECKING block above.
from src.services.orphan_run_sweeper import OrphanSweepResult

#: Tenacity must not retry a tier-lock skip.
#:
#: ``_scheduler_job_lock`` raises ``_LockSkipped`` to mean "another process holds
#: the lock; release it and let the scheduler come back on the next tick". The
#: retry wrapper sits *inside* ``_with_lock_skip_guard`` on every job that carries
#: both, so a default policy turns that cheap skip into three body attempts with
#: 120s and 240s of backoff, fires ``alert_failure`` for routine contention, and
#: consumes the exception before the guard outside it can log anything.
#:
#: Measured on 2026-10-04: three attempts per job, and a failure alert whose
#: incident write went to the same database that was contended.
_RETRY_EXCEPT_LOCK_SKIP = retry_if_not_exception_type(_LockSkipped)

# Write-intent gates required by build_rag_index._write_target_errors for the
# production Oracle RAG target. Scoped to this job only so manual CLI builds
# stay guarded by default.
_RAG_INCREMENTAL_WRITE_ENV = {
    "RAG_TARGET_ENV": "production",
    "RAG_INDEX_ALLOW_WRITE": "1",
    "RAG_INDEX_ALLOW_PRODUCTION_WRITE": "1",
}

#: Upper bound for the integrity recheck window. Each extra day re-runs the whole
#: check suite, so an unbounded window would let one job monopolise the database.
_INTEGRITY_RECHECK_LOOKBACK_MAX = 7
#: Upper bound on stale integrity incidents re-validated in a single run. The
#: list is sorted oldest-first, so a backlog drains across runs instead of
#: turning one job tick into hundreds of date replays.
_INTEGRITY_STALE_REVALIDATION_MAX = 200


def _rag_vector_backend_configured() -> bool:
    """Return whether the scheduled RAG job has a supported dense target.

    Reads the target resolution the build itself performs, rather than its own
    reading of the environment. The previous version asked two questions --
    "is ``DATABASE_URL`` Oracle?" and "is a vector URL set?" -- and a deployment
    that points a *separate sparse store* at ``RAG_INDEX_DB_URL`` satisfied
    neither while still being a legitimate configuration. That gap failed
    closed: the job skipped silently, and the operator saw a healthy scheduler
    and an index that stopped updating.

    Falling back to the operational database keeps a broken configuration visible.
    Failing closed would skip the job and replace its guard's own message with
    silence.
    """
    from src.cli.rag.build_rag_index import planned_rag_target_urls

    targets = planned_rag_target_urls()
    if not targets:
        return False
    from src.db.engine import DATABASE_URL

    return DATABASE_URL in targets


@_with_db_fail_fast_guard
@_with_lock_skip_guard
@retry(
    retry=_RETRY_EXCEPT_LOCK_SKIP,
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=120, max=600),
    retry_error_callback=alert_failure,
)
def crawl_retired_players_job(limit: int | None = None) -> None:
    """Monthly job: Crawl retired/inactive player statistics. Runs on 1st of month at 04:15 KST."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Monthly Retired Player Crawl ===")
        try:
            current_year = datetime.now(KST).year
            start_year = 1982
            end_year = current_year - 1

            logger.info("Crawling retired players from %d to %d (active_year=%d)", start_year, end_year, current_year)
            args = [
                "--start-year",
                str(start_year),
                "--end-year",
                str(end_year),
                "--active-year",
                str(current_year),
                "--concurrency",
                "2",
                "--delay",
                "2.0",
            ]
            if limit is not None:
                args.extend(["--limit", str(limit)])

            crawl_retire_main(args)

            logger.info("=== Monthly Retired Player Crawl Completed Successfully ===")
            alert_success("crawl_retired_players_job")

        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Retired player crawl attempt failed")
            raise


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def _crawl_team_info_history() -> None:
    """Weekly job: Refresh team info and team history data."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Team Info/History Refresh ===")
        try:
            from src.crawlers.team_history_crawler import TeamHistoryCrawler
            from src.crawlers.team_info_crawler import TeamInfoCrawler

            crawler_info = TeamInfoCrawler()
            data_info = asyncio.run(crawler_info.crawl(save=True))
            asyncio.run(crawler_info.save(data_info))

            crawler_hist = TeamHistoryCrawler()
            asyncio.run(crawler_hist.run(save=True))
            logger.info("=== Team Info/History Refresh Completed ===")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Team info/history refresh failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def weekly_sla_report_job() -> None:
    """Weekly SLA report job: computes past 7 days SLA and alerts. Runs Monday 06:00 KST."""
    from src.monitoring.sla_tracker import SlaTracker

    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Weekly SLA Report Generation ===")
        with SessionLocal() as session:
            tracker = SlaTracker(session)
            tracker.send_weekly_sla_report()
        logger.info("=== Weekly SLA Report Generation Completed ===")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def compute_standings_job() -> None:
    """Compute daily standings with home/away splits, recent 10, weekly trends."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Standings Computation ===")
        try:
            from src.services.standings_calculator import StandingsCalculator

            current_year = datetime.now(KST).year
            with get_db_session() as session:
                StandingsCalculator(session).calculate_year(current_year)
            logger.info("=== Standings Computation Completed ===")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Standings computation failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def aggregate_team_defense_job() -> None:
    """Aggregate daily team defense statistics. Runs daily at 00:45 KST.

    The daily pipeline already aggregates team defense right after it refreshes the
    player fielding/baserunning lines. This job stays as a safety net for days when
    that pipeline fails before reaching the step.

    ``ImportError`` is caught explicitly: this job previously imported
    ``src.aggregators.team_defense_aggregator``, a module that has never existed, and
    the resulting ``ModuleNotFoundError`` was outside ``SCHEDULER_JOB_EXCEPTIONS``, so
    it escaped the job's own handler every night instead of being reported as a job
    failure.
    """
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Team Defense Aggregation ===")
        try:
            from src.cli.pipelines.advanced_daily_steps import aggregate_team_defense_step

            current_year = datetime.now(KST).year
            asyncio.run(aggregate_team_defense_step(current_year))
            logger.info("=== Team Defense Aggregation Completed ===")
        except (*SCHEDULER_JOB_EXCEPTIONS, ImportError):
            logger.exception("Team defense aggregation failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def compute_rankings_job() -> None:
    """Compute daily player rankings across all categories. Runs daily at 04:00 KST."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Rankings Computation ===")
        try:
            from src.cli.calc.calculate_rankings import rebuild_rankings

            current_year = datetime.now(KST).year
            rebuild_rankings(current_year)
            logger.info("=== Rankings Computation Completed ===")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Rankings computation failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def auto_heal_games_job() -> None:
    """Auto-Healer: scan for stuck SCHEDULED/UNRESOLVED games and score sum mismatches."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Auto-Healer (Stuck & Inconsistent Games) ===")
        try:
            from src.cli.backfill.auto_healer import run_healer_async

            unresolved_count = asyncio.run(run_healer_async(dry_run=False))
            if unresolved_count == 0:
                logger.info("=== Auto-Healer Completed (0 unresolved) ===")
            else:
                logger.warning("=== Auto-Healer Completed with unresolved games (count=%d) ===", unresolved_count)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Auto-Healer job failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def heal_unverified_pbp_job() -> None:
    """PBP Healer: scan for unverified PBP games and re-crawl from KBO official site."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting PBP Auto-Healer ===")
        try:
            import os

            from src.cli.backfill.auto_healer import run_pbp_healer

            lookback = os.getenv("PBP_HEALER_LOOKBACK_DAYS", "3")
            exit_code = run_pbp_healer(["--lookback-days", lookback])
            if exit_code == 0:
                logger.info("=== PBP Auto-Healer Completed (no failures) ===")
            else:
                logger.warning("=== PBP Auto-Healer Completed with some failures (exit_code=%d) ===", exit_code)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("PBP Auto-Healer job failed")


def _integrity_recheck_lookback_days() -> int:
    """Return how many prior days the integrity job re-evaluates."""
    raw = os.getenv("INTEGRITY_RECHECK_LOOKBACK_DAYS", "2").strip()
    try:
        return max(0, min(int(raw), _INTEGRITY_RECHECK_LOOKBACK_MAX))
    except ValueError:
        return 2


def _integrity_target_dates() -> list[str]:
    """Return the previous KST day plus a bounded recheck window, newest first.

    Incident keys are date-scoped (``integrity:<check>:<YYYYMMDD>``) and the job
    only ever evaluated the previous day. A check that failed transiently -- for
    example when it ran before the 00:00 crawl landed, or against a briefly stale
    database -- therefore had no later chance to pass, so its incident stayed OPEN
    forever and the dashboard never cleared. Re-checking a short trailing window
    re-evaluates those keys so a genuine recovery resolves the incident by itself.

    Returns:
        Compact ``YYYYMMDD`` dates, newest first, always at least one entry.

    """
    from src.utils.date_helpers import parse_date_str_lenient

    # The window is anchored to the previous KST day, so that is also the
    # fallback: defaulting to KST today would re-check a day whose 00:00 crawl
    # has not landed yet and open a fresh incident against incomplete data.
    yesterday = (datetime.now(KST) - timedelta(days=1)).date()
    newest = parse_date_str_lenient(_previous_day_kst(), fallback=yesterday)
    lookback = _integrity_recheck_lookback_days()
    return [(newest - timedelta(days=offset)).strftime("%Y%m%d") for offset in range(lookback + 1)]


def _integrity_stale_revalidation_limit() -> int:
    """Return how many stale integrity incidents one run may re-validate."""
    raw = os.getenv("INTEGRITY_STALE_REVALIDATION_LIMIT", "20").strip()
    try:
        return max(0, min(int(raw), _INTEGRITY_STALE_REVALIDATION_MAX))
    except ValueError:
        return 20


def _stale_integrity_incident_dates(within: set[str], limit: int) -> list[tuple[str, str]]:
    """Return date-scoped integrity incidents the recent window never reaches.

    The job evaluates yesterday plus a bounded lookback, and incident keys are
    date-scoped. An incident opened for an older date therefore had no later
    chance to pass: once the window moved past it, the data could be repaired and
    the incident would still read OPEN (``20261005``/``06``/``07``, ``20260930``
    were all healthy rows still reported as failures).

    Only ``integrity:`` keys whose trailing segment is a date are returned, so a
    key this function cannot date is left alone rather than guessed at. Results
    are oldest-first so the date that has waited longest is re-validated next.

    Args:
        within: Dates the recent window already evaluates; those are skipped.
        limit: Maximum number of incidents to return.

    Returns:
        ``(incident_key, compact_date)`` pairs, oldest date first.

    """
    from src.constants import DATE_STR_LEN
    from src.notifications.incident import IncidentManager

    selected: list[tuple[str, str]] = []
    try:
        with SessionLocal() as session:
            for incident in IncidentManager(session).active_incidents():
                key = incident.incident_key
                if not key.startswith("integrity:"):
                    continue
                target_date = key.rsplit(":", 1)[-1]
                if len(target_date) != DATE_STR_LEN or not target_date.isdigit():
                    continue
                if target_date in within:
                    continue
                selected.append((key, target_date))
    except SCHEDULER_JOB_EXCEPTIONS:
        # Listing the backlog is an addition to the window check, not a
        # replacement for it. A read that fails here -- an unmigrated ledger, a
        # dropped connection -- must not cost the run its primary evaluation.
        logger.exception("Could not list stale integrity incidents; skipping re-validation")
        return []
    selected.sort(key=lambda item: item[1])
    return selected[:limit]


def _revalidate_stale_integrity_incidents(evaluated_dates: set[str], resolve_keys: list[str]) -> None:
    """Re-run the checks behind integrity incidents the recent window has passed.

    A passing check hands its key back as resolved; a failing one is left exactly
    as it is. Re-publishing a failure here would re-notify on a known backlog
    without adding information -- the incident is already OPEN and its state is
    unchanged.

    Args:
        evaluated_dates: Dates the recent window already covers.
        resolve_keys: Accumulator the caller passes to ``apply_incidents``.

    """
    from src.cli.reports.data_integrity_checker import run_integrity_checks

    stale = _stale_integrity_incident_dates(evaluated_dates, _integrity_stale_revalidation_limit())
    if not stale:
        return
    logger.info("=== Re-validating %d stale integrity incident(s) ===", len(stale))
    for target_date in sorted({date for _, date in stale}):
        try:
            report = run_integrity_checks(target_date)
        except SCHEDULER_JOB_EXCEPTIONS:
            # The state is unknown rather than healthy, so its incidents stay put.
            logger.exception("Stale integrity re-validation raised for %s; leaving its incidents", target_date)
            continue
        resolve_keys.extend(f"integrity:{result.name}:{target_date}" for result in report.results if result.passed)


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def data_integrity_check_job() -> None:
    """Run post-crawl data integrity validation (daily at 01:45 KST)."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Data Integrity Check ===")
        try:
            from src.cli.reports.data_integrity_checker import run_integrity_checks
            from src.notifications.bridge import apply_incidents

            events: list[AlertEvent] = []
            resolve_keys: list[str] = []
            evaluated_dates: set[str] = set()
            for target_date in _integrity_target_dates():
                evaluated_dates.add(target_date)
                try:
                    report = run_integrity_checks(target_date)
                except SCHEDULER_JOB_EXCEPTIONS:
                    # Isolate the fault: a date we could not evaluate must not block
                    # the rest of the window, and its incidents stay untouched because
                    # their state is unknown rather than healthy.
                    logger.exception("Data Integrity Check raised for %s; skipping its incidents", target_date)
                    continue
                for result in report.results:
                    key = f"integrity:{result.name}:{target_date}"
                    if result.passed:
                        resolve_keys.append(key)
                    else:
                        events.append(_integrity_alert_event(result, target_date, key))
                if report.failed_checks:
                    logger.warning(
                        "=== Data Integrity Check Failed for %s (%d/%d checks failed) ===",
                        target_date,
                        report.failed_checks,
                        report.total_checks,
                    )
                else:
                    logger.info(
                        "=== Data Integrity Check Passed for %s (%d checks) ===",
                        target_date,
                        report.total_checks,
                    )

            _revalidate_stale_integrity_incidents(evaluated_dates, resolve_keys)
            apply_incidents(events, resolve_keys=resolve_keys)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Data Integrity Check job failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def source_coverage_job() -> None:
    """Publish the blocked-source incident (daily at 02:10 KST).

    Runs after ``data_integrity_check`` so a day whose integrity problems were
    already explained does not also arrive as a source problem. The gap it
    reports is not a fault: a robots policy refusing a crawler is the layer
    working. What it reports is that the refusal has outlived any decision about
    it, which nothing in the ledger or the queue can say on its own.
    """
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        try:
            from src.cli.reports.source_coverage_incidents import build_source_coverage_incidents
            from src.notifications.bridge import apply_incidents
            from src.reporting.source_inventory import build_inventory

            inventory = build_inventory(session_factory=SessionLocal)
            events, resolve_keys = build_source_coverage_incidents(inventory)

            if not events and not resolve_keys:
                logger.info("=== Source Coverage: nothing blocked, nothing pending ===")
                return

            apply_incidents(events, resolve_keys=resolve_keys)
            for event in events:
                logger.warning("=== Source Coverage: %s ===", event.title)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Source coverage job failed")


def _integrity_alert_event(result: object, target_date: str, key: str) -> AlertEvent:
    """Build an alert event for one failed integrity check."""
    name = str(getattr(result, "name", "unknown"))
    message = str(getattr(result, "message", "integrity check failed"))
    return AlertEvent(
        source=AlertSource.INTEGRITY,
        component=name,
        severity=AlertSeverity.ERROR,
        title=f"데이터 무결성 검사 실패: {name}",
        message=message,
        incident_key=key,
        remediation=(f"python3 -m src.cli.data_integrity_checker --date {target_date}",),
        metadata={"target_date": target_date},
    )


def _rag_target_urls() -> tuple[str, ...]:
    """Return every database a scheduled RAG build would open, in a stable order.

    Resolved per call rather than at import: the target set comes from the
    environment, and an import-time snapshot would describe whatever the
    importing process saw rather than what the job would actually open. Sorted so
    the gate's memo key is stable across ticks -- a set built in
    environment-variable order would miss the memo whenever the ordering shifted,
    and re-probing on every tick is what the cooldown exists to prevent.
    """
    from src.cli.rag.build_rag_index import planned_rag_target_urls

    return tuple(sorted(planned_rag_target_urls()))


#: Sources the nightly sync never runs. ``staging_rag_chunks`` is an operator-run, cursor-based source:
#: it reads the whole canonical ``rag_chunks`` table into memory and has no table mapping, so the
#: presence filters cannot apply to it. Running it nightly lost the database connection and aborted
#: every source that came after it.
_NIGHTLY_EXCLUDED_SOURCES: frozenset[str] = frozenset({"staging_rag_chunks"})

#: Sources whose past is still being corrected, so ``--season <this year>`` would only re-read this
#: year and leave every earlier one untouched. ``awards`` and ``team_history`` are each one row per
#: (year, winner) or (year, club) that describe the whole history in one cursor; unlike games and
#: plays, an award or a franchise record from 1982 can still be fixed today. Measured 2026-11-04:
#: the crawler's `colspan` bug had dropped ~80 award rows across 1982-2021 and the nightly sync had
#: never revisited them, so 87 award chunks were missing from the index while the job reported
#: success. Both sources are small (564 and 385 rows), so reading them whole costs little.
_SEASONLESS_SOURCES: frozenset[str] = frozenset({"awards", "team_history"})


def rag_incremental_invocations(year: int) -> list[list[str]]:
    """Return the builder argument lists for one nightly RAG sync.

    Every source except PBP and the excluded ones runs as before. PBP runs on its own with the
    play-identity and content-hash filters. The canonical store holds no PBP rows for most plays, so
    without those filters every stored play would look missing and be embedded again.
    """
    from src.cli.rag.build_rag_index import rag_all_source_names, rag_source_table_names

    season = str(year)
    mapped = rag_source_table_names()
    others = [name for name in rag_all_source_names() if name != "pbp" and name not in _NIGHTLY_EXCLUDED_SOURCES]
    invocations = []
    for name in others:
        argv = ["--source", name]
        if name not in _SEASONLESS_SOURCES:
            argv += ["--season", season]
        argv.append("--skip-existing")
        if name in mapped:
            argv += ["--vector-presence", "--content-presence"]
        invocations.append(argv)
    invocations.append(
        [
            "--source",
            "pbp",
            "--season",
            season,
            "--skip-existing",
            "--vector-presence",
            "--content-presence",
            "--play-presence",
        ]
    )
    return invocations


def _run_rag_invocations(run: Callable[[list[str]], None], invocations: list[list[str]]) -> list[str]:
    """Run each builder invocation, keep going after a failure, and return the failed sources.

    One source failing must not stop the ones after it: PBP runs last, and an earlier failure used
    to leave it unrun without any alert.
    """
    failed: list[str] = []
    for argv in invocations:
        source = argv[argv.index("--source") + 1] if "--source" in argv else "?"
        try:
            run(argv)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("RAG incremental sync failed for source %s; continuing with the next source", source)
            failed.append(source)
    return failed


@_with_db_fail_fast_guard(urls=_rag_target_urls)
@_with_lock_skip_guard
def sync_rag_incremental_job() -> None:
    """RAG Vector DB Incremental Sync Job: sync latest season data into the Oracle RAG index."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        if not _rag_vector_backend_configured():
            logger.warning("=== RAG Vector DB Incremental Sync skipped: vector backend is not configured ===")
            return
        logger.info("=== Starting RAG Vector DB Incremental Sync ===")
        try:
            from src.cli.rag.build_rag_index import main as build_rag_index_main

            previous_env = {key: os.environ.get(key) for key in _RAG_INCREMENTAL_WRITE_ENV}
            os.environ.update(_RAG_INCREMENTAL_WRITE_ENV)
            try:
                current_year = datetime.now(KST).year
                failed_sources = _run_rag_invocations(build_rag_index_main, rag_incremental_invocations(current_year))
            finally:
                for key, value in previous_env.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value
            if failed_sources:
                logger.error(
                    "=== RAG Vector DB Incremental Sync finished with failures: %s ===", ", ".join(failed_sources)
                )
                alert_warning(
                    "sync_rag_incremental",
                    "RAG 인덱스 빌드 일부 실패: " + ", ".join(failed_sources) + " — 스케줄러 로그를 확인하세요",
                )
                return
            logger.info("=== RAG Vector DB Incremental Sync Completed Successfully ===")
            # Clears ``scheduler:sync_rag_incremental:warning`` from an earlier
            # failed run. Without it the failure incident outlives the failure.
            alert_success("sync_rag_incremental", "RAG 인덱스 증분 빌드 성공")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("RAG Vector DB Incremental Sync job failed")
            alert_warning("sync_rag_incremental", "RAG 인덱스 빌드 실패 — 스케줄러 로그를 확인하세요")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def sparse_terms_catchup_job() -> None:
    """Sparse postings catch-up for chunks published after the last build (daily 02:40 KST)."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Sparse Terms Catch-up ===")
        try:
            from src.cli.rag.build_oracle_sparse_index import main as sparse_main

            previous_env = {key: os.environ.get(key) for key in _RAG_INCREMENTAL_WRITE_ENV}
            os.environ.update(_RAG_INCREMENTAL_WRITE_ENV)
            try:
                exit_code = sparse_main(["--apply", "--catch-up", "--batch-size", "40", "--json"])
            finally:
                for key, value in previous_env.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value
            if exit_code == 0:
                logger.info("=== Sparse Terms Catch-up Completed Successfully ===")
            else:
                logger.warning("=== Sparse Terms Catch-up Failed (exit %s) ===", exit_code)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Sparse terms catch-up job failed")


@_with_lock_skip_guard
def backup_db_job() -> None:
    """Weekly SQLite Backup & Integrity Check Job (Sunday 03:00 KST).

    Lock isolation (2026-12-07): only the ``VACUUM INTO`` snapshot phase
    runs under ``MAINTENANCE_LOCK`` — it is the only phase that touches the
    source DB. ``quick_check`` + gzip + promotion run on the staging
    snapshot outside the maintenance lock, serialized by ``BACKUP_LOCK``
    so a second backup can never race a promotion. Measured on a 1.3 GB
    DB copy: snapshot 1.9s of a 13.6s total, i.e. ~86% of the old lock
    hold was movable work the tier never needed to serialize.
    """
    logger.info("=== Starting Weekly SQLite Backup & Integrity Check ===")
    if not _scheduler_uses_sqlite_database():
        # PostgreSQL operational deployment: this job backs up only the local
        # SQLite file, which shares no resource with PostgreSQL maintenance,
        # retention, or DLQ jobs -- so no tier lock is taken at all and the
        # monolithic run_backup path runs lock-free.
        try:
            from scripts.maintenance.backup_db import run_backup

            result = run_backup()
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Weekly SQLite Backup job failed")
            return
        if result:
            logger.info("=== Weekly SQLite Backup Completed: %s ===", result)
        else:
            logger.warning("=== Weekly SQLite Backup Failed ===")
        return
    try:
        from scripts.maintenance.backup_db import (
            create_backup_snapshot,
            discard_backup_snapshot,
            finish_backup_snapshot,
        )

        # Sequential, not nested: _scheduler_job_lock also takes the SQLite
        # writer lock, and ProcessLock is not re-entrant for the holding
        # thread, so nesting would self-skip on SQLite deployments.
        with _scheduler_job_lock(MAINTENANCE_LOCK, job_id="backup_db_weekly"):
            snapshot = create_backup_snapshot()
        if snapshot is None:
            logger.warning("=== Weekly SQLite Backup Failed (snapshot) ===")
            return
        try:
            with _scheduler_job_lock(BACKUP_LOCK, job_id="backup_db_weekly"):
                result = finish_backup_snapshot(snapshot)
        except _LockSkipped:
            discard_backup_snapshot(snapshot)
            raise
        if result:
            logger.info("=== Weekly SQLite Backup Completed: %s ===", result)
        else:
            logger.warning("=== Weekly SQLite Backup Failed ===")
    except SCHEDULER_JOB_EXCEPTIONS:
        logger.exception("Weekly SQLite Backup job failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def persist_homerun_factors(session: Session, year: int) -> int:
    """Calculate HR park factors and persist them to stadiums.

    Args:
        session: Session.
        year: Season year.

    Returns:
        Updated row count.

    """
    from src.aggregators.park_factor_calculator import ParkFactorCalculator
    from src.constants import VENUE_TO_STADIUM_ID
    from src.repositories.stadium_repository import StadiumRepository

    stadium_repo = StadiumRepository(session)
    calc = ParkFactorCalculator(session)
    updated = 0
    for row in calc.calculate_homerun(year):
        venue = str(row.get("stadium", ""))
        stadium_id = next(
            (sid for label, sid in VENUE_TO_STADIUM_ID.items() if label in venue),
            None,
        )
        if stadium_id is None:
            logger.warning("[ParkFactor] Unmapped venue %r, skipped", venue)
            continue
        if stadium_repo.update_park_factor(stadium_id, float(row["park_factor"])):
            updated += 1
    return updated


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def compute_park_factor_job() -> None:
    """Compute park factor for all stadiums (Sunday 05:30 KST).

    Gated like its neighbours. The job holds `MAINTENANCE_LOCK` and commits, so a
    database outage would otherwise spend the tier's time budget connecting --
    the 2026-10-03 shape, where maintenance jobs starved each other for about 150
    seconds apiece. It went unnoticed because the gate census covered one tier and
    only names ending in `_job`, so this job was never examined.
    """
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Park Factor Computation ===")
        try:
            from src.aggregators.park_factor_calculator import ParkFactorCalculator

            current_year = datetime.now(KST).year
            with SessionLocal() as session:
                calc = ParkFactorCalculator(session)
                results = calc.calculate(current_year)
                logger.info("Park Factor computed for %d stadiums", len(results))
                updated = persist_homerun_factors(session, current_year)
                if updated is None:
                    # The inner gate returns None when the database is unreachable,
                    # though its annotation promises an int. Committing anyway would
                    # be an empty transaction and the log line would raise inside the
                    # logging handler -- printing a traceback to stderr and losing the
                    # message, so the skip read as an unrelated fault.
                    logger.info("HR Park Factor not persisted: database unreachable")
                    return
                session.commit()
                logger.info("HR Park Factor persisted for %d stadiums", updated)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Park Factor computation failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def verify_stadiums_places_job() -> None:
    """Verify stadiums/places master data (Sunday 05:45 KST)."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Stadiums/Places Verification ===")
        try:
            from scripts.verify_stadiums_places import run as verify_run

            code = verify_run()
            if code != 0:
                alert_warning("verify_stadiums_places", "Stadiums/places drift check failed")
            else:
                # The warning above opens an incident that stays open forever
                # unless something closes it, so the healthy branch has to say
                # so too. `tests/scheduler/test_alert_recovery_pairing.py`
                # enforces this pairing.
                alert_success("verify_stadiums_places", "Stadiums/places verification passed")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Stadiums/places verification failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def recalc_milestones_and_rag_job() -> None:
    """Recalculate player milestones and index RAG knowledge chunks."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Milestone Recalculation and RAG Indexing ===")
        try:
            from src.cli.calc.recalc_milestones import main as recalc_main
            from src.cli.rag.index_rag_knowledge import main as index_main

            recalc_main([])
            index_main([])
            logger.info("=== Milestone Recalculation and RAG Indexing Completed ===")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Milestone recalculation and RAG indexing failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def crawl_fan_culture_job() -> None:
    """Fan culture data job: crawl cheer songs, chants, and rivalries from Namuwiki."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("[FanCulture] Starting fan culture data crawl")
        try:
            from src.crawlers.fan_culture_crawler import FanCultureCrawler

            asyncio.run(FanCultureCrawler().run(save=True))
            logger.info("[FanCulture] Fan culture data crawl completed")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Fan culture job failed")


@_with_lock_skip_guard
def cleanup_stale_data_job() -> None:
    """Clean up stale temp files, expired manifests, empty logs, and old backups."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Stale Data Cleanup Job ===")
        try:
            from scripts.maintenance.cleanup_data import archive_data

            results = archive_data()
            total_cleaned = sum(len(v) for v in results.values())
            logger.info("=== Stale Data Cleanup Completed (%d files cleaned) ===", total_cleaned)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Stale data cleanup job failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def notification_retention_job() -> None:
    """Weekly prune of delivery audit rows and recovered incidents (Sunday 03:45 KST)."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Notification Retention Job ===")
        try:
            from src.notifications.retention import (
                prune_delivery_history,
                prune_incident_history,
            )

            now = datetime.now(UTC).replace(tzinfo=None)
            delivery_days = _env_int("NOTIFICATION_DELIVERY_RETENTION_DAYS", 90)
            incident_days = _env_int("NOTIFICATION_INCIDENT_RETENTION_DAYS", 30)
            with SessionLocal() as session:
                deliveries = prune_delivery_history(session, before=now - timedelta(days=delivery_days))
                incidents = prune_incident_history(session, before=now - timedelta(days=incident_days))
                session.commit()
            logger.info(
                "=== Notification Retention Completed (deliveries=%d > %dd, incidents=%d > %dd) ===",
                deliveries,
                delivery_days,
                incidents,
                incident_days,
            )
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Notification retention job failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def rag_query_log_retention_job() -> None:
    """Weekly prune of the L3 query ledger (Sunday 03:50 KST).

    No alert is sent: this follows ``notification_retention_job``. A prune
    failure is logged, and the ledger is best-effort by design -- turning it
    into a notification would make observation noisier than the thing observed.
    """
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting RAG Query Log Retention Job ===")
        try:
            from src.services.rag_query_log import DEFAULT_RETENTION_DAYS, prune_rag_query_events

            days = _env_int("RAG_QUERY_LOG_RETENTION_DAYS", DEFAULT_RETENTION_DAYS)
            now = datetime.now(UTC).replace(tzinfo=None)
            with SessionLocal() as session:
                deleted = prune_rag_query_events(session, before=now - timedelta(days=days))
                session.commit()
            logger.info("=== RAG Query Log Retention Completed (%d rows > %dd) ===", deleted, days)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("RAG query log retention job failed")


def trim_scheduler_logs_job() -> None:
    """Trim scheduler log files to prevent unbounded growth (weekly)."""
    logger.info("=== Starting Scheduler Log Trim ===")
    try:
        from pathlib import Path

        from scripts.maintenance.trim_scheduler_log import DEFAULT_ARCHIVE_DIR, trim_log

        log_path = Path("logs/scheduler.launchd.err.log")
        if log_path.exists():
            # The archive is the only record of what a trim discarded -- losing it
            # made the 2026-09 reliability investigation unreconstructable.
            result = trim_log(log_path, keep_bytes=16 * 1024 * 1024, archive_dir=DEFAULT_ARCHIVE_DIR)
            logger.info("=== Scheduler Log Trim Completed: %s ===", result)
        else:
            logger.info("=== No scheduler log file to trim ===")
    except SCHEDULER_JOB_EXCEPTIONS:
        logger.exception("Scheduler log trim job failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def rag_identity_drift_job() -> None:
    """Daily RAG identity drift detection: census legacy vs natural keys, alert on unsafe drift."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting RAG Identity Drift Detection ===")
        try:
            import json
            import os
            import subprocess
            import sys

            env = os.environ.copy()
            env.update(
                {
                    "RAG_INDEX_ALLOW_WRITE": "1",
                    "RAG_INDEX_ALLOW_PRODUCTION_WRITE": "1",
                }
            )

            # Run census with fail-on-unsafe
            result = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "src.cli.kbo",
                    "rag",
                    "census",
                    "--dry-run",
                    "--json",
                    "--fail-on-unsafe",
                ],
                capture_output=True,
                text=True,
                env=env,
                timeout=1800,
                check=False,
            )

            if result.returncode != 0:
                census_data = json.loads(result.stdout) if result.stdout else {}
                unsafe_count = census_data.get("unsafe_entry_count", "unknown")
                logger.warning("RAG identity drift detected: %s unsafe entries (legacy rekey needed)", unsafe_count)
                from src.notifications.bridge import apply_incidents

                apply_incidents(
                    [
                        AlertEvent(
                            source=AlertSource.RAG,
                            component="identity",
                            severity=AlertSeverity.WARNING,
                            title="RAG identity drift 감지",
                            message=f"{unsafe_count}건의 unsafe identity entry (legacy rekey 필요)",
                            incident_key="rag:identity",
                            remediation=("python3 -m src.cli.kbo rag census --fail-on-unsafe",),
                            metadata={"unsafe_entry_count": unsafe_count},
                        ),
                    ],
                )
            else:
                logger.info("RAG identity drift check passed: no unsafe entries")
                from src.notifications.bridge import apply_incidents

                apply_incidents([], resolve_keys=["rag:identity"])

        except Exception:
            logger.exception("RAG identity drift detection failed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def schema_drift_check_job() -> None:
    """Daily schema drift detection: alert when ORM metadata and the live DB diverge."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Schema Drift Check ===")
        try:
            from src.db.drift_detector import SchemaDriftDetector
            from src.db.engine import Engine
            from src.notifications.bridge import apply_incidents

            report = SchemaDriftDetector(Engine).detect_drift()
            if report.drift_count == 0:
                logger.info("=== Schema Drift Check Passed (0 drifts, %d tables) ===", report.total_tables_checked)
                apply_incidents([], resolve_keys=["drift:schema"])
                return

            severity = _drift_alert_severity(report.drifts)
            counts: dict[str, int] = {}
            for drift in report.drifts:
                key = drift.drift_type.value
                counts[key] = counts.get(key, 0) + 1
            summary = ", ".join(f"{name}={count}" for name, count in sorted(counts.items()))
            logger.warning(
                "=== Schema Drift Detected: %d drift(s) across %d tables (%s) ===",
                report.drift_count,
                report.total_tables_checked,
                summary,
            )
            apply_incidents(
                [
                    AlertEvent(
                        source=AlertSource.DRIFT,
                        component="schema",
                        severity=severity,
                        title=f"스키마 드리프트 {report.drift_count}건 감지",
                        message=summary or "schema drift detected",
                        incident_key="drift:schema",
                        remediation=tuple(report.generated_ddl[:5]),
                        metadata={"drift_count": report.drift_count, "dialect": report.dialect},
                    ),
                ],
            )
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Schema drift check failed")


def _drift_alert_severity(drifts: Sequence[object]) -> AlertSeverity:
    """Map the worst ``DriftSeverity`` onto an alert severity.

    ``Sequence`` rather than ``list``: this only reads its input, and the read-only
    contract is covariant, so a concrete ``list[SchemaDriftItem]`` is accepted. ``list``
    is invariant and would reject it, even though every element is an ``object``.
    """
    from src.db.drift_dto import DriftSeverity

    severities = {getattr(drift, "severity", DriftSeverity.LOW) for drift in drifts}
    if DriftSeverity.HIGH in severities:
        return AlertSeverity.ERROR
    if DriftSeverity.MEDIUM in severities:
        return AlertSeverity.WARNING
    return AlertSeverity.INFO


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def relay_state_cleanup_job() -> None:
    """Weekly relay source state audit job.

    Runs Sunday 03:15 KST to audit relay source states.
    All remediation actions run in dry-run mode (observation only, no writes).
    Uses --sample-size 10000 for performance on large databases.
    """
    from scripts.maintenance.fix_relay_state import (
        audit_relay_source_states,
        fix_source_mismatch,
        fix_unclassified_events,
        fix_unknown_sources,
        print_summary,
        remove_redundant_sources,
    )

    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Relay State Cleanup ===")
        try:
            summary = audit_relay_source_states(sample_size=10000)
            print_summary(summary)

            logger.info("Audited %d games, found %d issues", summary.total_games, len(summary.issues))

            if summary.unknown_source_games > 0:
                result = fix_unknown_sources(dry_run=True, sample_size=10000)
                logger.info("fix_unknown_sources: %s", result)

            if summary.source_mismatch_games > 0:
                result = fix_source_mismatch(dry_run=True, sample_size=10000)
                logger.info("fix_source_mismatch: %s", result)

            if summary.redundant_source_games > 0:
                result = remove_redundant_sources(dry_run=True, sample_size=10000)
                logger.info("remove_redundant_sources: %s", result)

            if summary.unclassified_event_games > 0:
                result = fix_unclassified_events(dry_run=True)
                logger.info("fix_unclassified_events: %s", result)

            alert_success("relay_state_cleanup", "Relay state cleanup completed")
            logger.info("=== Relay State Cleanup Completed ===")

        except Exception:
            logger.exception("Relay state cleanup failed")
            alert_warning("relay_state_cleanup", "Relay state cleanup failed")


def _refresh_dlq_metrics() -> DlqStats | None:
    """Refresh DLQ state gauges and return the reading, or None if it failed.

    The reading is returned rather than discarded because it is the only input to
    the ``dlq:`` state incidents. Deriving them from a *failed* read would be the
    exact conflation this separates: a queue that could not be read is not a
    healthy queue, and reporting it as one -- by resolving the incidents of
    conditions that were never checked -- would clear real alerts on a sweep that
    observed nothing.

    Metrics remain a side channel: a failure is logged and reported as None, never
    raised, so it cannot break the recovery work this tick also does.
    """
    try:
        from src.services.crawl_dead_letter_stats import publish_dlq_state_metrics

        return publish_dlq_state_metrics()
    except Exception:
        logger.exception("Failed to refresh DLQ metrics")
        return None


@_with_db_fail_fast_guard
@_with_lock_skip_guard
@retry(
    retry=_RETRY_EXCEPT_LOCK_SKIP,
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=120, max=600),
    retry_error_callback=alert_failure,
)
def crawl_dead_letter_recovery_job() -> None:
    """Recover dead letters stranded in ``retrying`` after a crash.

    Also sweeps ordinary crawl runs stranded in ``running``. Sharing the tick is
    deliberate: both are "a process died mid-write" recovery, and a separate
    30-minute job would add a second `MAINTENANCE_LOCK` competitor for the same
    window rather than any new coverage. The two do not overlap -- stranded
    replays belong to the dead letter path below, which can act on them, and the
    sweeper skips those rows explicitly.

    The alerts here answer only "did this check work". The queue's own condition
    is reported separately under the ``dlq:`` namespace, because keying it on the
    job name meant one noisy check overwrote whatever the queue was trying to say
    -- and an exhausted letter, which only an operator can clear, was reported as
    a warning that the next healthy tick would resolve.
    """
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Dead Letter Recovery ===")
        try:
            from src.services.crawl_dead_letter_recovery import recover_stuck_retrying

            results = recover_stuck_retrying()
            _apply_dlq_state_incidents(_refresh_dlq_metrics())
            orphans = _sweep_orphaned_runs()
            if not results:
                logger.info("=== Dead Letter Recovery: nothing stuck (orphans: %s) ===", orphans.summary())
                alert_success("crawl_dead_letter_recovery", f"nothing stuck; orphan sweep {orphans.summary()}")
                return

            counts: dict[str, int] = {}
            for result in results:
                counts[result.action] = counts.get(result.action, 0) + 1
            summary = ", ".join(f"{action}={count}" for action, count in sorted(counts.items()))
            logger.info("=== Dead Letter Recovery processed %d (%s) ===", len(results), summary)

            if counts.get("exhausted") or counts.get("finalized_interrupted") or counts.get("failed"):
                alert_warning("crawl_dead_letter_recovery", f"DLQ recovery: {summary}")
                return

            # The warning above is conditional, so it has to be cleared on the
            # runs where the condition is absent -- otherwise a single bad sweep
            # leaves an OPEN incident that only a hand-written resolve could
            # close, and the runbook's recovery path does not apply to it.
            alert_success("crawl_dead_letter_recovery", summary)

        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Dead letter recovery failed")
            raise


def _apply_dlq_state_incidents(stats: DlqStats | None) -> None:
    """Publish the queue's condition under ``dlq:``, separate from the job's own.

    A ``None`` reading means the queue could not be read. Nothing is derived from
    it: the conditions were never evaluated, so resolving their incidents would
    report a recovery that did not happen, and leaving them open would be
    equally wrong. The sweep heartbeat metrics are what make this state
    distinguishable from a healthy queue -- see
    ``kbo_crawl_dlq_last_successful_sweep_timestamp``.
    """
    if stats is None:
        logger.warning("Skipping DLQ state incidents: the queue could not be read")
        return

    from src.services.crawl_dead_letter_stats import stale_retry_seconds
    from src.services.dlq_incidents import apply_dlq_incidents

    events = apply_dlq_incidents(stats, stale_retry_threshold=stale_retry_seconds())
    if events:
        logger.warning(
            "=== DLQ state incidents opened: %s ===",
            ", ".join(sorted(event.incident_key for event in events)),
        )


def _sweep_orphaned_runs() -> OrphanSweepResult:
    """Close crawl runs stranded in ``running``, isolating a failed sweep.

    Reported through the same alert as the dead letter recovery rather than its
    own: both describe one tick of crash recovery, and an operator reading
    `crawl_dead_letter_recovery` should not have to know that a stranded `game`
    run is also cleaned up there.

    A sweep that raises is swallowed after logging, because the dead letter work
    in the same tick has already succeeded and should not be reported as failed
    on the strength of a housekeeping problem.
    """
    try:
        from src.services.orphan_run_sweeper import sweep_orphaned_runs

        result = sweep_orphaned_runs()
    except SCHEDULER_JOB_EXCEPTIONS:
        logger.exception("Orphan run sweep failed; dead letter recovery is unaffected")
        return OrphanSweepResult(finalized=0, skipped_replays=0, failed=0, stale_threshold_seconds=0)

    if result.finalized:
        logger.warning("=== Orphan Run Sweep closed %d stranded run(s) (%s) ===", result.finalized, result.summary())
    return result


@_with_db_fail_fast_guard
@_with_lock_skip_guard
@retry(
    retry=_RETRY_EXCEPT_LOCK_SKIP,
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=120, max=600),
    retry_error_callback=alert_failure,
)
def crawl_dead_letter_retry_job() -> None:
    """Retry due ``pending`` dead letters through their replay handlers."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Dead Letter Retry ===")
        try:
            from src.services.crawl_dead_letter_worker import retry_due_dead_letters

            batch_limit = max(1, _env_int("DLQ_RETRY_BATCH_SIZE", 5))
            logger.info("Dead letter retry batch limit: %d", batch_limit)
            summary = retry_due_dead_letters(limit=batch_limit)
            _refresh_dlq_metrics()
            if summary.attempted == 0:
                logger.info("=== Dead Letter Retry: nothing due ===")
                alert_success("crawl_dead_letter_retry", "nothing due")
                return

            logger.info("=== Dead Letter Retry processed: %s ===", summary.to_dict())
            if summary.exhausted or summary.errored:
                alert_warning("crawl_dead_letter_retry", f"DLQ retry: {summary.to_dict()}")
                return

            # Same asymmetry as the recovery job: the warning is conditional and
            # nothing else owns ``scheduler:crawl_dead_letter_retry:warning``, so
            # a run that finds nothing wrong is the run that has to clear it.
            alert_success("crawl_dead_letter_retry", str(summary.to_dict()))

        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Dead letter retry failed")
            raise


SNAPSHOT_DRIFT_INCIDENT_KEY = "drift:snapshot"


def _warn_when_drift_is_unmeasurable(summary: object) -> None:
    """Say so when the check ran but had nothing to compare against.

    ``ok`` is true when nothing drifted and nothing failed, which is also what a
    check with no baselines reports: ``validate_snapshot`` cannot judge a re-parse
    against a record count that was never stored, so it reports ``unknown_baseline``
    and moves on. Measured 2026-11-01: **0 of the most recent 100 snapshots carried
    a baseline**, so every run for as long as that has been true has been reporting
    a clean gate for a drift it was not measuring.

    This is a warning and not an incident on purpose. The incident key belongs to
    real drift, and a condition no run can clear is the kind of alert this repository
    has already learned to stop reading -- ``rag_coverage_sentinel`` needed
    ``--require-recent`` for exactly this reason. The fix for this one is in the
    crawlers (they now record ``capture_metadata['parsed_records']``), not in an
    operator's hands, so it is reported where a maintainer will see it and nowhere
    else.

    Args:
        summary: The ``SnapshotDriftSummary`` the run just produced.

    """
    total = getattr(summary, "total", 0)
    with_baseline = getattr(summary, "with_baseline", 0)
    if not total or with_baseline:
        return
    logger.warning(
        "Snapshot drift is unmeasurable: %d of %d sampled snapshots carry no "
        "parsed_records baseline, so a clean result means nothing was compared. "
        "The crawlers that capture these sources must record "
        "capture_metadata['parsed_records'] alongside parse_status.",
        getattr(summary, "unknown_baseline", 0),
        total,
    )


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def snapshot_drift_check_job() -> None:
    """Daily snapshot drift check: re-parse stored artifacts and alert on count drift."""
    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Snapshot Drift Check ===")
        try:
            from src.notifications.bridge import apply_incidents
            from src.services.snapshot_replay import summarize_snapshot_drift, validate_recent_snapshots

            limit = _env_int("SNAPSHOT_DRIFT_SAMPLE_LIMIT", 100)
            drift_max = _env_int("SNAPSHOT_DRIFT_MAX", 0)
            fail_max = _env_int("SNAPSHOT_DRIFT_FAIL_MAX", 5)
            summary = summarize_snapshot_drift(
                validate_recent_snapshots(limit=limit),
                drift_max=drift_max,
                fail_max=fail_max,
            )
            logger.info("=== Snapshot Drift Summary: %s ===", summary.to_dict())
            _warn_when_drift_is_unmeasurable(summary)

            if summary.ok:
                apply_incidents([], resolve_keys=[SNAPSHOT_DRIFT_INCIDENT_KEY])
                return

            severity = AlertSeverity.ERROR if summary.drifted > drift_max else AlertSeverity.WARNING
            remediation = tuple(
                f"kbo snapshot validate --snapshot-id {sid}" for sid in summary.drifted_ids[:5]
            ) + tuple(f"kbo snapshot replay --snapshot-id {sid}" for sid in summary.failed_ids[:5])
            apply_incidents(
                [
                    AlertEvent(
                        source=AlertSource.DRIFT,
                        component="snapshot",
                        severity=severity,
                        title=f"스냅샷 파서 드리프트 {summary.drifted}건 / 실패 {summary.failed}건",
                        message=str(summary.to_dict()),
                        incident_key=SNAPSHOT_DRIFT_INCIDENT_KEY,
                        remediation=remediation,
                        metadata={
                            "total": summary.total,
                            "drifted": summary.drifted,
                            "failed": summary.failed,
                            "with_baseline": summary.with_baseline,
                            "drifted_ids": list(summary.drifted_ids),
                            "failed_ids": list(summary.failed_ids),
                        },
                    ),
                ],
            )
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Snapshot drift check failed")
