"""Daily batch and backfill jobs for KBO scheduler - with enhanced task dependencies."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable

from src.cli.pipelines.daily_preview_batch import run_preview_batch
from src.cli.pipelines.run_daily_update import execute_cli as run_daily_update_main
from src.cli.pipelines.run_daily_update import format_stability_alert_summary
from src.config.historical_backfill_policy import (
    HistoricalBackfillPolicy,
    load_historical_backfill_policy,
)
from src.crawlers.sweep_outcome import CrawlSweepOutcome, SweepSummary, summarize_sweep
from src.db.engine import SessionLocal
from src.models.crawl_execution import RUN_STATUS_FAILED, RUN_STATUS_SUCCESS
from src.notifications.alert_dto import AlertEvent, AlertSeverity, AlertSource
from src.scheduler.alerting import alert_success, alert_warning
from src.scheduler.config import (
    KST,
    PROJECT_ROOT,
    SCHEDULER_JOB_EXCEPTIONS,
    _env_enabled,
    _env_float,
    _env_int,
    milestone_crawl_enabled,
)
from src.scheduler.jobs.live import _previous_day_kst
from src.scheduler.locks import (
    DAILY_LOCK,
    MAINTENANCE_LOCK,
    _LockSkipped,
    _scheduler_job_lock,
    _with_db_fail_fast_guard,
    _with_lock_skip_guard,
)

logger = logging.getLogger("src.scheduler.jobs.daily")

P1P2_RUN_MARKER = PROJECT_ROOT / "data" / "last_runs" / "p1p2_data.json"
COMPACT_DATE_LEN = 8
MIN_REAL_PLAYER_ID = 10000


class JobStatus(Enum):
    """Job execution status for dependency tracking."""

    SUCCESS = "success"
    WARNING = "warning"
    FAILURE = "failure"
    SKIPPED = "skipped"
    RUNNING = "running"


#: Statuses that let dependent jobs proceed. WARNING is included because it marks
#: a job that *ran to completion* and only reported a data-quality concern; blocking
#: downstream work on that would convert a quality problem into an outage.
DEPENDENCY_PASSING_STATUSES = frozenset({JobStatus.SUCCESS, JobStatus.WARNING})


def _today_kst_iso() -> str:
    """Return today's KST date as ISO text, the execution-day stamp for dependency evidence."""
    return datetime.now(KST).date().isoformat()


@dataclass
class JobResult:
    """Result of a job execution with dependency tracking."""

    job_name: str
    status: JobStatus
    message: str = ""
    details: dict[str, Any] = field(default_factory=dict)
    dependencies: list[str] = field(default_factory=list)
    #: KST calendar date the status was recorded on. Dependency evidence from a
    #: previous execution day must not satisfy today's dependents: a long-lived
    #: scheduler keeps yesterday's SUCCESS in memory, and the upstream job being
    #: skipped before it registers (DB fail-fast guard) would otherwise let
    #: downstream work proceed on evidence that today's run never happened.
    run_date: str = field(default_factory=_today_kst_iso)


# Global job state for tracking dependencies
_JOB_REGISTRY: dict[str, JobResult] = {}

# Disk backup of the registry so a scheduler restart between the 00:00 daily
# job and its downstream jobs does not wipe today's dependency evidence.
_JOB_REGISTRY_FILE = PROJECT_ROOT / "data" / "last_runs" / "job_registry.json"


def _job_registry_file() -> Path:
    """Return the registry snapshot path, honoring the test override."""
    env_path = os.environ.get("JOB_REGISTRY_FILE")
    return Path(env_path) if env_path else _JOB_REGISTRY_FILE


def _persist_job_registry() -> None:
    """Snapshot today's registry to disk for restart recovery."""
    try:
        payload = {"date": datetime.now(KST).date().isoformat(), "jobs": get_job_status_summary()}
        target = _job_registry_file()
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    except OSError, ValueError, TypeError:
        logger.exception("Failed to persist job registry")


def _load_job_registry() -> None:
    """Restore today's registry snapshot after a scheduler restart."""
    try:
        payload = json.loads(_job_registry_file().read_text(encoding="utf-8"))
    except OSError, ValueError:
        return
    if not isinstance(payload, dict) or payload.get("date") != datetime.now(KST).date().isoformat():
        return
    jobs = payload.get("jobs")
    if not isinstance(jobs, dict):
        return
    for name, raw_entry in jobs.items():
        if not isinstance(raw_entry, dict):
            continue
        try:
            status = JobStatus(raw_entry.get("status", JobStatus.SKIPPED.value))
        except ValueError:
            continue
        message = str(raw_entry.get("message", ""))
        if status == JobStatus.RUNNING:
            status = JobStatus.SKIPPED
            message = "Interrupted by scheduler restart"
        details = raw_entry.get("details")
        # Snapshots predating run_date fall back to the payload date, which the
        # loader has already verified is today.
        run_date = raw_entry.get("run_date") or payload.get("date", "")
        _JOB_REGISTRY[str(name)] = JobResult(
            job_name=str(name),
            status=status,
            message=message,
            details=details if isinstance(details, dict) else {},
            dependencies=[str(dep) for dep in raw_entry.get("dependencies", []) if isinstance(dep, str)],
            run_date=str(run_date),
        )


def _register_job(job_name: str, dependencies: list[str] | None = None) -> None:
    """Register a job in the dependency registry."""
    _JOB_REGISTRY[job_name] = JobResult(
        job_name=job_name, status=JobStatus.RUNNING, dependencies=dependencies or [], run_date=_today_kst_iso()
    )
    _persist_job_registry()


def _update_job_status(job_name: str, status: JobStatus, message: str = "", details: dict | None = None) -> None:
    """Update job status in registry."""
    if job_name in _JOB_REGISTRY:
        _JOB_REGISTRY[job_name].status = status
        _JOB_REGISTRY[job_name].message = message
        if details:
            _JOB_REGISTRY[job_name].details = details
        _persist_job_registry()


def _can_run_job(job_name: str) -> tuple[bool, str]:
    """Check if a job can run based on its dependencies."""
    if job_name not in _JOB_REGISTRY:
        return True, ""

    job = _JOB_REGISTRY[job_name]
    today = _today_kst_iso()
    for dep in job.dependencies:
        if dep not in _JOB_REGISTRY:
            return False, f"Dependency {dep} not registered"
        dep_result = _JOB_REGISTRY[dep]
        # Evidence recorded on a previous execution day does not satisfy today's
        # dependents. The in-memory registry survives midnight in a long-lived
        # process, so without this check yesterday's SUCCESS would let today's
        # downstream jobs run even when today's upstream never started (for
        # example when the DB fail-fast guard skipped it before registration).
        if dep_result.run_date and dep_result.run_date != today:
            return False, f"Dependency {dep} completed on {dep_result.run_date}, not today ({today})"
        dep_status = dep_result.status
        if dep_status not in DEPENDENCY_PASSING_STATUSES:
            return False, f"Dependency {dep} has status {dep_status.value}"
    return True, ""


def _run_legacy_daily_update(
    target_date: str,
    run_main: Callable[..., object],
    fmt_fn: Callable[[object], str | None],
    alert_succ: Callable[[str, str], None],
    alert_warn: Callable[[str, str], None],
) -> None:
    """Fallback runner executing procedural daily update."""
    args = ["--date", target_date, "--seed-tomorrow-preview"]

    if _env_enabled("DAILY_SKIP_SEASON_STATS", "0"):
        logger.info("Skipping season stat crawl for daily update (DAILY_SKIP_SEASON_STATS=1)")
        args.append("--skip-season-stats")

    if _env_enabled("DAILY_AUTO_REMEDIATION", "0"):
        logger.info("Auto-remediation enabled for daily update (DAILY_AUTO_REMEDIATION=1)")
        args.append("--fix")
    else:
        logger.info("Auto-remediation disabled (DAILY_AUTO_REMEDIATION=0)")

    update_result = run_main(args, acquire_lock=False)
    if update_result is None:
        alert_warn("crawl_daily_games", f"target_date={target_date} skipped: lock contention")
        return

    summary = fmt_fn(update_result) or ""
    has_step_issues = False
    if isinstance(update_result, dict):
        failed_steps = update_result.get("failed_steps") or []
        blocked_steps = update_result.get("blocked_steps") or []
        partial_steps = update_result.get("partial_steps") or []
        has_step_issues = bool(failed_steps or blocked_steps or partial_steps)

    if has_step_issues:
        logger.warning("=== Daily Games Crawl Completed With Step Issues: %s ===", summary)
        alert_warn("crawl_daily_games", summary)
    else:
        logger.info("=== Daily Games Crawl Completed Successfully ===")
        alert_succ("crawl_daily_games", summary)

    if isinstance(update_result, dict):
        stability = update_result.get("stability", {})
        detail = stability.get("detail", {}) if isinstance(stability, dict) else {}
        detail_recovery = stability.get("detail_recovery", {}) if isinstance(stability, dict) else {}
        detail_counts = detail.get("failure_counts", {}) if isinstance(detail, dict) else {}
        repeated_failures = detail_recovery.get("escalation_game_ids") if isinstance(detail_recovery, dict) else []
        total_failures = sum(detail_counts.values()) if isinstance(detail_counts, dict) else 0
        if not has_step_issues and (repeated_failures or total_failures > 0):
            alert_warn("crawl_daily_games", fmt_fn(update_result) or "")


def _failed_stage_ids(report: object) -> set[str]:
    """Return the stage ids that finished in the FAILED state.

    Deliberately undecorated. This is a pure projection over `report.stage_results`:
    no lock, no I/O, nothing to retry. The lock-skip guard and the 30-300s
    exponential retry that used to wrap it were actively harmful -- the guard
    returns `None` on `_LockSkipped`, which turned the caller's
    `_failed_stage_ids(report) - {"quality_gate"}` into `None - set`, and the
    retry turned a programmer error in this loop into a 5-minute wait plus a
    `scheduler:_failed_stage_ids:failed` incident that looks like an outage.
    Retry and alerting belong on the job that calls it, not on the helper.
    """
    from src.orchestration.dto import StageExecutionStatus

    failed: set[str] = set()
    for stage in getattr(report, "stage_results", []) or []:
        if getattr(stage, "status", None) == StageExecutionStatus.FAILED:
            failed.add(str(getattr(stage, "stage_id", "")))
    return failed


def _publish_quality_incident(report: object) -> None:
    """Open or recover the ``quality:daily`` incident from the DAG quality stage.

    A missing stage is deliberately a no-op -- opening an incident needs
    something to describe, and inventing one would file a data-quality fault
    nobody measured. It used to be a *silent* no-op, which is how an incident
    can sit stale for days: the DAG records only that some other stage failed,
    ``quality:daily`` keeps its last severity and last count, and nothing in the
    log says the quality verdict was never refreshed.

    So the no-op stays a no-op and becomes visible instead. ``execute_workflow``
    appends a result for **every** registered stage -- skipped ones become
    ``SKIPPED`` rather than disappearing (``master.py``) -- so on the daily_sync
    workflow this branch is an anomaly, not a routine outcome, and the stage
    list is logged to make the shape of the run reconstructable.
    """
    from src.notifications.bridge import apply_incidents

    stages = getattr(report, "stage_results", []) or []
    stage = next((s for s in stages if getattr(s, "stage_id", "") == "quality_gate"), None)
    if stage is None:
        logger.warning(
            "Quality incident not published: daily_sync reported no quality_gate stage "
            "(stages=%s). quality:daily keeps its previous state unchanged.",
            [str(getattr(s, "stage_id", "?")) for s in stages],
        )
        return

    key = "quality:daily"
    quality_report = (getattr(stage, "artifacts", None) or {}).get("quality_report")
    if quality_report is None:
        # No report means two different things. A SKIPPED stage never ran --
        # something upstream failed and the gate was passed over -- while a
        # FAILED one ran and could not produce a verdict. Reporting both as
        # "the quality gate failed" sends an operator to inspect a gate that is
        # healthy, and hides the stage that actually broke.
        detail = str(getattr(stage, "error_message", None) or "quality gate produced no report")
        skipped = str(getattr(getattr(stage, "status", None), "value", "") or "") == "SKIPPED"
        apply_incidents(
            [
                AlertEvent(
                    source=AlertSource.QUALITY,
                    component="daily",
                    severity=AlertSeverity.ERROR,
                    title="데이터 품질 게이트가 실행되지 않음" if skipped else "데이터 품질 게이트 실행 실패",
                    message=(f"상류 단계가 실패해 품질 게이트가 실행되지 않았다 ({detail})" if skipped else detail),
                    incident_key=key,
                ),
            ],
        )
        return

    status = str(getattr(quality_report, "overall_status", "FAIL"))
    if status == "PASS":
        # A passing run says nothing about whether the comparison ever ran. On a
        # clean database that is the only thing left in the report, and resolving
        # the incident here would leave "never measured" looking identical to
        # "measured and found nothing wrong" -- so the comparison stays off
        # forever because nobody was told to turn it on.
        hints = tuple(getattr(quality_report, "remediation_hints", []) or ())
        pack = _regression_pack(quality_report)
        if pack is not None and not getattr(pack, "baseline_available", False) and hints:
            apply_incidents(
                [
                    AlertEvent(
                        source=AlertSource.QUALITY,
                        component="daily",
                        severity=AlertSeverity.WARNING,
                        title="데이터 품질 게이트 기준선 미기록",
                        message=f"{status} 이지만 PA 기준선이 없어 신규 손상을 구분할 수 없음",
                        incident_key=key,
                        remediation=hints,
                        metadata={"overall_status": status, "baseline_available": False},
                    ),
                ],
            )
            return
        apply_incidents([], resolve_keys=[key])
        return

    score = getattr(quality_report, "quality_score", "?")
    hints = tuple(getattr(quality_report, "remediation_hints", []) or ())
    severity = AlertSeverity.WARNING if status == "WARN" else AlertSeverity.ERROR
    apply_incidents(
        [
            AlertEvent(
                source=AlertSource.QUALITY,
                component="daily",
                severity=severity,
                title=f"데이터 품질 게이트 {status}",
                message=f"quality score {score}/100{_damage_breakdown(quality_report)}",
                incident_key=key,
                remediation=hints,
                metadata={
                    "overall_status": status,
                    "quality_score": score,
                    **_damage_metadata(quality_report),
                },
            ),
        ],
    )


def _regression_pack(quality_report: object) -> object | None:
    """Return the pack summary, or None when the run did not include it."""
    return getattr(quality_report, "regression_pack", None)


def _damage_breakdown(quality_report: object) -> str:
    """Phrase the score with what is new beside what is known.

    A score alone cannot say whether the gate is sitting on an old backlog or
    losing ground, and these season violations cannot be repaired from here --
    the source is blocked and the rows behind them are absent. The counts are the
    only part of this report that changes when a crawler starts losing data
    again, so the message carries them.

    Returns an empty string when no baseline was available, because there is
    nothing to compare against and a breakdown would imply there were.
    """
    pack = _regression_pack(quality_report)
    if pack is None or not getattr(pack, "baseline_available", False):
        return ""
    parts = [
        f"신규 {getattr(pack, 'new_violation_count', 0)}",
        f"백로그 {getattr(pack, 'baseline_violation_count', 0)}",
    ]
    unrecoverable = getattr(pack, "newly_unrecoverable_count", 0)
    if unrecoverable:
        parts.append(f"복구불가 {unrecoverable}")
    return f" ({' / '.join(parts)})"


def _damage_metadata(quality_report: object) -> dict[str, int | bool | None]:
    """Return the same figures for the incident ledger, or nothing without a baseline."""
    pack = _regression_pack(quality_report)
    if pack is None or not getattr(pack, "baseline_available", False):
        return {}
    return {
        "baseline_available": True,
        "new_violation_count": getattr(pack, "new_violation_count", 0),
        "baseline_violation_count": getattr(pack, "baseline_violation_count", 0),
        "newly_unrecoverable_count": getattr(pack, "newly_unrecoverable_count", 0),
    }


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def crawl_daily_games() -> None:
    """Daily job: Run unified daily update entrypoint with dependency tracking.

    Runs at 00:00 KST daily to collect previous KST day's schedule+details.
    No retry wrapper: the body catches ``SCHEDULER_JOB_EXCEPTIONS`` to record a
    run marker and a terminal ``JobStatus`` per attempt, so an exception never
    escapes to tenacity and the declared backoff would be unreachable. The next
    cron tick is the retry.
    """
    _register_job("crawl_daily_games", dependencies=[])

    mod = sys.modules.get("scripts.scheduler") or sys.modules.get("src.scheduler")
    daily_lock = getattr(mod, "DAILY_LOCK", DAILY_LOCK) if mod else DAILY_LOCK
    prev_day_fn = getattr(mod, "_previous_day_kst", _previous_day_kst) if mod else _previous_day_kst
    run_main = getattr(mod, "run_daily_update_main", run_daily_update_main) if mod else run_daily_update_main
    fmt_fn = (
        getattr(mod, "format_stability_alert_summary", format_stability_alert_summary)
        if mod
        else format_stability_alert_summary
    )
    alert_succ = getattr(mod, "alert_success", alert_success) if mod else alert_success
    alert_warn = getattr(mod, "alert_warning", alert_warning) if mod else alert_warning

    can_run, reason = _can_run_job("crawl_daily_games")
    if not can_run:
        _update_job_status("crawl_daily_games", JobStatus.SKIPPED, f"Skipped due to dependency: {reason}")
        logger.warning("Skipping crawl_daily_games: %s", reason)
        return

    with _scheduler_job_lock(daily_lock):
        logger.info("=== Starting Daily Games Crawl ===")

        try:
            target_date = prev_day_fn()
            logger.info("Running daily sync pipeline for target_date=%s", target_date)

            if _env_enabled("DAILY_USE_DAG_ORCHESTRATOR", "1"):
                from src.orchestration.master import MasterWorkflowOrchestrator

                orch = MasterWorkflowOrchestrator.build_daily_sync_workflow()
                ctx = {
                    "date": target_date,
                    "skip_season_stats": _env_enabled("DAILY_SKIP_SEASON_STATS", "0"),
                    "auto_remediation": _env_enabled("DAILY_AUTO_REMEDIATION", "0"),
                    "run_main": run_main,
                }
                report = orch.execute_workflow(f"daily_sync_{target_date}", context=ctx)
                logger.info(
                    "=== Master DAG Daily Sync Completed: %s (%d/%d stages) ===",
                    report.overall_status,
                    report.completed_stages,
                    report.total_stages,
                )

                _publish_quality_incident(report)

                if report.overall_status == "SUCCESS":
                    msg = f"Daily DAG Sync completed ({report.completed_stages}/{report.total_stages} stages)"
                    alert_succ("crawl_daily_games", msg)
                    _update_job_status("crawl_daily_games", JobStatus.SUCCESS, msg)
                elif report.overall_status == "PARTIAL_FAILURE":
                    other_failures = _failed_stage_ids(report) - {"quality_gate"}
                    if other_failures:
                        msg = (
                            f"Daily DAG Sync partial failure "
                            f"({report.failed_stages} failed, {report.skipped_stages} skipped)"
                        )
                        alert_warn("crawl_daily_games", msg)
                        _update_job_status("crawl_daily_games", JobStatus.FAILURE, msg)
                    else:
                        # Data quality is its own incident (``quality:daily`` is
                        # published above), and the remediation command rides on it.
                        # Recording FAILURE here would make ``_can_run_job`` skip
                        # every dependent job, turning one stale aggregate table
                        # into a pipeline-wide outage -- as it did when
                        # ``team_season_*`` froze in July and prod went unwritten for
                        # a week. The pipeline completed; only the gate is unhappy.
                        msg = "Daily DAG Sync quality gate warning (incident-tracked)"
                        _update_job_status("crawl_daily_games", JobStatus.WARNING, msg)
                else:
                    err_msg = f"Master DAG Daily Sync failed: {report.overall_status}"
                    _update_job_status("crawl_daily_games", JobStatus.FAILURE, err_msg)
                    raise RuntimeError(err_msg)
                return

            _run_legacy_daily_update(target_date, run_main, fmt_fn, alert_succ, alert_warn)
            _update_job_status("crawl_daily_games", JobStatus.SUCCESS, "Legacy daily update completed")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Daily games crawl attempt failed")
            _update_job_status("crawl_daily_games", JobStatus.FAILURE, "Exception during execution")
            raise


def _compact_date(d: object) -> str:
    if hasattr(d, "strftime"):
        return d.strftime("%Y%m%d")
    s = str(d).replace("-", "")
    if " " in s:
        s = s.split(" ")[0]
    return s[:8]


def _to_compact_date(value: str) -> str:
    if isinstance(value, str) and len(value) == COMPACT_DATE_LEN and value.isdigit():
        return value
    msg = f"invalid compact date value: {value!r}"
    raise ValueError(msg)


def _from_compact_date(value: str) -> date:
    return datetime.strptime(_to_compact_date(value), "%Y%m%d").replace(tzinfo=KST).date()


#: Oldest season the backfill loop may treat as a recoverable collection gap.
#:
#: Measured 2026-10-12 across all 8,237 answer-set games of 1982~2000: zero rows
#: in ``game_inning_scores``, ``game_lineups``, ``game_batting_stats`` and
#: ``game_pitching_stats``. Re-crawling cannot fill them, and treating them as a
#: gap produced the non-converging sweep: each ``run_daily_update`` dropped the
#: row out of the query by rewriting ``game_status``, so the loop reported
#: progress while recovering nothing.
SOURCE_LIMITED_SEASON_FLOOR = 2001


def _find_detail_gaps(session: object, start_date: date) -> list[str]:
    """Find dates with COMPLETED/DRAW games missing batting or pitching stats.

    Dates before ``SOURCE_LIMITED_SEASON_FLOOR`` are excluded: those seasons
    published no boxscore bodies, so the query cannot converge on them and each
    pass "resolved" them by rewriting ``game_status`` rather than by collecting.

    Args:
        session: DB Session.
        start_date: Earliest date to consider.

    Returns:
        Compact dates with recoverable detail gaps.

    """
    from sqlalchemy import text as sa_text

    rows = (
        session.execute(  # type: ignore[attr-defined]
            sa_text("""
            SELECT DISTINCT g.game_date
            FROM game g
            LEFT JOIN game_batting_stats b ON g.game_id = b.game_id
            LEFT JOIN game_pitching_stats p ON g.game_id = p.game_id
            WHERE g.game_date >= :start
              AND g.game_date >= :season_floor
              AND g.game_status IN ('COMPLETED', 'DRAW')
              AND (b.game_id IS NULL OR p.game_id IS NULL)
            ORDER BY g.game_date
        """),
            {"start": start_date, "season_floor": date(SOURCE_LIMITED_SEASON_FLOOR, 1, 1)},
        )
        .scalars()
        .all()
    )
    return [_compact_date(d) for d in rows]


def _find_pbp_gaps(session: object, start_date: date) -> list[str]:
    """Find dates with COMPLETED/DRAW games missing game_play_by_play."""
    from sqlalchemy import text as sa_text

    rows = (
        session.execute(  # type: ignore[attr-defined]
            sa_text("""
            SELECT DISTINCT g.game_date
            FROM game g
            LEFT JOIN game_play_by_play p ON g.game_id = p.game_id
            WHERE g.game_date >= :start
              AND g.game_date >= :season_floor
              AND g.game_status IN ('COMPLETED', 'DRAW')
              AND p.game_id IS NULL
            ORDER BY g.game_date
        """),
            {"start": start_date, "season_floor": date(SOURCE_LIMITED_SEASON_FLOOR, 1, 1)},
        )
        .scalars()
        .all()
    )
    return [_compact_date(d) for d in rows]


def _find_preview_gaps(session: object, start_date: date) -> list[str]:
    """Find dates with SCHEDULED games missing pregame preview data."""
    from sqlalchemy import text as sa_text

    rows = (
        session.execute(  # type: ignore[attr-defined]
            sa_text("""
            SELECT DISTINCT g.game_date
            FROM game g
            LEFT JOIN game_summary s ON s.game_id = g.game_id AND s.summary_type = '프리뷰'
            WHERE g.game_date >= :start
              AND UPPER(g.game_status) = 'SCHEDULED'
              AND s.game_id IS NULL
            ORDER BY g.game_date
        """),
            {"start": start_date},
        )
        .scalars()
        .all()
    )
    return [_compact_date(d) for d in rows]


def _find_player_profile_gaps(session: object) -> list[int]:
    """Find player IDs missing photo_url (excludes pseudo/not-found status)."""
    from sqlalchemy import or_

    from src.models.player import PlayerBasic

    rows = (
        session.query(PlayerBasic.player_id)  # type: ignore[attr-defined]
        .filter(
            PlayerBasic.photo_url.is_(None),
            PlayerBasic.player_id >= MIN_REAL_PLAYER_ID,
            or_(PlayerBasic.status.is_(None), ~PlayerBasic.status.in_(["NOT_FOUND", "PSEUDO"])),
        )
        .all()
    )
    return [row.player_id for row in rows]


def _get_session_local() -> Callable[[], Any]:
    from src.db import engine

    return getattr(engine, "SessionLocal", SessionLocal)


def _get_run_daily_update() -> Callable[..., object]:
    mod = sys.modules.get("scripts.scheduler")
    if mod and hasattr(mod, "run_daily_update_main"):
        return mod.run_daily_update_main
    return run_daily_update_main


def _get_run_preview_batch() -> Callable[[str], Any]:
    mod = sys.modules.get("scripts.scheduler")
    if mod and hasattr(mod, "run_preview_batch"):
        return mod.run_preview_batch
    return run_preview_batch


def _dispatch_find_detail_gaps(session: object, start_date: date) -> list[str]:
    mod = sys.modules.get("scripts.scheduler")
    if mod and hasattr(mod, "_find_detail_gaps"):
        return mod._find_detail_gaps(session, start_date)  # noqa: SLF001
    return _find_detail_gaps(session, start_date)


def _dispatch_find_pbp_gaps(session: object, start_date: date) -> list[str]:
    mod = sys.modules.get("scripts.scheduler")
    if mod and hasattr(mod, "_find_pbp_gaps"):
        return mod._find_pbp_gaps(session, start_date)  # noqa: SLF001
    return _find_pbp_gaps(session, start_date)


def _dispatch_find_preview_gaps(session: object, start_date: date) -> list[str]:
    mod = sys.modules.get("scripts.scheduler")
    if mod and hasattr(mod, "_find_preview_gaps"):
        return mod._find_preview_gaps(session, start_date)  # noqa: SLF001
    return _find_preview_gaps(session, start_date)


def _dispatch_find_player_profile_gaps(session: object) -> list[int]:
    mod = sys.modules.get("scripts.scheduler")
    if mod and hasattr(mod, "_find_player_profile_gaps"):
        return mod._find_player_profile_gaps(session)  # noqa: SLF001
    return _find_player_profile_gaps(session)


def _merge_window_and_approved(
    scanned: list[str],
    extra_dates: list[date],
) -> list[str]:
    """Merge scanned dates with the approved historical ones.

    Args:
        scanned: Dates the gap query returned inside the window.
        extra_dates: Approved dates outside the window.

    Returns:
        Compact dates to process, oldest first and without duplicates.

    """
    merged = set(scanned)
    merged.update(value.strftime("%Y%m%d") for value in extra_dates)
    return sorted(merged)


def _backfill_phase_detail(
    start: date,
    backfilled: list[str],
    *,
    extra_dates: list[date] | None = None,
) -> list[str]:
    """Run ``run_daily_update`` for every date with a recoverable detail gap."""
    session_factory = _get_session_local()
    with session_factory() as session:
        detail_dates = _merge_window_and_approved(
            _dispatch_find_detail_gaps(session, start),
            extra_dates or [],
        )
    run_update = _get_run_daily_update()
    for date_compact in detail_dates:
        logger.warning("Phase 1 — Detail backfill needed for %s", date_compact)
        try:
            run_update(["--date", date_compact])
            with session_factory() as verify_session:
                if date_compact not in _dispatch_find_detail_gaps(verify_session, _from_compact_date(date_compact)):
                    backfilled.append(f"detail:{date_compact}")
                    logger.info("Phase 1 — Detail backfill completed for %s", date_compact)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Phase 1 — Detail backfill failed for %s", date_compact)
    return detail_dates


def _backfill_phase_pbp(
    start: date,
    detail_dates: list[str],
    backfilled: list[str],
    *,
    extra_dates: list[date] | None = None,
) -> None:
    """Re-run relay/PBP collection for dates still missing either dataset."""
    session_factory = _get_session_local()
    with session_factory() as session:
        scanned = _dispatch_find_pbp_gaps(session, start)
    all_dates = _merge_window_and_approved(
        sorted(set(detail_dates) | set(scanned)),
        extra_dates or [],
    )
    run_update = _get_run_daily_update()
    for date_compact in all_dates:
        with session_factory() as verify_session:
            verify_date = _from_compact_date(date_compact)
            detail_still_missing = date_compact in _dispatch_find_detail_gaps(verify_session, verify_date)
            pbp_still_missing = date_compact in _dispatch_find_pbp_gaps(verify_session, verify_date)
        if not (detail_still_missing or pbp_still_missing):
            continue
        logger.warning("Phase 2 — PBP/relay backfill needed for %s", date_compact)
        try:
            run_update(["--date", date_compact])
            backfilled.append(f"pbp:{date_compact}")
            logger.info("Phase 2 — PBP/relay backfill completed for %s", date_compact)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Phase 2 — PBP/relay backfill failed for %s", date_compact)


def _backfill_phase_preview(start: date, backfilled: list[str]) -> None:
    session_factory = _get_session_local()
    with session_factory() as session:
        preview_dates = _dispatch_find_preview_gaps(session, start)
    run_preview = _get_run_preview_batch()
    for date_compact in preview_dates:
        logger.warning("Phase 3 — Preview backfill needed for %s", date_compact)
        try:
            asyncio.run(run_preview(date_compact))
            backfilled.append(f"preview:{date_compact}")
            logger.info("Phase 3 — Preview backfill completed for %s", date_compact)
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Phase 3 — Preview backfill failed for %s", date_compact)


def _backfill_phase_profiles(backfilled: list[str]) -> None:
    session_factory = _get_session_local()
    with session_factory() as session:
        profile_gap_ids = _dispatch_find_player_profile_gaps(session)
    if not profile_gap_ids:
        return
    batch_size = max(0, _env_int("PROFILE_BACKFILL_BATCH_SIZE", 50))
    batch = profile_gap_ids[:batch_size]
    logger.warning(
        "Phase 4 — Profile backfill: %s players need profiles (processing %s)", len(profile_gap_ids), len(batch)
    )
    if not batch:
        return
    try:
        from scripts.backfill_player_profiles import backfill as backfill_player_profiles_fn

        asyncio.run(
            backfill_player_profiles_fn(
                limit=len(batch), delay=_env_float("PROFILE_BACKFILL_DELAY", 2.0), ids=[str(i) for i in batch]
            )
        )
        backfilled.append(f"profiles:{len(batch)}")
        logger.info("Phase 4 — Profile backfill completed for %s players", len(batch))
    except SCHEDULER_JOB_EXCEPTIONS:
        logger.exception("Phase 4 — Profile backfill failed")


def _approved_historical_dates(policy: HistoricalBackfillPolicy) -> tuple[list[date], str | None]:
    """Return the approved historical dates one run may consume.

    Args:
        policy: Committed historical backfill policy.

    Returns:
        The dates and, when the per-run cap bit, why.

    """
    approved = sorted(policy.approved_dates)
    allowed, cap_reason = policy.approve_for_run(approved)
    return [_from_compact_date(value) for value in allowed], cap_reason


def backfill_missed_daily_crawls(lookback_days: int = 14) -> list[str]:
    """Execute multi-phase backfill for missed details, PBP, preview, and player profiles.

    The lookback window covers the current season only. Dates older than the
    policy's grace window are processed when, and only when, they appear in the
    committed approval list, and never more than the list's per-run cap. The
    default therefore reaches today's games and nothing before the last two
    seasons.

    Args:
        lookback_days: Window ending today that is scanned automatically.

    Returns:
        The backfill markers produced by each phase.

    """
    # Deliberately no dependency on crawl_daily_games: this is the recovery
    # path for runs that dependency is supposed to have produced. Gating it on
    # today's daily SUCCESS blocked startup recovery in exactly the missed-day
    # scenario it exists for (scheduler down at midnight -> restart next
    # morning -> no same-day evidence -> backfill refused). Each phase finds
    # its gaps from the database itself, so a missing daily run degrades to
    # "nothing to fill for those dates", never to invented data.
    _register_job("backfill_missed_daily_crawls", dependencies=[])

    policy = load_historical_backfill_policy()
    today = datetime.now(KST).date()
    window_start = today - timedelta(days=lookback_days)
    window_start = max(window_start, date(policy.season_floor(today), 1, 1))
    approved_dates, cap_reason = _approved_historical_dates(policy)
    if cap_reason:
        logger.warning("Historical backfill capped: %s", cap_reason)
    if approved_dates:
        logger.info("Historical backfill approved for %d date(s)", len(approved_dates))
    backfilled: list[str] = []

    _register_job("backfill_phase_detail", dependencies=["crawl_daily_games"])
    detail_dates = _backfill_phase_detail(window_start, backfilled, extra_dates=approved_dates)

    _register_job("backfill_phase_pbp", dependencies=["backfill_phase_detail"])
    _backfill_phase_pbp(window_start, detail_dates, backfilled, extra_dates=approved_dates)

    _register_job("backfill_phase_preview", dependencies=["backfill_phase_pbp"])
    _backfill_phase_preview(window_start, backfilled)

    _register_job("backfill_phase_profiles", dependencies=["backfill_phase_preview"])
    _backfill_phase_profiles(backfilled)

    _update_job_status("backfill_missed_daily_crawls", JobStatus.SUCCESS, f"Backfilled: {backfilled}")
    return backfilled


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def crawl_phase1_extra_job() -> None:
    """Phase 1: Supplementary crawlers (broadcast, MVP, injury, foreign players, manager changes)."""
    _register_job("crawl_phase1_extra_job", dependencies=["crawl_daily_games"])

    can_run, reason = _can_run_job("crawl_phase1_extra_job")
    if not can_run:
        _update_job_status("crawl_phase1_extra_job", JobStatus.SKIPPED, f"Skipped: {reason}")
        logger.warning("Skipping crawl_phase1_extra_job: %s", reason)
        return

    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Phase 1 Extra Crawlers ===")
        try:
            from src.cli.collection.crawl_phase1_extra import run_all_crawlers as _run_all_crawlers

            asyncio.run(_run_all_crawlers(save=True))
            logger.info("=== Phase 1 Extra Crawlers Completed Successfully ===")
            _update_job_status("crawl_phase1_extra_job", JobStatus.SUCCESS, "Completed")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Phase 1 extra crawlers failed")
            _update_job_status("crawl_phase1_extra_job", JobStatus.FAILURE, "Exception")


def _write_p1p2_run_marker(status: str, collection: dict[str, Any] | None = None) -> None:
    """Record the last P1/P2 job run so the lock-health check can verify it ran today.

    ``status`` is the execution state (``ok``/``skipped``/``error``) that
    ``scripts/check_p1p2_lock_health.py`` reads, and it keeps meaning only that:
    a fatal error in the job itself. ``collection`` is the separate data state.
    One job can execute cleanly and collect nothing, and a marker that collapsed
    the two would have to either hide the clean execution or invent a lock
    problem out of a data one.

    Args:
        status: Execution state for the lock-health check.
        collection: Optional sweep report from :func:`SweepSummary.as_dict`.

    """
    try:
        P1P2_RUN_MARKER.parent.mkdir(parents=True, exist_ok=True)
        payload: dict[str, Any] = {"ts": datetime.now(KST).isoformat(), "status": status}
        if collection is not None:
            payload["collection"] = collection
        P1P2_RUN_MARKER.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    except OSError:
        logger.exception("Failed to write P1/P2 run marker")


def _run_p1p2_child(name: str, runner: Callable[[list[str] | None], CrawlSweepOutcome | None]) -> CrawlSweepOutcome:
    """Run one P1/P2 child in-process and describe what it did.

    A child that raises is recorded rather than propagated. Every child writes
    its own ledger row and dead letter before it raises, so letting the
    exception out would abandon the children that had not run yet -- losing
    their collection for the day -- while the failure it carries is already
    written down. The sweep reports it through its own status instead, which is
    also what keeps a second attempt from re-crawling every team and adding a
    duplicate dead letter for a failure this run already recorded.

    Args:
        name: The child's short name, as the sweep reports it.
        runner: The child's CLI entrypoint.

    Returns:
        The child's outcome; a raising or silent child becomes a failed one.

    """
    logger.info("Running %s crawler...", name)
    try:
        outcome = runner(["--save"])
    except SCHEDULER_JOB_EXCEPTIONS as exc:
        logger.exception("P1/P2 child crawler %s raised", name)
        return CrawlSweepOutcome.launch_failure(crawler=name, error=exc)
    if outcome is None:
        logger.warning("P1/P2 child %s returned no outcome", name)
        return CrawlSweepOutcome.unreported(crawler=name)
    return outcome


def _report_p1p2_sweep(summary: SweepSummary) -> None:
    """Project a finished sweep onto the tracker, the marker and the incident ledger.

    The three channels answer different questions, and none can stand in for
    another: the tracker says whether the job executed, the marker records that
    next to what was collected, and the incident is what an operator is actually
    told about.

    Args:
        summary: The sweep's aggregated child outcomes.

    """
    detail = summary.describe()
    collection = summary.as_dict()
    if summary.status == RUN_STATUS_SUCCESS:
        logger.info("=== P1/P2 Data Crawlers Completed Successfully ===")
        alert_success("crawl_p1p2_data_job", detail)
        _write_p1p2_run_marker("ok", collection)
        _update_job_status("crawl_p1p2_data_job", JobStatus.SUCCESS, "Completed", details=collection)
    elif summary.status == RUN_STATUS_FAILED:
        logger.error("=== P1/P2 Data Crawlers Collected Nothing: %s ===", detail)
        alert_warning("crawl_p1p2_data_job", f"every crawler failed: {detail}")
        _write_p1p2_run_marker("ok", collection)
        _update_job_status(
            "crawl_p1p2_data_job",
            JobStatus.FAILURE,
            f"Every crawler failed: {detail}",
            details=collection,
        )
    else:
        logger.warning("=== P1/P2 Data Crawlers Finished Partially: %s ===", detail)
        alert_warning("crawl_p1p2_data_job", f"partial sweep: {detail}")
        _write_p1p2_run_marker("ok", collection)
        _update_job_status("crawl_p1p2_data_job", JobStatus.WARNING, f"Partial sweep: {detail}", details=collection)


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def crawl_p1p2_data_job() -> None:
    """P1/P2 Crawlers: seat sections, parking, stadium food.

    Each child is aggregated rather than judged by whether it raised. The three
    entrypoints returned ``None`` until 2026-10-19, so a sweep in which every
    team failed and one in which everything was stored were the same event, and
    the job alerted success for both while ``seat`` lost all teams to
    ``FETCH_HTTP_ERROR``. The children now return their outcome, and this job
    reports what the sweep collected separately from the fact that it ran.
    """
    _register_job("crawl_p1p2_data_job", dependencies=["crawl_daily_games"])

    can_run, reason = _can_run_job("crawl_p1p2_data_job")
    if not can_run:
        _update_job_status("crawl_p1p2_data_job", JobStatus.SKIPPED, f"Skipped: {reason}")
        logger.warning("Skipping crawl_p1p2_data_job: %s", reason)
        _write_p1p2_run_marker("skipped")
        return

    with _scheduler_job_lock(DAILY_LOCK):
        logger.info("=== Starting P1/P2 Data Crawlers ===")
        try:
            from src.cli.collection.crawl_parking import main as parking_main
            from src.cli.collection.crawl_seat_sections import main as seat_main
            from src.cli.collection.crawl_stadium_food import main as food_main
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("P1/P2 data crawlers could not be loaded")
            _write_p1p2_run_marker("error")
            _update_job_status("crawl_p1p2_data_job", JobStatus.FAILURE, "Import failure")
            return

        outcomes = [
            _run_p1p2_child(name, runner)
            for name, runner in (("seat", seat_main), ("parking", parking_main), ("food", food_main))
        ]
        _report_p1p2_sweep(summarize_sweep(outcomes))


def db_reachability_check_job() -> None:
    """Verify the primary database is reachable; alert on failure."""
    from urllib.parse import urlparse

    from sqlalchemy import text

    _register_job("db_reachability_check_job", dependencies=[])
    db_url = os.getenv("DATABASE_URL", "")
    host = urlparse(db_url).hostname or "unknown"
    port = urlparse(db_url).port or 5432
    try:
        import socket

        with socket.create_connection((host, port), timeout=5):
            pass
        from sqlalchemy.exc import SQLAlchemyError

        from src.db.engine import Engine

        with Engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except (OSError, SQLAlchemyError) as exc:
        logger.warning("DB reachability check failed for %s:%s: %s", host, port, exc)
        alert_warning("db_reachability_check", details=f"{host}:{port} unreachable: {exc}")
        _update_job_status("db_reachability_check_job", JobStatus.FAILURE, "DB unreachable")
        return
    alert_success("db_reachability_check", "primary database reachable")
    _update_job_status("db_reachability_check_job", JobStatus.SUCCESS, "Passed")


#: Set to ``0`` to hold the nightly vector gap backfill.
#:
#: A brake belongs in the environment, not in a commented-out registry entry. The
#: entry was held that way on the deployment host, where it was invisible to git:
#: one ``git checkout -- .`` would have resumed the job silently, and nothing in
#: the repository would have said whether that was intended.
RAG_VECTOR_BACKFILL_ENABLED_ENV = "RAG_VECTOR_BACKFILL_ENABLED"


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def rag_vector_backfill_job() -> None:
    """Embed sparse identities missing from the vector store (bounded nightly)."""
    _register_job("rag_vector_backfill_job", dependencies=[])

    can_run, reason = _can_run_job("rag_vector_backfill_job")
    if not can_run:
        _update_job_status("rag_vector_backfill_job", JobStatus.SKIPPED, f"Skipped: {reason}")
        logger.warning("Skipping rag_vector_backfill_job: %s", reason)
        return

    if os.getenv(RAG_VECTOR_BACKFILL_ENABLED_ENV, "1") == "0":
        # A job that is held has to say so. Nothing else owns this key, so a job
        # that returns silently leaves its incident OPEN for good, and a warning
        # no run can clear is one nobody reads. Said here rather than left to the
        # alert's own suppression, which only quiets repeats of the same text.
        logger.info("rag_vector_backfill_job is held by %s=0", RAG_VECTOR_BACKFILL_ENABLED_ENV)
        alert_success("rag_vector_backfill", f"held by {RAG_VECTOR_BACKFILL_ENABLED_ENV}=0")
        _update_job_status("rag_vector_backfill_job", JobStatus.SKIPPED, "Held by env flag")
        return

    logger.info("=== Starting RAG Vector Gap Backfill ===")
    # The backfill writes the vector store (--apply) from inside the
    # MAINTENANCE_LOCK night-chain window, so it takes that lock like every
    # other writer in the window: sync_rag_incremental (02:00) and
    # sparse_terms_catchup (02:40) both publish to the same store under it.
    # Contention degrades to a one-night skip -- identities still missing are
    # rediscovered by the next run's gap scan, so nothing is lost.
    try:
        with _scheduler_job_lock(MAINTENANCE_LOCK):
            os.environ["KBO_ALLOW_RAG_VECTOR_MIGRATION"] = "1"
            try:
                from src.cli.rag.backfill_missing_vectors import main as backfill_main

                exit_code = backfill_main(["--apply", "--limit", "2000"])
            except Exception as exc:
                logger.exception("RAG vector backfill failed to launch")
                alert_warning("rag_vector_backfill", details=f"Could not run backfill: {exc}")
                _update_job_status("rag_vector_backfill_job", JobStatus.FAILURE, f"Launch failed: {exc}")
                return
            if exit_code != 0:
                alert_warning("rag_vector_backfill", details=f"Backfill exited with code {exit_code}.")
                _update_job_status("rag_vector_backfill_job", JobStatus.FAILURE, f"Exit code {exit_code}")
            else:
                alert_success("rag_vector_backfill", "vector gap backfill passed")
                _update_job_status("rag_vector_backfill_job", JobStatus.SUCCESS, "Passed")
    except _LockSkipped:
        _update_job_status("rag_vector_backfill_job", JobStatus.SKIPPED, "SKIPPED_LOCK: maintenance lock timeout")
        raise


def lock_health_check_job() -> None:
    """Post-run lock-health verification for the 06:45 P1/P2 job."""
    # Phase 3 reconciliation shadow observation rides this existing daily
    # tick instead of registering a new schedule. Default mode is disabled,
    # in which case this is a no-op and the job behaves exactly as before.
    # The hook runs before the dependency gate below so a skipped P1/P2 does
    # not also blind the missed-execution check that exists for that case.
    try:
        from src.scheduler.reconciliation import run_shadow_observation

        run_shadow_observation()
    except Exception:  # shadow observation must never break the host job
        logger.exception("Reconciliation shadow observation failed; lock health check continues")

    _register_job("lock_health_check_job", dependencies=["crawl_p1p2_data_job"])

    can_run, reason = _can_run_job("lock_health_check_job")
    if not can_run:
        _update_job_status("lock_health_check_job", JobStatus.SKIPPED, f"Skipped: {reason}")
        logger.warning("Skipping lock_health_check_job: %s", reason)
        return

    logger.info("=== Starting Scheduler Lock Health Check ===")
    try:
        result = subprocess.run(
            [sys.executable, "scripts/check_p1p2_lock_health.py", "--require-run"],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        logger.exception("Scheduler lock health check failed to launch")
        alert_warning("lock_health_check", details=f"Could not run check script: {exc}")
        _update_job_status("lock_health_check_job", JobStatus.FAILURE, f"Launch failed: {exc}")
        return

    output = f"{result.stdout or ''}{result.stderr or ''}"
    for line in output.splitlines():
        logger.info("[lock_health] %s", line)
    if result.returncode != 0:
        alert_warning("lock_health_check", details=output[-1500:])
        logger.warning("Scheduler lock health check reported problems (alert sent).")
        _update_job_status("lock_health_check_job", JobStatus.FAILURE, "Health check failed")
    else:
        logger.info("=== Scheduler Lock Health Check Passed ===")
        # Clears ``scheduler:lock_health_check:warning`` from an earlier run.
        # Without it the contention incident outlives the contention.
        alert_success("lock_health_check", "lock health check passed")
        _update_job_status("lock_health_check_job", JobStatus.SUCCESS, "Passed")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def crawl_p0_non_game_job() -> None:
    """P0 non-game job: crawl team events, roster transactions, and ticket info."""
    _register_job("crawl_p0_non_game_job", dependencies=["crawl_daily_games"])

    can_run, reason = _can_run_job("crawl_p0_non_game_job")
    if not can_run:
        _update_job_status("crawl_p0_non_game_job", JobStatus.SKIPPED, f"Skipped: {reason}")
        logger.warning("Skipping crawl_p0_non_game_job: %s", reason)
        return

    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("[P0NonGame] Starting P0 non-game crawl")
        try:
            from src.cli.collection.crawl_p0_data import main as crawl_p0_data_main

            crawl_p0_data_main(
                [
                    "--type",
                    "all",
                    "--save",
                    "--days",
                    "3",
                    "--season",
                    str(datetime.now(KST).year),
                ],
            )
            logger.info("[P0NonGame] P0 non-game crawl completed")
            _update_job_status("crawl_p0_non_game_job", JobStatus.SUCCESS, "Completed")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("P0 non-game job failed")
            _update_job_status("crawl_p0_non_game_job", JobStatus.FAILURE, "Exception")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def crawl_kbo_press_releases_job() -> None:
    """Crawl KBO official press releases and notices. Runs daily at 06:10 KST."""
    _register_job("crawl_kbo_press_releases_job", dependencies=["crawl_daily_games"])

    can_run, reason = _can_run_job("crawl_kbo_press_releases_job")
    if not can_run:
        _update_job_status("crawl_kbo_press_releases_job", JobStatus.SKIPPED, f"Skipped: {reason}")
        logger.warning("Skipping crawl_kbo_press_releases_job: %s", reason)
        return

    with _scheduler_job_lock(DAILY_LOCK):
        logger.info("=== Starting KBO Press Releases Crawl ===")
        try:
            from src.cli.collection.crawl_press_releases import main as press_main

            press_main(["--save", "--max-pages", "1"])
            logger.info("=== KBO Press Releases Crawl Completed ===")
            _update_job_status("crawl_kbo_press_releases_job", JobStatus.SUCCESS, "Completed")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("KBO press releases crawl failed")
            _update_job_status("crawl_kbo_press_releases_job", JobStatus.FAILURE, "Exception")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def crawl_futures_schedule_job() -> None:
    """Crawl Futures League game schedule and standings. Runs daily at 06:30 KST."""
    _register_job("crawl_futures_schedule_job", dependencies=["crawl_daily_games"])

    can_run, reason = _can_run_job("crawl_futures_schedule_job")
    if not can_run:
        _update_job_status("crawl_futures_schedule_job", JobStatus.SKIPPED, f"Skipped: {reason}")
        logger.warning("Skipping crawl_futures_schedule_job: %s", reason)
        return

    with _scheduler_job_lock(DAILY_LOCK):
        logger.info("=== Starting Futures League Schedule Crawl ===")
        try:
            from src.cli.collection.crawl_futures_schedule import main as futures_main

            futures_main(["--save"])
            logger.info("=== Futures League Schedule Crawl Completed ===")
            _update_job_status("crawl_futures_schedule_job", JobStatus.SUCCESS, "Completed")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Futures League schedule crawl failed")
            _update_job_status("crawl_futures_schedule_job", JobStatus.FAILURE, "Exception")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def crawl_milestones_job() -> None:
    """Crawl KBO player milestone snapshots.

    Registered at 06:40 KST only when MILESTONE_CRAWL_ENABLED is truthy (default
    off), before recalc_milestones_and_rag (07:15 KST). MilestoneCrawler reads
    Record/History/Top/Hitter.aspx and Pitcher.aspx, which are KBO's all-time
    top 10 single-season record pages (no playerId links), causing scheduled runs
    to upsert junk rows that recalc_milestones_and_rag (07:15 KST) indexes into RAG.
    Re-crawls keep an existing row's target_val.
    """
    if not milestone_crawl_enabled():
        logger.info("crawl_milestones_job disabled (MILESTONE_CRAWL_ENABLED is off); skipping")
        return

    _register_job("crawl_milestones_job", dependencies=["crawl_daily_games"])

    can_run, reason = _can_run_job("crawl_milestones_job")
    if not can_run:
        _update_job_status("crawl_milestones_job", JobStatus.SKIPPED, f"Skipped: {reason}")
        logger.warning("Skipping crawl_milestones_job: %s", reason)
        return

    with _scheduler_job_lock(DAILY_LOCK):
        logger.info("=== Starting KBO Player Milestone Crawl ===")
        try:
            from src.cli.collection.crawl_milestones import main as milestones_main

            milestones_main(["--save"])
            logger.info("=== KBO Player Milestone Crawl Completed ===")
            _update_job_status("crawl_milestones_job", JobStatus.SUCCESS, "Completed")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("KBO player milestone crawl failed")
            _update_job_status("crawl_milestones_job", JobStatus.FAILURE, "Exception")


@_with_db_fail_fast_guard
@_with_lock_skip_guard
def daily_gap_report_job() -> None:
    """Daily Gap Report Summary: run gap report and send summary notification at 07:00 KST."""
    _register_job("daily_gap_report_job", dependencies=["crawl_daily_games", "crawl_p0_non_game_job"])

    can_run, reason = _can_run_job("daily_gap_report_job")
    if not can_run:
        _update_job_status("daily_gap_report_job", JobStatus.SKIPPED, f"Skipped: {reason}")
        logger.warning("Skipping daily_gap_report_job: %s", reason)
        return

    with _scheduler_job_lock(MAINTENANCE_LOCK):
        logger.info("=== Starting Daily Gap Report Summary Notification ===")
        try:
            from src.cli.reports.gap_report import run_gap_report

            run_gap_report(alert=True, send_summary=True)
            logger.info("=== Daily Gap Report Summary Completed Successfully ===")
            _update_job_status("daily_gap_report_job", JobStatus.SUCCESS, "Completed")
        except SCHEDULER_JOB_EXCEPTIONS:
            logger.exception("Daily Gap Report job failed")
            _update_job_status("daily_gap_report_job", JobStatus.FAILURE, "Exception")


def get_job_status_summary() -> dict[str, Any]:
    """Get summary of all registered jobs for monitoring."""
    return {
        name: {
            "status": result.status.value,
            "message": result.message,
            "details": result.details,
            "dependencies": result.dependencies,
            "run_date": result.run_date,
        }
        for name, result in _JOB_REGISTRY.items()
    }


def clear_job_registry() -> None:
    """Clear the job registry (useful for testing)."""
    _JOB_REGISTRY.clear()


_load_job_registry()
