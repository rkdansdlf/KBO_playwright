"""Prometheus metrics exporter for KBO crawler."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from prometheus_client import Counter, Gauge, Histogram, start_http_server

if TYPE_CHECKING:
    from collections.abc import Mapping

    from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)

# Scheduler job metrics
KBO_SCHEDULER_JOB_TOTAL = Counter(
    "kbo_scheduler_job_total",
    "Total count of scheduler jobs executed",
    ["job_id", "status"],  # status can be 'success' or 'failure'
)

KBO_SCHEDULER_JOB_DURATION_SECONDS = Histogram(
    "kbo_scheduler_job_duration_seconds",
    "Time spent executing scheduler jobs",
    ["job_id"],
    buckets=(1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1200.0, 3600.0, float("inf")),
)

#: When each job was last *submitted*, as a unix timestamp.
#:
#: `kbo_scheduler_job_total` cannot answer "has this job stopped firing". A
#: counter that stops moving and a counter that was never created are both
#: invisible to `increase()`, so every rule built on one is conditioned on the
#: activity it is meant to watch for the absence of. A timestamp can be read as
#: an age (`time() - ...`), which stays evaluable while the job is silent.
#:
#: Set on submission rather than on completion, so a job skipped by the database
#: fail-fast gate still records that the scheduler reached it -- that gate
#: returns quietly, and "skipped every tick" is otherwise indistinguishable from
#: "never scheduled".
KBO_SCHEDULER_JOB_LAST_RUN_TIMESTAMP = Gauge(
    "kbo_scheduler_job_last_run_timestamp",
    "Unix timestamp of the last submission of each scheduler job",
    ["job_id"],
)

#: How long a job is expected to go between submissions, derived from its own
#: trigger at registration.
#:
#: Exported so the staleness rule can be cadence-aware without restating the
#: schedule in YAML. A single fixed window cannot serve both an every-ten-minute
#: job and a monthly one: wide enough for the monthly job and a daily one can sit
#: dead for a month; narrow enough for the daily job and the monthly one alerts
#: every day until someone adds an exemption list, which is a second copy of the
#: schedule that goes stale the next time the schedule changes.
KBO_SCHEDULER_JOB_EXPECTED_INTERVAL_SECONDS = Gauge(
    "kbo_scheduler_job_expected_interval_seconds",
    "Expected seconds between submissions of each scheduler job, from its trigger",
    ["job_id"],
)

#: Consecutive runs a pre-flight gate skipped, per job.
#:
#: Neither existing signal can see this. The heartbeat above is stamped at
#: submission, so a job skipped on *every* tick still looks like a job that
#: fired; and the gates return quietly, so APScheduler reports the run as a
#: success and `kbo_scheduler_job_total{status="success"}` moves too. Both are
#: true statements about different things -- the scheduler did reach the job, and
#: the job function did return -- and neither is evidence that work happened.
#:
#: Reset by any run that executed, success or failure, and incremented by a run a
#: gate skipped, so a value above zero means the last attempt did no work. A
#: one-tick lock contention clears itself on the next tick; a value that stays up
#: is a job that has stopped running while every other signal says it has not.
KBO_SCHEDULER_JOB_CONSECUTIVE_SKIPS = Gauge(
    "kbo_scheduler_job_consecutive_skips",
    "Consecutive scheduler runs skipped by a pre-flight gate, per job",
    ["job_id"],
)

# Lock contention metrics
KBO_SCHEDULER_LOCK_SKIP_TOTAL = Counter(
    "kbo_scheduler_lock_skip_total",
    "Total count of scheduler jobs skipped due to lock contention",
    ["job_id", "lock"],  # lock: sqlite_writer | live_refresh
)

#: Reconciliation (Phase 3): missed-execution identification and recovery.
#: Labels are job_id / mode / result only -- never business_date or run_id,
#: which would explode cardinality by one series per day forever.
KBO_RECONCILIATION_RUNS_TOTAL = Counter(
    "kbo_reconciliation_runs_total",
    "Reconciliation passes by mode and outcome",
    ["mode", "result"],
)
KBO_RECONCILIATION_MISSING_MANDATORY = Gauge(
    "kbo_reconciliation_missing_mandatory",
    "Mandatory date-scoped jobs currently missing completion evidence",
    ["job_id"],
)
KBO_RECONCILIATION_UNKNOWN_MANDATORY = Gauge(
    "kbo_reconciliation_unknown_mandatory",
    "Mandatory date-scoped jobs whose completion state cannot be determined",
    ["job_id"],
)
KBO_RECONCILIATION_DECISIONS = Gauge(
    "kbo_reconciliation_decisions",
    "Planner decisions in the latest reconciliation pass, per job and status",
    ["job_id", "status"],
)
KBO_RECONCILIATION_OLDEST_MISSING_AGE_SECONDS = Gauge(
    "kbo_reconciliation_oldest_missing_age_seconds",
    "Age in seconds of the oldest currently-missing mandatory identity",
)
KBO_RECOVERY_ATTEMPTS_TOTAL = Counter(
    "kbo_recovery_attempts_total",
    "Automatic recovery executions by job and outcome",
    ["job_id", "result"],
)

#: Seconds spent acquiring a tier lock, per lock tier. Observed only on
#: successful acquisition -- a timed-out acquisition is already counted by
#: ``KBO_SCHEDULER_LOCK_SKIP_TOTAL``, and observing the full timeout here
#: would render every contention episode as a 60s wait and hide the
#: distribution of waits that actually succeeded. Labels are the three tier
#: lock names only; never job_id (the skip counter owns that axis).
KBO_SCHEDULER_LOCK_WAIT_SECONDS = Histogram(
    "kbo_scheduler_lock_wait_seconds",
    "Seconds spent acquiring a scheduler tier lock (successful acquisitions only)",
    ["lock"],
    buckets=(0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, float("inf")),
)

# Auto-Healer metrics
KBO_AUTO_HEALER_RECOVERED_TOTAL = Counter(
    "kbo_auto_healer_recovered_total",
    "Total count of games successfully auto-healed",
    ["type"],  # label values: 'stuck', 'inconsistent', 'pbp'
)

KBO_AUTO_HEALER_UNRESOLVED_TOTAL = Counter(
    "kbo_auto_healer_unresolved_total",
    "Total count of games that failed auto-healing",
    ["type"],  # label values: 'stuck', 'pbp'
)

# API Cache metrics
KBO_API_CACHE_REQUESTS_TOTAL = Counter(
    "kbo_api_cache_requests_total",
    "Total count of API endpoint cache requests",
    ["endpoint", "result"],  # result: 'hit' | 'miss'
)


# Notification / incident metrics
KBO_NOTIFICATION_DISPATCH_TOTAL = Counter(
    "kbo_notification_dispatch_total",
    "Total count of notification delivery attempts",
    ["channel", "status"],  # status: SENT | FAILED | SKIPPED_UNCONFIGURED | DRY_RUN
)

KBO_NOTIFICATION_DISPATCH_FAILURES_TOTAL = Counter(
    "kbo_notification_dispatch_failures_total",
    "Total count of failed notification deliveries",
    ["channel"],
)

KBO_NOTIFICATION_DISPATCH_DURATION_SECONDS = Histogram(
    "kbo_notification_dispatch_duration_seconds",
    "Time spent delivering notifications",
    ["channel"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, float("inf")),
)

KBO_NOTIFICATION_OPEN_INCIDENTS = Gauge(
    "kbo_notification_open_incidents",
    "Currently open notification incidents",
    ["source", "severity"],
)

KBO_NOTIFICATION_DELIVERIES_PERSISTED_TOTAL = Counter(
    "kbo_notification_deliveries_persisted_total",
    "Total count of delivery audit rows persisted",
    ["channel"],
)

#: Name this Counter publishes and ``kbo incidents metrics`` reads back out of a
#: live process's exposition; the two have to agree or the CLI queries nothing.
DELIVERY_AUDIT_FAILURES_METRIC = "kbo_notification_delivery_audit_failures_total"

KBO_NOTIFICATION_DELIVERY_AUDIT_FAILURES_TOTAL = Counter(
    DELIVERY_AUDIT_FAILURES_METRIC,
    "Total count of delivery audit writes that failed (transport result is unaffected)",
)

#: Same contract as ``DELIVERY_AUDIT_FAILURES_METRIC``.
INCIDENT_APPLY_FAILURES_METRIC = "kbo_notification_incident_apply_failures_total"

KBO_NOTIFICATION_INCIDENT_APPLY_FAILURES_TOTAL = Counter(
    INCIDENT_APPLY_FAILURES_METRIC,
    "Total count of incident ledger writes that failed (the check result is unaffected)",
)

KBO_NOTIFICATION_DELIVERY_RETRIES_TOTAL = Counter(
    "kbo_notification_delivery_retries_total",
    "Total count of deliveries that required more than one transport attempt",
    ["channel"],
)

#: Query-log writes are best-effort. A failure must never change the answer the
#: API returned, so the only signal is this process-local counter plus a log line.
RAG_QUERY_LOG_FAILURES_METRIC = "kbo_rag_query_log_failures_total"

KBO_RAG_QUERY_LOG_FAILURES_TOTAL = Counter(
    RAG_QUERY_LOG_FAILURES_METRIC,
    "Total count of RAG query-event audit writes that failed (the answer is unaffected)",
)

#: Capture reliability for the L3 query ledger. The ledger itself is append-only
#: and best-effort, so without these series a silent drop (disabled flag, sample
#: rate below 1, or a write failure selective to one route) looks exactly like
#: low traffic. ``requests`` is the true denominator and is counted at the top
#: of ``rag_ask``; ``attempts`` counts calls that reached the recorder;
#: ``success`` counts committed rows. The ratios are intentionally separate:
#: success/attempts measures the audit path, requests-attempts measures calls
#: that never reached it.
KBO_RAG_REQUESTS_TOTAL = Counter(
    "kbo_rag_requests_total",
    "Total rag_ask invocations, including ones that failed before retrieval",
)
KBO_RAG_QUERY_LOG_ATTEMPTS_TOTAL = Counter(
    "kbo_rag_query_log_attempts_total",
    "Total calls that reached the query-event recorder",
)
KBO_RAG_QUERY_LOG_SUCCESS_TOTAL = Counter(
    "kbo_rag_query_log_success_total",
    "Total query-event rows committed to the L3 ledger",
)
KBO_RAG_QUERY_LOG_DROPPED_TOTAL = Counter(
    "kbo_rag_query_log_dropped_total",
    "Total query events deliberately not recorded, by reason",
    ["reason"],
)
KBO_RAG_QUERY_LOG_DURATION_SECONDS = Histogram(
    "kbo_rag_query_log_duration_seconds",
    "Time spent writing one query-event row, including commit",
)


# Dead letter queue metrics: gauges are a projection of current DB state and are
# refreshed after each worker/recovery/operator batch; counters accumulate events.
# Labels are intentionally limited to status/crawler/error_code/outcome/action;
# identifiers (dlq_id, run_id, game_id, target_id) are never used as labels.
KBO_DLQ_LETTERS = Gauge(
    "kbo_crawl_dlq_letters",
    "Current crawl dead letters by status and crawler",
    ["status", "crawler"],
)

KBO_DLQ_DUE_LETTERS = Gauge(
    "kbo_crawl_dlq_due_letters",
    "Pending dead letters currently due for retry",
)

KBO_DLQ_STALE_RETRYING_LETTERS = Gauge(
    "kbo_crawl_dlq_stale_retrying_letters",
    "Dead letters stuck retrying past the stale cutoff",
)

KBO_DLQ_OLDEST_DUE_AGE_SECONDS = Gauge(
    "kbo_crawl_dlq_oldest_due_age_seconds",
    "Age in seconds of the longest-overdue pending dead letter (worker backlog)",
)

KBO_DLQ_FAILURES_TOTAL = Counter(
    "kbo_crawl_dlq_failures_total",
    "Total dead letters enqueued",
    ["crawler", "error_code"],
)

KBO_DLQ_RETRY_ATTEMPTS_TOTAL = Counter(
    "kbo_crawl_dlq_retry_attempts_total",
    "Total dead letter replay attempts started",
)

KBO_DLQ_RETRY_OUTCOMES_TOTAL = Counter(
    "kbo_crawl_dlq_retry_outcomes_total",
    "Total dead letter replay outcomes by crawler",
    ["crawler", "outcome"],
)

KBO_DLQ_RECOVERY_ACTIONS_TOTAL = Counter(
    "kbo_crawl_dlq_recovery_actions_total",
    "Total dead letter recovery actions",
    ["action"],
)

#: When the dead letter queue was last observed successfully.
#:
#: An empty queue is ambiguous on its own. "There is nothing to reprocess" and
#: "nobody has been able to look" produce the same gauges, because a sweep that
#: cannot reach the database leaves the previous values in place rather than
#: zeroing them -- so `kbo_crawl_dlq_letters` reads 0 for both. This timestamp
#: separates them: 0 letters plus a recent sweep is a verified zero, 0 letters
#: plus a stale one means the check itself is not running.
#:
#: Unix time rather than a count so the comparison is a plain age, the way
#: `kbo_crawl_last_success_timestamp` already works for crawler freshness.
KBO_DLQ_LAST_SUCCESSFUL_SWEEP_TIMESTAMP = Gauge(
    "kbo_crawl_dlq_last_successful_sweep_timestamp",
    "Unix time of the last successful dead letter queue sweep, or 0 when none has run.",
)

#: Sweeps that could not read the queue.
#:
#: Separate from `kbo_crawl_dlq_failures_total`, which counts failures *found in
#: the queue*. This counts the times the queue itself could not be read, which
#: is the case that leaves every other gauge frozen and therefore least visible.
KBO_DLQ_SWEEP_FAILURES_TOTAL = Counter(
    "kbo_crawl_dlq_sweep_failures_total",
    "Total dead letter queue sweeps that could not read the queue.",
)


def record_notification_dispatch(channel: str, status: str, duration_seconds: float) -> None:
    """Record one notification delivery attempt and its latency."""
    KBO_NOTIFICATION_DISPATCH_TOTAL.labels(channel=channel, status=status).inc()
    KBO_NOTIFICATION_DISPATCH_DURATION_SECONDS.labels(channel=channel).observe(max(0.0, duration_seconds))
    if status == "FAILED":
        KBO_NOTIFICATION_DISPATCH_FAILURES_TOTAL.labels(channel=channel).inc()


def record_notification_delivery_persisted(channel: str, *, attempt_count: int) -> None:
    """Record a persisted delivery audit row and flag transport retries."""
    KBO_NOTIFICATION_DELIVERIES_PERSISTED_TOTAL.labels(channel=channel).inc()
    if attempt_count > 1:
        KBO_NOTIFICATION_DELIVERY_RETRIES_TOTAL.labels(channel=channel).inc()


def record_notification_delivery_audit_failure() -> None:
    """Record a failed delivery audit write (the transport outcome is preserved)."""
    KBO_NOTIFICATION_DELIVERY_AUDIT_FAILURES_TOTAL.inc()


def record_rag_query_log_failure() -> None:
    """Record a failed query-event audit write (the API answer is preserved)."""
    KBO_RAG_QUERY_LOG_FAILURES_TOTAL.inc()


def record_rag_request() -> None:
    """Count one ``rag_ask`` invocation, whatever its outcome."""
    KBO_RAG_REQUESTS_TOTAL.inc()


def record_rag_query_log_attempt() -> None:
    """Count one call that reached the query-event recorder."""
    KBO_RAG_QUERY_LOG_ATTEMPTS_TOTAL.inc()


def record_rag_query_log_success() -> None:
    """Count one committed L3 query-event row."""
    KBO_RAG_QUERY_LOG_SUCCESS_TOTAL.inc()


def record_rag_query_log_drop(reason: str) -> None:
    """Count one deliberately skipped event; ``reason`` is ``disabled`` or ``sampled``."""
    KBO_RAG_QUERY_LOG_DROPPED_TOTAL.labels(reason=reason).inc()


def record_rag_query_log_duration(seconds: float) -> None:
    """Observe the wall time of one query-event write."""
    KBO_RAG_QUERY_LOG_DURATION_SECONDS.observe(seconds)


def record_incident_apply_failure() -> None:
    """Record a failed incident-ledger write (the check result is preserved).

    Counted per ``apply_incidents`` call rather than per event: the call owns one
    transaction, so a batch that fails partway is one lost batch and its length
    says nothing useful about how much was lost.
    """
    KBO_NOTIFICATION_INCIDENT_APPLY_FAILURES_TOTAL.inc()


def record_open_incidents(counts: Mapping[tuple[str, str], int]) -> None:
    """Set the open-incident gauge, clearing labels that are no longer present."""
    KBO_NOTIFICATION_OPEN_INCIDENTS.clear()
    for (source, severity), count in counts.items():
        KBO_NOTIFICATION_OPEN_INCIDENTS.labels(source=source, severity=severity).set(count)


def record_dlq_enqueued(crawler: str, error_code: str) -> None:
    """Record a newly enqueued dead letter."""
    KBO_DLQ_FAILURES_TOTAL.labels(crawler=crawler, error_code=error_code).inc()


def record_dlq_retry_attempt() -> None:
    """Record the start of one dead letter replay attempt."""
    KBO_DLQ_RETRY_ATTEMPTS_TOTAL.inc()


def record_dlq_retry_outcome(crawler: str, outcome: str) -> None:
    """Record a dead letter replay outcome (resolved/pending/exhausted/error/conflict)."""
    KBO_DLQ_RETRY_OUTCOMES_TOTAL.labels(crawler=crawler, outcome=outcome).inc()


def record_dlq_recovery_action(action: str) -> None:
    """Record one dead letter recovery action."""
    KBO_DLQ_RECOVERY_ACTIONS_TOTAL.labels(action=action).inc()


def record_dlq_sweep_succeeded(at: float) -> None:
    """Record that the queue was read successfully at a Unix timestamp.

    Only called when the read actually completed. A sweep that could not reach
    the queue must leave this untouched: overwriting it would make an
    unreachable queue look freshly verified, which is the exact confusion it
    exists to prevent.

    Args:
        at: Unix time of the successful read.

    """
    KBO_DLQ_LAST_SUCCESSFUL_SWEEP_TIMESTAMP.set(at)


def record_dlq_sweep_failed() -> None:
    """Record a sweep that could not read the queue.

    Deliberately not touching the success timestamp -- a failure is exactly the
    case where the last *known good* reading is the only evidence available.
    """
    KBO_DLQ_SWEEP_FAILURES_TOTAL.inc()


def refresh_dlq_state_metrics(
    *,
    status_crawler_counts: Mapping[tuple[str, str], int],
    due: int,
    stale_retrying: int,
    oldest_due_age_seconds: float,
) -> None:
    """Set dead letter state gauges from a fresh DB projection."""
    KBO_DLQ_LETTERS.clear()
    for (status, crawler), count in status_crawler_counts.items():
        KBO_DLQ_LETTERS.labels(status=status, crawler=crawler).set(count)
    KBO_DLQ_DUE_LETTERS.set(due)
    KBO_DLQ_STALE_RETRYING_LETTERS.set(stale_retrying)
    KBO_DLQ_OLDEST_DUE_AGE_SECONDS.set(oldest_due_age_seconds)


_db_availability_registered = False


def register_database_availability_collector(engine: Engine | None = None) -> None:
    """Register the on-scrape DB availability/latency collector exactly once."""
    global _db_availability_registered  # noqa: PLW0603
    if _db_availability_registered:
        return
    from prometheus_client.core import REGISTRY

    try:
        from src.monitoring.db_availability import DatabaseAvailabilityCollector
    except ImportError:
        logger.warning("DatabaseAvailabilityCollector unavailable; skipping DB availability metrics")
        return

    REGISTRY.register(DatabaseAvailabilityCollector(engine))
    _db_availability_registered = True


def record_api_cache(endpoint: str, *, hit: bool) -> None:
    """Record API cache hit or miss metric."""
    label_value = "hit" if hit else "miss"
    KBO_API_CACHE_REQUESTS_TOTAL.labels(endpoint=endpoint, result=label_value).inc()


def start_metrics_server(port: int) -> None:
    """Start the Prometheus metrics exporter HTTP server."""
    register_database_availability_collector()
    try:
        start_http_server(port)
        logger.info("Prometheus metrics exporter server started on port %d", port)
    except OSError:
        logger.exception("Failed to start Prometheus HTTP server on port %d", port)
