"""Canary checks for KBO website selector drift and RAG index consistency.

Also holds the external heartbeat. It is not a canary -- it observes the host
from outside rather than looking for drift inside -- but it shares this module's
defining property: it must not depend on the database it is meant to survive.
"""

from __future__ import annotations

import logging

import requests
from requests import RequestException

from src.monitoring.heartbeat import heartbeat_url, send_heartbeat
from src.notifications.bridge import apply_incidents
from src.scheduler.alerting import alert_success, alert_warning
from src.scheduler.config import SCHEDULER_JOB_EXCEPTIONS
from src.scheduler.locks import _with_db_fail_fast_guard

logger = logging.getLogger("src.scheduler.jobs.sentinel")

HTTP_STATUS_OK = 200

SELECTOR_DRIFT_KEY = "drift:selector:schedule"

#: The audit's "no vector backend answered" code, restated rather than imported.
#: Importing it would pull `src.cli.rag.audit_rag_index` -- and through it
#: `src.db.engine`, which builds the operational engine at import time -- into
#: every scheduler start. A test asserts this stays equal to the audit's own
#: ``EXIT_STORE_UNREACHABLE``, so the two cannot drift apart quietly.
AUDIT_EXIT_STORE_UNREACHABLE = 2


@_with_db_fail_fast_guard
def selector_drift_sentinel_job() -> None:
    """Daily canary check for KBO website selector drift.

    Gated on the operational database because the check's only output is an
    incident. ``apply_incidents`` contains its own persistence errors and returns
    normally, so during an outage the job would fetch the page, reach a verdict,
    and fail to record either outcome -- drift would be detected and then dropped
    on the floor, which is worse than not looking. A full outage is
    ``kbo_db_available``'s story to tell; this job stays quiet so it does not tell
    it wrongly.
    """
    try:
        from src.monitoring.selector_drift_sentinel import (
            PageContract,
            create_default_kbo_sentinel,
        )

        sentinel = create_default_kbo_sentinel()
        sentinel.register_contract(
            PageContract(
                page_name="schedule",
                required_selectors=(".tbl",),
                min_table_columns={".tbl": 2},
            ),
        )

        page_url = "https://www.koreabaseball.com/Schedule/Schedule.aspx"
        response = requests.get(page_url, timeout=20)
        if response.status_code != HTTP_STATUS_OK:
            logger.warning("[Sentinel] KBO schedule page fetch returned HTTP %s", response.status_code)
            return

        report = sentinel.check_html("schedule", response.text)
        _publish_selector_drift(report)
    except RequestException, RuntimeError, ValueError, TypeError, OSError:
        logger.exception("[Sentinel] Selector drift canary check failed")


def _publish_selector_drift(report: object) -> None:
    """Open or recover the schedule selector-drift incident."""
    from src.notifications.alert_dto import AlertEvent, AlertSeverity, AlertSource

    if getattr(report, "is_healthy", False):
        logger.info("[Sentinel] Schedule page contract healthy (drift check passed).")
        apply_incidents([], resolve_keys=[SELECTOR_DRIFT_KEY])
        return

    missing = list(getattr(report, "missing_selectors", []) or [])
    mismatched = list(getattr(report, "mismatched_columns", []) or [])
    logger.warning(
        "[Sentinel] Selector drift detected on schedule page: missing_selectors=%s mismatched_columns=%s",
        missing,
        mismatched,
    )
    apply_incidents(
        [
            AlertEvent(
                source=AlertSource.DRIFT,
                component="selector:schedule",
                severity=AlertSeverity.ERROR,
                title="KBO 스케줄 페이지 selector drift 감지",
                message=f"missing={missing} columns={mismatched}",
                incident_key=SELECTOR_DRIFT_KEY,
                remediation=(
                    (
                        "python3 -m src.cli.crawler_selector_gate "
                        "--config Docs/references/crawler_selector_gate.json --json"
                    ),
                ),
                metadata={"missing_count": len(missing), "mismatched_count": len(mismatched)},
            ),
        ],
    )


@_with_db_fail_fast_guard
def rag_audit_sentinel_job() -> None:
    """Daily RAG index consistency gate after the sparse catch-up window.

    Gated on the operational database because this job is meaningless without it
    and the audit would otherwise report an unreachable store as an inconsistent
    index. A full outage is ``kbo_db_available``'s story to tell; this job stays
    quiet so it does not tell it wrongly.
    """
    try:
        from src.cli.rag.audit_rag_index import main as audit_main

        exit_code = audit_main(["--require-nonempty", "--json"])
    except SCHEDULER_JOB_EXCEPTIONS:
        logger.exception("[Sentinel] RAG index audit crashed")
        alert_warning("rag_audit_sentinel", "RAG index audit crashed; see scheduler logs")
        return

    if exit_code == 0:
        logger.info("[Sentinel] RAG index audit passed (sparse postings and vectors consistent).")
        # Resolve the warning an earlier run may have opened. Nothing else owns
        # the `scheduler:rag_audit_sentinel:warning` key -- the lifecycle listener
        # only clears `:failed` -- so without this the incident stays OPEN
        # forever and the runbook's "an incident closes when its check recovers"
        # would be false for this check alone.
        alert_success("rag_audit_sentinel", "RAG index audit passed")
        return

    alert_warning("rag_audit_sentinel", _audit_failure_message(exit_code))


@_with_db_fail_fast_guard
def rag_coverage_sentinel_job() -> None:
    """Daily season-coverage gate after the index audit.

    ``rag_audit_sentinel_job`` compares the index against itself -- do the sparse
    and vector stores agree about the same identity -- and ``rag_identity_census``
    compares it against the retired store. Neither asks whether what a season
    holds is actually in the index, which is why every postseason game from 2018
    to 2026 was missing while both gates stayed green.

    ``--require-recent 2`` keeps a historical backlog out of the verdict. The
    1982~2017 seasons were only indexed on 2026-10-27; reading that standing gap
    as a daily fault would be a red light nobody reads, which is the failure mode
    this repository keeps rediscovering.
    """
    try:
        from src.cli.rag.audit_rag_coverage import main as coverage_main

        exit_code = coverage_main(["--require-recent", "2", "--json"])
    except SCHEDULER_JOB_EXCEPTIONS:
        logger.exception("[Sentinel] RAG coverage audit crashed")
        alert_warning("rag_coverage_sentinel", "RAG coverage audit crashed; see scheduler logs")
        return

    if exit_code == 0:
        logger.info("[Sentinel] RAG coverage audit passed (recent seasons fully indexed).")
        # Same contract as the index audit: nothing else clears this key, so a
        # recovered check has to say so or the incident outlives the failure.
        alert_success("rag_coverage_sentinel", "RAG coverage audit passed")
        return

    alert_warning(
        "rag_coverage_sentinel",
        "RAG coverage gap in a recent season; run `python3 -m src.cli.rag.audit_rag_coverage`",
    )


STATE_RESTORE_INCIDENT_KEY = "state:restore_detection"


@_with_db_fail_fast_guard
def state_check_weekly_job() -> None:
    """Weekly restore-detection check against the external state ledger.

    Compares the live database with the last trusted state kept *outside* it.
    A regression means the database may have been restored to an older
    snapshot -- the 2026-12-13 incident, where nothing failed and the data was
    simply older. This job never repairs: it alerts and stops.

    ``UNKNOWN`` without a ledger is logged rather than alerted, because a fresh
    host has no baseline until an operator runs ``kbo state observe`` once; a
    weekly warning for that would be noise. Once a ledger exists, an ``UNKNOWN``
    verdict (unreadable signals) is worth a warning.
    """
    from src.db.engine import get_db_session
    from src.services.state_ledger import (
        VERDICT_IDENTITY_MISMATCH,
        VERDICT_MATCH,
        VERDICT_ROLLBACK,
        check,
    )

    try:
        with get_db_session() as session:
            result = check(session)
    except SCHEDULER_JOB_EXCEPTIONS:
        logger.exception("[Sentinel] state check crashed")
        alert_warning(STATE_RESTORE_INCIDENT_KEY, "state check crashed; see scheduler logs")
        return

    verdict = result.verdict.verdict
    if verdict == VERDICT_MATCH:
        logger.info("[Sentinel] state check MATCH (ledger %s)", result.path)
        alert_success(STATE_RESTORE_INCIDENT_KEY, "state check MATCH")
        return
    if verdict in (VERDICT_ROLLBACK, VERDICT_IDENTITY_MISMATCH):
        keys = ", ".join(delta.key for delta in result.verdict.unexplained[:5]) or "see scheduler logs"
        alert_warning(STATE_RESTORE_INCIDENT_KEY, f"{verdict}: {keys}")
        return
    if result.trusted_generation is None:
        logger.info(
            "[Sentinel] state check has no ledger at %s; run `kbo state observe` on this host once",
            result.path,
        )
        return
    alert_warning(STATE_RESTORE_INCIDENT_KEY, f"state check UNKNOWN: {', '.join(result.verdict.warnings[:2])}")


def _audit_failure_message(exit_code: int) -> str:
    """Describe an audit failure without blaming the index for a dead store.

    The audit returns two different non-zero codes, and collapsing them told the
    operator their chunks were missing embeddings -- then suggested a catch-up
    that writes to the store -- in the one case where the store itself could not
    be reached. Same words, wrong half of the system.
    """
    if exit_code == AUDIT_EXIT_STORE_UNREACHABLE:
        return (
            "RAG audit could not reach a vector backend (exit 2); the index was NOT examined. "
            "Check DATABASE_URL / PGVECTOR_URL reachability before suspecting the index -- "
            "a sparse catch-up would fail too while the store is down."
        )
    return (
        f"RAG index audit failed (exit {exit_code}); retrievable chunks are missing "
        "embeddings or sparse postings. Re-run build_rag_index to republish them."
    )


def heartbeat_ping_job() -> None:
    """Ping the external dead-man's switch.

    Deliberately **not** decorated with ``_with_db_fail_fast_guard``. That guard
    keeps DB-bound jobs from taking a lock while the database is down, and this
    job must keep pinging in exactly that case: a heartbeat silenced by a
    database outage would be reported as a dead host, and the host would be fine.

    It raises no incident either. ``apply_incidents`` writes to the database this
    job is meant to outlive, and the alerting party is the external switch -- the
    only observer that stays reachable when the host does not.
    """
    url = heartbeat_url()
    if url is None:
        return
    send_heartbeat(url)
