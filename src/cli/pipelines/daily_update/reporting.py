"""Summary, manifest, PBP report, and DAG failure reporting helpers for daily updates."""

from __future__ import annotations

import csv
import json
import logging
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from src.cli.pipelines.daily_update.models import StepOutcome, StepStatus, summarize_step_outcomes
from src.services.p0_readiness import format_p0_readiness_summary

if TYPE_CHECKING:
    from collections.abc import Mapping

    from src.cli.pipelines.daily_update.models import _RunContext

logger = logging.getLogger(__name__)
KST = ZoneInfo("Asia/Seoul")
TELEGRAM_FAILURE_TEXT_MAX_LENGTH = 2900
TELEGRAM_FAILURE_TEXT_PREFIX_LENGTH = 2800
FILE_READ_EXCEPTIONS = (OSError, UnicodeError, csv.Error)
RECOVERABLE_DETAIL_REASONS = frozenset(
    {
        "no_detail_payload",
        "incomplete_detail",
        "timeout",
        "navigation_error",
        "exception",
        "missing",
    }
)


def format_counts(counts: dict[str, int]) -> str:
    """Format a non-zero counter dict as comma-separated ``key=value`` pairs."""
    parts = [f"{key}={value}" for key, value in sorted(counts.items()) if value]
    return ", ".join(parts) if parts else "none"


def failure_reason_summary(items: Mapping[str, object]) -> tuple[dict[str, int], dict[str, list[str]]]:
    """Aggregate failure reasons and game IDs from collection item results."""
    counter: Counter[str] = Counter()
    game_ids_by_reason: dict[str, list[str]] = {}
    for game_id, item in items.items():
        reason = getattr(item, "failure_reason", None)
        if reason:
            reason_text = str(reason)
            counter[reason_text] += 1
            if game_id:
                game_ids_by_reason.setdefault(reason_text, []).append(str(game_id))
    return (
        dict(counter),
        {reason: sorted(set(game_ids)) for reason, game_ids in sorted(game_ids_by_reason.items())},
    )


def daily_summary_path(
    target_date: str,
    summary_dir: str | Path | None,
    *,
    default_dir: Path,
) -> Path:
    """Resolve the JSON output path for a daily update summary."""
    output_dir = Path(summary_dir) if summary_dir is not None else default_dir
    return output_dir / f"{target_date}.json"


def build_stability_summary(
    ctx: _RunContext,
    summary_path: Path,
    *,
    escalation_threshold: int,
) -> dict[str, Any]:
    """Build the daily stability ledger attached to manifests and alerts."""
    detail_retry_candidates = sorted(
        {
            game_id
            for reason, game_ids in ctx.detail_failure_game_ids.items()
            if reason in RECOVERABLE_DETAIL_REASONS
            for game_id in game_ids
        },
    )
    relay_retry_candidates = sorted(set(ctx.relay_recovery_target_ids))
    affected_game_ids = sorted(
        {game_id for ids in ctx.detail_failure_game_ids.values() for game_id in ids if game_id},
    )
    step_summary = summarize_step_outcomes(ctx.step_outcomes)
    return {
        "summary_path": str(summary_path),
        "schedule": {
            "game_count": len(ctx.daily_games),
        },
        "detail": {
            "target_count": len(ctx.detail_games_by_id),
            "success_count": len(ctx.processed_game_ids),
            "failure_counts": dict(sorted(ctx.detail_failure_counts.items())),
            "failure_game_ids": {
                reason: sorted(set(game_ids)) for reason, game_ids in sorted(ctx.detail_failure_game_ids.items())
            },
        },
        "relay": {
            "target_count": len(set(ctx.relay_recovery_target_ids)),
            "target_game_ids": sorted(set(ctx.relay_recovery_target_ids)),
        },
        "p0_non_game": {
            "counts": dict(sorted(ctx.p0_non_game_counts.items())),
            "errors": dict(sorted(ctx.p0_non_game_errors.items())),
        },
        "retry_candidates": {
            "detail": detail_retry_candidates,
            "relay": relay_retry_candidates,
        },
        "detail_recovery": {
            "passes": int(ctx.detail_recovery_passes),
            "recovered_after_retry": int(ctx.detail_recovered_after_retry),
            "still_missing_count": len({str(game_id) for game_id in ctx.detail_still_missing}),
            "still_missing": sorted({str(game_id) for game_id in ctx.detail_still_missing}),
            "attempts_by_game": {
                str(game_id): int(attempts) for game_id, attempts in ctx.detail_recovery_attempts.items()
            },
            "escalation_threshold": escalation_threshold,
            "escalation_game_ids": sorted({str(game_id) for game_id in ctx.detail_retry_escalation_game_ids}),
        },
        "step_outcomes": step_summary["steps"],
        "failed_steps": step_summary["failed_steps"],
        "partial_steps": step_summary["partial_steps"],
        "blocked_steps": step_summary["blocked_steps"],
        "affected_game_ids": affected_game_ids,
    }


def write_daily_update_summary(
    *,
    target_date: str,
    stability: Mapping[str, Any],
    p0_readiness: Mapping[str, Any],
    manifest_path: Path | str,
    summary_path: Path,
) -> Path:
    """Persist the daily update JSON summary to disk."""
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "phase": "postgame_finalize",
        "target_date": target_date,
        "generated_at": datetime.now(KST).isoformat(),
        "manifest_path": str(manifest_path),
        "stability": dict(stability),
        "p0_readiness": dict(p0_readiness),
    }
    summary_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return summary_path


def format_stability_alert_summary(result: object) -> str | None:
    """Render a compact one-line alert string from a daily update result dict."""
    if not isinstance(result, dict):
        return None
    stability = result.get("stability")
    if not isinstance(stability, dict):
        return None

    detail = stability.get("detail") if isinstance(stability.get("detail"), dict) else {}
    relay = stability.get("relay") if isinstance(stability.get("relay"), dict) else {}
    detail_recovery = stability.get("detail_recovery") if isinstance(stability.get("detail_recovery"), dict) else {}
    detail_counts = detail.get("failure_counts") if isinstance(detail, dict) else {}
    detail_targets = detail.get("target_count", 0) if isinstance(detail, dict) else 0
    detail_success = detail.get("success_count", 0) if isinstance(detail, dict) else 0
    relay_targets = relay.get("target_count", 0) if isinstance(relay, dict) else 0
    recovery_passes = detail_recovery.get("passes", 0) if isinstance(detail_recovery, dict) else 0
    recovered_after_retry = detail_recovery.get("recovered_after_retry", 0) if isinstance(detail_recovery, dict) else 0
    still_missing_count = detail_recovery.get("still_missing_count", 0) if isinstance(detail_recovery, dict) else 0

    base = (
        f"target_date={result.get('target_date', 'unknown')} "
        f"detail_targets={detail_targets} "
        f"detail_success={detail_success} "
        f"detail_failures={format_counts(detail_counts if isinstance(detail_counts, dict) else {})} "
        f"detail_recovery_passes={recovery_passes} "
        f"detail_recovered_after_retry={recovered_after_retry} "
        f"detail_still_missing={still_missing_count} "
        f"relay_targets={relay_targets} "
        f"{format_p0_readiness_summary(result.get('p0_readiness'))}"
    )
    step_parts: list[str] = []
    for key in ("failed_steps", "blocked_steps", "partial_steps"):
        steps = result.get(key) or stability.get(key) or []
        if steps:
            step_parts.append(f"{key}={','.join(str(step) for step in steps)}")
    return f"{base} {' '.join(step_parts)}" if step_parts else base


def status_transition_summary(status_result: dict[str, Any]) -> dict[str, Any]:
    """Reduce a status refresh result to the aggregate counts written to manifests."""
    return {
        "transition_counts": status_result.get("transition_counts", {}),
        "transition_total": len(status_result.get("transitions", [])),
        "written": status_result.get("updated", 0),
        "audited": status_result.get("audited", 0),
        "write_allowed": status_result.get("write_allowed", False),
        "skip_reason": status_result.get("skip_reason"),
        "dry_run": status_result.get("dry_run", False),
    }


def finalize_manifest_game_ids(ctx: _RunContext) -> list[str]:
    """Choose the game ID list attached to the refresh manifest."""
    return (
        sorted(set(ctx.processed_game_ids) | set(ctx.reconciliation_changed_ids))
        or ctx.status_refresh_game_ids
        or [game["game_id"] for game in ctx.daily_games]
    )


def load_pbp_attempts_by_game(target_date: str) -> dict[str, list[dict[str, str]]]:
    """Load per-game PBP fetch attempt CSV reports for a target date."""
    attempts_by_game: dict[str, list[dict[str, str]]] = {}
    for file_path in Path("logs/daily_update_summary").glob(f"pbp_report_*_{target_date}.csv"):
        try:
            with file_path.open(encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    gid = row.get("game_id")
                    if gid:
                        attempts_by_game.setdefault(gid, []).append(row)
        except FILE_READ_EXCEPTIONS:
            logger.exception("Failed to read PBP report file: %s", file_path)
    return attempts_by_game


def normalize_pbp_attempt_notes(notes: str) -> str:
    """Normalize verbose PBP diagnostic notes into short tokens."""
    if "final_score_mismatch" in notes:
        return "score_mismatch"
    if "missing_middle_inning" in notes:
        return "inning_gap"
    return notes


def summarize_pbp_failed_game(gid: str, attempts: list[dict[str, str]]) -> str:
    """Render one failed PBP game's attempt trail as a markdown bullet."""
    if not attempts:
        return f"- `{gid}`: No logs found"

    attempt_summaries = []
    for att in attempts:
        source = att.get("source_name", "unknown")
        status = att.get("status", "unknown")
        notes = normalize_pbp_attempt_notes(att.get("notes") or "")
        summary = f"*{source}*:{status}"
        if notes:
            summary += f" ({notes})"
        attempt_summaries.append(summary)
    return f"- `{gid}`: " + " -> ".join(attempt_summaries)


def build_pbp_failed_details(failed_ids: set[str], attempts_by_game: dict[str, list[dict[str, str]]]) -> list[str]:
    """Build sorted PBP failure summary lines for all failed games."""
    return [summarize_pbp_failed_game(gid, attempts_by_game.get(gid) or []) for gid in sorted(failed_ids)]


def format_pbp_recovery_report(
    ctx: _RunContext,
    success_count: int,
    failed_count: int,
    failed_details: list[str],
) -> str:
    """Build the notification body for the daily PBP recovery summary."""
    lines = [
        f"Target Games: {len(ctx.relay_recovery_target_ids)}",
        f"Recovered: {success_count}",
        f"Failed: {failed_count}",
    ]
    if failed_details:
        failed_text = "\n".join(failed_details)
        if len(failed_text) > TELEGRAM_FAILURE_TEXT_MAX_LENGTH:
            failed_text = failed_text[:TELEGRAM_FAILURE_TEXT_PREFIX_LENGTH] + "\n... (truncated)"
        lines.append(f"Detailed Failures:\n{failed_text}")
    return "\n".join(lines)


def log_dag_stage_failures(
    results: Mapping[str, object],
    *,
    step_outcomes: Mapping[str, StepOutcome] | None = None,
    log: logging.Logger = logger,
) -> None:
    """Summarize failed, blocked, or partial DAG stages in one grep-able log line.

    Captures both unhandled DAG task exceptions (``FAILED`` / ``SKIPPED``) and
    explicit :class:`StepOutcome` statuses returned by tasks that caught and
    reported partial or blocked execution.
    """
    broken: list[str] = []
    partial: list[str] = []
    seen_broken: set[str] = set()

    for task_id, res in (results or {}).items():
        state = getattr(res, "state", None)
        state_value = getattr(state, "value", None) or str(state or "")
        error = getattr(res, "error", None)
        if state_value == "FAILED":
            broken.append(f"{task_id}(failed): {error}")
            seen_broken.add(task_id)
        elif state_value == "SKIPPED":
            broken.append(f"{task_id}(skipped): {error}")
            seen_broken.add(task_id)

    for task_id, outcome in (step_outcomes or {}).items():
        if task_id in seen_broken:
            continue
        if outcome.status in (StepStatus.FAILED, StepStatus.BLOCKED):
            detail = outcome.error or outcome.message or outcome.status.value.lower()
            broken.append(f"{task_id}({outcome.status.value.lower()}): {detail}")
        elif outcome.status == StepStatus.PARTIAL:
            detail = outcome.error or outcome.message or "partial"
            partial.append(f"{task_id}(partial): {detail}")

    total_tasks = max(len(results or {}), len(step_outcomes or {}))
    if broken:
        log.error(
            "   \u274c DAG stage failure: %d/%d task(s) did not succeed -- %s",
            len(broken),
            total_tasks,
            " | ".join(broken),
        )
    if partial:
        log.warning(
            "   \u26a0\ufe0f DAG stage partial: %d/%d task(s) partially succeeded -- %s",
            len(partial),
            total_tasks,
            " | ".join(partial),
        )
