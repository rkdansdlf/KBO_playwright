"""Freshness gate CLI for operational KBO game data.

The evaluation lives in :mod:`src.services.freshness_gate`; this module binds it
to the database session, the incident ledger and the SLA ledger, and keeps the
original symbol names importable for existing callers.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from src.db.engine import SessionLocal
from src.notifications.alert_dto import AlertEvent, AlertSeverity, AlertSource
from src.notifications.bridge import apply_incidents
from src.services.freshness_gate import (
    KBO_FRESHNESS_TEAM_CODES,
    _apply_freshness_date_filter,
    _check_events_wpa,
    _check_freshness_game,
    _check_inning_scores,
    _check_lineups,
    _check_metadata_start_time,
    _check_past_scheduled_games,
    _check_pitching_stats,
    _check_review_summary,
    _check_scores,
    _check_starting_pitchers,
    _empty_issue_map,
    _freshness_base_query,
    _has_review_moments,
    _review_moments_have_noise,
    _scheduled_base_query,
    collect_freshness_issues,
    evaluate_freshness_gate,
    is_relay_noise_text,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)
FRESHNESS_ALERT_FAILURE_LIMIT = 20

#: Compatibility surface: tests and callers import the gate's helpers from this
#: module (and from the ``src.cli.freshness_gate`` shim), so the names stay
#: importable here even though the implementation moved.
__all__ = [
    "FRESHNESS_ALERT_FAILURE_LIMIT",
    "FRESHNESS_GATE_INCIDENT_KEY",
    "KBO_FRESHNESS_TEAM_CODES",
    "_apply_freshness_date_filter",
    "_apply_freshness_incident",
    "_check_events_wpa",
    "_check_freshness_game",
    "_check_inning_scores",
    "_check_lineups",
    "_check_metadata_start_time",
    "_check_past_scheduled_games",
    "_check_pitching_stats",
    "_check_review_summary",
    "_check_scores",
    "_check_starting_pitchers",
    "_empty_issue_map",
    "_freshness_base_query",
    "_has_review_moments",
    "_log_sla_metrics",
    "_review_moments_have_noise",
    "_scheduled_base_query",
    "collect_freshness_issues",
    "evaluate_freshness_gate",
    "is_relay_noise_text",
    "main",
]
#: One incident owns the gate's state, so a later passing run recovers it.
FRESHNESS_GATE_INCIDENT_KEY = "freshness:gate"


def _apply_freshness_incident(failures: list[str], *, ok: bool) -> None:
    """Open (or recover) the gate incident for one evaluation.

    A failed evaluation opens ``freshness:gate``; a passing one resolves it, so
    a gate that recovers emits exactly one RECOVERED notice instead of staying
    open forever.
    """
    if ok or not failures:
        apply_incidents([], resolve_keys=[FRESHNESS_GATE_INCIDENT_KEY])
        return

    body = "\n".join(f"\u2022 {f}" for f in failures[:FRESHNESS_ALERT_FAILURE_LIMIT])
    if len(failures) > FRESHNESS_ALERT_FAILURE_LIMIT:
        body += f"\n... and {len(failures) - FRESHNESS_ALERT_FAILURE_LIMIT} more failures"
    apply_incidents(
        [
            AlertEvent(
                source=AlertSource.FRESHNESS,
                component="freshness_gate",
                severity=AlertSeverity.WARNING,
                title="KBO Freshness Gate Failed",
                message=body,
                incident_key=FRESHNESS_GATE_INCIDENT_KEY,
                metadata={"failure_count": len(failures)},
            ),
        ],
    )


def _log_sla_metrics(session: Session, issues: dict[str, list[str]]) -> None:
    import zoneinfo
    from datetime import date, time
    from typing import Any, cast

    from sqlalchemy.exc import SQLAlchemyError

    from src.models.game import GameMetadata
    from src.models.sla_metrics import SlaMetrics

    kst_tz = zoneinfo.ZoneInfo("Asia/Seoul")
    now = datetime.now(kst_tz)

    categories: dict[str, dict[str, Any]] = {
        "game": {
            "issues": [
                "missing_scores",
                "missing_starting_pitchers",
                "missing_pitching_stats",
                "missing_pitching_starters",
            ],
            "threshold": 3,
        },
        "relay": {
            "issues": ["missing_events", "missing_lineups", "missing_inning_scores", "untrusted_relay"],
            "threshold": 1,
        },
        "analysis": {
            "issues": ["missing_review_wpa", "missing_review_moments", "inning_score_mismatch"],
            "threshold": 12,
        },
    }

    for cat_name, cfg in categories.items():
        threshold = cast("int", cfg["threshold"])
        cfg_issues = cast("list[str]", cfg["issues"])
        cat_game_ids = set()
        for issue_key in cfg_issues:
            cat_game_ids.update(issues.get(issue_key, []))

        for game_id in cat_game_ids:
            try:
                game_date_str = game_id.split("_")[0]
                game_year = int(game_date_str[:4])
                game_month = int(game_date_str[4:6])
                game_day = int(game_date_str[6:8])
                end_time_val: Any = time(22, 0)

                meta = session.query(GameMetadata).filter(GameMetadata.game_id == game_id).first()
                if meta and meta.end_time:
                    end_time_val = meta.end_time

                end_time_kst = datetime.combine(
                    date(game_year, game_month, game_day),
                    end_time_val,
                    tzinfo=kst_tz,
                )
                delay_hours = max(0.0, (now - end_time_kst).total_seconds() / 3600.0)
            except ValueError, TypeError, KeyError, AttributeError, SQLAlchemyError:
                delay_hours = 0.0

            is_violation = delay_hours > threshold

            metric = SlaMetrics(
                check_time=now,
                category=cat_name,
                sla_threshold_hours=threshold,
                actual_delay_hours=round(delay_hours, 2),
                is_violation=is_violation,
                notes=f"Game {game_id} has issues: "
                + ", ".join([k for k in cfg_issues if game_id in issues.get(k, [])]),
            )
            session.add(metric)

    try:
        session.commit()
    except SQLAlchemyError as e:
        session.rollback()
        logger.warning("Failed to commit SLA metrics: %s", e)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the main entry point for this CLI command.

    Args:
        argv: Argv.

    """
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    parser = argparse.ArgumentParser(description="Validate operational freshness requirements for completed games")
    parser.add_argument("--date", type=str, help="Target date in YYYYMMDD format")
    parser.add_argument("--days", type=int, help="Validate completed games from the last N days")
    parser.add_argument("--max-hours", type=int, help="Validate completed games from the last N hours")
    parser.add_argument(
        "--source-url",
        type=str,
        help="Optional database URL to validate instead of local DATABASE_URL",
    )
    parser.add_argument(
        "--source-url-env",
        type=str,
        help="Environment variable containing the database URL to validate instead of local DATABASE_URL",
    )
    parser.add_argument("--json", action="store_true", help="Print issues as JSON")
    parser.add_argument("--alert", action="store_true", help="Send alert (Telegram/Slack) on failures")
    args = parser.parse_args(argv)

    engine = None
    session_factory = SessionLocal
    source_url = args.source_url
    if args.source_url_env:
        source_url = os.getenv(args.source_url_env)
        if not source_url:
            msg = f"{args.source_url_env} is not set"
            raise SystemExit(msg)
    if source_url:
        engine = create_engine(source_url, pool_pre_ping=True)
        session_factory = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)

    try:
        with session_factory() as session:
            issues = collect_freshness_issues(session, target_date=args.date, days=args.days, max_hours=args.max_hours)
            failures = evaluate_freshness_gate(session, target_date=args.date, days=args.days, max_hours=args.max_hours)
            _log_sla_metrics(session, issues)
    finally:
        if engine is not None:
            engine.dispose()

    if args.json:
        logger.info(json.dumps({"ok": not failures, "issues": issues}, ensure_ascii=False, indent=2))
    elif failures:
        logger.error("❌ Freshness gate failed")
        for failure in failures:
            logger.info("  - %s", failure)
        if args.alert:
            _apply_freshness_incident(failures, ok=False)
    else:
        logger.info("✅ Freshness gate passed")
        if args.alert:
            _apply_freshness_incident(failures, ok=True)

    return 1 if failures else 0


if __name__ == "__main__":
    import sys

    sys.exit(main())
