"""Read-only L3 traffic report: what real ``rag_ask`` calls actually did.

This answers a different question from ``kbo rag necessity``. That tool asks
"could this curated case have been a SQL lookup?" -- the answer is about 30
golden cases. This tool asks "what did the queries sent to the API look like?"
-- the answer depends on traffic that has accumulated since deployment.

The two share verdict bands (imported, not copied) but not the measurement
basis. The report says so explicitly, because a reader who merges them would
read a curated 30-case ratio as if it were real traffic.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from sqlalchemy import distinct, func, select
from sqlalchemy.exc import SQLAlchemyError

from src.cli.rag.audit_retrieval_necessity import (
    KEEP_HYBRID_PROSE_SHARE,
    SQL_EXPANSION_PROSE_SHARE,
    NecessityVerdict,
    decide_verdict,
)
from src.db.engine import get_db_session
from src.models.rag_query_event import (
    RAG_QUERY_OUTCOME_DOCUMENT_PROSE,
    RAG_QUERY_OUTCOME_DOCUMENT_TABLE_ROWS,
    RAG_QUERY_OUTCOME_EMPTY,
    RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED,
    RAG_QUERY_OUTCOME_STRUCTURED_FALLBACK,
    RAG_QUERY_OUTCOME_UNKNOWN,
    RagQueryEvent,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.orm import Session

DEFAULT_DAYS = 30
DEFAULT_MIN_EVENTS = 100
#: Two-sided 95% standard normal quantile for Wilson score intervals.
WILSON_Z_95 = 1.959963984540054


def wilson_interval(successes: int, total: int, *, z: float = WILSON_Z_95) -> dict[str, float | int] | None:
    """Return the two-sided Wilson score interval for ``successes / total``.

    Returns ``None`` when ``total == 0``. Unlike a normal approximation, Wilson
    bounds stay inside ``[0, 1]`` and remain honest near 0% and 100%, which is
    what prevents a 100-event sample with a 10% point estimate from reading as
    proof that prose share is below 15%.
    """
    if total < 0 or successes < 0 or successes > total:
        msg = f"invalid binomial counts: successes={successes}, total={total}"
        raise ValueError(msg)
    if total == 0:
        return None
    p = successes / total
    z2 = z * z
    denom = 1.0 + z2 / total
    center = (p + z2 / (2.0 * total)) / denom
    margin = (z * math.sqrt((p * (1.0 - p) + z2 / (4.0 * total)) / total)) / denom
    return {
        "low": round(max(0.0, center - margin), 4),
        "high": round(min(1.0, center + margin), 4),
        "n": total,
    }


def _prose_share_band(prose_share: float) -> NecessityVerdict:
    """Map a prose share to its verdict band using the imported thresholds."""
    if prose_share <= SQL_EXPANSION_PROSE_SHARE:
        return NecessityVerdict.SQL_EXPANSION_WARRANTED
    if prose_share >= KEEP_HYBRID_PROSE_SHARE:
        return NecessityVerdict.KEEP_HYBRID
    return NecessityVerdict.DECOMPOSE_BY_SOURCE_TABLE


@dataclass(frozen=True)
class TrafficReport:
    """Aggregated query-window counts and the derived verdict."""

    days: int
    since: datetime
    total: int
    distinct_queries: int
    counts: dict[str, int]
    min_events: int
    verdict: NecessityVerdict
    undetermined_reason: str | None = None
    versions: tuple[str, ...] = ()
    unstamped: int = 0

    @property
    def unknown(self) -> int:
        """Unclassifiable rows -- reported separately, never folded into prose."""
        return self.counts.get(RAG_QUERY_OUTCOME_UNKNOWN, 0)

    @property
    def classified(self) -> int:
        """Rows whose served chunks had an attributable source."""
        return self.total - self.unknown

    def shares(self) -> dict[str, float]:
        """Ratios over explicit denominators; no denominator is silently merged."""
        if self.total == 0:
            return {}
        prose = self.counts.get(RAG_QUERY_OUTCOME_DOCUMENT_PROSE, 0)
        structured = self.counts.get(RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED, 0)
        table_rows = self.counts.get(RAG_QUERY_OUTCOME_DOCUMENT_TABLE_ROWS, 0)

        def ratio(numerator: int, denominator: int) -> float:
            return round(numerator / denominator, 4) if denominator else 0.0

        result: dict[str, float] = {
            "unknown_share": ratio(self.unknown, self.total),
            "empty_share": ratio(self.counts.get(RAG_QUERY_OUTCOME_EMPTY, 0), self.total),
            "structured_answered_share": ratio(structured, self.total),
            "structured_fallback_share": ratio(self.counts.get(RAG_QUERY_OUTCOME_STRUCTURED_FALLBACK, 0), self.total),
            "document_table_rows_share": ratio(table_rows, self.total),
            "document_prose_share": ratio(prose, self.total),
            "prose_share_of_classified": ratio(prose, self.classified),
            "sql_answerable_share": ratio(structured + table_rows, self.classified),
        }
        return result

    def confidence_intervals(self) -> dict[str, object]:
        """Wilson 95% confidence intervals for headline shares."""
        if self.total == 0:
            return {}
        prose = self.counts.get(RAG_QUERY_OUTCOME_DOCUMENT_PROSE, 0)
        structured = self.counts.get(RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED, 0)
        table_rows = self.counts.get(RAG_QUERY_OUTCOME_DOCUMENT_TABLE_ROWS, 0)

        prose_ci = wilson_interval(prose, self.classified)
        sql_ci = wilson_interval(structured + table_rows, self.classified)
        unknown_ci = wilson_interval(self.unknown, self.total)
        if prose_ci is None:
            crosses_band = True
        else:
            crosses_band = _prose_share_band(float(prose_ci["low"])) != _prose_share_band(float(prose_ci["high"]))

        return {
            "method": "wilson",
            "level": 0.95,
            "prose_share_of_classified": prose_ci,
            "sql_answerable_share": sql_ci,
            "unknown_share": unknown_ci,
            "prose_ci_crosses_verdict_band": crosses_band,
        }

    def unknown_sensitivity(self) -> dict[str, object]:
        """Bound prose share and verdict if all ``unknown`` rows went either way."""
        if self.total == 0:
            return {}
        prose = self.counts.get(RAG_QUERY_OUTCOME_DOCUMENT_PROSE, 0)
        verdict_non_prose = decide_verdict(total=self.total, classified=self.total, prose=prose, unknown=0)
        verdict_all_prose = decide_verdict(
            total=self.total, classified=self.total, prose=prose + self.unknown, unknown=0
        )
        return {
            "prose_share_min": round(prose / self.total, 4),
            "prose_share_max": round((prose + self.unknown) / self.total, 4),
            "verdict_if_unknown_non_prose": verdict_non_prose.value,
            "verdict_if_unknown_prose": verdict_all_prose.value,
            "verdict_changes": verdict_non_prose != verdict_all_prose,
        }

    def to_dict(self) -> dict[str, object]:
        """Serialize for ``--json`` and for machine-readable evidence artifacts."""
        return {
            "basis": "served_chunks",
            "window_days": self.days,
            "since": self.since.isoformat(),
            "total": self.total,
            "distinct_queries": self.distinct_queries,
            "distinct_query_ratio": round(self.distinct_queries / self.total, 4) if self.total else 0.0,
            "counts": dict(sorted(self.counts.items())),
            "unknown": self.unknown,
            "classified": self.classified,
            "shares": self.shares(),
            "confidence_intervals": self.confidence_intervals(),
            "unknown_sensitivity": self.unknown_sensitivity(),
            "verdict": self.verdict.value,
            "undetermined_reason": self.undetermined_reason,
            "min_events": self.min_events,
            "measurement_versions": list(self.versions),
            "unstamped": self.unstamped,
        }


def collect_traffic(
    session: Session,
    *,
    days: int = DEFAULT_DAYS,
    min_events: int = DEFAULT_MIN_EVENTS,
) -> TrafficReport:
    """Group stored events by outcome; the only write here is none at all."""
    if days <= 0:
        message = "--days must be positive"
        raise ValueError(message)
    if min_events < 0:
        message = "--min-events must not be negative"
        raise ValueError(message)

    since = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=days)
    window = RagQueryEvent.created_at >= since
    rows = session.execute(
        select(RagQueryEvent.outcome, func.count()).where(window).group_by(RagQueryEvent.outcome)
    ).all()
    counts = {str(outcome): int(count) for outcome, count in rows}
    distinct_queries = int(
        session.execute(select(func.count(distinct(RagQueryEvent.query_hash))).where(window)).scalar_one()
    )
    version_rows = session.execute(select(RagQueryEvent.measurement_version).where(window).distinct()).all()
    versions = tuple(sorted(str(row[0]) for row in version_rows if row[0] is not None))
    unstamped = int(
        session.execute(select(func.count()).where(window, RagQueryEvent.measurement_version.is_(None))).scalar_one()
    )
    total = sum(counts.values())

    verdict = decide_verdict(
        total=total,
        classified=total - counts.get(RAG_QUERY_OUTCOME_UNKNOWN, 0),
        prose=counts.get(RAG_QUERY_OUTCOME_DOCUMENT_PROSE, 0),
        unknown=counts.get(RAG_QUERY_OUTCOME_UNKNOWN, 0),
    )
    reason = None
    if total < min_events:
        verdict = NecessityVerdict.UNDETERMINED
        reason = f"only {total} event(s) in window, below --min-events {min_events}"

    return TrafficReport(
        days=days,
        since=since,
        total=total,
        distinct_queries=distinct_queries,
        counts=counts,
        min_events=min_events,
        verdict=verdict,
        undetermined_reason=reason,
        versions=versions,
        unstamped=unstamped,
    )


def _render_uncertainty_lines(report: TrafficReport) -> list[str]:
    """Render Wilson confidence intervals and unknown-row sensitivity bounds."""
    lines: list[str] = []
    intervals = report.confidence_intervals()
    if intervals:
        prose_ci = intervals.get("prose_share_of_classified")
        if isinstance(prose_ci, dict):
            lines.append(f"  prose_share_95ci (wilson, n={prose_ci['n']}): [{prose_ci['low']}, {prose_ci['high']}]")
        sql_ci = intervals.get("sql_answerable_share")
        if isinstance(sql_ci, dict):
            lines.append(f"  sql_answerable_95ci (wilson, n={sql_ci['n']}): [{sql_ci['low']}, {sql_ci['high']}]")
        if intervals.get("prose_ci_crosses_verdict_band"):
            lines.append(
                "  note: 95% Wilson CI spans multiple verdict bands; treat this as observation start, not a conclusion."
            )

    sensitivity = report.unknown_sensitivity()
    if sensitivity:
        lines.append(
            "  unknown_sensitivity (prose_share bounds): "
            f"[{sensitivity['prose_share_min']}, {sensitivity['prose_share_max']}] "
            f"({sensitivity['verdict_if_unknown_non_prose']} .. {sensitivity['verdict_if_unknown_prose']})"
        )
        if sensitivity.get("verdict_changes"):
            lines.append(
                "  note: reassigning unknown rows can flip the verdict; resolve unknown attribution before concluding."
            )
    return lines


def _render_summary(report: TrafficReport) -> str:
    """Render the counts with the measurement limits attached."""
    lines = [
        f"RAG traffic (last {report.days}d, since {report.since.isoformat()})",
        f"  total={report.total}  distinct_queries={report.distinct_queries}",
        f"  verdict={report.verdict.value}  basis=served_chunks",
        f"  measurement_versions={list(report.versions) or ['(none)']}  unstamped={report.unstamped}",
    ]
    if report.undetermined_reason:
        lines.append(f"  reason={report.undetermined_reason}")
    if len(report.versions) > 1:
        lines.append("  note: several system versions are mixed in this window; compare them separately.")
    if report.unstamped:
        lines.append("  note: unstamped rows predate the version contract and are not attributed to any version.")
    for outcome, count in sorted(report.counts.items()):
        lines.append(f"  {outcome}: {count}")
    for name, value in report.shares().items():
        lines.append(f"  {name}: {value}")
    lines.extend(_render_uncertainty_lines(report))
    lines.extend(
        [
            "  note: unknown rows are excluded from the classified denominator, never counted as prose.",
            "  note: table rows returned by search are a proxy for SQL-answerability, not proof of intent.",
            "  note: only rag_ask traffic is observed; CLI and direct DB access are invisible.",
        ]
    )
    return "\n".join(lines)


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Report observed RAG query routing (read-only).")
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS, help="Window length in days.")
    parser.add_argument(
        "--min-events",
        type=int,
        default=DEFAULT_MIN_EVENTS,
        help="Refuse to conclude below this many events.",
    )
    parser.add_argument("--json", action="store_true", help="Output JSON format.")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Aggregate the query ledger without writing anything."""
    args = _parse_args(argv)
    try:
        with get_db_session() as session:
            report = collect_traffic(session, days=args.days, min_events=args.min_events)
    except (SQLAlchemyError, OSError, RuntimeError, ValueError) as exc:
        sys.stderr.write(f"traffic_error: {exc}\n")
        return 2

    if args.json:
        sys.stdout.write(json.dumps(report.to_dict(), ensure_ascii=False) + "\n")
    else:
        sys.stdout.write(_render_summary(report) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
