"""Small invariant pack for crawler data quality regressions."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from sqlalchemy import inspect, text

from src.validators.regression_check_registry import _CHECKS, _SqlCheck
from src.validators.regression_pack_baseline import (
    _BASELINE_CHECK_IDS,
    ALL_SEASONS_SCOPE,
    BASELINE_TABLE,
    BASELINE_TABLE_MISSING,
    UNRECOVERABLE_TABLE,
    _violated_rows,
    compare_against_baseline,
    compare_against_baseline_db,
    compare_unrecoverable,
    compare_unrecoverable_db,
    write_baseline,
    write_baseline_to_db,
    write_unrecoverable,
    write_unrecoverable_to_db,
)
from src.validators.regression_pack_models import (
    BaselineUnreadableError,
    BaselineVerdict,
    QualityRegressionReport,
    QualityRegressionResult,
    UnrecoverableVerdict,
    _adapt_limit_clause,
    _adapt_schema_aliases,
    _append_scope_predicate,
    _missing_columns,
    _PackOptions,
    _scope_predicate,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.engine import Connection
    from sqlalchemy.engine.reflection import Inspector

__all__ = [
    "ALL_SEASONS_SCOPE",
    "BASELINE_TABLE",
    "BASELINE_TABLE_MISSING",
    "UNRECOVERABLE_TABLE",
    "_BASELINE_CHECK_IDS",
    "_CHECKS",
    "BaselineUnreadableError",
    "BaselineVerdict",
    "QualityRegressionReport",
    "QualityRegressionResult",
    "UnrecoverableVerdict",
    "_SqlCheck",
    "_adapt_limit_clause",
    "_adapt_schema_aliases",
    "_violated_rows",
    "compare_against_baseline",
    "compare_against_baseline_db",
    "compare_unrecoverable",
    "compare_unrecoverable_db",
    "render_regression_report",
    "report_to_json",
    "run_regression_pack",
    "write_baseline",
    "write_baseline_to_db",
    "write_unrecoverable",
    "write_unrecoverable_to_db",
]


def run_regression_pack(
    conn: Connection,
    checks: Sequence[_SqlCheck] = _CHECKS,
    *,
    target_date: str | None = None,
    season: int | None = None,
    require_schema: bool = False,
) -> QualityRegressionReport:
    """Run data quality invariants against a SQLAlchemy connection.

    Args:
        conn: Conn.
        checks: Checks.
        target_date: Optional YYYYMMDD target date for game-level checks.
        season: Optional season for season-level checks.
        require_schema: Treat missing tables or columns as failures.

    """
    inspector = inspect(conn)

    table_names = set(inspector.get_table_names())
    options = _PackOptions(target_date=target_date, season=season, require_schema=require_schema)
    results = tuple(_run_check(conn, inspector, table_names, check, options) for check in checks)
    return QualityRegressionReport(results=results)


def render_regression_report(report: QualityRegressionReport) -> str:
    """Report render regression.

    Args:
        report: Report.
        report: Report.
        report: Report.

    Returns:
        String result.

    """
    lines = [
        f"Data quality regression pack: {'PASS' if report.ok else 'FAIL'}",
        f"Checks: {report.check_count}",
        f"Failures: {report.failure_count}",
    ]
    for result in report.results:
        lines.append(f"- {result.check_id}: {result.status} ({result.violation_count} violation(s))")
        if result.message:
            lines.append(f"  {result.message}")
        if result.sample_ids:
            lines.append(f"  Samples: {', '.join(result.sample_ids)}")
    return "\n".join(lines)


def report_to_json(report: QualityRegressionReport) -> str:
    """Report to json.

    Args:
        report: Report.
        report: Report.
        report: Report.

    Returns:
        String result.

    """
    return json.dumps(report.to_dict(), ensure_ascii=False)


def _run_check(
    conn: Connection,
    inspector: Inspector,
    table_names: set[str],
    check: _SqlCheck,
    options: _PackOptions,
) -> QualityRegressionResult:
    missing_status = "fail" if options.require_schema else "skipped"
    if check.table not in table_names:
        return QualityRegressionResult(
            check_id=check.check_id,
            description=check.description,
            status=missing_status,
            violation_count=0,
            message=f"missing table: {check.table}",
        )

    columns = {column["name"] for column in inspector.get_columns(check.table)}
    predicate, params, scope_columns = _scope_predicate(
        check.table,
        target_date=options.target_date,
        season=options.season,
    )
    missing_columns = _missing_columns(columns, (*check.required_columns, *scope_columns))
    if not missing_columns and check.referenced_tables:
        available = set(inspect(conn).get_table_names())
        missing_columns = [f"{name} (table)" for name in check.referenced_tables if name not in available]
    if missing_columns:
        return QualityRegressionResult(
            check_id=check.check_id,
            description=check.description,
            status=missing_status,
            violation_count=0,
            message=f"missing columns on {check.table}: {', '.join(missing_columns)}",
        )

    count_sql = _adapt_schema_aliases(check.count_sql, columns)
    sample_sql = _adapt_schema_aliases(check.sample_sql, columns)
    count_sql = _append_scope_predicate(count_sql, predicate)
    sample_sql = _adapt_limit_clause(
        _append_scope_predicate(sample_sql, predicate),
        conn.dialect.name,
    )
    violation_count = int(conn.execute(text(count_sql), params).scalar_one())
    sample_ids = tuple(str(row[0]) for row in conn.execute(text(sample_sql), params).all())
    status = "pass" if violation_count == 0 else ("warn" if check.informational else "fail")
    message = "ok" if status == "pass" else f"{violation_count} violation(s) found"
    return QualityRegressionResult(
        check_id=check.check_id,
        description=check.description,
        status=status,
        violation_count=violation_count,
        message=message,
        sample_ids=sample_ids,
    )
