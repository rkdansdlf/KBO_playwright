r"""Track E DR isolated restore rehearsal & verification runner.

Connects ``scripts/maintenance/backup_postgres_databases.py``'s
``verify_isolated_restore()`` with ``src/services/state_ledger.py``
(``collect_identity``, ``collect_index_contract``, ``check``) to execute an
end-to-end isolated PostgreSQL 16 restore rehearsal, verify pgvector/ANN
index contracts, measure RTO/RPO, and emit a JSON or Markdown summary ready
for ``Docs/references/PRODUCTION_RELIABILITY_PHASE2_20261218.md`` §10.3.

Safety invariants:
- Delegates restore execution to ``verify_isolated_restore()``, which refuses
  default port ``5432`` and database ``bega_prod``.
- Forces ``maintenance_work_mem`` (default ``256MB``) and ``--exit-on-error``
  so ``ivfflat`` index creation failures cannot pass silently.
- Never writes to production; only connects to the isolated target URL for
  read-only post-restore verification.

Usage:
    python scripts/maintenance/rehearse_isolated_restore.py \
        --dump /tmp/bega_prod_20261229.dump \
        --port 55432 \
        --db kbo_restore_rehearsal \
        --ledger data/state_ledger/bega_prod.json \
        --markdown-report
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, UTC
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

try:
    from scripts.maintenance.backup_postgres_databases import (
        DEFAULT_DUMP_TIMEOUT_SEC,
        DEFAULT_RESTORE_MAINTENANCE_WORK_MEM,
        verify_isolated_restore,
    )
except ModuleNotFoundError:
    from backup_postgres_databases import (  # type: ignore[no-redef]
        DEFAULT_DUMP_TIMEOUT_SEC,
        DEFAULT_RESTORE_MAINTENANCE_WORK_MEM,
        verify_isolated_restore,
    )

logger = logging.getLogger("dr_rehearsal")

DEFAULT_REHEARSAL_HOST = "127.0.0.1"
DEFAULT_REHEARSAL_PORT = 55432
DEFAULT_REHEARSAL_DB = "kbo_restore_rehearsal"
DEFAULT_REHEARSAL_USER = "postgres"
DEFAULT_ENVIRONMENT = "rehearsal"


@dataclass
class RehearsalReport:
    """Structured result of a Track E isolated restore rehearsal."""

    started_at_utc: str
    finished_at_utc: str
    dump_path: str
    dump_size_bytes: int
    dump_mtime_utc: str | None
    rpo_age_sec: float | None
    target_host: str
    target_port: int
    target_db: str
    maintenance_work_mem: str
    jobs: int
    dry_run: bool
    skip_restore: bool
    restore_elapsed_sec: float
    verify_elapsed_sec: float
    total_rto_sec: float
    restore_cmd: list[str]
    identity: dict[str, Any] = field(default_factory=dict)
    index_contract: dict[str, Any] = field(default_factory=dict)
    ann_contract_ok: bool = False
    ann_contract_issues: list[str] = field(default_factory=list)
    state_check: dict[str, Any] | None = None
    rehearsal_passed: bool = False
    failure_reasons: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_markdown(self) -> str:
        """Render a concise §10.3 Markdown block for PRODUCTION_RELIABILITY_PHASE2 docs."""
        ext = self.index_contract.get("extension")
        indexes = self.index_contract.get("indexes") or {}
        idx_summary = (
            ", ".join(
                f"`{name}` ({info.get('method')}, {', '.join(info.get('options') or [])})"
                for name, info in indexes.items()
            )
            or "없음"
        )
        verdict = (self.state_check or {}).get("verdict", "SKIPPED")
        exit_code = (self.state_check or {}).get("exit_code", "-")
        markers = ((self.state_check or {}).get("observed") or {}).get("markers") or {}
        game_rows = markers.get("game.row_count", "-")
        rag_rows = markers.get("rag_chunks.row_count", "-")
        sys_id = self.identity.get("system_identifier", "-")
        status_label = "PASS" if self.rehearsal_passed else "FAIL"
        lines = [
            f"### Track E DR 복원 리허설 기록 ({self.finished_at_utc}) — {status_label}",
            f"- **대상 덤프**: `{self.dump_path}` ({self.dump_size_bytes / 1048576:.1f} MB, mtime `{self.dump_mtime_utc or '-'}`)",
            f"- **격리 대상**: `{self.target_host}:{self.target_port}/{self.target_db}` (`system_identifier={sys_id}`)",
            f"- **복원 옵션**: `maintenance_work_mem={self.maintenance_work_mem}`, `jobs={self.jobs}`, `--exit-on-error`",
            f"- **RTO / RPO**: 복원 `{self.restore_elapsed_sec:.1f}s` + 검증 `{self.verify_elapsed_sec:.1f}s` = 총 RTO `{self.total_rto_sec:.1f}s` / 덤프 기준 RPO `{f'{self.rpo_age_sec:.0f}s' if self.rpo_age_sec is not None else '-'}`",
            f"- **ANN 인덱스 계약**: `pgvector={ext}`, 인덱스 {idx_summary} ({'OK' if self.ann_contract_ok else 'FAIL'})",
            f"- **행 수 마커**: `game.row_count={game_rows}`, `rag_chunks.row_count={rag_rows}`",
            f"- **상태 원장 판정 (`state check`)**: `{verdict}` (exit `{exit_code}`)",
        ]
        if self.failure_reasons:
            lines.append(f"- **실패 사유**: {'; '.join(self.failure_reasons)}")
        return "\n".join(lines)


def build_rehearsal_db_url(
    *,
    host: str,
    port: int,
    database: str,
    user: str,
    password: str | None = None,
) -> str:
    """Build a SQLAlchemy PostgreSQL URL for the isolated rehearsal cluster."""
    if port == 5432 or database == "bega_prod":
        msg = "Refusing to build rehearsal DB URL for port 5432 or database 'bega_prod'"
        raise ValueError(msg)
    auth = quote_plus(user)
    if password:
        auth = f"{auth}:{quote_plus(password)}"
    return f"postgresql+psycopg://{auth}@{host}:{port}/{database}"


def evaluate_ann_contract(
    contract: dict[str, Any],
    *,
    expected_extension: str | None = None,
    expected_method: str = "ivfflat",
    expected_table: str = "rag_chunks",
) -> tuple[bool, list[str]]:
    """Validate the ``collect_index_contract()`` result for pgvector + ANN indexes."""
    issues: list[str] = []
    if not contract.get("supported"):
        issues.append("PostgreSQL index contract is not supported on target connection")
        return False, issues

    ext = contract.get("extension")
    if not ext:
        issues.append("pgvector extension is missing")
    elif expected_extension and ext != expected_extension:
        issues.append(f"pgvector extension mismatch: expected {expected_extension}, got {ext}")

    indexes = contract.get("indexes") or {}
    matching = [
        name
        for name, meta in indexes.items()
        if meta.get("method") == expected_method and meta.get("table") == expected_table
    ]
    if not matching:
        issues.append(
            f"No {expected_method} index found on table '{expected_table}' (found indexes: {sorted(indexes.keys())})"
        )
    return len(issues) == 0, issues


def _open_session(db_url: str) -> Any:
    """Create a SQLAlchemy Session bound to the isolated rehearsal database."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    engine = create_engine(db_url, pool_pre_ping=True)
    return sessionmaker(bind=engine)()


def _non_identity_unexplained(unexplained: list[str]) -> list[str]:
    """Return unexplained delta signatures other than cluster identity.

    ``state_ledger.Delta.signature`` is ``"<key>:<classification>"``, so an
    identity mismatch is reported as ``"identity:regression"``. Isolated
    rehearsal clusters are expected to differ in ``system_identifier`` and
    database name; any other unexplained delta still fails the rehearsal.
    """
    return [sig for sig in unexplained if not sig.startswith(("identity:", "system_identifier", "database"))]


def _run_post_restore_verification(
    db_url: str,
    *,
    ledger_path: Path | None,
    environment: str,
    backup_lineage: str,
    expected_extension: str | None,
    expected_method: str,
    expected_table: str,
    allow_identity_mismatch: bool,
) -> tuple[dict[str, Any], dict[str, Any], bool, list[str], dict[str, Any], list[str]]:
    """Run ``collect_identity``, ``collect_index_contract``, and ``state_ledger.check``."""
    from src.services import state_ledger

    session = _open_session(db_url)
    try:
        identity = state_ledger.collect_identity(
            session,
            environment=environment,
            backup_lineage=backup_lineage,
        )
        index_contract = state_ledger.collect_index_contract(session)
        ann_ok, ann_issues = evaluate_ann_contract(
            index_contract,
            expected_extension=expected_extension,
            expected_method=expected_method,
            expected_table=expected_table,
        )
        check_result = state_ledger.check(
            session,
            path=ledger_path,
            environment=environment,
        )
        check_dict = check_result.to_dict()
    finally:
        bind = getattr(session, "bind", None)
        session.close()
        if bind is not None:
            bind.dispose()

    failures: list[str] = []
    if not ann_ok:
        failures.extend(ann_issues)

    verdict = check_dict.get("verdict")
    unexplained = check_dict.get("unexplained") or []
    if verdict == "ROLLBACK_SUSPECTED":
        failures.append(f"state check returned ROLLBACK_SUSPECTED (unexplained={unexplained})")
    elif verdict == "IDENTITY_MISMATCH":
        if not allow_identity_mismatch:
            failures.append(
                "state check returned IDENTITY_MISMATCH (pass --allow-identity-mismatch for isolated cluster)"
            )
        else:
            # Isolated initdb cluster naturally has a different system_identifier/database,
            # but non-identity unexplained deltas (e.g. marker regression) must still fail.
            non_identity = _non_identity_unexplained(unexplained)
            if non_identity:
                failures.append(f"state check had unexplained non-identity deltas: {non_identity}")
    elif verdict == "UNKNOWN" and ledger_path is not None:
        failures.append(f"state check returned UNKNOWN for ledger {ledger_path}")

    return identity, index_contract, ann_ok, ann_issues, check_dict, failures


def run_rehearsal(
    dump_path: Path,
    *,
    target_host: str = DEFAULT_REHEARSAL_HOST,
    target_port: int = DEFAULT_REHEARSAL_PORT,
    target_db: str = DEFAULT_REHEARSAL_DB,
    target_user: str = DEFAULT_REHEARSAL_USER,
    target_password: str | None = None,
    maintenance_work_mem: str = DEFAULT_RESTORE_MAINTENANCE_WORK_MEM,
    jobs: int = 1,
    timeout: int = DEFAULT_DUMP_TIMEOUT_SEC,
    ledger_path: Path | None = None,
    environment: str = DEFAULT_ENVIRONMENT,
    expected_extension: str | None = "0.8.6",
    expected_method: str = "ivfflat",
    expected_table: str = "rag_chunks",
    allow_identity_mismatch: bool = True,
    dry_run: bool = False,
    skip_restore: bool = False,
) -> RehearsalReport:
    """Execute isolated restore rehearsal + post-restore verification and measure RTO."""
    started_dt = datetime.now(UTC)
    t0 = time.monotonic()

    if not dry_run and not skip_restore and not dump_path.exists():
        msg = f"Dump file does not exist: {dump_path}"
        raise FileNotFoundError(msg)

    dump_size = dump_path.stat().st_size if dump_path.exists() else 0
    if dump_path.exists():
        mtime_dt = datetime.fromtimestamp(dump_path.stat().st_mtime, tz=UTC)
        dump_mtime_utc: str | None = mtime_dt.isoformat()
        rpo_age_sec: float | None = max(0.0, (started_dt - mtime_dt).total_seconds())
    else:
        dump_mtime_utc = None
        rpo_age_sec = None

    restore_t0 = time.monotonic()
    restore_cmd = verify_isolated_restore(
        dump_path,
        target_port=target_port,
        target_db=target_db,
        target_user=target_user,
        target_host=target_host,
        maintenance_work_mem=maintenance_work_mem,
        jobs=jobs,
        timeout=timeout,
        dry_run=dry_run or skip_restore,
    )
    restore_elapsed = 0.0 if (dry_run or skip_restore) else time.monotonic() - restore_t0

    identity: dict[str, Any] = {}
    index_contract: dict[str, Any] = {}
    ann_ok = False
    ann_issues: list[str] = []
    state_check_dict: dict[str, Any] | None = None
    failure_reasons: list[str] = []

    verify_t0 = time.monotonic()
    if dry_run:
        # Validate target URL safety guard even in dry-run mode.
        build_rehearsal_db_url(
            host=target_host,
            port=target_port,
            database=target_db,
            user=target_user,
            password=target_password,
        )
        verify_elapsed = 0.0
        rehearsal_passed = True
    else:
        db_url = build_rehearsal_db_url(
            host=target_host,
            port=target_port,
            database=target_db,
            user=target_user,
            password=target_password,
        )
        (
            identity,
            index_contract,
            ann_ok,
            ann_issues,
            state_check_dict,
            failure_reasons,
        ) = _run_post_restore_verification(
            db_url,
            ledger_path=ledger_path,
            environment=environment,
            backup_lineage=dump_path.name,
            expected_extension=expected_extension,
            expected_method=expected_method,
            expected_table=expected_table,
            allow_identity_mismatch=allow_identity_mismatch,
        )
        verify_elapsed = time.monotonic() - verify_t0
        rehearsal_passed = len(failure_reasons) == 0

    total_rto = time.monotonic() - t0 if not dry_run else 0.0
    finished_dt = datetime.now(UTC)

    return RehearsalReport(
        started_at_utc=started_dt.isoformat(),
        finished_at_utc=finished_dt.isoformat(),
        dump_path=str(dump_path),
        dump_size_bytes=dump_size,
        dump_mtime_utc=dump_mtime_utc,
        rpo_age_sec=rpo_age_sec,
        target_host=target_host,
        target_port=target_port,
        target_db=target_db,
        maintenance_work_mem=maintenance_work_mem,
        jobs=jobs,
        dry_run=dry_run,
        skip_restore=skip_restore,
        restore_elapsed_sec=round(restore_elapsed, 3),
        verify_elapsed_sec=round(verify_elapsed, 3),
        total_rto_sec=round(total_rto, 3),
        restore_cmd=restore_cmd,
        identity=identity,
        index_contract=index_contract,
        ann_contract_ok=ann_ok,
        ann_contract_issues=ann_issues,
        state_check=state_check_dict,
        rehearsal_passed=rehearsal_passed,
        failure_reasons=failure_reasons,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Track E isolated PostgreSQL restore rehearsal and verify ANN/state ledger."
    )
    parser.add_argument("--dump", type=Path, required=True, help="Path to custom-format .dump archive.")
    parser.add_argument("--host", default=DEFAULT_REHEARSAL_HOST, help="Isolated PG host.")
    parser.add_argument("--port", type=int, default=DEFAULT_REHEARSAL_PORT, help="Isolated PG port (non-5432).")
    parser.add_argument("--db", default=DEFAULT_REHEARSAL_DB, help="Isolated target DB name (non-bega_prod).")
    parser.add_argument("--user", default=DEFAULT_REHEARSAL_USER, help="Isolated PG user.")
    parser.add_argument(
        "--maintenance-work-mem",
        default=DEFAULT_RESTORE_MAINTENANCE_WORK_MEM,
        help="PGOPTIONS maintenance_work_mem for pg_restore (default: 256MB).",
    )
    parser.add_argument("--jobs", type=int, default=1, help="pg_restore parallelism (-j).")
    parser.add_argument("--timeout", type=int, default=DEFAULT_DUMP_TIMEOUT_SEC, help="Restore timeout in seconds.")
    parser.add_argument("--ledger", type=Path, default=None, help="Optional state ledger JSON path.")
    parser.add_argument("--environment", default=DEFAULT_ENVIRONMENT, help="Environment label for state ledger.")
    parser.add_argument(
        "--expected-extension", default="0.8.6", help="Expected pgvector version (empty to skip version check)."
    )
    parser.add_argument("--expected-method", default="ivfflat", help="Expected ANN index access method.")
    parser.add_argument("--expected-table", default="rag_chunks", help="Expected table carrying the ANN index.")
    parser.add_argument(
        "--strict-identity",
        action="store_true",
        help="Fail on IDENTITY_MISMATCH (by default isolated clusters allow identity-only mismatch).",
    )
    parser.add_argument("--skip-restore", action="store_true", help="Skip pg_restore and run verification only.")
    parser.add_argument(
        "--dry-run", action="store_true", help="Validate arguments and print planned command without executing."
    )
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit full JSON report to stdout.")
    parser.add_argument("--markdown-report", action="store_true", help="Emit §10.3 Markdown summary block.")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

    report = run_rehearsal(
        args.dump,
        target_host=args.host,
        target_port=args.port,
        target_db=args.db,
        target_user=args.user,
        target_password=os.environ.get("KBO_REHEARSAL_PGPASSWORD"),
        maintenance_work_mem=args.maintenance_work_mem,
        jobs=args.jobs,
        timeout=args.timeout,
        ledger_path=args.ledger,
        environment=args.environment,
        expected_extension=args.expected_extension or None,
        expected_method=args.expected_method,
        expected_table=args.expected_table,
        allow_identity_mismatch=not args.strict_identity,
        dry_run=args.dry_run,
        skip_restore=args.skip_restore,
    )

    if args.as_json:
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    elif args.markdown_report:
        print(report.to_markdown())
    else:
        print(report.to_markdown())

    return 0 if report.rehearsal_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
