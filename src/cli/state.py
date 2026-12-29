"""Operate the external database state ledger used for restore detection.

The ledger lives outside the database on purpose: a snapshot stored inside the
database is restored together with it and cannot witness the restore. Every
command here is read-only with respect to the database; the only file written
is the ledger itself.

Commands
--------
``observe``
    Read the database, compare with the trusted state, and promote the
    observation only when the verdict allows it (or an explicit
    ``--approve --reason`` is given).
``check``
    Compare and report. Writes nothing at all.
``show``
    Print the trusted state, repair approvals, and history.
``record-repair``
    Approve one repair fingerprint (with an evidence file digest).
``explain``
    Record why one regression signature is expected.

Exit codes follow the verdict: 0 MATCH/EXPLAINED, 1 ROLLBACK_SUSPECTED,
2 UNKNOWN or usage error, 3 IDENTITY_MISMATCH.
"""

from __future__ import annotations

# ruff: noqa: T201
import argparse
import json
import os
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

from src.db.engine import get_db_session
from src.services import state_ledger
from src.services.state_ledger import (
    ENVIRONMENT_ENV_VAR,
    LedgerError,
    check,
    load_ledger,
    observe,
    record_explanation,
    record_repair,
)
from src.utils.durable_json import DurableJsonError

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from sqlalchemy.orm import Session

EXIT_USAGE = 2


@contextmanager
def _session_scope() -> Iterator[Session]:
    """Yield a database session. Patched in tests; never used for writes."""
    with get_db_session() as session:
        yield session


def _default_environment() -> str:
    """Return the environment label, defaulting to an explicit 'unspecified'."""
    return os.getenv(ENVIRONMENT_ENV_VAR) or "unspecified"


def _emit(payload: dict[str, Any], *, as_json: bool, human: str) -> None:
    """Print either the JSON payload or a human summary."""
    print(json.dumps(payload, ensure_ascii=False, indent=2) if as_json else human)


def _parse_value(raw: str) -> object:
    """Parse a CLI value as JSON when possible, else keep it as text."""
    try:
        return json.loads(raw)
    except ValueError:
        return raw


def _add_ledger_options(parser: argparse.ArgumentParser, *, with_environment: bool) -> None:
    """Attach the ledger/output options shared by the read commands."""
    parser.add_argument("--ledger", type=Path, default=None, help="Ledger document path.")
    parser.add_argument("--json", action="store_true", help="Print machine-readable JSON.")
    if with_environment:
        parser.add_argument(
            "--environment",
            default=_default_environment(),
            help="Environment label recorded with the observation (production, rehearsal, ...).",
        )


def build_parser() -> argparse.ArgumentParser:
    """Build the ``kbo state`` argument parser."""
    parser = argparse.ArgumentParser(prog="kbo state", description="Inspect and compare the external state ledger.")
    subs = parser.add_subparsers(dest="state_command")

    p_observe = subs.add_parser("observe", help="Record the current state (promotes trusted state only when safe).")
    _add_ledger_options(p_observe, with_environment=True)
    p_observe.add_argument("--approve", action="store_true", help="Promote even when the verdict is suspect.")
    p_observe.add_argument("--reason", default=None, help="Required with --approve.")
    p_observe.add_argument("--dry-run", action="store_true", help="Compute without writing the ledger.")
    p_observe.add_argument(
        "--backup-lineage", default=None, help="Optional backup identifier this state descends from."
    )

    p_check = subs.add_parser("check", help="Compare the database with the ledger (read-only).")
    _add_ledger_options(p_check, with_environment=True)
    p_check.add_argument("--backup-lineage", default=None, help="Optional backup identifier this state descends from.")

    p_show = subs.add_parser("show", help="Print the ledger contents.")
    _add_ledger_options(p_show, with_environment=False)

    p_repair = subs.add_parser("record-repair", help="Approve one repair fingerprint with its evidence digest.")
    _add_ledger_options(p_repair, with_environment=False)
    p_repair.add_argument("--name", required=True, help="Fingerprint name (e.g. allstar_season_rows).")
    p_repair.add_argument("--value", required=True, help="Approved value (JSON or text).")
    p_repair.add_argument("--evidence", type=Path, required=True, help="Supporting artifact to hash.")
    p_repair.add_argument("--reason", required=True, help="Why this repair is approved.")
    p_repair.add_argument("--approval", required=True, help="Approval reference (change id, ticket, ...).")

    p_explain = subs.add_parser("explain", help="Record why one regression signature is expected.")
    _add_ledger_options(p_explain, with_environment=False)
    p_explain.add_argument("--signature", required=True, help="Delta signature, e.g. table.max_id:regression.")
    p_explain.add_argument("--reason", required=True, help="Why the regression is expected.")
    p_explain.add_argument("--approval", required=True, help="Approval reference.")

    return parser


def _run_observe(args: argparse.Namespace) -> int:
    """Execute ``observe`` and return its exit code."""
    if args.approve and not args.reason:
        print("error: --approve requires --reason", flush=True)
        return EXIT_USAGE
    with _session_scope() as session:
        result = observe(
            session,
            path=args.ledger,
            environment=args.environment,
            approve=args.approve,
            reason=args.reason,
            dry_run=args.dry_run,
            backup_lineage=args.backup_lineage,
        )
    human = (
        f"verdict={result.verdict.verdict} promoted={result.promoted} generation={result.generation}\n"
        f"ledger={result.path} sha256={result.ledger_sha256}"
    )
    _emit(result.to_dict(), as_json=args.json, human=human)
    return result.verdict.exit_code


def _run_check(args: argparse.Namespace) -> int:
    """Execute ``check`` and return its exit code."""
    with _session_scope() as session:
        result = check(
            session,
            path=args.ledger,
            environment=args.environment,
            backup_lineage=args.backup_lineage,
        )
    human = f"verdict={result.verdict.verdict}\nledger={result.path}"
    for delta in result.verdict.deltas:
        if delta.classification != state_ledger.DELTA_MATCH:
            human += f"\n  {delta.signature} trusted={delta.trusted!r} observed={delta.observed!r} {delta.detail}"
    _emit(result.to_dict(), as_json=args.json, human=human)
    return result.verdict.exit_code


def _run_show(args: argparse.Namespace) -> int:
    """Execute ``show`` and return its exit code."""
    path = args.ledger
    if path is None:
        path = state_ledger.ledger_path_for(os.getenv("KBO_STATE_DATABASE", "bega_prod"))
    document = load_ledger(path)
    if document is None:
        print(f"error: no ledger at {path}", flush=True)
        return EXIT_USAGE
    payload = {
        "path": str(path),
        "generation": document.generation,
        "identity": document.identity,
        "trusted_captured_at": document.trusted_state.get("observed_at"),
        "repair_history": document.repair_history,
        "explanations": document.explanations,
        "history": document.history[-5:],
    }
    human = (
        f"generation={document.generation} database={document.identity.get('database')} "
        f"environment={document.identity.get('environment')} trusted_at={payload['trusted_captured_at']}\n"
        f"repairs={len(document.repair_history)} explanations={len(document.explanations)}"
    )
    _emit(payload, as_json=args.json, human=human)
    return 0


def _run_record_repair(args: argparse.Namespace) -> int:
    """Execute ``record-repair`` and return its exit code."""
    path = args.ledger
    if path is None:
        path = state_ledger.ledger_path_for(os.getenv("KBO_STATE_DATABASE", "bega_prod"))
    try:
        document = record_repair(
            path=path,
            name=args.name,
            value=_parse_value(args.value),
            evidence_path=args.evidence,
            reason=args.reason,
            approval=args.approval,
        )
    except (LedgerError, DurableJsonError, OSError) as exc:
        print(f"error: {exc}", flush=True)
        return EXIT_USAGE
    _emit(
        {"generation": document.generation, "repairs": len(document.repair_history)},
        as_json=args.json,
        human="repair recorded",
    )
    return 0


def _run_explain(args: argparse.Namespace) -> int:
    """Execute ``explain`` and return its exit code."""
    path = args.ledger
    if path is None:
        path = state_ledger.ledger_path_for(os.getenv("KBO_STATE_DATABASE", "bega_prod"))
    try:
        document = record_explanation(path=path, signature=args.signature, reason=args.reason, approval=args.approval)
    except (LedgerError, DurableJsonError) as exc:
        print(f"error: {exc}", flush=True)
        return EXIT_USAGE
    _emit(
        {"generation": document.generation, "explanations": len(document.explanations)},
        as_json=args.json,
        human="explanation recorded",
    )
    return 0


_COMMANDS = {
    "observe": _run_observe,
    "check": _run_check,
    "show": _run_show,
    "record-repair": _run_record_repair,
    "explain": _run_explain,
}


def main(argv: Sequence[str] | None = None) -> int:
    """Dispatch one ``kbo state`` subcommand."""
    args = build_parser().parse_args(argv)
    if not args.state_command:
        build_parser().print_help()
        return EXIT_USAGE
    try:
        return _COMMANDS[args.state_command](args)
    except DurableJsonError as exc:
        print(f"error: {exc}", flush=True)
        return EXIT_USAGE
