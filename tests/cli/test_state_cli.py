"""CLI contract tests for ``kbo state`` (restore detection, OBSERVE only)."""

from __future__ import annotations

import json
from contextlib import contextmanager
from typing import TYPE_CHECKING

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from src.cli import state as state_cli
from src.cli.kbo import main as master_main
from src.services import state_ledger
from src.services.state_ledger import FingerprintSpec

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

TABLES = {
    "correction_audit_trail": "id integer primary key",
    "crawl_execution_runs": "id integer primary key",
    "rag_chunks": "id integer primary key",
    "game": "id integer primary key",
    "crawl_dead_letters": "id integer primary key",
    "notification_incidents": "id integer primary key",
    "notification_deliveries": "id integer primary key",
    "schema_migrations": "version integer",
    "repair_sentinel": "value integer",
}

SENTINEL = FingerprintSpec("sentinel", "test fingerprint", "select max(value) from repair_sentinel")
CONTRACT = {
    "supported": True,
    "extension": "0.8.6",
    "indexes": {
        "idx": {"table": "rag_chunks", "method": "ivfflat", "opclass": "vector_cosine_ops", "options": ["lists=100"]}
    },
}


@pytest.fixture
def ledger_path(tmp_path: Path) -> Path:
    """Path of the ledger document under test."""
    return tmp_path / "ledger.json"


@pytest.fixture
def session(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Session]:
    """SQLite session with marker tables, wired into the CLI."""
    engine = create_engine(f"sqlite:///{tmp_path / 'cli.db'}")
    with engine.begin() as conn:
        for table, columns in TABLES.items():
            conn.execute(text(f"create table {table} ({columns})"))
        conn.execute(text("insert into schema_migrations (version) values (73)"))
    active = Session(engine)

    @contextmanager
    def scope() -> Iterator[Session]:
        yield active

    monkeypatch.setattr(state_cli, "_session_scope", scope)
    monkeypatch.setattr(state_ledger, "collect_index_contract", lambda _session: dict(CONTRACT))
    monkeypatch.setattr(state_ledger, "DEFAULT_FINGERPRINTS", (SENTINEL,))
    try:
        yield active
    finally:
        active.close()
        engine.dispose()


def _writes(engine_session: Session, sql: str) -> None:
    """Apply a test mutation on the session's engine."""
    with engine_session.get_bind().begin() as conn:
        conn.execute(text(sql))


class TestStateCli:
    def test_observe_creates_the_ledger(
        self, session: Session, ledger_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code = state_cli.main(["observe", "--ledger", str(ledger_path), "--json"])
        payload = json.loads(capsys.readouterr().out)
        assert code == 0
        assert payload["verdict"] == "MATCH"
        assert payload["promoted"] is True
        assert ledger_path.exists()

    def test_check_matches_after_observe(self, session: Session, ledger_path: Path) -> None:
        state_cli.main(["observe", "--ledger", str(ledger_path)])
        assert state_cli.main(["check", "--ledger", str(ledger_path)]) == 0

    def test_check_detects_a_regression(self, session: Session, ledger_path: Path) -> None:
        _writes(session, "insert into correction_audit_trail (id) values (5)")
        state_cli.main(["observe", "--ledger", str(ledger_path)])
        _writes(session, "delete from correction_audit_trail")
        assert state_cli.main(["check", "--ledger", str(ledger_path)]) == 1

    def test_check_without_ledger_is_unknown(self, session: Session, ledger_path: Path) -> None:
        assert state_cli.main(["check", "--ledger", str(ledger_path)]) == 2
        assert not ledger_path.exists()

    def test_corrupt_ledger_is_refused(
        self, session: Session, ledger_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        state_cli.main(["observe", "--ledger", str(ledger_path)])
        payload = json.loads(ledger_path.read_text(encoding="utf-8"))
        payload["generation"] = 99
        ledger_path.write_text(json.dumps(payload), encoding="utf-8")
        original = ledger_path.read_bytes()
        assert state_cli.main(["check", "--ledger", str(ledger_path)]) == 2
        assert "error:" in capsys.readouterr().out
        assert ledger_path.read_bytes() == original

    def test_approve_requires_a_reason(self, session: Session, ledger_path: Path) -> None:
        assert state_cli.main(["observe", "--ledger", str(ledger_path), "--approve"]) == 2

    def test_record_repair_requires_a_ledger(self, tmp_path: Path) -> None:
        evidence = tmp_path / "e.txt"
        evidence.write_text("x", encoding="utf-8")
        code = state_cli.main(
            [
                "record-repair",
                "--ledger",
                str(tmp_path / "missing.json"),
                "--name",
                "sentinel",
                "--value",
                "1",
                "--evidence",
                str(evidence),
                "--reason",
                "r",
                "--approval",
                "a",
            ]
        )
        assert code == 2

    def test_show_reports_the_trusted_generation(
        self, session: Session, ledger_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        state_cli.main(["observe", "--ledger", str(ledger_path)])
        capsys.readouterr()
        assert state_cli.main(["show", "--ledger", str(ledger_path), "--json"]) == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["generation"] == 1
        assert payload["trusted_captured_at"]

    def test_show_without_ledger_is_an_error(self, tmp_path: Path) -> None:
        assert state_cli.main(["show", "--ledger", str(tmp_path / "none.json")]) == 2

    def test_explain_turns_a_regression_into_explained(self, session: Session, ledger_path: Path) -> None:
        _writes(session, "insert into crawl_execution_runs (id) values (5)")
        state_cli.main(["observe", "--ledger", str(ledger_path)])
        _writes(session, "delete from crawl_execution_runs")
        assert state_cli.main(["check", "--ledger", str(ledger_path)]) == 1
        code = state_cli.main(
            [
                "explain",
                "--ledger",
                str(ledger_path),
                "--signature",
                "crawl_execution_runs.max_id:regression",
                "--reason",
                "known cleanup",
                "--approval",
                "CHG-1",
            ]
        )
        assert code == 0
        assert state_cli.main(["check", "--ledger", str(ledger_path)]) == 0

    def test_master_cli_dispatches_state(self, session: Session, ledger_path: Path) -> None:
        assert master_main(["state", "observe", "--ledger", str(ledger_path)]) == 0
        assert master_main(["state", "check", "--ledger", str(ledger_path)]) == 0

    def test_check_compares_the_optional_backup_lineage(
        self, session: Session, ledger_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert state_cli.main(["observe", "--ledger", str(ledger_path), "--backup-lineage", "backup-a"]) == 0
        assert state_cli.main(["check", "--ledger", str(ledger_path), "--backup-lineage", "backup-a"]) == 0
        assert state_cli.main(["check", "--ledger", str(ledger_path)]) == 0
        capsys.readouterr()
        code = state_cli.main(["check", "--ledger", str(ledger_path), "--backup-lineage", "backup-b", "--json"])
        payload = json.loads(capsys.readouterr().out)
        assert code == 1
        assert payload["verdict"] == "ROLLBACK_SUSPECTED"
        assert payload["observed"]["identity"]["backup_lineage"] == "backup-b"

    def test_master_cli_forwards_help(self) -> None:
        with pytest.raises(SystemExit) as excinfo:
            master_main(["state", "--help"])
        assert excinfo.value.code == 0
