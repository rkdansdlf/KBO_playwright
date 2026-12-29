"""Contract tests for the restore-detection state ledger.

These tests pin the properties that make the ledger trustworthy:

* a regression is never promoted to trusted state automatically;
* a lost repair fingerprint is detected even while MAX(id) keeps growing;
* a plain row-count decrease is a warning, not a rollback verdict;
* an unavailable signal is UNKNOWN, never a match;
* a corrupted or missing ledger is refused, never re-initialised from the DB.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest
from sqlalchemy import create_engine, text

from src.services import state_ledger
from src.services.state_ledger import (
    APPEND_ONLY_MARKERS,
    DEFAULT_FINGERPRINTS,
    ROW_COUNT_MARKERS,
    SCHEMA_MARKERS,
    FingerprintSpec,
    LedgerDocument,
    LedgerGenerationConflictError,
    ObserveResult,
    Verdict,
    check,
    load_ledger,
    observe,
    record_explanation,
    record_repair,
    save_ledger,
)
from src.utils.durable_json import DurableJsonError

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from sqlalchemy.engine import Engine
    from sqlalchemy.orm import Session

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

SENTINEL = FingerprintSpec("sentinel", "test repair fingerprint", "select max(value) from repair_sentinel")

CONTRACT = {
    "supported": True,
    "extension": "0.8.6",
    "indexes": {
        "idx": {"table": "rag_chunks", "method": "ivfflat", "opclass": "vector_cosine_ops", "options": ["lists=100"]}
    },
}


@pytest.fixture
def engine(tmp_path: Path) -> Iterator[Engine]:
    """File-backed SQLite engine with every marker table present."""
    eng = create_engine(f"sqlite:///{tmp_path / 'ledger_test.db'}")
    with eng.begin() as conn:
        for table, columns in TABLES.items():
            conn.execute(text(f"create table {table} ({columns})"))
        conn.execute(text("insert into schema_migrations (version) values (70), (73)"))
    try:
        yield eng
    finally:
        eng.dispose()


@pytest.fixture
def session(engine: Engine) -> Iterator[Session]:
    """Session bound to the marker database."""
    from sqlalchemy.orm import Session as OrmSession

    active = OrmSession(engine)
    try:
        yield active
    finally:
        active.close()


@pytest.fixture(autouse=True)
def _fake_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace the PostgreSQL-only index probe with a fixed contract."""
    monkeypatch.setattr(state_ledger, "collect_index_contract", lambda _session: dict(CONTRACT))


def _seed(engine: Engine, table: str, rows: str) -> None:
    with engine.begin() as conn:
        conn.execute(text(f"insert into {table} values {rows}"))


def _observe(session: Session, path: Path, **kwargs: object) -> ObserveResult:
    return observe(session, path=path, fingerprint_specs=[SENTINEL], **kwargs)  # type: ignore[arg-type]


class TestVerdicts:
    def test_first_observe_creates_generation_one(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        result = _observe(session, path)
        assert result.verdict.verdict == state_ledger.VERDICT_MATCH
        assert result.promoted is True
        assert result.generation == 1
        stored = load_ledger(path)
        assert stored is not None
        assert stored.generation == 1

    def test_growth_is_match_and_promotes(self, session: Session, engine: Engine, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _seed(engine, "correction_audit_trail", "(10)")
        _observe(session, path)
        _seed(engine, "correction_audit_trail", "(11)")
        result = _observe(session, path)
        assert result.verdict.verdict == state_ledger.VERDICT_MATCH
        assert result.promoted is True
        assert result.generation == 2

    def test_max_id_regression_is_rollback_suspected(self, session: Session, engine: Engine, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _seed(engine, "correction_audit_trail", "(10), (11), (12)")
        _observe(session, path)
        with engine.begin() as conn:
            conn.execute(text("delete from correction_audit_trail where id = 12"))
        result = _observe(session, path)
        assert result.verdict.verdict == state_ledger.VERDICT_ROLLBACK
        assert "correction_audit_trail.max_id" in {d.key for d in result.verdict.unexplained}

    def test_repair_fingerprint_loss_is_detected_while_ids_grow(
        self, session: Session, engine: Engine, tmp_path: Path
    ) -> None:
        """The key property: MAX(id) growth cannot hide a lost repair."""
        path = tmp_path / "ledger.json"
        _seed(engine, "repair_sentinel", "(838)")
        _observe(session, path)
        evidence = tmp_path / "evidence.txt"
        evidence.write_text("approved repair evidence", encoding="utf-8")
        record_repair(
            path=path,
            name="sentinel",
            value=838,
            evidence_path=evidence,
            reason="bbhp correction",
            approval="APPROVED-1",
        )
        with engine.begin() as conn:
            conn.execute(text("update repair_sentinel set value = 0"))
            conn.execute(text("insert into correction_audit_trail values (99)"))
        result = _observe(session, path)
        assert result.verdict.verdict == state_ledger.VERDICT_ROLLBACK
        assert "fingerprint:sentinel" in {d.key for d in result.verdict.unexplained}

    def test_row_count_decrease_alone_is_a_warning_not_a_rollback(
        self, session: Session, engine: Engine, tmp_path: Path
    ) -> None:
        path = tmp_path / "ledger.json"
        _seed(engine, "game", "(1), (2), (3)")
        _observe(session, path)
        with engine.begin() as conn:
            conn.execute(text("delete from game where id = 2"))
        result = _observe(session, path)
        assert result.verdict.verdict == state_ledger.VERDICT_MATCH
        assert any("row count" in warning for warning in result.verdict.warnings)

    def test_unavailable_signal_is_unknown(self, session: Session, engine: Engine, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path)
        with engine.begin() as conn:
            conn.execute(text("drop table notification_deliveries"))
        result = _observe(session, path)
        assert result.verdict.verdict == state_ledger.VERDICT_UNKNOWN
        assert result.promoted is False

    def test_schema_marker_regression_is_rollback(self, session: Session, engine: Engine, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path)
        with engine.begin() as conn:
            conn.execute(text("delete from schema_migrations where version = 73"))
        result = _observe(session, path)
        assert result.verdict.verdict == state_ledger.VERDICT_ROLLBACK
        assert "schema_migrations.max_version" in {d.key for d in result.verdict.unexplained}

    def test_contract_change_is_rollback(
        self, session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path)
        changed = {**CONTRACT, "indexes": {}}
        monkeypatch.setattr(state_ledger, "collect_index_contract", lambda _session: changed)
        result = _observe(session, path)
        assert result.verdict.verdict == state_ledger.VERDICT_ROLLBACK
        assert "index_contract" in {d.key for d in result.verdict.unexplained}

    def test_identity_mismatch_is_reported_and_not_promoted(self, tmp_path: Path) -> None:
        from sqlalchemy.orm import Session as OrmSession

        first = create_engine(f"sqlite:///{tmp_path / 'a.db'}")
        second = create_engine(f"sqlite:///{tmp_path / 'b.db'}")
        for eng in (first, second):
            with eng.begin() as conn:
                for table, columns in TABLES.items():
                    conn.execute(text(f"create table {table} ({columns})"))
        path = tmp_path / "ledger.json"
        with OrmSession(first) as sa, OrmSession(second) as sb:
            _observe(sa, path)
            result = _observe(sb, path)
        assert result.verdict.verdict == state_ledger.VERDICT_IDENTITY_MISMATCH
        assert result.promoted is False
        stored = load_ledger(path)
        assert stored is not None
        assert stored.trusted_state["identity"]["database"].endswith("a.db")
        first.dispose()
        second.dispose()

    def test_observe_preserves_trusted_state_on_suspicion(
        self, session: Session, engine: Engine, tmp_path: Path
    ) -> None:
        path = tmp_path / "ledger.json"
        _seed(engine, "correction_audit_trail", "(10)")
        _observe(session, path)
        trusted_before = load_ledger(path).trusted_state  # type: ignore[union-attr]
        with engine.begin() as conn:
            conn.execute(text("delete from correction_audit_trail"))
        _observe(session, path)
        stored = load_ledger(path)
        assert stored is not None
        assert stored.trusted_state == trusted_before
        assert stored.observed_state["markers"]["correction_audit_trail.max_id"] is None

    def test_explicit_approval_promotes_despite_rollback(
        self, session: Session, engine: Engine, tmp_path: Path
    ) -> None:
        path = tmp_path / "ledger.json"
        _seed(engine, "correction_audit_trail", "(10)")
        _observe(session, path)
        with engine.begin() as conn:
            conn.execute(text("delete from correction_audit_trail"))
        result = _observe(session, path, approve=True, reason="accepted post-restore baseline")
        assert result.verdict.verdict == state_ledger.VERDICT_ROLLBACK
        assert result.promoted is True


class TestCheckIsReadOnly:
    def test_check_does_not_write_the_ledger(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path)
        before = path.read_bytes()
        check(session, path=path, fingerprint_specs=[SENTINEL])
        assert path.read_bytes() == before

    def test_check_does_not_create_a_missing_ledger(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "missing.json"
        result = check(session, path=path, fingerprint_specs=[SENTINEL])
        assert result.verdict.verdict == state_ledger.VERDICT_UNKNOWN
        assert not path.exists()

    def test_check_reports_rollback_without_writing(self, session: Session, engine: Engine, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _seed(engine, "correction_audit_trail", "(10)")
        _observe(session, path)
        before = path.read_bytes()
        with engine.begin() as conn:
            conn.execute(text("delete from correction_audit_trail"))
        result = check(session, path=path, fingerprint_specs=[SENTINEL])
        assert result.verdict.verdict == state_ledger.VERDICT_ROLLBACK
        assert path.read_bytes() == before


class TestExplanations:
    def test_explained_requires_an_explicit_approval_record(
        self, session: Session, engine: Engine, tmp_path: Path
    ) -> None:
        path = tmp_path / "ledger.json"
        _seed(engine, "correction_audit_trail", "(10)")
        _observe(session, path)
        with engine.begin() as conn:
            conn.execute(text("delete from correction_audit_trail"))
        record_explanation(
            path=path, signature="correction_audit_trail.max_id:regression", reason="known cleanup", approval="CHG-1"
        )
        result = check(session, path=path, fingerprint_specs=[SENTINEL])
        assert result.verdict.verdict == state_ledger.VERDICT_EXPLAINED

    def test_explanation_does_not_hide_other_regressions(
        self, session: Session, engine: Engine, tmp_path: Path
    ) -> None:
        path = tmp_path / "ledger.json"
        _seed(engine, "correction_audit_trail", "(10)")
        _seed(engine, "crawl_execution_runs", "(5)")
        _observe(session, path)
        with engine.begin() as conn:
            conn.execute(text("delete from correction_audit_trail"))
            conn.execute(text("delete from crawl_execution_runs"))
        record_explanation(
            path=path, signature="correction_audit_trail.max_id:regression", reason="known cleanup", approval="CHG-1"
        )
        result = check(session, path=path, fingerprint_specs=[SENTINEL])
        assert result.verdict.verdict == state_ledger.VERDICT_ROLLBACK
        assert [d.key for d in result.verdict.unexplained] == ["crawl_execution_runs.max_id"]


class TestLedgerDurability:
    def test_corrupted_ledger_is_refused_and_preserved(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path)
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["trusted_state"]["markers"]["game.max_id"] = 999999
        path.write_text(json.dumps(payload), encoding="utf-8")
        original = path.read_bytes()
        with pytest.raises(DurableJsonError):
            load_ledger(path)
        with pytest.raises(DurableJsonError):
            _observe(session, path)
        assert path.read_bytes() == original

    def test_generation_conflict_is_rejected(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path)
        current = load_ledger(path)
        assert current is not None
        stale = LedgerDocument(
            generation=current.generation + 1,
            identity=current.identity,
            trusted_state=current.trusted_state,
        )
        with pytest.raises(LedgerGenerationConflictError):
            save_ledger(path, stale, expected_generation=0)

    def test_atomic_write_leaves_no_temp_files(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path)
        leftovers = [p.name for p in tmp_path.iterdir() if p.name.endswith(".tmp")]
        assert leftovers == []
        assert path.exists()

    def test_missing_ledger_is_not_auto_created_by_load(self, tmp_path: Path) -> None:
        assert load_ledger(tmp_path / "nope.json") is None

    def test_record_repair_requires_a_ledger(self, tmp_path: Path) -> None:
        evidence = tmp_path / "e.txt"
        evidence.write_text("x", encoding="utf-8")
        with pytest.raises(state_ledger.LedgerError):
            record_repair(
                path=tmp_path / "nope.json", name="sentinel", value=1, evidence_path=evidence, reason="r", approval="a"
            )

    def test_record_repair_is_append_only_history(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path)
        evidence = tmp_path / "e.txt"
        evidence.write_text("x", encoding="utf-8")
        record_repair(path=path, name="sentinel", value=7, evidence_path=evidence, reason="r", approval="a")
        record_repair(path=path, name="sentinel", value=8, evidence_path=evidence, reason="r2", approval="a2")
        stored = load_ledger(path)
        assert stored is not None
        assert [entry["value"] for entry in stored.repair_history] == [7, 8]
        assert stored.trusted_state["fingerprints"]["sentinel"] == 8


class TestComparisonPrimitives:
    def test_row_count_marker_is_count_star(self, session: Session, engine: Engine) -> None:
        _seed(engine, "game", "(1), (2)")
        markers, unavailable = state_ledger.collect_markers(session, [ROW_COUNT_MARKERS[0]])
        assert markers == {"game.row_count": 2}
        assert unavailable == []

    def test_append_only_marker_uses_max(self, session: Session, engine: Engine) -> None:
        _seed(engine, "correction_audit_trail", "(4), (9)")
        markers, _ = state_ledger.collect_markers(session, [APPEND_ONLY_MARKERS[0]])
        assert markers == {"correction_audit_trail.max_id": 9}

    def test_schema_marker_reads_max_version(self, session: Session) -> None:
        markers, _ = state_ledger.collect_markers(session, SCHEMA_MARKERS)
        assert markers == {"schema_migrations.max_version": 73}

    def test_default_fingerprints_are_named_and_ordered(self) -> None:
        names = [spec.name for spec in DEFAULT_FINGERPRINTS]
        assert len(names) == len(set(names))
        assert "allstar_season_rows" in names


class TestFingerprintDirection:
    """A repaired value and a defect backlog are judged in different directions."""

    def test_an_invariant_regresses_on_any_change(self) -> None:
        decreased = state_ledger._compare_fingerprint("x", 8, 6)
        increased = state_ledger._compare_fingerprint("x", 6, 8)
        assert decreased.classification == state_ledger.DELTA_REGRESSION
        assert increased.classification == state_ledger.DELTA_REGRESSION

    def test_a_defect_baseline_can_decrease(self) -> None:
        delta = state_ledger._compare_fingerprint("x", 8, 6, state_ledger.FINGERPRINT_DEFECT_BASELINE)
        assert delta.classification == state_ledger.DELTA_MATCH
        assert "progress" in delta.detail

    def test_a_defect_baseline_increase_is_the_regression(self) -> None:
        delta = state_ledger._compare_fingerprint("x", 6, 24, state_ledger.FINGERPRINT_DEFECT_BASELINE)
        assert delta.classification == state_ledger.DELTA_REGRESSION

    def test_a_defect_baseline_that_matches_is_a_match(self) -> None:
        delta = state_ledger._compare_fingerprint("x", 24, 24, state_ledger.FINGERPRINT_DEFECT_BASELINE)
        assert delta.classification == state_ledger.DELTA_MATCH

    def test_a_non_numeric_defect_baseline_keeps_the_invariant_judgement(self) -> None:
        delta = state_ledger._compare_fingerprint("x", "a", "b", state_ledger.FINGERPRINT_DEFECT_BASELINE)
        assert delta.classification == state_ledger.DELTA_REGRESSION

    def test_null_player_id_pitching_is_a_defect_baseline(self) -> None:
        spec = next(spec for spec in DEFAULT_FINGERPRINTS if spec.name == "null_player_id_pitching")
        assert spec.direction == state_ledger.FINGERPRINT_DEFECT_BASELINE

    def test_the_other_default_fingerprints_stay_invariants(self) -> None:
        directions = {spec.name: spec.direction for spec in DEFAULT_FINGERPRINTS}
        assert directions["allstar_season_rows"] == state_ledger.FINGERPRINT_INVARIANT
        assert directions["psb_2026_walks_hbp_null"] == state_ledger.FINGERPRINT_INVARIANT

    def test_verdict_exit_codes_are_distinct(self) -> None:
        assert Verdict(state_ledger.VERDICT_MATCH).exit_code == 0
        assert Verdict(state_ledger.VERDICT_ROLLBACK).exit_code == 1
        assert Verdict(state_ledger.VERDICT_UNKNOWN).exit_code == 2
        assert Verdict(state_ledger.VERDICT_IDENTITY_MISMATCH).exit_code == 3


class TestBackupLineage:
    def test_observe_records_the_backup_lineage_in_trusted_state(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"

        result = _observe(session, path, backup_lineage="backup-20261229")

        stored = load_ledger(path)
        assert result.verdict.verdict == state_ledger.VERDICT_MATCH
        assert stored is not None
        assert stored.trusted_state["identity"]["backup_lineage"] == "backup-20261229"

    def test_a_different_lineage_is_a_rollback_regression(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path, backup_lineage="backup-a")

        result = check(session, path=path, backup_lineage="backup-b", fingerprint_specs=[SENTINEL])

        assert result.verdict.verdict == state_ledger.VERDICT_ROLLBACK
        assert [delta.key for delta in result.verdict.unexplained] == ["backup_lineage"]
        assert result.observed.identity["backup_lineage"] == "backup-b"

    def test_matching_or_omitted_lineage_stays_a_match(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path, backup_lineage="backup-a")

        matching = check(session, path=path, backup_lineage="backup-a", fingerprint_specs=[SENTINEL])
        omitted = check(session, path=path, fingerprint_specs=[SENTINEL])

        assert matching.verdict.verdict == state_ledger.VERDICT_MATCH
        assert omitted.verdict.verdict == state_ledger.VERDICT_MATCH

    def test_lineage_mismatch_can_be_explicitly_explained(self, session: Session, tmp_path: Path) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path, backup_lineage="backup-a")
        record_explanation(
            path=path,
            signature="backup_lineage:regression",
            reason="restored from the approved 12-29 backup",
            approval="CHG-2",
        )

        result = check(session, path=path, backup_lineage="backup-b", fingerprint_specs=[SENTINEL])

        assert result.verdict.verdict == state_ledger.VERDICT_EXPLAINED

    def test_observe_with_a_new_lineage_does_not_promote_without_approval(
        self, session: Session, tmp_path: Path
    ) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path, backup_lineage="backup-a")

        result = _observe(session, path, backup_lineage="backup-b")

        stored = load_ledger(path)
        assert result.verdict.verdict == state_ledger.VERDICT_ROLLBACK
        assert result.promoted is False
        assert stored is not None
        assert stored.trusted_state["identity"]["backup_lineage"] == "backup-a"

    def test_omitting_the_lineage_while_observing_preserves_the_trusted_value(
        self, session: Session, tmp_path: Path
    ) -> None:
        path = tmp_path / "ledger.json"
        _observe(session, path, backup_lineage="backup-a")

        result = _observe(session, path)

        stored = load_ledger(path)
        assert result.verdict.verdict == state_ledger.VERDICT_MATCH
        assert result.promoted is True
        assert stored is not None
        assert stored.trusted_state["identity"]["backup_lineage"] == "backup-a"
