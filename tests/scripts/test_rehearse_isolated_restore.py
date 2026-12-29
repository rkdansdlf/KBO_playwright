"""Unit tests for scripts/maintenance/rehearse_isolated_restore.py."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

try:
    from scripts.maintenance import rehearse_isolated_restore as rehearsal
except ModuleNotFoundError:
    import rehearse_isolated_restore as rehearsal  # type: ignore[no-redef]


class TestEvaluateAnnContract:
    def test_passes_with_matching_pgvector_and_ivfflat_index(self) -> None:
        contract = {
            "supported": True,
            "extension": "0.8.6",
            "indexes": {
                "idx_rag_chunks_embedding_ivfflat": {
                    "table": "rag_chunks",
                    "method": "ivfflat",
                    "opclass": "vector_cosine_ops",
                    "options": ["lists=100"],
                }
            },
        }
        ok, issues = rehearsal.evaluate_ann_contract(contract, expected_extension="0.8.6")
        assert ok is True
        assert issues == []

    def test_fails_when_ivfflat_index_missing(self) -> None:
        contract = {
            "supported": True,
            "extension": "0.8.6",
            "indexes": {},
        }
        ok, issues = rehearsal.evaluate_ann_contract(contract, expected_extension="0.8.6")
        assert ok is False
        assert any("ivfflat" in issue for issue in issues)

    def test_fails_when_extension_version_mismatches(self) -> None:
        contract = {
            "supported": True,
            "extension": "0.7.0",
            "indexes": {
                "idx_rag_chunks_embedding_ivfflat": {
                    "table": "rag_chunks",
                    "method": "ivfflat",
                    "opclass": "vector_cosine_ops",
                    "options": ["lists=100"],
                }
            },
        }
        ok, issues = rehearsal.evaluate_ann_contract(contract, expected_extension="0.8.6")
        assert ok is False
        assert any("0.8.6" in issue for issue in issues)


class TestRehearsalGuards:
    def test_identity_regression_signature_is_treated_as_identity_only(self) -> None:
        assert rehearsal._non_identity_unexplained(["identity:regression"]) == []
        assert rehearsal._non_identity_unexplained(["identity:regression", "game.max_id:regression"]) == [
            "game.max_id:regression"
        ]

    def test_refuses_default_port_and_prod_database(self) -> None:
        with pytest.raises(ValueError, match=re.escape("5432") + "|" + re.escape("bega_prod")):
            rehearsal.build_rehearsal_db_url(
                host="127.0.0.1", port=5432, database="kbo_restore_rehearsal", user="postgres"
            )
        with pytest.raises(ValueError, match=re.escape("5432") + "|" + re.escape("bega_prod")):
            rehearsal.build_rehearsal_db_url(host="127.0.0.1", port=55432, database="bega_prod", user="postgres")


class TestRunRehearsal:
    def test_dry_run_validates_cmd_without_touching_db(self, tmp_path: Path) -> None:
        dump = tmp_path / "bega_prod_20261229.dump"
        report = rehearsal.run_rehearsal(
            dump,
            target_port=55432,
            target_db="kbo_restore_rehearsal",
            maintenance_work_mem="256MB",
            dry_run=True,
        )
        assert report.rehearsal_passed is True
        assert report.dry_run is True
        assert report.restore_cmd[:2] == ["env", "PGOPTIONS=-c maintenance_work_mem=256MB"]
        assert "--exit-on-error" in report.restore_cmd

    def test_passes_with_isolated_identity_mismatch_and_renders_markdown(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dump = tmp_path / "bega_prod_20261229.dump"
        dump.write_bytes(b"PGDMP" * 100)

        monkeypatch.setattr(
            rehearsal,
            "verify_isolated_restore",
            lambda *a, **kw: ["env", "PGOPTIONS=-c maintenance_work_mem=256MB", "pg_restore"],
        )

        def fake_verify(*args: Any, **kwargs: Any) -> tuple[Any, ...]:
            identity = {
                "database": "kbo_restore_rehearsal",
                "dialect": "postgresql",
                "environment": "rehearsal",
                "system_identifier": "7724425818980116445",
                "server_version": "16.16",
            }
            contract = {
                "supported": True,
                "extension": "0.8.6",
                "indexes": {
                    "idx_rag_chunks_embedding_ivfflat": {
                        "table": "rag_chunks",
                        "method": "ivfflat",
                        "opclass": "vector_cosine_ops",
                        "options": ["lists=100"],
                    }
                },
            }
            check_dict = {
                "verdict": "IDENTITY_MISMATCH",
                "exit_code": 3,
                "unexplained": ["system_identifier:changed"],
                "observed": {"markers": {"game.row_count": 26525, "rag_chunks.row_count": 380766}},
            }
            return identity, contract, True, [], check_dict, []

        monkeypatch.setattr(rehearsal, "_run_post_restore_verification", fake_verify)

        report = rehearsal.run_rehearsal(
            dump,
            target_port=55432,
            target_db="kbo_restore_rehearsal",
            maintenance_work_mem="256MB",
        )
        assert report.rehearsal_passed is True
        assert report.ann_contract_ok is True
        assert report.rpo_age_sec is not None
        md = report.to_markdown()
        assert "PASS" in md
        assert "26525" in md
        assert "380766" in md
        assert "7724425818980116445" in md

    def test_fails_when_rollback_suspected_is_detected(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any = None
    ) -> None:
        dump = tmp_path / "bega_prod_20261229.dump"
        dump.write_bytes(b"PGDMP")

        monkeypatch.setattr(
            rehearsal,
            "verify_isolated_restore",
            lambda *a, **kw: ["env", "PGOPTIONS=-c maintenance_work_mem=256MB", "pg_restore"],
        )

        def fake_verify(*args: Any, **kwargs: Any) -> tuple[Any, ...]:
            return (
                {"system_identifier": "7724425818980116445"},
                {"supported": True, "extension": "0.8.6", "indexes": {}},
                False,
                ["No ivfflat index found on table 'rag_chunks'"],
                {"verdict": "ROLLBACK_SUSPECTED", "exit_code": 1, "unexplained": ["correction_audit_trail:regressed"]},
                [
                    "No ivfflat index found on table 'rag_chunks'",
                    "state check returned ROLLBACK_SUSPECTED",
                ],
            )

        monkeypatch.setattr(rehearsal, "_run_post_restore_verification", fake_verify)

        rc = rehearsal.main(["--dump", str(dump), "--json"])
        assert rc == 1
        if capsys is not None:
            payload = json.loads(capsys.readouterr().out)
            assert payload["rehearsal_passed"] is False
            assert payload["state_check"]["verdict"] == "ROLLBACK_SUSPECTED"
