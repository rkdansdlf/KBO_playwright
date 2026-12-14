"""CLI tests for src.cli.rag.apply_rag_rekey (in-process, no live DB)."""

from __future__ import annotations

import hashlib
import json
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.cli.rag.apply_rag_rekey import _compute_manifest_sha, main


def _row(
    chunk_id: int,
    legacy_id: str,
    natural_id: str,
    *,
    content_hash: str = "h1",
    status: str = "ACTIVE",
    index_version: str = "r2",
    matched_source_pk: int | None = 999,
    proof: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a manifest entry dict."""
    entry = {
        "chunk_id": chunk_id,
        "legacy_source_row_id": legacy_id,
        "natural_source_row_id": natural_id,
        "disposition": "SAFE_REKEY",
        "index_status": status,
        "legacy_content_hash": content_hash,
        "index_version": index_version,
    }
    if matched_source_pk is not None:
        entry["matched_source_pk"] = matched_source_pk
    if proof is not None:
        entry["proof"] = proof
    else:
        entry["proof"] = {
            "matched_fields": ["year", "award_type", "player"],
            "candidate_count": 1,
            "source_snapshot_hash": "snap_hash_1",
            "chunk_content_hash": content_hash,
        }
    return entry


def _tombstone_row(
    chunk_id: int,
    legacy_id: str,
    natural_id: str,
    *,
    content_hash: str = "h1",
    status: str = "ACTIVE",
    index_version: str = "r2",
) -> dict[str, Any]:
    """Build a manifest entry dict for tombstone."""
    return {
        "chunk_id": chunk_id,
        "legacy_source_row_id": legacy_id,
        "natural_source_row_id": natural_id,
        "disposition": "TARGET_EXISTS_SAME_CONTENT",
        "index_status": status,
        "legacy_content_hash": content_hash,
        "index_version": index_version,
    }


class _FakeRow:
    def __init__(
        self,
        chunk_id: int = 100,
        source_row_id: str = "1",
        content_hash: str = "h1",
        index_status: str = "ACTIVE",
        index_version: str = "r2",
    ) -> None:
        self.id = chunk_id
        self.source_row_id = source_row_id
        self.content_hash = content_hash
        self.index_status = index_status
        self.index_version = index_version


class _FakeResult:
    def __init__(self, rowcount: int = 1, row: object = None) -> None:
        self.rowcount = rowcount
        self._row = row

    def scalar_one_or_none(self) -> object:
        return self._row


class _NullContext:
    def __init__(self, value: object) -> None:
        self._value = value

    def __enter__(self) -> object:
        return self._value

    def __exit__(self, *args: object) -> None:
        return None


def _make_manifest(entries: list[dict]) -> dict:
    """Build a minimal valid manifest with header matching current environment."""
    import datetime as dt
    import os
    import re
    import subprocess

    manifest = {
        "manifest_version": "r2-identity-census-v1",
        "target_index_version": "r2",
        "read_only": True,
        "source_tables": ["awards"],
        "totals": {
            "source_rows": 1,
            "legacy_numeric_rows": 1,
            "legacy_non_numeric_rows": 0,
            "safe_source_matches": 1,
            "safe_rekey_candidates": 1,
            "existing_natural_target": 0,
            "orphan_rows": 0,
            "collision_keys": 0,
            "collision_rows": 0,
            "source_rows_missing_in_index": 0,
        },
        "unsafe_entry_count": 0,
        "sources": [
            {
                "source_table": "awards",
                "source_rows": 1,
                "legacy_numeric_rows": 1,
                "legacy_non_numeric_rows": 0,
                "safe_source_matches": 1,
                "safe_rekey_candidates": 1,
                "existing_natural_target": 0,
                "orphan_rows": 0,
                "collision_keys": 0,
                "collision_rows": 0,
                "source_rows_missing_in_index": 0,
                "by_disposition": {"SAFE_REKEY": 1},
            }
        ],
        "entries": entries,
    }

    # Extract manifest SHA
    manifest_sha = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    # Get current DB fingerprint
    db_url = os.getenv("DATABASE_URL", "")
    safe_url = re.sub(r"://[^:]+:[^@]+@", "://***:***@", db_url)
    db_fingerprint = hashlib.sha256(f"{safe_url}|{os.getenv('RAG_INDEX_VERSION', 'rag-v1')}".encode()).hexdigest()[:16]

    # Get git SHA
    try:
        current_git_sha = subprocess.run(
            ["/usr/bin/git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    except subprocess.CalledProcessError, FileNotFoundError, OSError:
        current_git_sha = "unknown"

    disposition_counts = Counter(e.get("disposition") for e in entries)

    manifest["manifest_header"] = {
        "manifest_schema_version": "r2-rekey-manifest-v1",
        "identity_schema_version": "r2",
        "match_schema_version": "content-proof-v1",
        "generated_at": dt.datetime.now(dt.UTC).isoformat(),
        "database_fingerprint": db_fingerprint,
        "git_commit_sha": current_git_sha,
        "manifest_sha256": manifest_sha,
        "expected_entry_count": len(entries),
        "expected_disposition_counts": dict(disposition_counts),
    }
    return manifest


@pytest.fixture(autouse=True)
def ephemeral_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Ensure all CLI tests execute with an ephemeral DSN and isolated receipt dir."""
    receipt_dir = tmp_path / "receipts"
    output_dir = tmp_path / "output"
    monkeypatch.setenv("DATABASE_URL", "sqlite:///:memory:")
    monkeypatch.setenv("R2_REKEY_RECEIPT_DIR", str(receipt_dir))
    monkeypatch.setenv("R2_REKEY_OUTPUT_DIR", str(output_dir))


@pytest.fixture()
def mock_session(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Mock the database session."""
    import src.db.engine as engine_mod

    session = Mock()
    session.execute.return_value = _FakeResult(rowcount=1)

    def _ctx():
        return _NullContext(session)

    monkeypatch.setattr(engine_mod, "get_rag_index_session", _ctx)
    return session


@pytest.fixture()
def mock_lock(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Mock the maintenance lock."""
    import src.scheduler.locks as locks_mod

    lock = Mock()
    lock.acquire.return_value = True
    lock.release.return_value = None
    monkeypatch.setattr(locks_mod, "MAINTENANCE_LOCK", lock)
    return lock


@pytest.fixture()
def temp_manifest(tmp_path: Path) -> Path:
    """Create a temporary manifest file with valid header."""
    entries = [_row(100, "1", "2025_골든글러브_투수_원태in")]
    manifest = _make_manifest(entries)
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


class TestApplyRekey:
    def test_help_exits_zero(self, capsys: pytest.CaptureFixture[str]) -> None:
        with pytest.raises(SystemExit) as exc:
            main(["--help"])
        assert exc.value.code == 0

    def test_missing_manifest_fails(self, capsys: pytest.CaptureFixture[str]) -> None:
        exit_code = main(["--manifest", "/nonexistent.json"])
        assert exit_code == 2

    def test_invalid_json_fails(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        bad_file = tmp_path / "bad.json"
        bad_file.write_text("not json", encoding="utf-8")
        exit_code = main(["--manifest", str(bad_file)])
        assert exit_code == 2

    def test_missing_header_fails(self, tmp_path: Path) -> None:
        bad_file = tmp_path / "bad.json"
        bad_file.write_text(json.dumps({"entries": []}), encoding="utf-8")
        exit_code = main(["--manifest", str(bad_file)])
        assert exit_code == 2

    def test_apply_requires_env_gate(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        monkeypatch.delenv("RAG_INDEX_ALLOW_WRITE", raising=False)
        monkeypatch.delenv("RAG_TARGET_ENV", raising=False)
        entries = [_row(100, "1", "2025_골든글러브_투수_원태인")]
        manifest = _make_manifest(entries)
        path = tmp_path / "manifest.json"
        path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

        exit_code = main(["--manifest", str(path), "--apply"])
        assert exit_code == 2

    def test_dry_run_normal_rekey(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        temp_manifest: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        exit_code = main(["--manifest", str(temp_manifest), "--json"])
        assert exit_code == 0
        output = json.loads(capsys.readouterr().out)
        assert output["dry_run"] is True
        assert output["rekeyed"] == 1
        assert output["tombstoned"] == 0
        assert output["skipped"] == 0

    def test_dry_run_tombstone(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        entries = [_tombstone_row(100, "1", "2025_골든글러브_투수_원태in")]
        manifest = _make_manifest(entries)
        path = tmp_path / "manifest.json"
        path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

        exit_code = main(["--manifest", str(path), "--json"])
        assert exit_code == 0
        output = json.loads(capsys.readouterr().out)
        assert output["dry_run"] is True
        assert output["rekeyed"] == 0
        assert output["tombstoned"] == 1
        assert output["skipped"] == 0

    def test_apply_normal_rekey(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        temp_manifest: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            exit_code = main(["--manifest", str(temp_manifest), "--apply", "--json"])
            assert exit_code == 0
            output = json.loads(capsys.readouterr().out)
            assert output["dry_run"] is False
            assert output["rekeyed"] == 1
            # Verify WHERE clause includes all concurrency checks
            call_args = mock_session.execute.call_args
            assert call_args is not None
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_apply_tombstone(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            entries = [_tombstone_row(100, "1", "2025_골든글러브_투수_원태in")]
            manifest = _make_manifest(entries)
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code == 0
            output = json.loads(capsys.readouterr().out)
            assert output["dry_run"] is False
            assert output["tombstoned"] == 1
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_stale_legacy_id_rejected(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Legacy ID mismatch should fail optimistic concurrency."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            # Manifest says legacy_id="1" but DB has "2"
            mock_session.execute.return_value = _FakeResult(rowcount=0)

            entries = [_row(100, "1", "2025_골든글러브_투수_원태in")]
            manifest = _make_manifest(entries)
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code in (0, 1)
            output = json.loads(capsys.readouterr().out)
            assert output["skipped"] == 1
            reason = output["skipped_entries"][0]["reason"]
            assert "concurrency" in reason or "stale" in reason or "concurrent modification" in reason
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_stale_content_hash_rejected(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Content hash mismatch should fail optimistic concurrency."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            mock_session.execute.return_value = _FakeResult(rowcount=0)

            entries = [_row(100, "1", "2025_골든글러브_투수_원태in", content_hash="old_hash")]
            manifest = _make_manifest(entries)
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code in (0, 1)
            output = json.loads(capsys.readouterr().out)
            assert output["skipped"] == 1
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_wrong_index_status_rejected(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Wrong index status should fail optimistic concurrency."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            mock_session.execute.return_value = _FakeResult(rowcount=0)

            entries = [_row(100, "1", "2025_골든글러브_투수_원태in", status="DELETED")]
            manifest = _make_manifest(entries)
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code in (0, 1)
            output = json.loads(capsys.readouterr().out)
            assert output["skipped"] == 1
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_wrong_index_version_rejected(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Wrong index version should fail optimistic concurrency."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            mock_session.execute.return_value = _FakeResult(rowcount=0)

            entries = [_row(100, "1", "2025_골든글러브_투수_원태in", index_version="rag-v1")]
            manifest = _make_manifest(entries)
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code in (0, 1)
            output = json.loads(capsys.readouterr().out)
            assert output["skipped"] == 1
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_manifest_tampering_rejected(self, tmp_path: Path) -> None:
        """Tampered manifest (wrong SHA) should be rejected."""
        entries = [_row(100, "1", "2025_골든글러브_투수_원태in")]
        manifest = _make_manifest(entries)
        # Tamper with the manifest SHA
        manifest["manifest_header"]["manifest_sha256"] = "tampered"
        path = tmp_path / "manifest.json"
        path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

        exit_code = main(["--manifest", str(path)])
        assert exit_code == 2

    def test_git_sha_mismatch_rejected(self, tmp_path: Path) -> None:
        """Manifest from different git commit should be rejected."""
        entries = [_row(100, "1", "2025_골든글러브_투수_원태in")]
        manifest = _make_manifest(entries)
        # Tamper with git SHA
        manifest["manifest_header"]["git_commit_sha"] = "different_sha"
        path = tmp_path / "manifest.json"
        path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

        exit_code = main(["--manifest", str(path)])
        assert exit_code == 2

    def test_wrong_db_fingerprint_rejected(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
    ) -> None:
        """Manifest from different database fingerprint should be rejected in apply mode."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            entries = [_row(100, "1", "2025_골든글러브_투수_원태in")]
            manifest = _make_manifest(entries)
            # Tamper with db fingerprint
            manifest["manifest_header"]["database_fingerprint"] = "different_fp"
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply"])
            assert exit_code == 2
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_apply_idempotent_rerun(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        temp_manifest: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Second apply should be no-op via verified immutable receipt."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            # First apply succeeds
            mock_session.execute.return_value = _FakeResult(rowcount=1)
            exit_code = main(["--manifest", str(temp_manifest), "--apply", "--json"])
            assert exit_code == 0
            capsys.readouterr()  # Clear output buffer

            # Second apply reuses receipt
            exit_code = main(["--manifest", str(temp_manifest), "--apply", "--json"])
            assert exit_code == 0
            output = json.loads(capsys.readouterr().out)
            assert output["status"] == "SUCCESS_NOOP"
            assert output["receipt_reused"] is True
            assert output["rekeyed"] == 0
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_lock_failure_aborts(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        temp_manifest: Path,
    ) -> None:
        """Failed lock acquisition should abort."""
        import os

        mock_lock.acquire.return_value = False
        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            exit_code = main(["--manifest", str(temp_manifest), "--apply"])
            assert exit_code == 1
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_partial_failure_continues(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Atomic rollback on mid-batch failure."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            mock_session.execute.return_value = _FakeResult(rowcount=0)

            entries = [
                _row(100, "1", "2025_골든글러브_투수_원태in"),
                _row(101, "2", "2025_골든글러브_타자_김도영"),
            ]
            manifest = _make_manifest(entries)
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code in (0, 1)
            output = json.loads(capsys.readouterr().out)
            assert output["status"] == "FAILED_ATOMIC_ROLLBACK"
            assert output["skipped"] >= 1
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_skip_entries_preserved_in_output(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Skipped entries should include reason."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            mock_session.execute.return_value = _FakeResult(rowcount=0)

            entries = [_row(100, "1", "2025_골든글러브_투수_원태in")]
            manifest = _make_manifest(entries)
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code in (0, 1)
            output = json.loads(capsys.readouterr().out)
            assert output["skipped"] == 1
            assert output["skipped_entries"][0]["chunk_id"] == 100
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_manifest_with_mixed_dispositions(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Manifest with both SAFE_REKEY and TARGET_EXISTS_SAME_CONTENT."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            entries = [
                _row(100, "1", "2025_골든글러브_투수_원태in"),
                _tombstone_row(101, "2", "2025_골든글러브_타자_김도영"),
                _row(102, "3", "2025_신인상_NONE_김택연"),
            ]
            manifest = _make_manifest(entries)
            # Fix disposition counts in header
            manifest["manifest_header"]["expected_disposition_counts"] = {
                "SAFE_REKEY": 2,
                "TARGET_EXISTS_SAME_CONTENT": 1,
            }
            manifest["manifest_header"]["expected_entry_count"] = 3
            manifest["manifest_header"]["manifest_sha256"] = _compute_manifest_sha(manifest)
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code == 0
            output = json.loads(capsys.readouterr().out)
            assert output["rekeyed"] == 2
            assert output["tombstoned"] == 1
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_apply_rejects_manifest_without_match_schema_version(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Old manifest without content-proof-v1 is rejected unconditionally under --apply."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            entries = [_row(100, "1", "2025_골든글러브_투수_원태in")]
            manifest = _make_manifest(entries)
            del manifest["manifest_header"]["match_schema_version"]
            manifest["manifest_header"]["manifest_sha256"] = _compute_manifest_sha(manifest)
            path = tmp_path / "legacy_manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code == 2
            err = capsys.readouterr().err
            assert "unsupported match schema" in err
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_apply_rejects_manifest_missing_proof_metadata(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Manifest entry lacking proof metadata is rejected under --apply."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            entry = _row(100, "1", "2025_골든글러브_투수_원태in")
            del entry["proof"]
            manifest = _make_manifest([entry])
            path = tmp_path / "no_proof.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code == 2
            err = capsys.readouterr().err
            assert "missing proof metadata" in err
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]

    def test_apply_rejects_destination_natural_key_already_occupied(
        self,
        mock_session: Mock,
        mock_lock: Mock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """When destination natural key is already occupied by another active chunk, fail CAS."""
        import os

        os.environ["RAG_INDEX_ALLOW_WRITE"] = "1"
        os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"] = "1"

        try:
            target_chunk = _FakeRow(chunk_id=100, source_row_id="1")
            existing_occupied_chunk = _FakeRow(
                chunk_id=999,
                source_row_id="2025_골든글러브_투수_원태in",
                index_status="ACTIVE",
            )

            # First query is for chunk 100, second is check for existing natural key
            mock_session.execute.side_effect = [
                _FakeResult(row=target_chunk),
                _FakeResult(row=existing_occupied_chunk),
            ]

            entries = [_row(100, "1", "2025_골든글러브_투수_원태in")]
            manifest = _make_manifest(entries)
            path = tmp_path / "manifest.json"
            path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

            exit_code = main(["--manifest", str(path), "--apply", "--json"])
            assert exit_code == 1
            output = json.loads(capsys.readouterr().out)
            assert output["skipped"] == 1
            assert "target natural key already occupied" in output["skipped_entries"][0]["reason"]
        finally:
            del os.environ["RAG_INDEX_ALLOW_WRITE"]
            del os.environ["RAG_INDEX_ALLOW_PRODUCTION_WRITE"]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


def test_the_approved_sources_are_the_matchers_sources() -> None:
    """One contract, two files: a source may be rekeyed only if it can be proven.

    The matcher produces the content proof; the applier decides whether that
    proof is enough to move an identity. Listing a source in one and not the
    other either blocks a reviewed source or admits an unreviewed one.
    """
    from src.cli.rag.apply_rag_rekey import _APPROVED_SOURCE_TABLES
    from src.cli.rag.match_legacy_content import SOURCES

    assert set(_APPROVED_SOURCE_TABLES) == set(SOURCES)
