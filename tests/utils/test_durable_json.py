"""Contract tests for durable external ledger documents."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest

from src.utils.durable_json import (
    DurableJsonError,
    FileLock,
    LedgerLockTimeoutError,
    atomic_write_json,
    canonical_json,
    locked_document,
    payload_checksum,
    read_json_strict,
)

if TYPE_CHECKING:
    from pathlib import Path


class TestAtomicWrite:
    def test_round_trip(self, tmp_path: Path) -> None:
        path = tmp_path / "doc.json"
        digest = atomic_write_json(path, {"b": 1, "a": 2})
        assert read_json_strict(path) == {"a": 2, "b": 1}
        assert len(digest) == 64

    def test_digest_matches_the_written_bytes(self, tmp_path: Path) -> None:
        import hashlib

        path = tmp_path / "doc.json"
        digest = atomic_write_json(path, {"x": [1, 2, 3]})
        assert hashlib.sha256(path.read_bytes()).hexdigest() == digest

    def test_replace_leaves_no_temp_files(self, tmp_path: Path) -> None:
        path = tmp_path / "doc.json"
        atomic_write_json(path, {"a": 1})
        atomic_write_json(path, {"a": 2})
        assert [p.name for p in tmp_path.iterdir()] == ["doc.json"]

    def test_parent_directories_are_created(self, tmp_path: Path) -> None:
        path = tmp_path / "nested" / "deeper" / "doc.json"
        atomic_write_json(path, {"a": 1})
        assert read_json_strict(path) == {"a": 1}

    def test_previous_document_survives_a_failed_serialisation(self, tmp_path: Path) -> None:
        path = tmp_path / "doc.json"
        atomic_write_json(path, {"ok": True})
        with pytest.raises(TypeError):
            atomic_write_json(path, {"bad": object()})
        assert read_json_strict(path) == {"ok": True}


class TestStrictRead:
    def test_missing_file_raises(self, tmp_path: Path) -> None:
        with pytest.raises(DurableJsonError):
            read_json_strict(tmp_path / "nope.json")

    def test_invalid_json_raises(self, tmp_path: Path) -> None:
        path = tmp_path / "bad.json"
        path.write_text("{not json", encoding="utf-8")
        with pytest.raises(DurableJsonError):
            read_json_strict(path)

    def test_non_object_raises(self, tmp_path: Path) -> None:
        path = tmp_path / "list.json"
        path.write_text(json.dumps([1, 2]), encoding="utf-8")
        with pytest.raises(DurableJsonError):
            read_json_strict(path)


class TestChecksum:
    def test_is_independent_of_key_order(self) -> None:
        assert payload_checksum({"a": 1, "b": 2}) == payload_checksum({"b": 2, "a": 1})

    def test_excludes_the_checksum_field_itself(self) -> None:
        assert payload_checksum({"a": 1, "checksum": "x"}) == payload_checksum({"a": 1, "checksum": "y"})

    def test_detects_tampering(self) -> None:
        assert payload_checksum({"a": 1}) != payload_checksum({"a": 2})

    def test_canonical_json_is_stable(self) -> None:
        assert canonical_json({"b": 1, "a": 2}) == '{"a":2,"b":1}'


class TestFileLock:
    def test_exclusion_across_threads(self, tmp_path: Path) -> None:
        import threading

        lock_path = tmp_path / "x.lock"
        errors: list[str] = []

        def contender() -> None:
            try:
                FileLock(lock_path, timeout=0.1).acquire()
            except LedgerLockTimeoutError:
                errors.append("timeout")

        with FileLock(lock_path, timeout=1):
            thread = threading.Thread(target=contender)
            thread.start()
            thread.join()
        assert errors == ["timeout"]

    def test_is_reentrant_in_one_thread(self, tmp_path: Path) -> None:
        lock_path = tmp_path / "x.lock"
        with FileLock(lock_path, timeout=1), FileLock(lock_path, timeout=1):
            pass
        with FileLock(lock_path, timeout=1):
            pass

    def test_lock_is_released_on_exit(self, tmp_path: Path) -> None:
        lock_path = tmp_path / "x.lock"
        with FileLock(lock_path, timeout=1):
            pass
        with FileLock(lock_path, timeout=1):
            pass

    def test_locked_document_helper(self, tmp_path: Path) -> None:
        path = tmp_path / "doc.json"
        with locked_document(path):
            atomic_write_json(path, {"a": 1})
        assert (tmp_path / "doc.json.lock").exists()
