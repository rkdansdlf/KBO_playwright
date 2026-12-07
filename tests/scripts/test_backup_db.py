"""Backup two-phase contract: verify before promotion, never promote failure."""

from __future__ import annotations

import contextlib
import gzip
import sqlite3
from collections.abc import Iterator
from pathlib import Path

import pytest

from scripts.maintenance import backup_db


def _make_source(path: Path, rows: int = 50) -> Path:
    """Create a small source SQLite DB with known rows."""
    conn = sqlite3.connect(path)
    try:
        conn.execute("CREATE TABLE t (v INTEGER PRIMARY KEY, label TEXT)")
        conn.executemany("INSERT INTO t(v, label) VALUES (?, ?)", [(i, f"row-{i}") for i in range(rows)])
        conn.commit()
    finally:
        conn.close()
    return path


def _read_rows(db_path: Path) -> list[tuple[int, str]]:
    """Return all rows from a SQLite file."""
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute("SELECT v, label FROM t ORDER BY v").fetchall()
    finally:
        conn.close()


def _staging_leftovers(backup_dir: Path) -> list[Path]:
    """Return any staging artifacts left behind in the backup dir."""
    return sorted(backup_dir.glob(".staging_*")) if backup_dir.exists() else []


def test_run_backup_compresses_and_promotes_restable_backup(tmp_path: Path) -> None:
    """A successful run promotes a .db.gz that restores to the source rows."""
    src = _make_source(tmp_path / "src.db")
    out = tmp_path / "backups"

    result = backup_db.run_backup(db_path=str(src), backup_dir=str(out))

    assert result is not None
    final = Path(result)
    assert final.name.startswith("kbo_dev_") and final.suffix == ".gz"
    assert _staging_leftovers(out) == []
    restored = tmp_path / "restored.db"
    with gzip.open(final, "rb") as fh:
        restored.write_bytes(fh.read())
    assert _read_rows(restored) == _read_rows(src)


def test_run_backup_without_compress_promotes_db(tmp_path: Path) -> None:
    """The uncompressed path promotes a plain .db with the source rows."""
    src = _make_source(tmp_path / "src.db", rows=5)
    out = tmp_path / "backups"

    result = backup_db.run_backup(db_path=str(src), backup_dir=str(out), compress=False)

    assert result is not None
    assert Path(result).suffix == ".db"
    assert _read_rows(Path(result)) == _read_rows(src)
    assert _staging_leftovers(out) == []


def test_quick_check_failure_promotes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed integrity check discards staging and keeps older backups."""
    src = _make_source(tmp_path / "src.db")
    out = tmp_path / "backups"
    out.mkdir()
    previous = out / "kbo_dev_20000101_000000.db.gz"
    previous.write_bytes(b"previous-good-backup")
    monkeypatch.setattr(backup_db, "_quick_check", lambda path: False)

    result = backup_db.run_backup(db_path=str(src), backup_dir=str(out))

    assert result is None
    assert previous.read_bytes() == b"previous-good-backup"
    assert sorted(p.name for p in out.glob("kbo_dev_*")) == [previous.name]
    assert _staging_leftovers(out) == []


def test_gzip_verification_failure_promotes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A gzip stream that fails read-back verification is never promoted."""
    src = _make_source(tmp_path / "src.db")
    out = tmp_path / "backups"
    monkeypatch.setattr(backup_db, "_verify_gzip", lambda path, *, expected_bytes: False)

    result = backup_db.run_backup(db_path=str(src), backup_dir=str(out))

    assert result is None
    assert list(out.glob("kbo_dev_*")) == []
    assert _staging_leftovers(out) == []


def test_interrupted_gzip_promotes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An interruption mid-gzip leaves no final-named partial backup."""
    src = _make_source(tmp_path / "src.db")
    out = tmp_path / "backups"

    def _boom(*args: object, **kwargs: object) -> None:
        raise OSError("simulated interruption")

    monkeypatch.setattr(backup_db.shutil, "copyfileobj", _boom)

    result = backup_db.run_backup(db_path=str(src), backup_dir=str(out))

    assert result is None
    assert list(out.glob("kbo_dev_*")) == []
    assert _staging_leftovers(out) == []


def test_rotation_runs_only_after_promotion(tmp_path: Path) -> None:
    """Old backups are rotated only once a new one has been promoted."""
    import os
    import time

    src = _make_source(tmp_path / "src.db", rows=3)
    out = tmp_path / "backups"
    out.mkdir()
    for idx, name in enumerate(["kbo_dev_20000101_000000.db.gz", "kbo_dev_20000102_000000.db.gz"]):
        old = out / name
        old.write_bytes(b"old")
        ts = time.time() - (100 - idx * 10)
        os.utime(old, (ts, ts))

    result = backup_db.run_backup(db_path=str(src), backup_dir=str(out), keep_count=2)

    assert result is not None
    finals = sorted(p.name for p in out.glob("kbo_dev_*"))
    assert len(finals) == 2
    assert Path(result).name in finals


def test_failed_run_does_not_rotate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed backup must not delete older good backups via rotation."""
    src = _make_source(tmp_path / "src.db", rows=3)
    out = tmp_path / "backups"
    out.mkdir()
    olds = []
    for day in ("01", "02", "03"):
        old = out / f"kbo_dev_200001{day}_000000.db.gz"
        old.write_bytes(b"old")
        olds.append(old)
    monkeypatch.setattr(backup_db, "_quick_check", lambda path: False)

    result = backup_db.run_backup(db_path=str(src), backup_dir=str(out), keep_count=1)

    assert result is None
    assert all(old.exists() for old in olds)


def test_missing_source_returns_none(tmp_path: Path) -> None:
    """A missing source DB is a clean failure, not an exception."""
    result = backup_db.run_backup(db_path=str(tmp_path / "nope.db"), backup_dir=str(tmp_path / "b"))

    assert result is None


def test_backup_dir_with_single_quote(tmp_path: Path) -> None:
    """Paths containing a quote survive the VACUUM INTO literal escaping."""
    src = _make_source(tmp_path / "src.db", rows=3)
    out = tmp_path / "back'up"

    result = backup_db.run_backup(db_path=str(src), backup_dir=str(out), compress=False)

    assert result is not None
    assert _read_rows(Path(result)) == _read_rows(src)


def test_dry_run_writes_nothing(tmp_path: Path) -> None:
    """Dry-run reports the would-be path without creating files."""
    src = _make_source(tmp_path / "src.db")
    out = tmp_path / "backups"

    result = backup_db.run_backup(db_path=str(src), backup_dir=str(out), dry_run=True)

    assert result is not None and result.endswith(".db.gz")
    assert list(out.glob("*")) == [] if out.exists() else True


class _RecordingLockContext:
    """Fake ``_scheduler_job_lock`` recording lock/phase order."""

    def __init__(self, events: list[str]) -> None:
        self.events = events
        self.current_lock: str | None = None

    def __call__(self, lock: object, **kwargs: object) -> Iterator[None]:
        name = getattr(lock, "name", "unknown")
        events = self.events

        @contextlib.contextmanager
        def _cm() -> Iterator[None]:
            events.append(f"acquire:{name}")
            yield
            events.append(f"release:{name}")

        return _cm()


def test_backup_job_splits_snapshot_and_finish_locks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Snapshot runs under maintenance; finish runs under the backup lock after release."""
    from src.scheduler.jobs import maintenance

    events: list[str] = []
    recorder = _RecordingLockContext(events)
    monkeypatch.setattr(maintenance, "_scheduler_job_lock", recorder)

    snapshot = object()
    monkeypatch.setattr(backup_db, "create_backup_snapshot", lambda **kw: events.append("create") or snapshot)
    monkeypatch.setattr(
        backup_db,
        "finish_backup_snapshot",
        lambda snap, **kw: events.append("finish") or "data/backups/kbo_dev_x.db.gz",
    )

    maintenance.backup_db_job()

    assert events == [
        "acquire:maintenance",
        "create",
        "release:maintenance",
        "acquire:backup_db",
        "finish",
        "release:backup_db",
    ]


def test_backup_job_discards_snapshot_when_backup_lock_skips(monkeypatch: pytest.MonkeyPatch) -> None:
    """If the backup lock cannot be taken, the staging snapshot is discarded."""
    from src.scheduler.jobs import maintenance
    from src.scheduler.locks import _LockSkipped

    events: list[str] = []

    @contextlib.contextmanager
    def _fake_lock(lock: object, **kwargs: object) -> Iterator[None]:
        name = getattr(lock, "name", "unknown")
        if name == "backup_db":
            raise _LockSkipped("tier lock")
        yield

    monkeypatch.setattr(maintenance, "_scheduler_job_lock", _fake_lock)
    snapshot = object()
    discarded: list[object] = []
    monkeypatch.setattr(backup_db, "create_backup_snapshot", lambda **kw: snapshot)
    monkeypatch.setattr(backup_db, "discard_backup_snapshot", discarded.append)

    maintenance.backup_db_job()

    assert discarded == [snapshot]
    assert events == []
