"""SQLite Automated Backup & Integrity Check Maintenance Utility.

Two-phase contract (2026-12-07 lock isolation):

1. ``create_backup_snapshot`` — the only phase that touches the source DB
   (``VACUUM INTO`` a staging file). The scheduler runs just this phase
   under ``MAINTENANCE_LOCK``.
2. ``finish_backup_snapshot`` — ``PRAGMA quick_check`` + gzip + integrity
   verification + atomic promotion (``os.replace``) + rotation. These
   operate only on the staging snapshot, so the scheduler runs them
   *outside* ``MAINTENANCE_LOCK`` under a dedicated backup lock. A failure
   in this phase discards the staging files and promotes nothing: the
   previous good backup is never touched.

Staging files start with a dot so rotation globs (``kbo_dev_*.db``) can
never mistake a half-written backup for a finished one.

Usage:
    python -m scripts.maintenance.backup_db
    python -m scripts.maintenance.backup_db --keep-count 10 --dry-run
    python -m scripts.maintenance.backup_db --no-compress
"""

from __future__ import annotations

import argparse
import contextlib
import gzip
import logging
import os
import shutil
import sqlite3
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

# Ensure project root is in sys.path
_PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.constants import KST

logger = logging.getLogger("backup_db")

_DEFAULT_DB_PATH = "data/kbo_dev.db"
_DEFAULT_BACKUP_DIR = "data/backups"
_COPY_CHUNK_BYTES = 1024 * 1024


@dataclass(frozen=True)
class BackupSnapshot:
    """A staging snapshot plus everything needed to finish it later."""

    staging_path: Path
    backup_dir: Path
    timestamp: str

    def staging_gz_path(self) -> Path:
        """Return the compressed staging path for this snapshot."""
        return self.backup_dir / f".staging_{self.timestamp}.db.gz"

    def final_path(self, *, compress: bool) -> Path:
        """Return the promoted backup path for this snapshot."""
        suffix = ".db.gz" if compress else ".db"
        return self.backup_dir / f"kbo_dev_{self.timestamp}{suffix}"


def _final_path(backup_dir: Path, timestamp: str, *, compress: bool) -> Path:
    """Return the would-be final backup path (dry-run reporting)."""
    suffix = ".db.gz" if compress else ".db"
    return backup_dir / f"kbo_dev_{timestamp}{suffix}"


def create_backup_snapshot(
    *,
    db_path: str = _DEFAULT_DB_PATH,
    backup_dir: str = _DEFAULT_BACKUP_DIR,
) -> BackupSnapshot | None:
    """Create a consistent staging snapshot of the source SQLite file.

    This is the only phase that reads the source database. The staging
    file is *not* a promotable backup yet — it becomes one only after
    :func:`finish_backup_snapshot` verifies and promotes it.
    """
    src = Path(db_path).resolve()
    if not src.exists():
        logger.error("Source database %s does not exist.", db_path)
        return None

    out_dir = Path(backup_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now(KST).strftime("%Y%m%d_%H%M%S")
    staging = out_dir / f".staging_{timestamp}.db"
    started = time.monotonic()
    try:
        staging.unlink(missing_ok=True)
        src_conn = sqlite3.connect(str(src), timeout=30.0)
        try:
            # VACUUM INTO is a literal-only statement; escape single quotes
            # by doubling them (the path is a local filesystem path).
            escaped = staging.as_posix().replace("'", "''")
            src_conn.execute(f"VACUUM INTO '{escaped}';")
        finally:
            src_conn.close()
    except Exception:
        logger.exception("Backup snapshot creation failed")
        staging.unlink(missing_ok=True)
        return None

    if not staging.exists() or staging.stat().st_size == 0:
        logger.error("Backup snapshot produced no data at %s", staging)
        staging.unlink(missing_ok=True)
        return None
    logger.info(
        "✅ Snapshot created (%.2f MB) in %.2fs: %s",
        staging.stat().st_size / (1024 * 1024),
        time.monotonic() - started,
        staging,
    )
    return BackupSnapshot(staging_path=staging, backup_dir=out_dir, timestamp=timestamp)


def discard_backup_snapshot(snapshot: BackupSnapshot) -> None:
    """Remove staging artifacts without promoting anything."""
    snapshot.staging_path.unlink(missing_ok=True)
    snapshot.staging_gz_path().unlink(missing_ok=True)


def _quick_check(path: Path) -> bool:
    """Return True when ``PRAGMA quick_check`` on the snapshot says ok."""
    conn = sqlite3.connect(path)
    try:
        row = conn.execute("PRAGMA quick_check;").fetchone()
    finally:
        conn.close()
    return bool(row and row[0] == "ok")


def _verify_gzip(path: Path, *, expected_bytes: int) -> bool:
    """Decompress the gzip staging file and check size + CRC integrity."""
    total = 0
    with gzip.open(path, "rb") as fh:
        while chunk := fh.read(_COPY_CHUNK_BYTES):
            total += len(chunk)
    return total == expected_bytes


def _fsync_file(path: Path) -> None:
    """Flush a file's data to storage, best effort."""
    with contextlib.suppress(OSError):
        fd = os.open(path, os.O_RDWR)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _fsync_dir(path: Path) -> None:
    """Flush a directory entry after promotion, best effort."""
    with contextlib.suppress(OSError):
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def finish_backup_snapshot(
    snapshot: BackupSnapshot,
    *,
    compress: bool = True,
    keep_count: int = 7,
) -> str | None:
    """Verify, compress, and atomically promote a staging snapshot.

    Returns the final backup path on success. On any failure the staging
    files are discarded, nothing is promoted, and ``None`` is returned —
    a failed backup must never replace or shadow the previous good one.
    Rotation runs only after a successful promotion.
    """
    staging = snapshot.staging_path
    staging_gz = snapshot.staging_gz_path()
    final = snapshot.final_path(compress=compress)
    try:
        started = time.monotonic()
        if not _quick_check(staging):
            logger.error("❌ Integrity check FAILED on %s; nothing promoted", staging)
            discard_backup_snapshot(snapshot)
            return None
        logger.info("✅ Integrity check PASSED (%.2fs)", time.monotonic() - started)

        if compress:
            started = time.monotonic()
            expected = staging.stat().st_size
            with staging.open("rb") as f_in, gzip.open(staging_gz, "wb", compresslevel=6) as f_out:
                shutil.copyfileobj(f_in, f_out, length=_COPY_CHUNK_BYTES)
                f_out.flush()
                os.fsync(f_out.fileno())
            if not _verify_gzip(staging_gz, expected_bytes=expected):
                logger.error("❌ Gzip verification FAILED on %s; nothing promoted", staging_gz)
                discard_backup_snapshot(snapshot)
                return None
            ratio = (1 - staging_gz.stat().st_size / expected) * 100 if expected else 0.0
            logger.info(
                "🗜️ Compressed %.2f MB → %.2f MB (%.1f%% reduction, verified, %.2fs)",
                expected / (1024 * 1024),
                staging_gz.stat().st_size / (1024 * 1024),
                ratio,
                time.monotonic() - started,
            )
            _fsync_file(staging_gz)
            staging_gz.replace(final)
            staging.unlink(missing_ok=True)
        else:
            _fsync_file(staging)
            staging.replace(final)
        _fsync_dir(snapshot.backup_dir)
    except Exception:
        logger.exception("Backup finish failed; staging discarded, nothing promoted")
        discard_backup_snapshot(snapshot)
        return None

    _rotate_backups(snapshot.backup_dir, keep_count=keep_count)
    return str(final)


def run_backup(
    *,
    db_path: str = _DEFAULT_DB_PATH,
    backup_dir: str = _DEFAULT_BACKUP_DIR,
    keep_count: int = 7,
    dry_run: bool = False,
    compress: bool = True,
) -> str | None:
    """Run the full backup: snapshot, verify, compress, promote, rotate."""
    if dry_run:
        timestamp = datetime.now(KST).strftime("%Y%m%d_%H%M%S")
        target = _final_path(Path(backup_dir).resolve(), timestamp, compress=compress)
        logger.info("[DRY-RUN] Would create backup at: %s", target)
        logger.info("[DRY-RUN] Would perform PRAGMA quick_check on the snapshot")
        return str(target)

    snapshot = create_backup_snapshot(db_path=db_path, backup_dir=backup_dir)
    if snapshot is None:
        return None
    return finish_backup_snapshot(snapshot, compress=compress, keep_count=keep_count)


def _rotate_backups(backup_dir: Path, keep_count: int) -> None:
    """Keep only the N most recent promoted backups."""
    backups = sorted(
        [*backup_dir.glob("kbo_dev_*.db"), *backup_dir.glob("kbo_dev_*.db.gz")],
        key=lambda p: p.stat().st_mtime,
    )
    if len(backups) > keep_count:
        for p in backups[:-keep_count]:
            try:
                p.unlink()
                logger.info("🗑️ Removed old backup: %s", p.name)
            except Exception as e:
                logger.warning("Failed to remove old backup %s: %s", p.name, e)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the backup CLI."""
    parser = argparse.ArgumentParser(description="KBO SQLite Automated Backup Utility")
    parser.add_argument("--db-path", default=_DEFAULT_DB_PATH, help="Path to main SQLite DB")
    parser.add_argument("--backup-dir", default=_DEFAULT_BACKUP_DIR, help="Directory to store backups")
    parser.add_argument("--keep-count", type=int, default=7, help="Number of backups to keep")
    parser.add_argument("--no-compress", action="store_true", help="Skip gzip compression")
    parser.add_argument("--dry-run", action="store_true", help="Preview backup without writing")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

    result = run_backup(
        db_path=args.db_path,
        backup_dir=args.backup_dir,
        keep_count=args.keep_count,
        dry_run=args.dry_run,
        compress=not args.no_compress,
    )
    return 0 if result is not None else 1


if __name__ == "__main__":
    sys.exit(main())
