r"""Nightly PostgreSQL backup to D:\kbo_backup with retention and DR restore helper.

Dumps bega_prod (primary), bega_dev, and kbo_rag through the kbo_postgres
container (which has pg_dump and reaches both servers), verifies the custom
archive table of contents (``pg_restore --list``), copies atomically to
D:\\kbo_backup, and cleans up container scratch files even on failure. Keeps
the newest ``--keep`` dumps per database (default 3).

Credentials come from ``.env`` (DATABASE_URL, LOCAL_PG_URL_DOCKER,
PGVECTOR_URL_DOCKER) and are passed to pg_dump via a transient PGPASSWORD
environment variable.

Usage:
    python scripts/maintenance/backup_postgres_databases.py
    python scripts/maintenance/backup_postgres_databases.py --only bega_prod --retries 3 --timeout 3600
    python scripts/maintenance/backup_postgres_databases.py --keep 5 --dry-run
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

CONTAINER_TMP = "/tmp"  # noqa: S108 - container-side scratch dir (Linux container).

BACKUP_DIR = Path("D:/kbo_backup")

DEFAULT_RETRIES = 3
DEFAULT_RETRY_DELAY_SEC = 15.0
DEFAULT_DUMP_TIMEOUT_SEC = 1800
DEFAULT_TOC_VERIFY_TIMEOUT_SEC = 120
DEFAULT_COMPRESS_LEVEL = 6
#: Raised session memory for pg_dump/pg_restore (ivfflat index build needs >=128MB).
MAINTENANCE_WORK_MEM = "256MB"
DEFAULT_RESTORE_MAINTENANCE_WORK_MEM = MAINTENANCE_WORK_MEM

_MAINTENANCE_WORK_MEM_RE = re.compile(r"^\d+(?:kB|MB|GB)$")

logger = logging.getLogger("pg_backup")


#: Backup label -> the ``.env`` key holding its container-perspective URL.
URL_ENV_KEYS = {
    "bega_prod": "DATABASE_URL",
    "bega_dev": "LOCAL_PG_URL_DOCKER",
    "kbo_rag": "PGVECTOR_URL_DOCKER",
}


def _load_env() -> dict[str, str | None]:
    """Load database URLs from the repository .env file.

    A missing key yields ``None`` for that label instead of raising. One absent URL used to abort
    the whole run before any dump was taken, which silently stopped every backup for days.
    """
    from dotenv import load_dotenv

    load_dotenv(dotenv_path=PROJECT_ROOT / ".env")
    # Container-perspective URLs: the dump runner is itself a container.
    return {label: os.environ.get(key) or None for label, key in URL_ENV_KEYS.items()}


def _split(url: str) -> tuple[str, str, str, str]:
    """Split a SQLAlchemy URL into user, password, host:port, and database."""
    parts = urlsplit(url)
    host = parts.hostname or "127.0.0.1"
    port = parts.port or 5432
    user = parts.username or "postgres"
    password = parts.password or ""
    database = (parts.path or "/postgres").lstrip("/")
    return user, password, f"{host}:{port}", database


def _validate_maintenance_work_mem(value: str) -> str:
    """Validate a PostgreSQL memory setting before embedding it in PGOPTIONS."""
    if not _MAINTENANCE_WORK_MEM_RE.match(value):
        msg = f"Invalid maintenance_work_mem value: {value!r} (expected e.g. '128MB', '256MB')"
        raise ValueError(msg)
    return value


def _pg_exec_env_args(password: str, *, maintenance_work_mem: str = MAINTENANCE_WORK_MEM) -> list[str]:
    """Build ``docker exec -e`` flags for pg_dump credentials, timeout, and session memory.

    Keepalive settings are NOT passed here: libpq has no ``PGKEEPALIVES*``
    environment variables (they are conninfo-only parameters), so they go into
    the ``-d`` connection string built by :func:`_pg_conninfo`. Passing
    ``PGKEEPALIVES*`` via ``-e`` would be a silent no-op.
    """
    maintenance_work_mem = _validate_maintenance_work_mem(maintenance_work_mem)
    return [
        "-e",
        f"PGPASSWORD={password}",
        "-e",
        "PGCONNECT_TIMEOUT=30",
        "-e",
        f"PGOPTIONS=-c maintenance_work_mem={maintenance_work_mem}",
    ]


def _quote_conninfo_value(value: str) -> str:
    """Quote one libpq conninfo value (single-quoted, backslash-escaped)."""
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _pg_conninfo(*, user: str, host: str, port: str, database: str) -> str:
    """Build a libpq conninfo string carrying the TCP keepalive settings.

    libpq's documented environment-variable contract does not include the
    ``PGKEEPALIVES*`` names (they are connection parameters only), so the
    keepalive values are passed through ``-d`` for pg_dump to actually use.
    The password stays out of the conninfo and comes from PGPASSWORD.
    """
    params = {
        "host": host,
        "port": port,
        "user": user,
        "dbname": database,
        "connect_timeout": "30",
        "keepalives": "1",
        "keepalives_idle": "60",
        "keepalives_interval": "10",
        "keepalives_count": "6",
    }
    return " ".join(f"{key}={_quote_conninfo_value(value)}" for key, value in params.items())


def _dump(
    label: str,
    url: str,
    stamp: str,
    *,
    dry_run: bool,
    retries: int = DEFAULT_RETRIES,
    retry_delay: float = DEFAULT_RETRY_DELAY_SEC,
    timeout: int = DEFAULT_DUMP_TIMEOUT_SEC,
    compress_level: int = DEFAULT_COMPRESS_LEVEL,
    maintenance_work_mem: str = MAINTENANCE_WORK_MEM,
) -> Path | None:
    """Dump one database via the local pg container with retry and atomic host write."""
    maintenance_work_mem = _validate_maintenance_work_mem(maintenance_work_mem)
    user, password, hostport, database = _split(url)
    host, port = hostport.split(":")
    if host in {"127.0.0.1", "localhost"}:
        # Loopback from the host shell means "the pg container itself" here.
        host, port = "/var/run/postgresql", "5432"

    artifact = BACKUP_DIR / f"{label}_{stamp}.dump"
    part_artifact = BACKUP_DIR / f"{label}_{stamp}.dump.part"
    container_path = f"{CONTAINER_TMP}/{artifact.name}"

    dump_cmd = [
        "docker",
        "exec",
        *_pg_exec_env_args(password, maintenance_work_mem=maintenance_work_mem),
        "kbo_postgres",
        "pg_dump",
        "-d",
        _pg_conninfo(user=user, host=host, port=port, database=database),
        "-Fc",
        f"-Z{compress_level}",
        "--lock-wait-timeout=60000",
        "-f",
        container_path,
    ]
    verify_toc_cmd = ["docker", "exec", "kbo_postgres", "pg_restore", "--list", container_path]
    cp_cmd = ["docker", "cp", f"kbo_postgres:{container_path}", str(part_artifact)]
    rm_cmd = ["docker", "exec", "kbo_postgres", "rm", "-f", container_path]

    if dry_run:
        logger.info(
            "DRY-RUN %s -> %s (retries=%d, timeout=%ds, compress=%d, maintenance_work_mem=%s)",
            label,
            artifact,
            retries,
            timeout,
            compress_level,
            maintenance_work_mem,
        )
        return None

    attempts = max(retries, 1)
    last_exc: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            subprocess.run(dump_cmd, check=True, capture_output=True, timeout=timeout)
            subprocess.run(
                verify_toc_cmd,
                check=True,
                capture_output=True,
                timeout=DEFAULT_TOC_VERIFY_TIMEOUT_SEC,
            )
            subprocess.run(cp_cmd, check=True, capture_output=True, timeout=timeout)
            if not part_artifact.exists() or part_artifact.stat().st_size == 0:
                part_artifact.unlink(missing_ok=True)
                msg = f"{label} dump is empty"
                raise RuntimeError(msg)  # noqa: TRY301 - retry/cleanup path is this try block.
            part_artifact.replace(artifact)
            logger.info("%s -> %s (%.1f MB)", label, artifact, artifact.stat().st_size / 1048576)
            return artifact
        except (
            subprocess.CalledProcessError,
            subprocess.TimeoutExpired,
            RuntimeError,
            OSError,
        ) as exc:
            last_exc = exc
            part_artifact.unlink(missing_ok=True)
            # NOTE: log type/status only -- CalledProcessError/TimeoutExpired embed cmd with PGPASSWORD.
            status = getattr(exc, "returncode", type(exc).__name__)
            if attempt < attempts:
                sleep_sec = retry_delay * (2 ** (attempt - 1))
                logger.warning(
                    "%s dump attempt %d/%d failed (%s); retrying in %.1fs",
                    label,
                    attempt,
                    attempts,
                    status,
                    sleep_sec,
                )
                if sleep_sec > 0:
                    time.sleep(sleep_sec)
        finally:
            subprocess.run(rm_cmd, check=False, capture_output=True)

    assert last_exc is not None
    raise last_exc


def build_isolated_restore_cmd(
    dump_path: Path,
    *,
    target_port: int,
    target_db: str,
    target_user: str = "postgres",
    target_host: str = "127.0.0.1",
    maintenance_work_mem: str = DEFAULT_RESTORE_MAINTENANCE_WORK_MEM,
    jobs: int = 1,
) -> list[str]:
    """Build a ``pg_restore`` command for an isolated local PG cluster.

    Enforces two DR safety invariants learned in Production Reliability Phase 2:
    1. Refuses default port 5432 and ``bega_prod`` to prevent accidental writes to production.
    2. Sets ``maintenance_work_mem`` (default ``256MB``, above the ``128MB`` minimum observed for
       the ``ivfflat`` index on 380k+ ``rag_chunks`` rows) with ``--exit-on-error`` so index
       creation failures never pass silently. After restoring, verify the cluster with
       ``python3 -m src.cli.kbo state check`` or
       ``src.services.state_ledger.collect_index_contract``.
    """
    if target_port == 5432 or target_db == "bega_prod":
        msg = "Refusing to run pg_restore against default port 5432 or database 'bega_prod'"
        raise ValueError(msg)
    maintenance_work_mem = _validate_maintenance_work_mem(maintenance_work_mem)
    if jobs < 1:
        msg = f"jobs must be >= 1, got {jobs}"
        raise ValueError(msg)

    return [
        "env",
        f"PGOPTIONS=-c maintenance_work_mem={maintenance_work_mem}",
        "pg_restore",
        "-h",
        target_host,
        "-p",
        str(target_port),
        "-U",
        target_user,
        "-d",
        target_db,
        "--no-owner",
        "--no-privileges",
        "--exit-on-error",
        "-j",
        str(jobs),
        str(dump_path),
    ]


def verify_isolated_restore(
    dump_path: Path,
    *,
    target_port: int,
    target_db: str,
    target_user: str = "postgres",
    target_host: str = "127.0.0.1",
    maintenance_work_mem: str = DEFAULT_RESTORE_MAINTENANCE_WORK_MEM,
    jobs: int = 1,
    timeout: int = DEFAULT_DUMP_TIMEOUT_SEC,
    dry_run: bool = False,
) -> list[str]:
    """Run ``pg_restore`` into an isolated local PG cluster with ANN-safe memory."""
    cmd = build_isolated_restore_cmd(
        dump_path,
        target_port=target_port,
        target_db=target_db,
        target_user=target_user,
        target_host=target_host,
        maintenance_work_mem=maintenance_work_mem,
        jobs=jobs,
    )
    if dry_run:
        logger.info(
            "DRY-RUN restore %s -> %s:%d/%s (%s)",
            dump_path,
            target_host,
            target_port,
            target_db,
            maintenance_work_mem,
        )
        return cmd
    subprocess.run(cmd, check=True, capture_output=True, timeout=timeout)
    logger.info(
        "Restored %s -> %s:%d/%s (maintenance_work_mem=%s)",
        dump_path,
        target_host,
        target_port,
        target_db,
        maintenance_work_mem,
    )
    return cmd


def _dated_dumps(label: str) -> list[Path]:
    """Return the non-empty ``<label>_YYYYMMDD.dump`` files, oldest first.

    Only files this script produces count. Hand-made dumps such as ``bega_prod_after_recovery_*`` or
    ``kbo_rag_bega_dev_*`` share the prefix but are never retention candidates, and empty files do not
    count as backups so they cannot displace a real one.
    """
    pattern = re.compile(rf"^{re.escape(label)}_\d{{8}}\.dump$")
    return sorted(p for p in BACKUP_DIR.iterdir() if pattern.match(p.name) and p.stat().st_size > 0)


def _enforce_retention(label: str, keep: int, *, dry_run: bool) -> None:
    """Delete dated dumps beyond the newest ``keep`` for a label."""
    artifacts = _dated_dumps(label)
    for stale in artifacts[:-keep] if len(artifacts) > keep else []:
        if dry_run:
            logger.info("DRY-RUN rm %s", stale)
        else:
            stale.unlink()
            logger.info("rm %s", stale)


def main(argv: list[str] | None = None) -> int:
    """Run the nightly backup for all configured databases."""
    parser = argparse.ArgumentParser(description="Back up PostgreSQL databases to D:/kbo_backup.")
    parser.add_argument("--keep", type=int, default=3, help="Dumps to keep per database.")
    parser.add_argument("--dry-run", action="store_true", help="Log actions without writing.")
    parser.add_argument(
        "--only",
        nargs="+",
        choices=tuple(URL_ENV_KEYS.keys()),
        default=None,
        help="Optional subset of database labels to back up (e.g. --only bega_prod).",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=DEFAULT_RETRIES,
        help="Attempts per database on transient pg_dump/copy failures.",
    )
    parser.add_argument(
        "--retry-delay",
        type=float,
        default=DEFAULT_RETRY_DELAY_SEC,
        help="Initial backoff delay in seconds before retrying a failed dump.",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_DUMP_TIMEOUT_SEC,
        help="Per-attempt timeout in seconds for pg_dump and docker cp.",
    )
    parser.add_argument(
        "--compress-level",
        type=int,
        choices=range(10),
        default=DEFAULT_COMPRESS_LEVEL,
        help="pg_dump custom-format zlib compression level (0-9).",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

    try:
        BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    except OSError:
        logger.exception("Cannot create %s", BACKUP_DIR)
        return 2

    urls = _load_env()
    target_labels = list(args.only) if args.only else list(urls.keys())

    use_custom_dump_opts = (
        args.retries != DEFAULT_RETRIES
        or args.retry_delay != DEFAULT_RETRY_DELAY_SEC
        or args.timeout != DEFAULT_DUMP_TIMEOUT_SEC
        or args.compress_level != DEFAULT_COMPRESS_LEVEL
    )

    stamp = datetime.now().strftime("%Y%m%d")
    failed = 0
    for label in target_labels:
        url = urls.get(label)
        if not url:
            logger.error("%s skipped: %s is not set in .env", label, URL_ENV_KEYS[label])
            failed += 1
            continue
        try:
            if use_custom_dump_opts:
                _dump(
                    label,
                    url,
                    stamp,
                    dry_run=args.dry_run,
                    retries=args.retries,
                    retry_delay=args.retry_delay,
                    timeout=args.timeout,
                    compress_level=args.compress_level,
                )
            else:
                _dump(label, url, stamp, dry_run=args.dry_run)
            _enforce_retention(label, args.keep, dry_run=args.dry_run)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, RuntimeError, OSError) as exc:
            # NOTE: log the type/status only -- a CalledProcessError/TimeoutExpired contains the dump command line.
            status = getattr(exc, "returncode", type(exc).__name__)
            logger.error("%s backup failed (%s)", label, status)  # noqa: TRY400
            failed += 1
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
