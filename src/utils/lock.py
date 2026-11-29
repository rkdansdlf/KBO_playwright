"""Lock utilities for cross-process synchronization."""

from __future__ import annotations

import contextlib
import hashlib
import logging
import os
import struct
import threading
import time
from pathlib import Path
from typing import IO, TYPE_CHECKING, ClassVar, Self, cast

from sqlalchemy.exc import SQLAlchemyError

if TYPE_CHECKING:
    from types import TracebackType

    from sqlalchemy.engine import Connection

logger = logging.getLogger(__name__)

# Try importing fcntl for Unix/macOS file locking
try:
    import fcntl

    HAS_FCNTL = True
except ImportError:
    HAS_FCNTL = False
    logger.warning("fcntl module not available. ProcessLock will fall back to thread-only locks.")

_thread_locks: dict[str, threading.Lock] = {}
_thread_locks_lock = threading.Lock()
_STRICT_PG_LOCK_ENVIRONMENTS = frozenset({"production", "prod", "staging", "stage"})
_PG_KEEPALIVE_DEFAULTS = {
    "keepalives": "1",
    "keepalives_idle": "60",
    "keepalives_interval": "10",
    "keepalives_count": "5",
}


def _is_strict_environment() -> bool:
    """Return True when running in a strict environment where lock failures must fail closed."""
    environment = (os.getenv("ENVIRONMENT") or os.getenv("KBO_ENV") or "").strip().lower()
    return environment in _STRICT_PG_LOCK_ENVIRONMENTS


class LockAcquisitionError(Exception):
    """Raised when a lock cannot be acquired."""


class _LockState(threading.local):
    """Per-thread acquisition state for a ProcessLock instance.

    A single ProcessLock instance is frequently shared as a module-level
    singleton across APScheduler's thread pool. The underlying threading.Lock
    (stored in ``_thread_locks``) already provides correct cross-thread mutual
    exclusion, but the acquisition bookkeeping (whether *this* thread currently
    holds the lock, its file descriptor and DB connection) must be tracked
    per-thread. Otherwise one thread acquiring the lock would make every other
    thread believe the lock is already held by itself and return early instead
    of blocking, raising a spurious LockAcquisitionError.
    """

    def __init__(self) -> None:
        self.file_fd: IO[str] | None = None
        self.thread_lock_acquired = False
        self.acquire_count = 0
        self.db_connection: Connection | None = None


class ProcessLock:
    """A cross-process and cross-thread lock supporting local fcntl and PG advisory locks."""

    _pg_engines: ClassVar[dict[str, object]] = {}
    _pg_engines_lock: ClassVar[threading.Lock] = threading.Lock()

    def __init__(
        self,
        name: str,
        lock_dir: Path | str | None = None,
        *,
        blocking: bool = True,
    ) -> None:
        """Initialize a new ProcessLock instance."""
        self.name = name
        self.blocking = blocking

        if lock_dir is None:
            # Default to the data/locks directory in the workspace root
            self.lock_dir = Path(__file__).resolve().parents[2] / "data" / "locks"
        else:
            self.lock_dir = Path(lock_dir)

        self.lock_file_path = self.lock_dir / f"{name}.lock"

        # Thread lock serialization (process-wide)
        with _thread_locks_lock:
            if name not in _thread_locks:
                _thread_locks[name] = threading.Lock()
            self.thread_lock = _thread_locks[name]

        # Per-thread acquisition state (see _LockState docstring).
        self._state = _LockState()

    @property
    def file_fd(self) -> IO[str] | None:
        """Return the current thread's lock file descriptor."""
        return self._state.file_fd

    @file_fd.setter
    def file_fd(self, value: IO[str] | None) -> None:
        self._state.file_fd = value

    @property
    def thread_lock_acquired(self) -> bool:
        """Return whether the current thread owns the lock."""
        return self._state.thread_lock_acquired

    @thread_lock_acquired.setter
    def thread_lock_acquired(self, value: bool) -> None:
        self._state.thread_lock_acquired = value

    @property
    def acquire_count(self) -> int:
        """Return the current thread's nested acquisition count."""
        return self._state.acquire_count

    @acquire_count.setter
    def acquire_count(self, value: int) -> None:
        self._state.acquire_count = value

    @property
    def db_connection(self) -> object | None:
        """Return the current thread's advisory-lock connection."""
        return self._state.db_connection

    @db_connection.setter
    def db_connection(self, value: Connection | None) -> None:
        self._state.db_connection = value

    def _get_lock_id(self) -> int:
        """Hash the lock name to a 64-bit signed integer for pg_advisory_lock."""
        h = hashlib.sha256(self.name.encode("utf-8")).digest()
        return cast("int", struct.unpack("q", h[:8])[0])

    def _get_postgres_url(self) -> str | None:
        """Dynamically detect PostgreSQL database URL from the environment."""
        db_url = os.getenv("DATABASE_URL") or ""

        if "postgresql" in db_url:
            return db_url
        return None

    @classmethod
    def _get_pg_engine(cls, url: str) -> object:
        """Get or create a cached SQLAlchemy engine for PostgreSQL advisory locks.

        The connect phase is bounded: an unreachable database must not hold a tier
        lock for the OS TCP timeout (~300s), which is what starved every sibling job
        sharing that lock during the 2026-10-03 outage.
        """
        with cls._pg_engines_lock:
            if url not in cls._pg_engines:
                from sqlalchemy import create_engine
                from sqlalchemy.engine import make_url
                from sqlalchemy.pool import NullPool

                parsed = make_url(url)
                if parsed.get_backend_name().startswith("postgres"):
                    timeout = os.getenv("DB_CONNECT_TIMEOUT_SECONDS", "10")
                    query = dict(parsed.query)
                    query["connect_timeout"] = timeout
                    for key, default_value in _PG_KEEPALIVE_DEFAULTS.items():
                        query.setdefault(key, default_value)
                    parsed = parsed.set(query=query)
                # Use NullPool so closing a lock connection always closes the
                # physical PostgreSQL session and never returns a session that
                # could still hold an unreleased session-scoped advisory lock.
                cls._pg_engines[url] = create_engine(parsed, poolclass=NullPool)
            return cls._pg_engines[url]

    def _cleanup_pg_connection(self, *, invalidate: bool = False) -> None:
        """Close (and optionally invalidate) the thread's PostgreSQL lock connection."""
        conn = self._state.db_connection
        if conn is None:
            return
        if invalidate:
            with contextlib.suppress(Exception):
                conn.invalidate()
        with contextlib.suppress(Exception):
            conn.close()
        self._state.db_connection = None

    def _acquire_pg_lock_on_conn(
        self,
        conn: Connection,
        lock_id: int,
        *,
        effective_blocking: bool,
        timeout: float | None,
    ) -> bool:
        """Execute PostgreSQL advisory lock acquisition on an open connection."""
        from sqlalchemy import text

        if effective_blocking and timeout is not None:
            deadline = time.monotonic() + timeout
            while True:
                if conn.execute(text("SELECT pg_try_advisory_lock(:key)"), {"key": lock_id}).scalar():
                    return True
                if time.monotonic() >= deadline:
                    logger.warning("PostgreSQL advisory lock timed out for %s after %.1fs", self.name, timeout)
                    self._cleanup_pg_connection()
                    return False
                time.sleep(0.05)
        if effective_blocking:
            conn.execute(text("SELECT pg_advisory_lock(:key)"), {"key": lock_id})
            return True
        if conn.execute(text("SELECT pg_try_advisory_lock(:key)"), {"key": lock_id}).scalar():
            logger.debug("Successfully acquired PostgreSQL advisory lock for: %s", self.name)
            return True
        logger.warning(
            "PostgreSQL advisory lock is already held by another process for %s; refusing fallback",
            self.name,
        )
        self._cleanup_pg_connection()
        return False

    def _acquire_pg_lock(self, *, effective_blocking: bool, timeout: float | None = None) -> bool:
        """Acquire PostgreSQL advisory lock if configured.

        Returns True if lock acquired or not needed.
        Returns False when lock is held by another process, timed out, or
        cannot be acquired due to DB failure in a strict environment.
        """
        pg_url = self._get_postgres_url()
        if not pg_url:
            return True

        from sqlalchemy.engine import Connection
        from sqlalchemy.exc import SQLAlchemyError

        try:
            engine = self._get_pg_engine(pg_url)
            conn = engine.connect() if not isinstance(engine, Connection) else engine  # type: ignore[attr-defined]
            self._state.db_connection = conn
            acquired = self._acquire_pg_lock_on_conn(
                conn,
                self._get_lock_id(),
                effective_blocking=effective_blocking,
                timeout=timeout,
            )
        except (SQLAlchemyError, OSError, RuntimeError) as e:
            self._cleanup_pg_connection(invalidate=True)
            if _is_strict_environment():
                logger.exception(
                    "Failed to acquire PostgreSQL advisory lock for %s in strict environment; failing closed",
                    self.name,
                )
                return False
            logger.warning(
                "Failed to acquire PostgreSQL advisory lock for %s, falling back to local lock: %s",
                self.name,
                e,
            )
            return True
        else:
            return acquired

    def acquire(self, *, blocking: bool | None = None, timeout: float | None = None) -> bool:
        """Acquire the lock.

        Args:
            blocking: Override the instance ``blocking`` flag.
            timeout: Maximum seconds to wait when ``blocking`` is True. ``None``
                means wait indefinitely. Ignored when ``blocking`` is False.

        """
        if self._state.thread_lock_acquired:
            logger.debug("ProcessLock is already held by this instance: %s", self.name)
            return False

        effective_blocking = self.blocking if blocking is None else blocking

        # 1. Acquire thread-level lock
        acquired = self._acquire_thread_lock(blocking=effective_blocking, timeout=timeout)
        if not acquired:
            logger.debug("Failed to acquire thread lock for: %s (timed out)", self.name)
            return False

        self._state.thread_lock_acquired = True
        self._state.acquire_count = 1

        # 2. Try acquiring PostgreSQL advisory lock
        if not self._acquire_pg_lock(effective_blocking=effective_blocking, timeout=timeout):
            self.thread_lock.release()
            self._state.thread_lock_acquired = False
            self._state.acquire_count = 0
            logger.debug("Failed to acquire PostgreSQL advisory lock (held by other process) for: %s", self.name)
            return False

        if self._state.db_connection is not None:
            return True

        # 3. Fallback to process-level file lock
        return self._acquire_process_file_lock(blocking=effective_blocking, timeout=timeout)

    def _acquire_thread_lock(self, *, blocking: bool, timeout: float | None) -> bool:
        if blocking and timeout is not None:
            return self.thread_lock.acquire(blocking=True, timeout=timeout)
        return self.thread_lock.acquire(blocking=blocking)

    def _acquire_process_file_lock(self, *, blocking: bool, timeout: float | None) -> bool:
        if not HAS_FCNTL:
            return True

        if not blocking:
            acquired = self._acquire_file_lock(blocking=False)
            if not acquired:
                self._release_thread_lock()
            return acquired

        if timeout is None:
            acquired = self._acquire_file_lock(blocking=True)
            if not acquired:
                self._release_thread_lock()
            return acquired

        deadline = time.monotonic() + timeout
        while not self._acquire_file_lock(blocking=False):
            if time.monotonic() >= deadline:
                logger.debug("Timed out acquiring file lock for: %s", self.name)
                self._release_thread_lock()
                return False
            time.sleep(0.05)
        return True

    def _release_thread_lock(self) -> None:
        with contextlib.suppress(RuntimeError):
            self.thread_lock.release()
        self._state.thread_lock_acquired = False
        self._state.acquire_count = 0

    def _acquire_file_lock(self, *, blocking: bool) -> bool:
        """Try to acquire the fcntl file lock. Returns True on success."""
        success = False
        try:
            self.lock_dir.mkdir(parents=True, exist_ok=True)
            self._state.file_fd = self.lock_file_path.open("a+")

            flags = fcntl.LOCK_EX
            if not blocking:
                flags |= fcntl.LOCK_NB

            fcntl.flock(self._state.file_fd, flags)
            success = True
            self._state.file_fd.seek(0)
            self._state.file_fd.truncate()
            self._state.file_fd.write(f"{os.getpid()}\n")
            self._state.file_fd.flush()
            logger.debug("Successfully acquired ProcessLock: %s", self.name)
        except OSError as e:
            logger.debug("Failed to acquire ProcessLock: %s. Error: %s", self.name, e)
            if self._state.file_fd:
                self._state.file_fd.close()
                self._state.file_fd = None
        return success

    def acquire_with_backoff(
        self,
        retries: int = 3,
        initial_delay: float = 0.1,
        backoff_factor: float = 2.0,
        timeout: float | None = None,
    ) -> bool:
        """Attempt to acquire the lock with exponential backoff retries.

        Args:
            retries: Maximum number of retry attempts.
            initial_delay: Initial delay in seconds.
            backoff_factor: Multiplier for exponential backoff.
            timeout: Lock acquisition timeout per attempt.

        Returns:
            True if acquired successfully, False otherwise.

        """
        delay = initial_delay
        for attempt in range(retries + 1):
            if self.acquire(timeout=timeout):
                return True
            if attempt < retries:
                logger.warning(
                    "[Lock] Lock '%s' contended; retrying in %.2fs (attempt %d/%d)...",
                    self.name,
                    delay,
                    attempt + 1,
                    retries,
                )
                time.sleep(delay)
                delay *= backoff_factor
        return False

    def release(self) -> None:
        """Release the lock."""
        if not self._state.thread_lock_acquired:
            return

        # 1. Release PostgreSQL advisory lock
        if self._state.db_connection is not None:
            try:
                from sqlalchemy import text

                lock_id = self._get_lock_id()
                self._state.db_connection.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": lock_id})
                logger.debug("Released PostgreSQL advisory lock for: %s", self.name)
            except (OSError, RuntimeError, SQLAlchemyError) as e:
                logger.warning("Error releasing PostgreSQL advisory lock for %s: %s", self.name, e)
                with contextlib.suppress(Exception):
                    self._state.db_connection.invalidate()
            finally:
                with contextlib.suppress(Exception):
                    self._state.db_connection.close()
                self._state.db_connection = None

        # 2. Release process-level file lock
        if HAS_FCNTL and self._state.file_fd:
            try:
                fcntl.flock(self._state.file_fd, fcntl.LOCK_UN)
            except (OSError, ValueError) as e:
                logger.warning("Error releasing process lock for %s: %s", self.name, e)
            finally:
                with contextlib.suppress(OSError, ValueError):
                    self._state.file_fd.close()
                self._state.file_fd = None

        # 3. Release thread-level lock
        if self._state.thread_lock_acquired:
            try:
                self.thread_lock.release()
            except RuntimeError:
                # Handle case where lock is already released or owned by another thread
                pass
            finally:
                self._state.thread_lock_acquired = False
                self._state.acquire_count = 0
            logger.debug("Released ProcessLock: %s", self.name)

    def __enter__(self) -> Self:
        """Enters the runtime context."""
        if not self.acquire():
            msg = f"Could not acquire ProcessLock: {self.name}"
            raise LockAcquisitionError(msg)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit the runtime context."""
        self.release()


class ForceProcessLock(ProcessLock):
    """ProcessLock variant that force-acquires by clearing stale locks.

    Use this when you need to guarantee lock acquisition even if a previous
    process crashed without releasing the lock. If the normal (base-class)
    ``acquire`` fails without this thread already holding the lock, the stale
    lock file (owned by a process that is no longer running) is cleared and
    acquisition is retried exactly once before giving up.
    """

    def acquire(self, *, blocking: bool | None = None, timeout: float | None = None) -> bool:
        """Acquire the lock, clearing stale file locks if needed."""
        if self._state.thread_lock_acquired:
            # Already held by this thread (re-entrancy): never force-clear a
            # lock we ourselves own.
            logger.debug("ForceProcessLock already held by this thread: %s", self.name)
            return False

        base_acquire = super().acquire
        if timeout is None:
            acquired = base_acquire(blocking=blocking)
        else:
            acquired = base_acquire(blocking=blocking, timeout=timeout)
        if acquired:
            return True

        # The base acquire returned False without granting this thread the
        # lock (e.g. a stale lock file left behind by a crashed process).
        # Attempt to clear the stale lock and retry once before giving up.
        logger.warning("Normal lock acquisition failed for %s, attempting force-acquire", self.name)
        self._clear_stale_lock()
        if timeout is None:
            return base_acquire(blocking=blocking)
        return base_acquire(blocking=blocking, timeout=timeout)

    def _clear_stale_lock(self) -> None:
        """Remove stale lock file if the owning process is no longer running."""
        try:
            if not self.lock_file_path.exists():
                return

            pid_str = self.lock_file_path.read_text().strip().split("\n")[0]
            if not pid_str.isdigit():
                self.lock_file_path.unlink(missing_ok=True)
                return

            pid = int(pid_str)
            try:
                os.kill(pid, 0)
            except OSError, ProcessLookupError:
                logger.info(
                    "Removing stale lock file for %s (PID %d not running)",
                    self.name,
                    pid,
                )
                self.lock_file_path.unlink(missing_ok=True)
        except OSError as e:
            logger.debug("Error clearing stale lock for %s: %s", self.name, e)
