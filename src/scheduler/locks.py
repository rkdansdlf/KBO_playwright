"""Concurrency control, process locking, and scheduler PID guards."""

from __future__ import annotations

import atexit
import contextlib
import functools
import logging
import os
import sys
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, overload

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping

    from src.notifications.alert_dto import AlertEvent

from prometheus_client import Histogram

from src.db.engine import Engine, database_reachable
from src.scheduler.config import (
    ALERT_EXCEPTIONS,
    LOCK_SKIP_ALERT_THRESHOLD,
    PROJECT_ROOT,
    SQLITE_WRITE_LOCK_TIMEOUT_SECONDS,
    _scheduler_uses_sqlite_database,
)
from src.utils.lock import ForceProcessLock, LockAcquisitionError, ProcessLock
from src.utils.metrics import KBO_SCHEDULER_LOCK_SKIP_TOTAL, KBO_SCHEDULER_LOCK_WAIT_SECONDS

logger = logging.getLogger("src.scheduler.locks")

# Single-instance guard: only one scheduler process may hold this PID file at a time.
_SCHEDULER_PID_FILE = PROJECT_ROOT / "data" / "locks" / "scheduler.pid"

# Granular locking to prevent long-running batch jobs from blocking real-time updates
LIVE_LOCK = ForceProcessLock("live_refresh")
DAILY_LOCK = ForceProcessLock("daily_update")
MAINTENANCE_LOCK = ForceProcessLock("maintenance")
SQLITE_WRITE_LOCK = ForceProcessLock("sqlite_writer")
#: Serializes backup verify/compress/promote so two backups never race a
#: promotion. Held only across the out-of-maintenance-lock finish phase;
#: the snapshot phase before it runs under MAINTENANCE_LOCK instead.
BACKUP_LOCK = ForceProcessLock("backup_db")

# Last observed cumulative skip totals, keyed by (job_id, lock), for delta computation.
_LAST_LOCK_SKIP: dict[tuple[str, str], float] = {}

#: Namespace for lock-contention incidents, used to reconcile on recovery.
LOCK_SKIP_KEY_PREFIX = "scheduler:lock_skip:"

#: Consecutive monitor intervals (15 min each) with at least one skip for the
#: same (job, lock) before the streak rule fires. The per-interval threshold
#: (``LOCK_SKIP_ALERT_THRESHOLD``, default 5) is unreachable for jobs that
#: tick hourly or slower — at most one skip per interval exists to count —
#: so a job skipping every single run forever never alerted. Three intervals
#: is 45 minutes of continuous skipping: long enough to outlast a normal
#: nightly-chain neighbour, short enough to catch a stuck tier lock.
LOCK_SKIP_STREAK_ALERT_INTERVALS = int(os.getenv("LOCK_SKIP_STREAK_ALERT_INTERVALS", "3"))

#: Consecutive-interval skip counts, keyed by (job_id, lock).
_LOCK_SKIP_STREAKS: dict[tuple[str, str], int] = {}

#: Namespace for long-hold incidents, reconciled separately from skips.
LOCK_HOLD_KEY_PREFIX = "scheduler:lock_hold:"

#: Seconds a tier lock may be held before the monitor opens an incident.
#: Basis: nightly-chain slots are spaced 10-30 minutes apart and a job that
#: cannot take the tier lock within 60s is skipped, not queued -- so any hold
#: beyond ~30 minutes necessarily collides with at least two downstream
#: slots. The 2026-12-06 backup incident held MAINTENANCE_LOCK for 96m46s.
LOCK_HOLD_ALERT_SECONDS = float(os.getenv("LOCK_HOLD_ALERT_SECONDS", "1800"))

#: Seconds spent holding a tier lock, observed on release. Companion to the
#: wait histogram in ``src.utils.metrics``: wait answers "how long to get
#: in", this answers "how long did you keep everyone else out". Labels are
#: lock names only, never job_id (the skip counter owns that axis).
KBO_SCHEDULER_LOCK_HOLD_SECONDS = Histogram(
    "kbo_scheduler_lock_hold_seconds",
    "Seconds a scheduler tier lock was held (observed on release)",
    ["lock"],
    buckets=(1.0, 5.0, 10.0, 30.0, 60.0, 300.0, 600.0, 1800.0, 3600.0, 7200.0, float("inf")),
)


@dataclass(frozen=True)
class _LockHolder:
    """One in-flight tier-lock acquisition."""

    lock: str
    job_id: str
    acquired_monotonic: float


_LOCK_HOLDERS: dict[str, _LockHolder] = {}
_LOCK_HOLDERS_MUTEX = threading.Lock()


def _register_lock_holder(lock_name: str, job_id: str, acquired_at: float) -> None:
    """Record the current holder of a tier lock."""
    with _LOCK_HOLDERS_MUTEX:
        _LOCK_HOLDERS[lock_name] = _LockHolder(lock=lock_name, job_id=job_id, acquired_monotonic=acquired_at)


def _unregister_lock_holder(lock_name: str, acquired_at: float) -> None:
    """Remove a holder entry when it still describes this acquisition."""
    with _LOCK_HOLDERS_MUTEX:
        current = _LOCK_HOLDERS.get(lock_name)
        if current is not None and current.acquired_monotonic == acquired_at:
            del _LOCK_HOLDERS[lock_name]


#: Lightweight active-hold mirror for external observers (exported via
#: ``src.scheduler`` and patched by monitoring tests). The authoritative
#: registry is ``_LOCK_HOLDERS`` above; this dict mirrors it in the
#: ``(acquired_monotonic, job_id, token)`` shape the lock-health tooling
#: reads, populated alongside registration in ``_scheduler_job_lock``.
_ACTIVE_LOCK_HOLDS_GUARD = threading.Lock()
_ACTIVE_LOCK_HOLDS: dict[str, tuple[float, str, object]] = {}

_CURRENT_JOB = threading.local()


def _current_job_name() -> str:
    """Return the active scheduler job function name from thread-local context."""
    name = getattr(_CURRENT_JOB, "name", None)
    return name if isinstance(name, str) and name else "unknown"


def _lock_name_of(lock: object, default: str = "tier") -> str:
    """Return a string lock name, guarding against mock objects without a string ``.name``."""
    raw = getattr(lock, "name", None)
    return raw if isinstance(raw, str) and raw else default


def _lock_skip_counter() -> object:
    """Resolve ``KBO_SCHEDULER_LOCK_SKIP_TOTAL`` respecting script/package monkeypatches."""
    mod = sys.modules.get("scripts.scheduler") or sys.modules.get("src.scheduler")
    return (
        getattr(mod, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", KBO_SCHEDULER_LOCK_SKIP_TOTAL)
        if mod
        else KBO_SCHEDULER_LOCK_SKIP_TOTAL
    )


def lock_holder_snapshot(*, now: float | None = None) -> list[dict[str, Any]]:
    """Return current tier-lock holders with their ages in seconds.

    ``now`` defaults to ``time.monotonic()``; tests pass an explicit value
    (or insert a holder with an old ``acquired_monotonic``) for a
    deterministic age without sleeping.
    """
    current = time.monotonic() if now is None else now
    with _LOCK_HOLDERS_MUTEX:
        holders = list(_LOCK_HOLDERS.values())
    return [
        {
            "lock": holder.lock,
            "job_id": holder.job_id,
            "age_seconds": current - holder.acquired_monotonic,
        }
        for holder in holders
    ]


#: How long a failed reachability probe is trusted before the next job re-checks.
#: Long enough that a dead database is discovered once per window rather than
#: once per job tick, short enough that recovery is not noticeably delayed.
DB_GATE_FAILURE_COOLDOWN_SECONDS = float(os.getenv("DB_GATE_FAILURE_COOLDOWN_SECONDS", "30"))


def _scheduler_pid_alive(pid: int) -> bool:
    """Return whether a scheduler PID is currently running."""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes

        process_query_limited_information = 0x1000
        access_denied = 5
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.restype = ctypes.c_void_p
        inherit_handle = 0
        handle = kernel32.OpenProcess(process_query_limited_information, inherit_handle, pid)
        if handle:
            kernel32.CloseHandle(handle)
            return True
        return ctypes.get_last_error() == access_denied
    try:
        os.kill(pid, 0)
    except OSError, ProcessLookupError:
        return False
    return True


def _get_scheduler_pid_file() -> Path:
    env_path = os.environ.get("SCHEDULER_PID_FILE")
    if env_path:
        return Path(env_path)
    default_path = PROJECT_ROOT / "data" / "locks" / "scheduler.pid"
    if default_path != _SCHEDULER_PID_FILE:
        return _SCHEDULER_PID_FILE
    mod = sys.modules.get("scripts.scheduler")
    if mod and hasattr(mod, "_SCHEDULER_PID_FILE") and default_path != mod._SCHEDULER_PID_FILE:  # noqa: SLF001
        return mod._SCHEDULER_PID_FILE  # noqa: SLF001
    return _SCHEDULER_PID_FILE


def _ensure_single_scheduler_instance() -> None:
    """Exit if another live scheduler process already holds the PID file.

    Stale PID files (process no longer running) are cleared automatically.
    """
    pid_file = _get_scheduler_pid_file()

    try:
        if pid_file.exists():
            stale = False
            pid_str = "unknown"
            try:
                pid_str = pid_file.read_text().strip().split("\n")[0]
                if pid_str.isdigit():
                    pid = int(pid_str)
                    stale = True if pid == os.getpid() else not _scheduler_pid_alive(pid)
                else:
                    stale = True
            except OSError:
                stale = True
            if stale:
                logger.warning("Removing stale scheduler PID file")
                pid_file.unlink(missing_ok=True)
            else:
                logger.error(
                    "Another scheduler instance (PID %s) is already running. Exiting to avoid lock contention.",
                    pid_str,
                )
                sys.exit(1)
        pid_file.parent.mkdir(parents=True, exist_ok=True)
        pid_file.write_text(f"{os.getpid()}\n")
        atexit.register(_release_scheduler_pid_file)
    except OSError as e:
        logger.warning("Could not set up scheduler PID file guard: %s", e)


def _release_scheduler_pid_file() -> None:
    """Remove the scheduler PID file on clean shutdown."""
    pid_file = _get_scheduler_pid_file()

    try:
        if pid_file.exists():
            content = pid_file.read_text().strip().split("\n")[0]
            if content == str(os.getpid()):
                pid_file.unlink(missing_ok=True)
    except OSError:
        pass


@contextmanager
def _sqlite_writer_lock(
    *,
    blocking: bool = True,
    timeout: float | None = None,
    job_id: str = "unknown",
) -> Iterator[bool]:
    """Guard SQLite writes with the shared ``sqlite_writer`` lock.

    Yields ``True`` when the caller may proceed (PostgreSQL/Oracle backend, or the
    SQLite writer lock was acquired). Yields ``False`` when running on SQLite
    and the lock could not be acquired, signalling the caller to skip the write
    and let a later cycle retry.
    """
    mod = sys.modules.get("scripts.scheduler") or sys.modules.get("src.scheduler")
    sqlite_lock = getattr(mod, "SQLITE_WRITE_LOCK", SQLITE_WRITE_LOCK) if mod else SQLITE_WRITE_LOCK
    if not _scheduler_uses_sqlite_database():
        yield True
        return

    if not sqlite_lock.acquire(blocking=blocking, timeout=timeout):
        lock_name = _lock_name_of(sqlite_lock, "sqlite_writer")
        logger.info(
            "Skipping SQLite write: %s lock is held by another job",
            lock_name,
        )
        with contextlib.suppress(AttributeError, TypeError):
            _lock_skip_counter().labels(job_id=job_id, lock="sqlite_writer").inc()  # type: ignore[attr-defined]
        yield False
        return

    try:
        yield True
    finally:
        sqlite_lock.release()


class _DbGate:
    """Memoises the reachability probe so an outage costs one query per window.

    The memo is keyed on the *set of URLs* asked about, not on a single result.
    A RAG build may need the operational database plus a vector store, and a
    memo shared between a one-database job and a two-database job would let the
    first job's answer stand in for the second's -- which is the blind spot the
    keyed entry exists to close.

    Mutable module state rather than a ``global`` pair: the value is read and
    written from two places, and threading them through call sites would only
    move the bug to whoever forgot to pass them.
    """

    def __init__(self, *, cooldown_seconds: float) -> None:
        """Initialize empty, so the first call for any URL set always probes."""
        self.cooldown_seconds = cooldown_seconds
        self._entries: dict[tuple[str, ...], tuple[float, bool]] = {}
        self.probe_count = 0

    def check(self, urls: tuple[str, ...]) -> bool:
        """Return whether every URL answers, probing at most once per window."""
        now = time.monotonic()
        cached = self._entries.get(urls)
        if cached is not None and now < cached[0]:
            return cached[1]
        self.probe_count += 1
        reachable = database_reachable(urls=urls)
        self._entries[urls] = (now if reachable else now + self.cooldown_seconds, reachable)
        return reachable

    def reset(self) -> None:
        """Forget every memoised result, so the next call probes again."""
        self._entries.clear()
        self.probe_count = 0


#: Shared gate. The cooldown is the only knob: an outage is discovered once per
#: window rather than once per job tick, and a recovery is picked up on the next
#: window because a successful result is never cached past it.
_DB_GATE = _DbGate(cooldown_seconds=DB_GATE_FAILURE_COOLDOWN_SECONDS)


#: Causes carried by ``_LockSkipped``. Named rather than free text so the two
#: raise sites, the guard's message and the tests cannot drift apart.
LOCK_SKIP_TIER = "tier lock"
LOCK_SKIP_SQLITE_WRITER = "sqlite_writer lock"
LOCK_SKIP_UNSPECIFIED = "lock"


class _LockSkipped(Exception):  # noqa: N818
    """Internal control-flow signal: a scheduler job was skipped on a lock timeout.

    Carries *which* lock timed out. ``_scheduler_job_lock`` raises it for two
    different reasons -- the tier lock, and on SQLite deployments only the writer
    lock -- and a guard that reported the sqlite writer unconditionally sent
    operators looking at ``SQLITE_WRITE_LOCK`` during a ``MAINTENANCE_LOCK``
    contention. The production PostgreSQL deployment does not take that lock at
    all, so the old message named a lock that was never involved.

    The default keeps bare ``raise _LockSkipped`` working; callers that know the
    cause should pass one.

    The message must never contain the string ``_LockSkipped``: it is a forbidden
    signature in ``scripts/check_p1p2_lock_health.py``, where it means an
    *escaped* skip. Naming the class here would turn every handled skip into a
    false alarm.
    """

    def __init__(self, cause: str = LOCK_SKIP_UNSPECIFIED) -> None:
        super().__init__(cause)
        self.cause = cause


#: Set by a gate when it skips a run, read back by the job lifecycle listener.
#:
#: The fact has to cross a boundary neither side can cross alone. A gate knows
#: the run was skipped but only the function's ``__name__`` -- not the registered
#: job id, which is a different string (``crawl_daily_games_job`` registers as
#: ``crawl_daily_games``). The APScheduler completion event carries the
#: registered id but no sign that the job did no work, because a skip returns
#: quietly. A thread-local carries the fact between them: one run stays on one
#: executor thread from submission to completion, so the flag cannot leak across
#: jobs.
_GATE_SKIP = threading.local()


def note_gate_skip() -> None:
    """Record that a pre-flight gate skipped the run now finishing.

    Called by both guards below; consumed once per run by
    ``src.scheduler.metrics.job_lifecycle_listener``, which folds it into
    ``kbo_scheduler_job_consecutive_skips``.
    """
    _GATE_SKIP.value = True


def consume_gate_skip() -> bool:
    """Return and clear the skip flag for the run now finishing."""
    skipped = bool(getattr(_GATE_SKIP, "value", False))
    _GATE_SKIP.value = False
    return skipped


def _with_lock_skip_guard(func: Callable[..., object]) -> Callable[..., object]:
    """Catch ``_LockSkipped`` and log a clean warning.

    Also publishes the running job's function name to thread-local context so
    ``_scheduler_job_lock`` can attribute holds/skips to the job even when the
    caller does not pass ``job_id`` explicitly.
    """

    @functools.wraps(func)
    def wrapper(*args: object, **kwargs: object) -> object:
        prev_job = getattr(_CURRENT_JOB, "name", None)
        _CURRENT_JOB.name = getattr(func, "__name__", "unknown")
        try:
            return func(*args, **kwargs)
        except _LockSkipped as exc:
            note_gate_skip()
            logger.warning("Job %s skipped: %s timed out", getattr(func, "__name__", "unknown"), exc.cause)
            return None
        finally:
            _CURRENT_JOB.name = prev_job

    return wrapper


def _db_gate(urls: tuple[str, ...] | None = None) -> bool:
    """Return whether the named databases are worth starting a job for.

    A dead database must not be discovered while a tier lock is held. During the
    2026-10-03 outage the dead-letter jobs spent ~150s each on connect retries
    under ``MAINTENANCE_LOCK``, and every other maintenance job queued behind them
    hit the 60s lock timeout and skipped -- so one unreachable database turned
    into a fully missed maintenance window, including the jobs that were not
    waiting on the database at all.

    The probe therefore runs *before* the lock, and returning ``False`` is a
    quiet skip: it raises nothing, so tenacity does not retry and no failure
    alert fires. Alerting belongs to the Prometheus ``kbo_db_available`` gauge,
    because the incident ledger this repo would otherwise write to is itself in
    the database that is down.
    """
    return _DB_GATE.check(urls if urls is not None else _operational_urls())


def _reset_db_gate() -> None:
    """Forget every memoised probe result. For tests that assert both outcomes."""
    _DB_GATE.reset()


@overload
def _with_db_fail_fast_guard[**P, R](
    func: Callable[P, R],
    *,
    urls: Callable[[], tuple[str, ...]] | None = None,
) -> Callable[P, R]: ...


@overload
def _with_db_fail_fast_guard[**P, R](
    func: None = None,
    *,
    urls: Callable[[], tuple[str, ...]],
) -> Callable[[Callable[P, R]], Callable[P, R]]: ...


def _with_db_fail_fast_guard(
    func: Callable[..., object] | None = None,
    *,
    urls: Callable[[], tuple[str, ...]] | None = None,
) -> Callable[..., object]:
    """Skip a DB-bound job before it takes a tier lock, while the database is down.

    Placement is the whole contract: this decorator goes *outside*
    ``_with_lock_skip_guard`` and ``retry``, so the probe runs before either.
    Inside, a job would already be holding the lock it was meant to protect, and
    tenacity would turn one outage into hours of retries against a socket that is
    not going to answer.

    Usable bare (``@_with_db_fail_fast_guard``) or with arguments
    (``@_with_db_fail_fast_guard(urls=...)``). Both spellings exist because most
    jobs need only the operational database and spelling that out on twenty-three
    of them would bury the two that do not.

    Args:
        func: The job to guard, when used bare.
        urls: Supplies the databases this job needs, as an ordered tuple so the
            memo can key on it. A callable rather than a value because a
            deployment's target set is resolved from the environment at call
            time, and resolving it at import would freeze whatever the importing
            process happened to see. Defaults to the operational database.

    Returns:
        The wrapped job, or the decorator when called with arguments.

    """

    def decorate(target: Callable[..., object]) -> Callable[..., object]:
        resolve = urls if urls is not None else _operational_urls

        @functools.wraps(target)
        def wrapper(*args: object, **kwargs: object) -> object:
            if not _db_gate(resolve()):
                note_gate_skip()
                logger.warning("Job %s skipped: database unreachable", getattr(target, "__name__", "unknown"))
                return None
            return target(*args, **kwargs)

        return wrapper

    return decorate if func is None else decorate(func)


def _operational_urls() -> tuple[str, ...]:
    """Return the operational database URL, read at call time.

    ``Engine.url`` rather than the ``DATABASE_URL`` constant so the gate asks the
    engine it is about to use, not the string it was built from.
    """
    return (Engine.url.render_as_string(hide_password=False),)


@contextmanager
def _scheduler_job_lock(
    tier_lock: ProcessLock | ForceProcessLock,
    *,
    lock_timeout: float | None = None,
    sqlite_timeout: float | None = None,
    job_id: str | None = None,
) -> Iterator[None]:
    """Acquire tier lock, and on SQLite additionally acquire the writer lock.

    When running against a SQLite database, tier-locked jobs (daily batch,
    maintenance) also acquire ``SQLITE_WRITE_LOCK`` to serialize with other
    writers and prevent SQLITE_BUSY deadlocks.

    If the tier lock, or on SQLite additionally the writer lock, cannot be
    acquired within ``SQLITE_WRITE_LOCK_TIMEOUT_SECONDS``, the job raises
    ``_LockSkipped`` carrying which one it was so it can release the tier lock,
    log the skip with the real cause, and let the scheduler retry on the next
    cycle.
    """
    timeout = lock_timeout if lock_timeout is not None else SQLITE_WRITE_LOCK_TIMEOUT_SECONDS
    sq_timeout = sqlite_timeout if sqlite_timeout is not None else SQLITE_WRITE_LOCK_TIMEOUT_SECONDS
    lock_name = _lock_name_of(tier_lock)
    effective_job_id = job_id or _current_job_name()
    acquire_started = time.monotonic()
    try:
        acquired = tier_lock.acquire(blocking=True, timeout=timeout)
    except LockAcquisitionError:
        acquired = False
    acquired_at = time.monotonic()
    if acquired:
        # Successful waits only (see KBO_SCHEDULER_LOCK_WAIT_SECONDS). A metric
        # failure must never fail the lock acquisition it observes.
        with contextlib.suppress(AttributeError, RuntimeError, TypeError, ValueError):
            KBO_SCHEDULER_LOCK_WAIT_SECONDS.labels(lock=lock_name).observe(acquired_at - acquire_started)
        _register_lock_holder(lock_name, effective_job_id, acquired_at)
    if not acquired:
        logger.warning(
            "[%s] Could not acquire tier lock within %ss; skipping job",
            lock_name,
            timeout,
        )
        with contextlib.suppress(AttributeError, TypeError):
            _lock_skip_counter().labels(job_id=effective_job_id, lock=lock_name).inc()  # type: ignore[attr-defined]
        raise _LockSkipped(LOCK_SKIP_TIER)
    hold_token = object()
    with _ACTIVE_LOCK_HOLDS_GUARD:
        _ACTIVE_LOCK_HOLDS[lock_name] = (time.monotonic(), effective_job_id, hold_token)
    try:
        if not _scheduler_uses_sqlite_database():
            yield
            return

        with _sqlite_writer_lock(timeout=sq_timeout, job_id=effective_job_id) as sq_acquired:
            if not sq_acquired:
                logger.warning(
                    "[%s] Could not acquire sqlite_writer lock within %ss; skipping job",
                    lock_name,
                    sq_timeout,
                )
                raise _LockSkipped(LOCK_SKIP_SQLITE_WRITER)
            yield
    finally:
        _unregister_lock_holder(lock_name, acquired_at)
        with contextlib.suppress(AttributeError, RuntimeError, TypeError, ValueError):
            KBO_SCHEDULER_LOCK_HOLD_SECONDS.labels(lock=lock_name).observe(time.monotonic() - acquired_at)
        with _ACTIVE_LOCK_HOLDS_GUARD:
            current = _ACTIVE_LOCK_HOLDS.get(lock_name)
            if current is not None and current[2] is hold_token:
                _ACTIVE_LOCK_HOLDS.pop(lock_name, None)
        tier_lock.release()


class _MetricSample(Protocol):
    """One labelled sample from a Prometheus counter family."""

    # Read-only properties, not plain attributes: a writable attribute makes the
    # protocol invariant, and ``prometheus_client`` declares ``labels`` as a
    # ``dict`` -- a protocol asking for ``Mapping`` would then reject the very
    # type it is meant to describe.
    @property
    def name(self) -> str: ...

    @property
    def labels(self) -> Mapping[str, str]: ...

    @property
    def value(self) -> float: ...


class _MetricFamily(Protocol):
    """A Prometheus metric family carrying labelled samples."""

    @property
    def samples(self) -> Iterable[_MetricSample]: ...


def _collect_skip_events(
    metrics: Iterable[_MetricFamily],
    last_skips: dict[tuple[str, str], float],
    streaks: dict[tuple[str, str], int],
    threshold: float,
    streak_intervals: int,
) -> list[AlertEvent]:
    """Build skip incidents from one counter snapshot, updating streak state.

    Two rules per (job, lock) key: the per-interval threshold, and a streak
    rule for jobs that tick slower than the monitor interval (they can only
    ever skip once per interval, so the threshold is unreachable for them).
    """
    from src.notifications.alert_dto import AlertEvent, AlertSeverity, AlertSource

    events: list[AlertEvent] = []
    emitted: set[tuple[str, str]] = set()
    # Per-lock aggregate buckets (stash-side rule, merged): many jobs each
    # skipping a little against the same lock is contention no per-key rule
    # can see. Suppressed for locks that already produced a per-key event.
    lock_deltas: dict[str, dict[str, int]] = {}
    alerted_locks: set[str] = set()
    for metric in metrics:
        for sample in metric.samples:
            if sample.name != "kbo_scheduler_lock_skip_total":
                continue
            job_id = sample.labels.get("job_id", "unknown")
            lock_name = sample.labels.get("lock", "unknown")
            key = (job_id, lock_name)
            delta = sample.value - last_skips.get(key, 0.0)
            last_skips[key] = sample.value
            streaks[key] = streaks.get(key, 0) + 1 if delta >= 1 else 0
            streak = streaks[key]
            if delta > 0:
                job_bucket = lock_deltas.setdefault(lock_name, {})
                job_bucket[job_id] = job_bucket.get(job_id, 0) + int(delta)
            if key in emitted or not (delta >= threshold or (delta >= 1 and streak >= streak_intervals)):
                continue
            emitted.add(key)
            alerted_locks.add(lock_name)
            logger.warning(
                "[LockSkipAlert] High lock contention: job=%s lock=%s skips_in_interval=%d (threshold=%d, streak=%d)",
                job_id,
                lock_name,
                int(delta),
                threshold,
                streak,
            )
            events.append(
                AlertEvent(
                    source=AlertSource.SCHEDULER,
                    component=f"lock:{lock_name}",
                    severity=AlertSeverity.WARNING,
                    title=f"스케줄러 락 경합: {job_id}",
                    message=(
                        f"{int(delta)}회 스킵 (lock={lock_name}, threshold={threshold}, consecutive_intervals={streak})"
                    ),
                    incident_key=f"{LOCK_SKIP_KEY_PREFIX}{job_id}:{lock_name}",
                    metadata={
                        "job_id": job_id,
                        "lock": lock_name,
                        "skips_in_interval": int(delta),
                        "threshold": threshold,
                        "consecutive_intervals": streak,
                    },
                ),
            )
    for lock_name, job_counts in sorted(lock_deltas.items()):
        total_skips = sum(job_counts.values())
        if total_skips >= threshold and lock_name not in alerted_locks:
            breakdown = ", ".join(f"{jid}={cnt}" for jid, cnt in sorted(job_counts.items()))
            logger.warning(
                "[LockSkipAlert] High aggregate lock contention: lock=%s skips_in_interval=%d (threshold=%d, jobs=%s)",
                lock_name,
                total_skips,
                threshold,
                breakdown,
            )
            events.append(
                AlertEvent(
                    source=AlertSource.SCHEDULER,
                    component=f"lock:{lock_name}",
                    severity=AlertSeverity.WARNING,
                    title=f"스케줄러 락 경합(집계): {lock_name}",
                    message=f"총 {total_skips}회 스킵 (lock={lock_name}, threshold={threshold}, {breakdown})",
                    incident_key=f"{LOCK_SKIP_KEY_PREFIX}aggregate:{lock_name}",
                    metadata={
                        "lock": lock_name,
                        "skips_in_interval": total_skips,
                        "threshold": threshold,
                        "job_skips": dict(sorted(job_counts.items())),
                    },
                ),
            )
    return events


def _collect_hold_events(
    hold_threshold: float,
    active_holds: dict[str, tuple[float, str, object]] | None = None,
) -> list[AlertEvent]:
    """Build long-hold incidents from the current lock holder registry."""
    from src.notifications.alert_dto import AlertEvent, AlertSeverity, AlertSource

    events: list[AlertEvent] = []
    for holder in lock_holder_snapshot():
        age = float(holder["age_seconds"])
        if age < hold_threshold:
            continue
        held_lock = str(holder["lock"])
        held_job = str(holder["job_id"])
        logger.warning(
            "[LockHoldAlert] Tier lock held too long: lock=%s job=%s held_seconds=%d (threshold=%d)",
            held_lock,
            held_job,
            int(age),
            int(hold_threshold),
        )
        events.append(
            AlertEvent(
                source=AlertSource.SCHEDULER,
                component=f"lock:{held_lock}",
                severity=AlertSeverity.WARNING,
                title=f"스케줄러 락 장시간 점유: {held_lock}",
                message=f"{int(age)}초 점유 중 (job={held_job}, threshold={int(hold_threshold)}초)",
                incident_key=f"{LOCK_HOLD_KEY_PREFIX}{held_lock}",
                metadata={
                    "lock": held_lock,
                    "job_id": held_job,
                    "holder": held_job,
                    "held_seconds": int(age),
                    "threshold": int(hold_threshold),
                },
            ),
        )
    # Mirror registry: the same hold tracked via _ACTIVE_LOCK_HOLDS (the shape
    # external lock-health tooling reads). Deduped by lock against the
    # authoritative registry events above; metadata carries both "job_id"
    # (upstream readers) and "holder" (mirror readers) keys.
    covered = {str(e.metadata.get("lock")) for e in events}
    holds = active_holds if active_holds is not None else _ACTIVE_LOCK_HOLDS
    now_mono = time.monotonic()
    with _ACTIVE_LOCK_HOLDS_GUARD:
        hold_snapshot = sorted(holds.items())
    for held_lock, entry in hold_snapshot:
        if held_lock in covered:
            continue
        held_seconds = max(0.0, now_mono - float(entry[0]))
        if held_seconds < hold_threshold:
            continue
        held_job = str(entry[1])
        logger.warning(
            "[LockHoldAlert] Tier lock held too long (mirror): lock=%s job=%s held_seconds=%d (threshold=%d)",
            held_lock,
            held_job,
            int(held_seconds),
            int(hold_threshold),
        )
        events.append(
            AlertEvent(
                source=AlertSource.SCHEDULER,
                component=f"lock:{held_lock}",
                severity=AlertSeverity.WARNING,
                title=f"스케줄러 락 장시간 점유: {held_lock}",
                message=f"{int(held_seconds)}초 점유 중 (job={held_job}, threshold={int(hold_threshold)}초)",
                incident_key=f"{LOCK_HOLD_KEY_PREFIX}{held_lock}",
                metadata={
                    "lock": held_lock,
                    "job_id": held_job,
                    "holder": held_job,
                    "held_seconds": int(held_seconds),
                    "threshold": int(hold_threshold),
                },
            ),
        )
    return events


def lock_skip_monitor_job() -> None:
    """Monitor lock skip rate and open an incident when threshold is exceeded."""
    logger.info("=== Checking Scheduler Lock Skip Rate ===")
    mod = sys.modules.get("scripts.scheduler") or sys.modules.get("src.scheduler")
    last_skips = getattr(mod, "_LAST_LOCK_SKIP", _LAST_LOCK_SKIP) if mod else _LAST_LOCK_SKIP
    streaks = getattr(mod, "_LOCK_SKIP_STREAKS", _LOCK_SKIP_STREAKS) if mod else _LOCK_SKIP_STREAKS
    threshold = (
        getattr(mod, "LOCK_SKIP_ALERT_THRESHOLD", LOCK_SKIP_ALERT_THRESHOLD) if mod else LOCK_SKIP_ALERT_THRESHOLD
    )
    hold_threshold = (
        getattr(mod, "LOCK_HOLD_ALERT_SECONDS", LOCK_HOLD_ALERT_SECONDS) if mod else LOCK_HOLD_ALERT_SECONDS
    )
    streak_intervals = (
        getattr(mod, "LOCK_SKIP_STREAK_ALERT_INTERVALS", LOCK_SKIP_STREAK_ALERT_INTERVALS)
        if mod
        else LOCK_SKIP_STREAK_ALERT_INTERVALS
    )
    counter = (
        getattr(mod, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", KBO_SCHEDULER_LOCK_SKIP_TOTAL)
        if mod
        else KBO_SCHEDULER_LOCK_SKIP_TOTAL
    )
    active_holds = getattr(mod, "_ACTIVE_LOCK_HOLDS", _ACTIVE_LOCK_HOLDS) if mod else _ACTIVE_LOCK_HOLDS

    try:
        try:
            metrics = counter.collect()
        except AttributeError, RuntimeError, OSError:
            logger.info("Lock skip metric not registered yet; skipping check")
            return
        if not metrics:
            return

        from src.notifications.bridge import apply_incidents

        events = _collect_skip_events(metrics, last_skips, streaks, threshold, streak_intervals)
        hold_events = _collect_hold_events(hold_threshold, active_holds)

        # Reconcile within each namespace separately. Hold incidents apply
        # first so the long-standing skip-namespace call stays the last one.
        apply_incidents(hold_events, reconcile_prefix=LOCK_HOLD_KEY_PREFIX)
        apply_incidents(events, reconcile_prefix=LOCK_SKIP_KEY_PREFIX)
        if events:
            logger.warning("[LockSkipAlert] Opened/renewed %d lock-skip incident(s)", len(events))
        if hold_events:
            logger.warning("[LockHoldAlert] Opened/renewed %d lock-hold incident(s)", len(hold_events))
        if not events and not hold_events:
            logger.info("=== Lock Skip Rate Check Passed (no excessive skips) ===")
    except ALERT_EXCEPTIONS:
        logger.exception("Error during lock skip monitor check")
