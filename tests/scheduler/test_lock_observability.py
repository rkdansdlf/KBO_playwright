"""Lock hold observability: holders, hold duration, streak and long-hold alerts.

Reproduces the two shapes the old monitor structurally missed:

* continuous skipping below the per-interval threshold (a job ticking
  hourly can only ever skip once per monitor interval, so ``>= 5`` never
  fires), and
* a single very long hold (the 2026-12-06 backup held MAINTENANCE_LOCK
  for 96m46s = 5806s while producing no skips of its own to count).
"""

from __future__ import annotations

import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from scripts import scheduler
from src.scheduler import locks
from src.scheduler.locks import _scheduler_job_lock, lock_holder_snapshot

BACKUP_HOLD_SECONDS = 5806  # 96m46s, the 2026-12-06 backup incident


class _GrantedLock:
    """Fake tier lock that always grants."""

    name = "maintenance"

    def acquire(self, *_args: object, **_kwargs: object) -> bool:
        """Grant the lock."""
        return True

    def release(self) -> None:
        """Release the lock (no-op)."""


@pytest.fixture(autouse=True)
def _clean_lock_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate holder/streak registries per test."""
    monkeypatch.setattr(locks, "_LOCK_HOLDERS", {})
    monkeypatch.setattr(locks, "_LOCK_SKIP_STREAKS", {})


def _fake_counter(sample: SimpleNamespace) -> MagicMock:
    """Build a skip-counter double whose collect() returns one sample."""
    counter = MagicMock()
    counter.collect.return_value = [SimpleNamespace(samples=[sample])]
    return counter


def _monitor_setup(monkeypatch: pytest.MonkeyPatch, sample: SimpleNamespace) -> None:
    """Point the monitor (via the scripts.scheduler facade) at fakes."""
    monkeypatch.setattr(scheduler, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", _fake_counter(sample))
    monkeypatch.setattr(scheduler, "_LAST_LOCK_SKIP", {})
    monkeypatch.setattr(scheduler, "_LOCK_SKIP_STREAKS", {}, raising=False)
    monkeypatch.setattr(scheduler, "LOCK_SKIP_ALERT_THRESHOLD", 5.0)
    monkeypatch.setattr(locks, "LOCK_HOLD_ALERT_SECONDS", 1800.0)


def test_holder_is_visible_while_held_and_gone_after_release(monkeypatch: pytest.MonkeyPatch) -> None:
    """The registry names the lock, the job, and how long it has been held."""
    monkeypatch.setattr(locks, "_scheduler_uses_sqlite_database", lambda: False)

    with _scheduler_job_lock(_GrantedLock(), job_id="backup_db_weekly"):  # type: ignore[arg-type]
        snapshot = lock_holder_snapshot()
        assert len(snapshot) == 1
        assert snapshot[0]["lock"] == "maintenance"
        assert snapshot[0]["job_id"] == "backup_db_weekly"
        assert float(snapshot[0]["age_seconds"]) >= 0

    assert lock_holder_snapshot() == []


def test_hold_duration_is_observed_on_release(monkeypatch: pytest.MonkeyPatch) -> None:
    """Release records the hold duration into the hold histogram."""
    observed: list[tuple[str, float]] = []

    class _FakeHistogram:
        def labels(self, lock: str) -> _FakeHistogram:
            self._lock = lock
            return self

        def observe(self, value: float) -> None:
            observed.append((self._lock, value))

    monkeypatch.setattr(locks, "KBO_SCHEDULER_LOCK_HOLD_SECONDS", _FakeHistogram())
    monkeypatch.setattr(locks, "_scheduler_uses_sqlite_database", lambda: False)

    with _scheduler_job_lock(_GrantedLock(), job_id="backup_db_weekly"):  # type: ignore[arg-type]
        pass

    assert len(observed) == 1
    assert observed[0][0] == "maintenance"
    assert observed[0][1] >= 0


def test_snapshot_age_is_deterministic(monkeypatch: pytest.MonkeyPatch) -> None:
    """An explicitly aged holder reports the exact age (no sleeping)."""
    locks._register_lock_holder("maintenance", "backup_db_weekly", 1000.0)

    snapshot = lock_holder_snapshot(now=1000.0 + BACKUP_HOLD_SECONDS)

    assert snapshot[0]["age_seconds"] == BACKUP_HOLD_SECONDS


def test_continuous_skipping_below_threshold_alerts_on_streak(monkeypatch: pytest.MonkeyPatch) -> None:
    """One skip per interval x3: unreachable by the old >=5 rule, caught by streak."""
    sample = SimpleNamespace(
        name="kbo_scheduler_lock_skip_total",
        labels={"job_id": "crawl_daily_games", "lock": "maintenance"},
        value=0.0,
    )
    _monitor_setup(monkeypatch, sample)

    with patch("src.notifications.bridge.apply_incidents") as apply:
        for tick in (1, 2, 3):
            sample.value = float(tick)
            scheduler.lock_skip_monitor_job()

    # Last call is the skip namespace (long-standing contract); the third
    # interval's events carry the streak alert.
    skip_events = apply.call_args.args[0]
    assert len(skip_events) == 1
    assert skip_events[0].incident_key == "scheduler:lock_skip:crawl_daily_games:maintenance"
    assert skip_events[0].metadata["consecutive_intervals"] == 3
    assert apply.call_args.kwargs["reconcile_prefix"] == "scheduler:lock_skip:"


def test_no_streak_alert_before_threshold(monkeypatch: pytest.MonkeyPatch) -> None:
    """A single skipped interval stays quiet (transient contention)."""
    sample = SimpleNamespace(
        name="kbo_scheduler_lock_skip_total",
        labels={"job_id": "crawl_daily_games", "lock": "maintenance"},
        value=1.0,
    )
    _monitor_setup(monkeypatch, sample)

    with patch("src.notifications.bridge.apply_incidents") as apply:
        scheduler.lock_skip_monitor_job()

    assert apply.call_args.args[0] == []


def test_long_hold_opens_hold_incident(monkeypatch: pytest.MonkeyPatch) -> None:
    """The 96m46s backup shape: no skips, one holder past the hold threshold."""
    sample = SimpleNamespace(
        name="kbo_scheduler_lock_skip_total",
        labels={"job_id": "crawl_daily_games", "lock": "maintenance"},
        value=0.0,
    )
    _monitor_setup(monkeypatch, sample)
    locks._register_lock_holder("maintenance", "backup_db_weekly", time.monotonic() - BACKUP_HOLD_SECONDS)
    try:
        with patch("src.notifications.bridge.apply_incidents") as apply:
            scheduler.lock_skip_monitor_job()
    finally:
        locks._LOCK_HOLDERS.clear()

    calls = apply.call_args_list
    hold_events = calls[0].args[0]
    assert len(hold_events) == 1
    assert hold_events[0].incident_key == "scheduler:lock_hold:maintenance"
    assert hold_events[0].metadata["job_id"] == "backup_db_weekly"
    assert hold_events[0].metadata["held_seconds"] >= BACKUP_HOLD_SECONDS
    # Skip namespace still reconciles last with no events.
    assert calls[-1].args[0] == []
    assert calls[-1].kwargs["reconcile_prefix"] == "scheduler:lock_skip:"


def test_short_hold_does_not_alert(monkeypatch: pytest.MonkeyPatch) -> None:
    """A one-minute hold is normal work, not an incident."""
    sample = SimpleNamespace(
        name="kbo_scheduler_lock_skip_total",
        labels={"job_id": "crawl_daily_games", "lock": "maintenance"},
        value=0.0,
    )
    _monitor_setup(monkeypatch, sample)
    locks._register_lock_holder("maintenance", "compute_standings", time.monotonic() - 60)
    try:
        with patch("src.notifications.bridge.apply_incidents") as apply:
            scheduler.lock_skip_monitor_job()
    finally:
        locks._LOCK_HOLDERS.clear()

    assert apply.call_args_list[0].args[0] == []
