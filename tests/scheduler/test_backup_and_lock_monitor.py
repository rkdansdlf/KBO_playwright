"""Tests for backup_db_job lock scoping (Defect A) and lock-skip/hold monitoring (Defect B)."""

from __future__ import annotations

import time
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from scripts import scheduler
from src.notifications.alert_dto import AlertSeverity
from src.scheduler import locks
from src.scheduler.jobs import maintenance
from src.utils.lock import LockAcquisitionError


@pytest.fixture(autouse=True)
def _clean_lock_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate module-level lock skip and active hold state across tests."""
    clean_last: dict[tuple[str, str], float] = {}
    clean_holds: dict[str, tuple[float, str, object]] = {}
    monkeypatch.setattr(locks, "_LAST_LOCK_SKIP", clean_last)
    monkeypatch.setattr(locks, "_ACTIVE_LOCK_HOLDS", clean_holds)
    monkeypatch.setattr(scheduler, "_LAST_LOCK_SKIP", clean_last)
    monkeypatch.setattr(scheduler, "_ACTIVE_LOCK_HOLDS", clean_holds)


class TestBackupDbJobLockScoping:
    """Defect A: backup_db_job only acquires MAINTENANCE_LOCK on SQLite deployments."""

    def test_postgresql_deployment_skips_maintenance_lock(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DATABASE_URL", "postgresql://user:pass@localhost:5432/bega_prod")

        lock_mock = MagicMock()
        monkeypatch.setattr(maintenance, "_scheduler_job_lock", lock_mock)

        with patch("scripts.maintenance.backup_db.run_backup", return_value="backup.db.gz") as run_backup:
            maintenance.backup_db_job()

        lock_mock.assert_not_called()
        run_backup.assert_called_once()

    def test_sqlite_deployment_acquires_maintenance_lock(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Merge resolution: SQLite deployments keep the split-lock pipeline
        (snapshot under MAINTENANCE_LOCK, finish under BACKUP_LOCK); only the
        PostgreSQL branch is lock-free (test above).
        """
        monkeypatch.setenv("DATABASE_URL", "sqlite:///data/kbo_dev.db")

        entered: list[object] = []

        @contextmanager
        def _fake_lock(tier_lock: object, **_kwargs: object):
            entered.append(tier_lock)
            yield

        monkeypatch.setattr(maintenance, "_scheduler_job_lock", _fake_lock)
        snapshot = object()

        with (
            patch("scripts.maintenance.backup_db.create_backup_snapshot", return_value=snapshot) as create_snapshot,
            patch(
                "scripts.maintenance.backup_db.finish_backup_snapshot", return_value="backup.db.gz"
            ) as finish_snapshot,
        ):
            maintenance.backup_db_job()

        assert entered == [maintenance.MAINTENANCE_LOCK, maintenance.BACKUP_LOCK]
        create_snapshot.assert_called_once()
        finish_snapshot.assert_called_once_with(snapshot)


class TestTierLockSkipMetric:
    """Defect B1: tier-lock skips record KBO_SCHEDULER_LOCK_SKIP_TOTAL even on PostgreSQL."""

    def test_tier_lock_timeout_increments_metric_on_postgresql(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DATABASE_URL", "postgresql://user:pass@localhost:5432/bega_prod")
        fake_tier_lock = MagicMock()
        fake_tier_lock.name = "maintenance"
        fake_tier_lock.acquire.return_value = False

        mock_counter = MagicMock()
        monkeypatch.setattr(locks, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", mock_counter)
        monkeypatch.setattr(scheduler, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", mock_counter)

        @locks._with_lock_skip_guard
        def sample_maintenance_job() -> None:
            with locks._scheduler_job_lock(fake_tier_lock, lock_timeout=0.01):
                pytest.fail("body must not run when tier lock times out")

        assert sample_maintenance_job() is None
        mock_counter.labels.assert_called_once_with(job_id="sample_maintenance_job", lock="maintenance")
        mock_counter.labels.return_value.inc.assert_called_once()

    def test_tier_lock_acquisition_error_increments_metric(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DATABASE_URL", "postgresql://user:pass@localhost:5432/bega_prod")
        fake_tier_lock = MagicMock()
        fake_tier_lock.name = "maintenance"
        fake_tier_lock.acquire.side_effect = LockAcquisitionError("held")

        mock_counter = MagicMock()
        monkeypatch.setattr(locks, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", mock_counter)
        monkeypatch.setattr(scheduler, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", mock_counter)

        @locks._with_lock_skip_guard
        def another_maintenance_job() -> None:
            with locks._scheduler_job_lock(fake_tier_lock, lock_timeout=0.01):
                pytest.fail("body must not run on LockAcquisitionError")

        assert another_maintenance_job() is None
        mock_counter.labels.assert_called_once_with(job_id="another_maintenance_job", lock="maintenance")
        mock_counter.labels.return_value.inc.assert_called_once()


class TestLockSkipAggregation:
    """Defect B2: scattered skips across jobs on the same lock aggregate against threshold."""

    def test_scattered_skips_across_jobs_trigger_aggregate_incident(self, monkeypatch: pytest.MonkeyPatch) -> None:
        samples = [
            SimpleNamespace(
                name="kbo_scheduler_lock_skip_total",
                labels={"job_id": "relay_state_cleanup_weekly", "lock": "maintenance"},
                value=2.0,
            ),
            SimpleNamespace(
                name="kbo_scheduler_lock_skip_total",
                labels={"job_id": "cleanup_stale_data_weekly", "lock": "maintenance"},
                value=2.0,
            ),
            SimpleNamespace(
                name="kbo_scheduler_lock_skip_total",
                labels={"job_id": "crawl_dead_letter_retry_job", "lock": "maintenance"},
                value=2.0,
            ),
        ]
        mock_counter = MagicMock()
        mock_counter.collect.return_value = [SimpleNamespace(samples=samples)]
        monkeypatch.setattr(scheduler, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", mock_counter)
        monkeypatch.setattr(scheduler, "LOCK_SKIP_ALERT_THRESHOLD", 5.0)

        with patch("src.notifications.bridge.apply_incidents") as apply:
            locks.lock_skip_monitor_job()

        # Merge resolution: hold-namespace call comes first, skip-namespace
        # call (with the aggregate event) is last.
        events = apply.call_args_list[-1].args[0]
        assert len(events) == 1
        assert events[0].incident_key == "scheduler:lock_skip:aggregate:maintenance"
        assert events[0].component == "lock:maintenance"
        assert events[0].severity == AlertSeverity.WARNING
        assert events[0].metadata["skips_in_interval"] == 6
        assert events[0].metadata["job_skips"] == {
            "cleanup_stale_data_weekly": 2,
            "crawl_dead_letter_retry_job": 2,
            "relay_state_cleanup_weekly": 2,
        }
        assert apply.call_args.kwargs["reconcile_prefix"] == "scheduler:lock_skip:"

    def test_single_job_exceeding_threshold_suppresses_duplicate_aggregate(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        samples = [
            SimpleNamespace(
                name="kbo_scheduler_lock_skip_total",
                labels={"job_id": "crawl_dead_letter_retry_job", "lock": "maintenance"},
                value=6.0,
            ),
            SimpleNamespace(
                name="kbo_scheduler_lock_skip_total",
                labels={"job_id": "cleanup_stale_data_weekly", "lock": "maintenance"},
                value=1.0,
            ),
        ]
        mock_counter = MagicMock()
        mock_counter.collect.return_value = [SimpleNamespace(samples=samples)]
        monkeypatch.setattr(scheduler, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", mock_counter)
        monkeypatch.setattr(scheduler, "LOCK_SKIP_ALERT_THRESHOLD", 5.0)

        with patch("src.notifications.bridge.apply_incidents") as apply:
            locks.lock_skip_monitor_job()

        events = apply.call_args.args[0]
        assert len(events) == 1
        assert events[0].incident_key == "scheduler:lock_skip:crawl_dead_letter_retry_job:maintenance"

    def test_negative_counter_reset_does_not_subtract_from_lock_sum(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            scheduler,
            "_LAST_LOCK_SKIP",
            {
                ("job_a", "maintenance"): 10.0,
                ("job_b", "maintenance"): 0.0,
                ("job_c", "maintenance"): 0.0,
            },
        )
        samples = [
            SimpleNamespace(
                name="kbo_scheduler_lock_skip_total",
                labels={"job_id": "job_a", "lock": "maintenance"},
                value=2.0,  # reset from 10.0 -> delta -8.0 (ignored, not -8)
            ),
            SimpleNamespace(
                name="kbo_scheduler_lock_skip_total",
                labels={"job_id": "job_b", "lock": "maintenance"},
                value=3.0,
            ),
            SimpleNamespace(
                name="kbo_scheduler_lock_skip_total",
                labels={"job_id": "job_c", "lock": "maintenance"},
                value=2.0,
            ),
        ]
        mock_counter = MagicMock()
        mock_counter.collect.return_value = [SimpleNamespace(samples=samples)]
        monkeypatch.setattr(scheduler, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", mock_counter)
        monkeypatch.setattr(scheduler, "LOCK_SKIP_ALERT_THRESHOLD", 5.0)

        with patch("src.notifications.bridge.apply_incidents") as apply:
            locks.lock_skip_monitor_job()

        events = apply.call_args.args[0]
        assert len(events) == 1
        assert events[0].incident_key == "scheduler:lock_skip:aggregate:maintenance"
        assert events[0].metadata["skips_in_interval"] == 5


class TestLockHoldDurationMonitoring:
    """Defect B3: long-held tier locks emit an incident and recover on release."""

    def test_scheduler_job_lock_tracks_active_hold_and_clears_on_normal_exit(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DATABASE_URL", "postgresql://user:pass@localhost:5432/bega_prod")
        fake_tier_lock = MagicMock()
        fake_tier_lock.name = "maintenance"
        fake_tier_lock.acquire.return_value = True

        observed_during_hold: dict[str, object] = {}

        @locks._with_lock_skip_guard
        def tracked_job() -> None:
            with locks._scheduler_job_lock(fake_tier_lock):
                observed_during_hold.update(locks._ACTIVE_LOCK_HOLDS)

        tracked_job()
        assert "maintenance" in observed_during_hold
        entry = observed_during_hold["maintenance"]
        assert isinstance(entry, tuple)
        assert entry[1] == "tracked_job"
        assert "maintenance" not in locks._ACTIVE_LOCK_HOLDS

    def test_scheduler_job_lock_clears_active_hold_on_exception(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DATABASE_URL", "postgresql://user:pass@localhost:5432/bega_prod")
        fake_tier_lock = MagicMock()
        fake_tier_lock.name = "maintenance"
        fake_tier_lock.acquire.return_value = True

        with pytest.raises(RuntimeError, match="boom"):
            with locks._scheduler_job_lock(fake_tier_lock, job_id="failing_job"):
                assert "maintenance" in locks._ACTIVE_LOCK_HOLDS
                raise RuntimeError("boom")

        assert "maintenance" not in locks._ACTIVE_LOCK_HOLDS
        fake_tier_lock.release.assert_called_once()

    def test_long_held_lock_alerts_even_with_zero_skips_and_recovers_on_release(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        mock_counter = MagicMock()
        mock_counter.collect.return_value = [SimpleNamespace(samples=[])]
        monkeypatch.setattr(scheduler, "KBO_SCHEDULER_LOCK_SKIP_TOTAL", mock_counter)
        monkeypatch.setattr(scheduler, "LOCK_HOLD_ALERT_SECONDS", 1800.0)

        holds = {"maintenance": (time.monotonic() - 2400.0, "backup_db_job", object())}
        monkeypatch.setattr(scheduler, "_ACTIVE_LOCK_HOLDS", holds)

        with patch("src.notifications.bridge.apply_incidents") as apply:
            locks.lock_skip_monitor_job()

        # Merge resolution: hold incidents publish in the lock_hold namespace
        # call (first), skip incidents in the lock_skip namespace call (last);
        # the active-holds mirror event carries both holder/job_id metadata.
        hold_events = apply.call_args_list[0].args[0]
        assert len(hold_events) == 1
        assert hold_events[0].incident_key == "scheduler:lock_hold:maintenance"
        assert hold_events[0].component == "lock:maintenance"
        assert hold_events[0].severity == AlertSeverity.WARNING
        assert hold_events[0].metadata["holder"] == "backup_db_job"
        assert hold_events[0].metadata["job_id"] == "backup_db_job"
        assert hold_events[0].metadata["held_seconds"] >= 2399.0
        assert apply.call_args_list[0].kwargs["reconcile_prefix"] == "scheduler:lock_hold:"
        assert apply.call_args_list[-1].kwargs["reconcile_prefix"] == "scheduler:lock_skip:"

        holds.clear()
        with patch("src.notifications.bridge.apply_incidents") as apply_after:
            locks.lock_skip_monitor_job()

        assert apply_after.call_args_list[0].args[0] == []
        assert apply_after.call_args_list[-1].args[0] == []
        assert apply_after.call_args_list[-1].kwargs["reconcile_prefix"] == "scheduler:lock_skip:"
