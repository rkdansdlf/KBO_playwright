"""Tests for the weekly restore-detection sentinel job.

The job turns a ledger verdict into either an incident or silence. The cases
that matter: a suspected restore must alert, a match must clear the warning it
opened, and a host with no ledger yet must stay quiet instead of warning every
week.
"""

from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest

from src.scheduler import locks
from src.scheduler.jobs.sentinel import STATE_RESTORE_INCIDENT_KEY, state_check_weekly_job
from src.services.state_ledger import (
    VERDICT_IDENTITY_MISMATCH,
    VERDICT_MATCH,
    VERDICT_ROLLBACK,
    VERDICT_UNKNOWN,
)

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture(autouse=True)
def _reachable_gate(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Keep the DB fail-fast gate out of these tests."""
    monkeypatch.setattr(locks, "database_reachable", lambda **_kwargs: True)
    locks._reset_db_gate()
    yield
    locks._reset_db_gate()


def _run(
    verdict: str,
    *,
    trusted_generation: int | None = 3,
    warnings: tuple[str, ...] = (),
    unexplained: tuple[object, ...] = (),
    exc: Exception | None = None,
) -> dict[str, Any]:
    captured: dict[str, Any] = {"warnings": [], "successes": []}

    def fake_warning(func_name: str, details: str | None = None) -> None:
        captured["warnings"].append((func_name, details))

    def fake_success(func_name: str, details: str | None = None) -> None:
        captured["successes"].append((func_name, details))

    result = SimpleNamespace(
        verdict=SimpleNamespace(verdict=verdict, warnings=list(warnings), unexplained=list(unexplained)),
        path="/tmp/ledger.json",
        trusted_generation=trusted_generation,
    )

    @contextmanager
    def fake_session() -> Iterator[None]:
        yield None

    def fake_check(_session: object) -> object:
        if exc is not None:
            raise exc
        return result

    with (
        patch("src.db.engine.get_db_session", fake_session),
        patch("src.services.state_ledger.check", side_effect=fake_check),
        patch("src.scheduler.jobs.sentinel.alert_warning", side_effect=fake_warning),
        patch("src.scheduler.jobs.sentinel.alert_success", side_effect=fake_success),
    ):
        state_check_weekly_job()
    return captured


class TestStateCheckWeeklyJob:
    def test_a_match_clears_the_warning(self) -> None:
        captured = _run(VERDICT_MATCH)
        assert captured["warnings"] == []
        assert captured["successes"] and captured["successes"][0][0] == STATE_RESTORE_INCIDENT_KEY

    def test_a_suspected_restore_warns(self) -> None:
        delta = SimpleNamespace(key="correction_audit_trail.max_id")
        captured = _run(VERDICT_ROLLBACK, unexplained=(delta,))
        assert captured["warnings"]
        key, details = captured["warnings"][0]
        assert key == STATE_RESTORE_INCIDENT_KEY
        assert "ROLLBACK_SUSPECTED" in details
        assert "correction_audit_trail.max_id" in details

    def test_an_identity_mismatch_warns(self) -> None:
        captured = _run(VERDICT_IDENTITY_MISMATCH)
        assert captured["warnings"] and captured["warnings"][0][0] == STATE_RESTORE_INCIDENT_KEY

    def test_unknown_without_a_ledger_is_quiet(self) -> None:
        captured = _run(VERDICT_UNKNOWN, trusted_generation=None)
        assert captured == {"warnings": [], "successes": []}

    def test_unknown_with_a_ledger_warns(self) -> None:
        captured = _run(VERDICT_UNKNOWN, warnings=("no signal",))
        assert captured["warnings"] and captured["warnings"][0][0] == STATE_RESTORE_INCIDENT_KEY

    def test_a_crash_warns_instead_of_raising(self) -> None:
        captured = _run(VERDICT_MATCH, exc=RuntimeError("boom"))
        assert captured["warnings"] and captured["warnings"][0][0] == STATE_RESTORE_INCIDENT_KEY
