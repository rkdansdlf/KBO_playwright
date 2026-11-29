from __future__ import annotations

import pytest

import src.cli.run_daily_update as cli
import src.utils.lock as lock_module


class _FakeLock:
    acquired = True
    events: list[tuple[str, str | bool]] = []

    def __init__(self, name: str, *, blocking: bool = False):
        self.name = name
        self.blocking = blocking
        self.events.append(("init", name))
        self.events.append(("blocking", blocking))

    def acquire(self) -> bool:
        self.events.append(("acquire", self.name))
        return self.acquired

    def release(self) -> None:
        self.events.append(("release", self.name))


def test_main_forwards_cli_options_and_releases_lock(monkeypatch):
    calls = {}
    _FakeLock.acquired = True
    _FakeLock.events = []

    async def fake_run_update(target_date: str, options: cli.DailyUpdateOptions | None = None):
        calls["target_date"] = target_date
        calls["options"] = options
        return {"phase": "postgame_finalize", "target_date": target_date, "derived_refresh": ["standings"]}

    monkeypatch.setattr(lock_module, "ProcessLock", _FakeLock)
    monkeypatch.setattr(cli, "run_update", fake_run_update)
    monkeypatch.setenv("DAILY_AUTO_REMEDIATION", "0")

    result = cli.main(
        [
            "--date",
            "20260618",
            "--no-headless",
            "--limit",
            "2",
            "--summary-dir",
            "logs/test-summary",
            "--seed-tomorrow-preview",
            "--skip-auto-healer",
            "--skip-postgame-reconciliation",
            "--postgame-reconcile-lookback-days",
            "5",
            "--fix",
            "--skip-season-stats",
            "--skip-p0-non-game",
        ],
    )

    assert result == 0
    assert calls["target_date"] == "20260618"
    assert calls["options"] == cli.DailyUpdateOptions(
        headless=False,
        limit=2,
        summary_dir="logs/test-summary",
        seed_tomorrow_preview=True,
        run_auto_healer=False,
        run_postgame_reconciliation=False,
        postgame_reconcile_lookback_days=5,
        fix=True,
        skip_season_stats=True,
        run_p0_non_game=False,
    )
    assert _FakeLock.events == [
        ("init", "daily_update"),
        ("blocking", False),
        ("acquire", "daily_update"),
        ("release", "daily_update"),
    ]


def test_main_returns_one_when_daily_lock_is_held(monkeypatch):
    _FakeLock.acquired = False
    _FakeLock.events = []

    async def fail_run_update(*_args, **_kwargs):
        pytest.fail("run_update should not run when lock acquisition fails")

    monkeypatch.setattr(lock_module, "ProcessLock", _FakeLock)
    monkeypatch.setattr(cli, "run_update", fail_run_update)

    assert cli.main(["--date", "20260618"]) == 1
    assert _FakeLock.events == [
        ("init", "daily_update"),
        ("blocking", False),
        ("acquire", "daily_update"),
    ]


def test_main_rejects_invalid_date_before_lock(monkeypatch):
    _FakeLock.events = []
    monkeypatch.setattr(lock_module, "ProcessLock", _FakeLock)

    with pytest.raises(SystemExit) as exc_info:
        cli.main(["--date", "2026-06-18"])

    assert exc_info.value.code == 1
    assert _FakeLock.events == []


def test_execute_cli_returns_structured_dict_and_none_on_lock_contention(monkeypatch):
    _FakeLock.acquired = True
    _FakeLock.events = []

    async def fake_run_update(target_date: str, options: cli.DailyUpdateOptions | None = None):
        return {"phase": "postgame_finalize", "target_date": target_date, "derived_refresh": ["standings"]}

    monkeypatch.setattr(lock_module, "ProcessLock", _FakeLock)
    monkeypatch.setattr(cli, "run_update", fake_run_update)

    summary = cli.execute_cli(["--date", "20260618"])
    assert isinstance(summary, dict)
    assert summary["target_date"] == "20260618"
    assert summary["derived_refresh"] == ["standings"]

    _FakeLock.acquired = False
    assert cli.execute_cli(["--date", "20260618"]) is None


def test_cli_wrapper_exits_zero_in_subprocess_when_run_update_returns_dict():
    """Subprocess regression test: sys.exit(main()) must exit 0 even though run_update() returns a dict."""
    import subprocess
    import sys

    probe = (
        "import runpy\n"
        "import src.cli.pipelines.run_daily_update as mod\n"
        "import src.utils.lock as lock_mod\n"
        "class _Lock:\n"
        "    def __init__(self, *a, **kw): pass\n"
        "    def acquire(self): return True\n"
        "    def release(self): pass\n"
        "async def _fake_run(target_date, options=None):\n"
        "    return {'phase': 'postgame_finalize', 'target_date': target_date, 'derived_refresh': []}\n"
        "lock_mod.ProcessLock = _Lock\n"
        "mod.run_update = _fake_run\n"
        "import sys\n"
        "sys.argv = ['src.cli.run_daily_update', '--date', '20260618']\n"
        "runpy.run_module('src.cli.run_daily_update', run_name='__main__')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"expected exit 0, got {proc.returncode}; stderr={proc.stderr!r}"
    assert "postgame_finalize" not in proc.stderr
