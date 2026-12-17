"""Integration tests for the repair ledger inside the external pitching tool.

The interesting case is not the happy path but the one this whole contract
exists for: the ledger says the repair completed, and the database no longer
shows it (a restore to an older snapshot). The tool must refuse to reapply.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from sqlalchemy import create_engine, text

from scripts.maintenance import apply_external_pitching_values as tool

if TYPE_CHECKING:
    from pathlib import Path

GUARD = tool.GUARD_ENV
CSV_HEADER = "id,player_id,season,공식값\n"


@pytest.fixture
def database(tmp_path: Path) -> str:
    url = f"sqlite:///{tmp_path / 'pitching.db'}"
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.execute(
            text(
                "create table player_season_pitching "
                "(id integer primary key, player_id integer, season integer, "
                "wins integer, losses integer, saves integer, holds integer)"
            )
        )
        conn.execute(
            text("insert into player_season_pitching values (1, 100, 2026, 5, 3, 1, 0), (2, 101, 2026, 4, 4, 0, 1)")
        )
    engine.dispose()
    return url


@pytest.fixture
def comparison_csv(tmp_path: Path) -> Path:
    path = tmp_path / "comparison.csv"
    path.write_text(CSV_HEADER + "1,100,2026,W=10;L=2\n2,101,2026,W=5;L=3\n", encoding="utf-8")
    return path


def _run(
    database: str,
    comparison_csv: Path,
    tmp_path: Path,
    *,
    apply: bool = True,
) -> int:
    argv = [
        "--database-url",
        database,
        "--csv",
        str(comparison_csv),
        "--columns",
        "wins,losses",
        "--backup-dir",
        str(tmp_path / "backups"),
        "--ledger-root",
        str(tmp_path / "ledger"),
    ]
    if apply:
        argv.append("--apply")
    return tool.main(argv)


def _values(database: str) -> list[tuple[int, int]]:
    engine = create_engine(database)
    with engine.connect() as conn:
        rows = conn.execute(text("select wins, losses from player_season_pitching order by id")).all()
    engine.dispose()
    return [(int(w), int(lost)) for w, lost in rows]


class TestGuardedApply:
    def test_guard_refuses_without_writing(
        self, database: str, comparison_csv: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(GUARD, raising=False)
        assert _run(database, comparison_csv, tmp_path) == 3
        assert _values(database) == [(5, 3), (4, 4)]
        assert not (tmp_path / "ledger").exists()

    def test_dry_run_writes_nothing(
        self, database: str, comparison_csv: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(GUARD, "1")
        assert _run(database, comparison_csv, tmp_path, apply=False) == 0
        assert _values(database) == [(5, 3), (4, 4)]
        assert not (tmp_path / "ledger").exists()

    def test_apply_updates_and_completes_the_ledger(
        self, database: str, comparison_csv: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(GUARD, "1")
        assert _run(database, comparison_csv, tmp_path) == 0
        assert _values(database) == [(10, 2), (5, 3)]
        ledger_files = list((tmp_path / "ledger").glob("*.json"))
        assert len(ledger_files) == 1
        assert '"state": "COMPLETED"' in ledger_files[0].read_text(encoding="utf-8")
        backups = list((tmp_path / "backups").glob("*.csv"))
        assert len(backups) == 1

    def test_rerun_after_restore_is_refused(
        self, database: str, comparison_csv: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A completed repair that vanished from the DB must not be re-applied."""
        monkeypatch.setenv(GUARD, "1")
        assert _run(database, comparison_csv, tmp_path) == 0
        engine = create_engine(database)
        with engine.begin() as conn:
            conn.execute(text("update player_season_pitching set wins = 5, losses = 3 where id = 1"))
            conn.execute(text("update player_season_pitching set wins = 4, losses = 4 where id = 2"))
        engine.dispose()
        assert _run(database, comparison_csv, tmp_path) == 1
        assert _values(database) == [(5, 3), (4, 4)]
