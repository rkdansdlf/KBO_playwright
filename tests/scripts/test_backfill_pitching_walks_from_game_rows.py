"""Contracts for the guarded game-row backfill of pitching walks/home runs."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from scripts.maintenance.backfill_pitching_walks_from_game_rows import (
    GUARD_ENV,
    apply_fills,
    load_candidates,
    main,
    plan_fills,
)

SCHEMA = """
CREATE TABLE player_season_pitching (
    id INTEGER PRIMARY KEY,
    player_id INTEGER NOT NULL,
    season INTEGER NOT NULL,
    league TEXT NOT NULL,
    innings_outs INTEGER,
    walks_allowed INTEGER,
    home_runs_allowed INTEGER
);
CREATE TABLE kbo_seasons (
    season_id INTEGER PRIMARY KEY,
    season_year INTEGER NOT NULL,
    league_type_name TEXT
);
CREATE TABLE game (
    game_id TEXT PRIMARY KEY,
    season_id INTEGER
);
CREATE TABLE game_pitching_stats (
    id INTEGER PRIMARY KEY,
    game_id TEXT,
    player_id INTEGER,
    innings_outs INTEGER,
    extra_stats TEXT
);
"""


def _seed(
    db_path: Path,
    *,
    season_innings: int = 90,
    stored_walks: int = 0,
    stored_hr: int = 0,
    league_type: str = "정규시즌",
    game_rows: int = 9,
    outs_per_row: int = 10,
    walks_per_row: int | None = 2,
    hr_per_row: int | None = 1,
) -> None:
    conn = sqlite3.connect(db_path)
    conn.executescript(SCHEMA)
    conn.execute(
        "INSERT INTO player_season_pitching VALUES (1, 100, 2001, 'REGULAR', ?, ?, ?)",
        (season_innings, stored_walks, stored_hr),
    )
    conn.execute("INSERT INTO kbo_seasons VALUES (10, 2001, ?)", (league_type,))
    conn.execute("INSERT INTO game VALUES ('20010405XXYY0', 10)")
    for index in range(game_rows):
        extra: dict[str, int] = {}
        if walks_per_row is not None:
            extra["4사구"] = walks_per_row
        if hr_per_row is not None:
            extra["홈런"] = hr_per_row
        conn.execute(
            "INSERT INTO game_pitching_stats VALUES (?, '20010405XXYY0', 100, ?, ?)",
            (index + 1, outs_per_row, json.dumps(extra, ensure_ascii=False) if extra else None),
        )
    conn.commit()
    conn.close()


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "walks.db"
    _seed(path)
    return path


def _url(db_path: Path) -> str:
    return f"sqlite:///{db_path}"


def _stored(db_path: Path) -> tuple[int, int]:
    conn = sqlite3.connect(db_path)
    walks, hr = conn.execute("SELECT walks_allowed, home_runs_allowed FROM player_season_pitching").fetchone()
    conn.close()
    return walks, hr


class TestPlanning:
    def test_complete_game_rows_fill_both_columns(self, db_path):
        engine = create_engine(_url(db_path))
        with engine.connect() as conn:
            fills = plan_fills(load_candidates(conn))

        planned = {(fill.column, fill.game_sum): fill for fill in fills}
        assert set(planned) == {("walks_allowed", 18), ("home_runs_allowed", 9)}
        assert all(fill.innings_coverage == 1.0 for fill in fills)
        assert all(fill.keyed_coverage == 1.0 for fill in fills)

    def test_insufficient_inning_coverage_is_not_filled(self, tmp_path):
        path = tmp_path / "partial.db"
        _seed(path, season_innings=180)
        engine = create_engine(_url(path))
        with engine.connect() as conn:
            fills = plan_fills(load_candidates(conn))

        assert fills == []

    def test_missing_extra_keys_count_against_keyed_coverage(self, tmp_path):
        path = tmp_path / "unkeyed.db"
        _seed(path, walks_per_row=None, hr_per_row=None)
        engine = create_engine(_url(path))
        with engine.connect() as conn:
            candidates = load_candidates(conn)

        assert candidates[0].coverage() == 1.0
        assert plan_fills(candidates) == []

    def test_a_zero_stored_value_is_required(self, tmp_path):
        path = tmp_path / "already.db"
        _seed(path, stored_walks=4)
        engine = create_engine(_url(path))
        with engine.connect() as conn:
            assert load_candidates(conn) == []

    def test_postseason_game_rows_are_not_evidence(self, tmp_path):
        path = tmp_path / "postseason.db"
        _seed(path, league_type="포스트시즌")
        engine = create_engine(_url(path))
        with engine.connect() as conn:
            candidates = load_candidates(conn)

        assert candidates[0].game_rows == 0
        assert plan_fills(candidates) == []

    def test_a_zero_inning_season_cannot_be_covered(self, tmp_path):
        path = tmp_path / "zero.db"
        _seed(path, season_innings=0)
        engine = create_engine(_url(path))
        with engine.connect() as conn:
            fills = plan_fills(load_candidates(conn))

        assert fills == []

    def test_over_counting_game_rows_can_be_excluded_by_an_upper_bound(self, tmp_path):
        path = tmp_path / "over.db"
        _seed(path, season_innings=90, game_rows=10)
        engine = create_engine(_url(path))
        with engine.connect() as conn:
            candidates = load_candidates(conn)

        assert candidates[0].coverage() > 1.0
        assert plan_fills(candidates)
        assert plan_fills(candidates, coverage=1.0, max_coverage=1.0) == []


class TestApply:
    def test_the_dry_run_writes_nothing(self, db_path, tmp_path):
        exit_code = main(
            ["--database-url", _url(db_path), "--backup-dir", str(tmp_path / "backups")],
        )

        assert exit_code == 0
        assert _stored(db_path) == (0, 0)
        assert not (tmp_path / "backups").exists()

    def test_apply_without_the_guard_is_refused(self, db_path, tmp_path, monkeypatch):
        monkeypatch.delenv(GUARD_ENV, raising=False)

        exit_code = main(
            ["--database-url", _url(db_path), "--apply", "--backup-dir", str(tmp_path / "backups")],
        )

        assert exit_code == 3
        assert _stored(db_path) == (0, 0)

    def test_apply_writes_the_fills_and_a_backup(self, db_path, tmp_path, monkeypatch):
        monkeypatch.setenv(GUARD_ENV, "1")
        backup_dir = tmp_path / "backups"

        exit_code = main(
            ["--database-url", _url(db_path), "--apply", "--backup-dir", str(backup_dir)],
        )

        assert exit_code == 0
        assert _stored(db_path) == (18, 9)
        backup = next(backup_dir.glob("pitching_walks_backfill_*.csv"))
        lines = backup.read_text(encoding="utf-8").splitlines()
        assert lines[0] == "row_id,player_id,season,column,stored_value,game_sum"
        assert "1,100,2001,walks_allowed,0,18" in lines
        assert "1,100,2001,home_runs_allowed,0,9" in lines

    def test_a_row_changed_after_planning_aborts_the_write(self, db_path):
        engine = create_engine(_url(db_path))
        with engine.connect() as conn:
            fills = plan_fills(load_candidates(conn))
            conn.execute(text("UPDATE player_season_pitching SET walks_allowed = 5 WHERE id = 1"))

            with pytest.raises(RuntimeError, match="changed after planning"):
                apply_fills(conn, fills)
