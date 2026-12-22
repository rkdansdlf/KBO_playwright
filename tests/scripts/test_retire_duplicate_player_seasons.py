"""Contracts for the guarded retire of duplicate player-season rows."""

from __future__ import annotations

import csv
import sqlite3
from pathlib import Path

import pytest
from sqlalchemy import create_engine

from scripts.maintenance.retire_duplicate_player_seasons import (
    GUARD_ENV,
    build_retire_plan,
    main,
    rag_identity,
)

SCHEMA = """
CREATE TABLE player_season_pitching (
    id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT,
    source TEXT, team_code TEXT, canonical_team_code TEXT,
    games INTEGER, innings_outs INTEGER, wins INTEGER, losses INTEGER, saves INTEGER, holds INTEGER,
    hits_allowed INTEGER, home_runs_allowed INTEGER, walks_allowed INTEGER, strikeouts INTEGER,
    earned_runs INTEGER
);
CREATE TABLE rag_chunks (
    id INTEGER PRIMARY KEY, source_row_id TEXT, index_status TEXT
);
"""


def _db(tmp_path: Path) -> Path:
    path = tmp_path / "retire.db"
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    conn.commit()
    conn.close()
    return path


def _add(
    db: Path,
    row_id: int,
    *,
    player_id: int = 100,
    season: int = 2001,
    source: str = "CRAWLER",
    team: str | None = None,
    canonical: str | None = None,
    outs: int = 30,
) -> None:
    conn = sqlite3.connect(db)
    conn.execute(
        "INSERT INTO player_season_pitching (id, player_id, season, league, level, source, team_code, "
        "canonical_team_code, innings_outs) VALUES (?, ?, ?, 'REGULAR', 'KBO1', ?, ?, ?, ?)",
        (row_id, player_id, season, source, team, canonical, outs),
    )
    conn.commit()
    conn.close()


def _add_chunk(db: Path, chunk_id: int, key: str, status: str = "ACTIVE") -> None:
    conn = sqlite3.connect(db)
    conn.execute("INSERT INTO rag_chunks VALUES (?, ?, ?)", (chunk_id, key, status))
    conn.commit()
    conn.close()


def _plan(db: Path):
    engine = create_engine(f"sqlite:///{db}")
    with engine.connect() as conn:
        return build_retire_plan(conn, ("pitching",))


class TestRetirePlan:
    def test_a_duplicate_loser_is_planned_even_with_a_chunk_shared_with_the_winner(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, source="PROFILE")
        _add(db, 2, source="AGGREGATED")
        _add_chunk(db, 1, "100_2001_NA_REGULAR")

        plan = _plan(db)

        assert [item.row.row_id for item in plan.retires] == [1]
        assert plan.skipped == []

    def test_an_active_legacy_chunk_blocks_the_retire(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, source="PROFILE")
        _add(db, 2, source="AGGREGATED")
        _add_chunk(db, 1, "id=1")

        plan = _plan(db)

        assert plan.retires == []
        assert [(skip.row_id, skip.reason) for skip in plan.skipped] == [(1, "active_legacy_rag_chunk")]

    def test_an_active_chunk_without_a_surviving_identity_blocks_the_retire(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, source="PROFILE", team=None, canonical="LG")
        _add(db, 2, source="AGGREGATED", team="LG", canonical="LG")
        _add_chunk(db, 1, "100_2001_NA_REGULAR")

        plan = _plan(db)

        assert plan.retires == []
        assert [(skip.row_id, skip.reason) for skip in plan.skipped] == [
            (1, "active_rag_chunk_without_survivor"),
        ]

    def test_a_deleted_chunk_does_not_block(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, source="PROFILE")
        _add(db, 2, source="AGGREGATED")
        _add_chunk(db, 1, "id=1", status="DELETED")

        plan = _plan(db)

        assert [item.row.row_id for item in plan.retires] == [1]

    def test_the_identity_is_the_indexers_stable_key(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, team="LG")
        engine = create_engine(f"sqlite:///{db}")
        from scripts.maintenance.audit_multi_row_player_seasons import load_season_rows

        with engine.connect() as conn:
            row = load_season_rows(conn, "pitching")[0]

        assert rag_identity(row) == "100_2001_LG_REGULAR"


class TestApply:
    def test_apply_without_the_guard_is_refused(self, tmp_path, monkeypatch):
        db = _db(tmp_path)
        _add(db, 1, source="PROFILE")
        _add(db, 2, source="AGGREGATED")
        monkeypatch.delenv(GUARD_ENV, raising=False)

        exit_code = main(["--database-url", f"sqlite:///{db}", "--domain", "pitching", "--apply"])

        assert exit_code == 3
        with sqlite3.connect(db) as check:
            assert check.execute("SELECT COUNT(*) FROM player_season_pitching").fetchone() == (2,)

    def test_the_dry_run_deletes_nothing(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, source="PROFILE")
        _add(db, 2, source="AGGREGATED")

        exit_code = main(["--database-url", f"sqlite:///{db}", "--domain", "pitching"])

        assert exit_code == 0
        with sqlite3.connect(db) as check:
            assert check.execute("SELECT COUNT(*) FROM player_season_pitching").fetchone() == (2,)

    def test_apply_deletes_the_loser_and_backs_the_row_up(self, tmp_path, monkeypatch):
        db = _db(tmp_path)
        _add(db, 1, source="PROFILE", outs=30)
        _add(db, 2, source="AGGREGATED", outs=30)
        backup_dir = tmp_path / "backups"
        monkeypatch.setenv(GUARD_ENV, "1")

        exit_code = main(
            [
                "--database-url",
                f"sqlite:///{db}",
                "--domain",
                "pitching",
                "--apply",
                "--backup-dir",
                str(backup_dir),
            ],
        )

        assert exit_code == 0
        with sqlite3.connect(db) as check:
            assert check.execute("SELECT id FROM player_season_pitching").fetchall() == [(2,)]
        backup = next(backup_dir.glob("season_row_retire_*.csv"))
        with backup.open(encoding="utf-8") as handle:
            rows = list(csv.reader(handle))
        assert rows[0][0] == "table"
        assert rows[1][0] == "player_season_pitching"
        assert rows[1][1] == "1"


def test_the_guard_name_is_explicit():
    assert GUARD_ENV == "KBO_ALLOW_SEASON_ROW_RETIRE"


@pytest.mark.parametrize("status", ["ACTIVE", "DELETE_PENDING", "DELETED"])
def test_only_active_chunks_block(tmp_path, status):
    db = _db(tmp_path)
    _add(db, 1, source="PROFILE", team=None, canonical="LG")
    _add(db, 2, source="AGGREGATED", team="LG", canonical="LG")
    _add_chunk(db, 1, "100_2001_NA_REGULAR", status=status)

    plan = _plan(db)

    assert bool(plan.retires) is (status != "ACTIVE")
