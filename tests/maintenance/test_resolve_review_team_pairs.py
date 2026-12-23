"""Contracts for the guarded REVIEW_TEAM pair resolution."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

from sqlalchemy import create_engine

from scripts.maintenance.resolve_review_team_pairs import (
    GUARD_ENV,
    RAG_GUARD_ENV,
    build_pair_plan,
    main,
)

SCHEMA = """
CREATE TABLE team_franchises (id INTEGER PRIMARY KEY, original_code TEXT, current_code TEXT);
CREATE TABLE player_season_pitching (
    id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT,
    source TEXT, team_code TEXT, canonical_team_code TEXT, franchise_id INTEGER,
    games INTEGER, innings_outs INTEGER, wins INTEGER, losses INTEGER, saves INTEGER, holds INTEGER,
    hits_allowed INTEGER, home_runs_allowed INTEGER, walks_allowed INTEGER, strikeouts INTEGER,
    earned_runs INTEGER, quality_starts INTEGER, avg_against REAL, extra_stats TEXT
);
CREATE TABLE player_season_batting (
    id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT,
    source TEXT, team_code TEXT, canonical_team_code TEXT, franchise_id INTEGER,
    plate_appearances INTEGER, at_bats INTEGER, hits INTEGER, walks INTEGER, hbp INTEGER,
    sacrifice_hits INTEGER, sacrifice_flies INTEGER, strikeouts INTEGER, home_runs INTEGER,
    rbi INTEGER, doubles INTEGER, triples INTEGER, games INTEGER, runs INTEGER, extra_stats TEXT
);
CREATE TABLE rag_chunks (
    id INTEGER PRIMARY KEY, source_table TEXT, source_row_id TEXT, index_status TEXT
);
"""

FRANCHISES = [(7, "BE", "HH"), (11, "WO", "KH")]


def _db(tmp_path: Path) -> Path:
    path = tmp_path / "pairs.db"
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    conn.executemany("INSERT INTO team_franchises VALUES (?, ?, ?)", FRANCHISES)
    conn.commit()
    conn.close()
    return path


def _add_pitch(
    db: Path,
    row_id: int,
    *,
    player_id: int = 100,
    season: int = 2001,
    source: str = "CRAWLER",
    team: str | None = "HH",
    canonical: str | None = None,
    franchise: int | None = 7,
    outs: int = 30,
    quality_starts: int | None = None,
    avg_against: float | None = None,
) -> None:
    conn = sqlite3.connect(db)
    conn.execute(
        "INSERT INTO player_season_pitching (id, player_id, season, league, level, source, team_code, "
        "canonical_team_code, franchise_id, innings_outs, quality_starts, avg_against) "
        "VALUES (?, ?, ?, 'REGULAR', 'KBO1', ?, ?, ?, ?, ?, ?, ?)",
        (row_id, player_id, season, source, team, canonical, franchise, outs, quality_starts, avg_against),
    )
    conn.commit()
    conn.close()


def _add_chunk(
    db: Path, chunk_id: int, key: str, status: str = "ACTIVE", table: str = "player_season_pitching"
) -> None:
    conn = sqlite3.connect(db)
    conn.execute("INSERT INTO rag_chunks VALUES (?, ?, ?, ?)", (chunk_id, table, key, status))
    conn.commit()
    conn.close()


def _query(db: Path, sql: str, params: tuple = ()):
    conn = sqlite3.connect(db)
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def _plan(db: Path, codes: dict[int, str] | None = None):
    engine = create_engine(f"sqlite:///{db}")
    with engine.connect() as conn:
        return build_pair_plan(conn, domains=("pitching",), current_codes=codes or {7: "HH", 11: "KH"})


class TestThePlan:
    def test_the_survivor_is_the_row_labelled_with_the_current_code(self, tmp_path):
        db = _db(tmp_path)
        _add_pitch(db, 1, source="PROFILE", team="HH", franchise=7)
        _add_pitch(db, 2, source="AGGREGATED", team="KIA", canonical="HH", franchise=7)

        plan = _plan(db)

        assert [(entry.keep_id, entry.retire_id) for entry in plan.entries] == [(1, 2)]

    def test_a_pair_without_one_franchise_is_held(self, tmp_path):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH", franchise=7)
        _add_pitch(db, 2, team="KH", franchise=11)

        plan = _plan(db)

        assert plan.entries == []
        assert [held.reason for held in plan.held] == ["no single franchise"]

    def test_a_consistent_canonical_fill_is_planned(self, tmp_path):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH")
        _add_pitch(db, 2, team="KIA", canonical="HH", franchise=7)

        plan = _plan(db)

        assert plan.entries[0].fills["canonical_team_code"] == (None, "HH")

    def test_a_canonical_fill_that_contradicts_the_franchise_is_refused(self, tmp_path):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH")
        _add_pitch(db, 2, team="LG", canonical="LG", franchise=7)

        plan = _plan(db)

        entry = plan.entries[0]
        assert "canonical_team_code" not in entry.fills
        assert entry.refused_fills["canonical_team_code"] == (None, "LG")

    def test_a_stat_only_the_retired_row_has_is_kept(self, tmp_path):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH")
        _add_pitch(db, 2, team="KIA", franchise=7, quality_starts=5, avg_against=0.25)

        plan = _plan(db)

        fills = plan.entries[0].fills
        assert fills["quality_starts"] == (None, 5)
        assert fills["avg_against"] == (None, 0.25)

    def test_the_retired_rows_chunk_is_planned_for_transition(self, tmp_path):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH")
        _add_pitch(db, 2, team="KIA", franchise=7)
        _add_chunk(db, 10, "100_2001_KIA_REGULAR")

        plan = _plan(db)

        assert plan.entries[0].retire_chunks == {10: "ACTIVE"}

    def test_a_chunk_shared_with_the_survivor_is_left_alone(self, tmp_path):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH", canonical="HH", franchise=7)
        _add_pitch(db, 2, team="HH", canonical="LG", franchise=7)
        _add_chunk(db, 10, "100_2001_HH_REGULAR")

        plan = _plan(db)

        assert plan.entries[0].retire_chunks == {}

    def test_the_digest_is_stable_and_sensitive_to_the_fills(self, tmp_path):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH")
        _add_pitch(db, 2, team="KIA", franchise=7, quality_starts=5)

        first = _plan(db).digest()
        assert first == _plan(db).digest()
        conn = sqlite3.connect(db)
        conn.execute("UPDATE player_season_pitching SET quality_starts = 6 WHERE id = 2")
        conn.commit()
        conn.close()
        assert _plan(db).digest() != first


class TestTheWrite:
    def test_the_dry_run_writes_nothing(self, tmp_path):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH")
        _add_pitch(db, 2, team="KIA", franchise=7)

        code = main(["--database-url", f"sqlite:///{db}", "--domain", "pitching"])

        assert code == 0
        assert _query(db, "SELECT count(*) FROM player_season_pitching") == [(2,)]

    def test_apply_without_the_guards_writes_nothing(self, tmp_path, monkeypatch):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH")
        _add_pitch(db, 2, team="KIA", franchise=7)
        monkeypatch.delenv(GUARD_ENV, raising=False)
        monkeypatch.delenv(RAG_GUARD_ENV, raising=False)

        code = main(["--database-url", f"sqlite:///{db}", "--domain", "pitching", "--apply"])

        assert code == 3
        assert _query(db, "SELECT count(*) FROM player_season_pitching") == [(2,)]

    def test_a_chunk_transition_without_its_guard_writes_nothing(self, tmp_path, monkeypatch):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH")
        _add_pitch(db, 2, team="KIA", franchise=7)
        _add_chunk(db, 10, "100_2001_KIA_REGULAR")
        monkeypatch.setenv(GUARD_ENV, "1")
        monkeypatch.delenv(RAG_GUARD_ENV, raising=False)

        code = main(["--database-url", f"sqlite:///{db}", "--domain", "pitching", "--apply"])

        assert code == 3
        assert _query(db, "SELECT index_status FROM rag_chunks WHERE id = 10") == [("ACTIVE",)]
        assert _query(db, "SELECT count(*) FROM player_season_pitching") == [(2,)]

    def test_apply_fills_transitions_and_deletes(self, tmp_path, monkeypatch):
        db = _db(tmp_path)
        _add_pitch(db, 1, team="HH")
        _add_pitch(db, 2, team="KIA", franchise=7, quality_starts=5)
        _add_chunk(db, 10, "100_2001_KIA_REGULAR")
        monkeypatch.setenv(GUARD_ENV, "1")
        monkeypatch.setenv(RAG_GUARD_ENV, "1")
        backup_dir = tmp_path / "backups"

        code = main(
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

        assert code == 0
        assert _query(db, "SELECT id FROM player_season_pitching") == [(1,)]
        assert _query(db, "SELECT quality_starts FROM player_season_pitching WHERE id = 1") == [(5,)]
        assert _query(db, "SELECT index_status FROM rag_chunks WHERE id = 10") == [("DELETED",)]
        backups = list(backup_dir.glob("review_team_retire_*.json"))
        assert len(backups) == 1
        payload = json.loads(backups[0].read_text(encoding="utf-8"))
        assert payload["entries"][0]["retire"]["id"] == 2
        assert payload["entries"][0]["chunks"][0]["index_status"] == "ACTIVE"
        assert backups[0].with_suffix(".json.sha256").exists()
        recorded = backups[0].with_suffix(".json.sha256").read_text(encoding="utf-8").split()[0]
        assert recorded == hashlib.sha256(backups[0].read_bytes()).hexdigest()
