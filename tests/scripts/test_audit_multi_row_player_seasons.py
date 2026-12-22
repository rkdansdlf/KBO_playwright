"""Contracts for the read-only multi-row player-season audit."""

from __future__ import annotations

import csv
import sqlite3
from dataclasses import replace
from pathlib import Path

from sqlalchemy import create_engine

from scripts.maintenance.audit_multi_row_player_seasons import (
    ACTION_KEEP_BOTH,
    ACTION_RETIRE,
    ACTION_TEAM,
    ACTION_VALUES,
    CSV_HEADER,
    Acceptance,
    build_audit,
    load_season_rows,
    main,
    write_acceptances,
)

SCHEMA = """
CREATE TABLE player_season_pitching (
    id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT,
    source TEXT, team_code TEXT, canonical_team_code TEXT,
    games INTEGER, innings_outs INTEGER, wins INTEGER, losses INTEGER, saves INTEGER, holds INTEGER,
    hits_allowed INTEGER, home_runs_allowed INTEGER, walks_allowed INTEGER, strikeouts INTEGER,
    earned_runs INTEGER
);
CREATE TABLE player_season_batting (
    id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT,
    source TEXT, team_code TEXT, canonical_team_code TEXT,
    plate_appearances INTEGER, at_bats INTEGER, hits INTEGER, walks INTEGER, hbp INTEGER,
    sacrifice_hits INTEGER, sacrifice_flies INTEGER, strikeouts INTEGER, home_runs INTEGER
);
"""


def _db(tmp_path: Path) -> Path:
    path = tmp_path / "audit.db"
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
    team: str = "LG",
    canonical: str | None = None,
    level: str = "KBO1",
    outs: int = 30,
) -> None:
    conn = sqlite3.connect(db)
    conn.execute(
        "INSERT INTO player_season_pitching (id, player_id, season, league, level, source, team_code, "
        "canonical_team_code, innings_outs) VALUES (?, ?, ?, 'REGULAR', ?, ?, ?, ?, ?)",
        (row_id, player_id, season, level, source, team, canonical, outs),
    )
    conn.commit()
    conn.close()


def _audit(db: Path):
    engine = create_engine(f"sqlite:///{db}")
    with engine.connect() as conn:
        return build_audit(load_season_rows(conn, "pitching"))


def _accept(db: Path, path: Path, row_ids: tuple[int, int] | None = None) -> None:
    engine = create_engine(f"sqlite:///{db}")
    with engine.connect() as conn:
        rows = list(load_season_rows(conn, "pitching"))
    acceptance = Acceptance.for_pair("pitching", rows, "two teams really played")
    if row_ids is not None:
        acceptance = replace(acceptance, row_ids=row_ids)
    write_acceptances([acceptance], path)


def _review(db: Path, accepted: Path | None = None) -> list[dict[str, str]]:
    output = db.with_name("review.csv")
    argv = ["--database-url", f"sqlite:///{db}", "--output", str(output)]
    if accepted is not None:
        argv += ["--accepted", str(accepted)]
    assert main(argv) == 0
    with output.open(encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


class TestClassification:
    def test_identical_rows_are_a_retire_candidate_with_the_gate_winner(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, source="PROFILE", outs=30)
        _add(db, 2, source="AGGREGATED", outs=30)

        audit = _audit(db)

        assert {item.action for item in audit} == {ACTION_RETIRE}
        winner = [item.row.row_id for item in audit if item.is_winner]
        assert winner == [2]

    def test_differing_values_are_reviewed(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, outs=30)
        _add(db, 2, outs=45)

        audit = _audit(db)

        assert {item.action for item in audit} == {ACTION_VALUES}

    def test_a_team_label_conflict_is_reviewed(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, team="KIA", canonical="NC")
        _add(db, 2, team="NC", canonical="NC")

        audit = _audit(db)

        assert {item.action for item in audit} == {ACTION_TEAM}
        assert all(item.team_conflict for item in audit)

    def test_the_same_signature_under_two_teams_is_reviewed(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, team="KIA", outs=30)
        _add(db, 2, team="NC", outs=30)

        audit = _audit(db)

        assert {item.action for item in audit} == {ACTION_TEAM}
        assert all(item.cross_team_duplicate for item in audit)

    def test_singleton_groups_are_not_reported(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1)

        assert _audit(db) == []

    def test_futures_rows_are_out_of_scope(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, level="FUTURES")
        _add(db, 2, level="FUTURES")

        assert _audit(db) == []


class TestAcceptances:
    def test_an_accepted_pair_is_marked_keep_both(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, team="KIA")
        _add(db, 2, team="NC")
        accepted = tmp_path / "accepted.csv"
        _accept(db, accepted)

        rows = _review(db, accepted)

        assert {row["action"] for row in rows} == {ACTION_KEEP_BOTH}

    def test_an_acceptance_expires_when_a_compared_value_changes(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, team="KIA")
        _add(db, 2, team="NC")
        accepted = tmp_path / "accepted.csv"
        _accept(db, accepted)
        conn = sqlite3.connect(db)
        conn.execute("UPDATE player_season_pitching SET canonical_team_code = 'KIA' WHERE id = 1")
        conn.commit()
        conn.close()

        rows = _review(db, accepted)

        assert {row["action"] for row in rows} == {ACTION_TEAM}

    def test_an_acceptance_for_another_pair_does_not_apply(self, tmp_path):
        db = _db(tmp_path)
        _add(db, 1, team="KIA")
        _add(db, 2, team="NC")
        accepted = tmp_path / "accepted.csv"
        _accept(db, accepted, row_ids=(1, 3))

        rows = _review(db, accepted)

        assert {row["action"] for row in rows} == {ACTION_TEAM}

    def test_without_the_file_the_summary_is_unchanged(self, tmp_path, capsys):
        db = _db(tmp_path)
        _add(db, 1, team="KIA")
        _add(db, 2, team="NC")

        _review(db)

        assert "KEEP_BOTH: 0 row(s)" in capsys.readouterr().out


class TestOutput:
    def test_main_writes_the_review_csv(self, tmp_path, capsys):
        db = _db(tmp_path)
        _add(db, 1, source="PROFILE")
        _add(db, 2, source="AGGREGATED")
        output = tmp_path / "review.csv"

        exit_code = main(["--database-url", f"sqlite:///{db}", "--output", str(output)])

        assert exit_code == 0
        assert "1 multi-row group(s), 2 row(s)" in capsys.readouterr().out
        with output.open(encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
        assert rows[0].keys() == set(CSV_HEADER)
        assert [row["row_id"] for row in rows] == ["2", "1"]
        assert [row["is_winner"] for row in rows] == ["yes", "no"]
