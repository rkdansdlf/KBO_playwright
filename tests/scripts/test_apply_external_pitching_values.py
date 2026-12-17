"""Contracts for the guarded external pitching-value update."""

from __future__ import annotations

import csv
import sqlite3
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from scripts.maintenance.apply_external_pitching_values import (
    GUARD_ENV,
    PlannedChange,
    _run,
    apply_changes,
    main,
    parse_columns,
    parse_official_values,
    plan_changes,
)

OFFICIAL = "G=30;GS=29;W=10;L=9;SV=0;HLD=?;IP=164⅔(494 outs);H=166;HR=16;BB=88;SO=80;R=93;ER=85;ERA=4.65;WHIP=1.54"

SCHEMA = """
CREATE TABLE player_season_pitching (
    id INTEGER PRIMARY KEY,
    player_id INTEGER NOT NULL,
    season INTEGER NOT NULL,
    wins INTEGER, losses INTEGER, saves INTEGER, holds INTEGER,
    games INTEGER, games_started INTEGER, innings_outs INTEGER,
    hits_allowed INTEGER, home_runs_allowed INTEGER, walks_allowed INTEGER,
    strikeouts INTEGER, runs_allowed INTEGER, earned_runs INTEGER,
    era FLOAT, whip FLOAT
)
"""


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "pitching.db"
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    conn.execute(
        """
        INSERT INTO player_season_pitching
            (id, player_id, season, wins, losses, saves, holds, games, games_started,
             innings_outs, hits_allowed, home_runs_allowed, walks_allowed, strikeouts,
             runs_allowed, earned_runs, era, whip)
        VALUES (557, 71123, 2001, 134, 139, 0, 0, 28, 27, 455, 153, 0, 0, 75, 84, 76, 4.51, 1.01)
        """
    )
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def template(tmp_path: Path) -> Path:
    path = tmp_path / "template.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["id", "player_id", "season", "player_name", "공식값", "판정"])
        writer.writerow([557, 71123, 2001, "발데스", OFFICIAL, "외부값 채택 권고"])
    return path


def _url(db_path: Path) -> str:
    return f"sqlite:///{db_path}"


def _row(db_path: Path) -> dict[str, object]:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    row = dict(conn.execute("SELECT * FROM player_season_pitching WHERE id = 557").fetchone())
    conn.close()
    return row


class TestOfficialValueParsing:
    def test_keys_map_to_stored_columns_and_unknowns_are_skipped(self):
        values = parse_official_values(OFFICIAL)

        assert values["wins"] == 10
        assert values["losses"] == 9
        assert values["games"] == 30
        assert values["innings_outs"] == 494
        assert values["walks_allowed"] == 88
        assert values["era"] == pytest.approx(4.65)
        assert "holds" not in values

    def test_ip_without_an_explicit_out_count_is_refused(self):
        with pytest.raises(ValueError, match="explicit out count"):
            parse_official_values("IP=164.2")

    def test_an_unknown_key_is_refused(self):
        with pytest.raises(ValueError, match="unknown official key"):
            parse_official_values("XYZ=1")

    def test_a_malformed_pair_is_refused(self):
        with pytest.raises(ValueError, match="KEY=value"):
            parse_official_values("W")

    def test_columns_are_checked_against_the_writable_set(self):
        assert parse_columns("wins, losses") == ("wins", "losses")
        with pytest.raises(ValueError, match="unknown column"):
            parse_columns("wins,decision")


class TestPlanning:
    def test_only_differing_selected_columns_are_planned(self, db_path, template):
        engine = create_engine(_url(db_path))
        with engine.connect() as conn:
            changes = plan_changes(conn, template, ("wins", "losses", "saves", "holds"))

        assert {(change.column, change.stored, change.official) for change in changes} == {
            ("wins", 134, 10),
            ("losses", 139, 9),
        }

    def test_a_stale_template_identity_is_refused(self, db_path, tmp_path):
        path = tmp_path / "stale.csv"
        path.write_text("id,player_id,season,공식값\n557,99999,2001,W=10\n", encoding="utf-8")
        engine = create_engine(_url(db_path))
        with engine.connect() as conn, pytest.raises(RuntimeError, match="template is stale"):
            plan_changes(conn, path, ("wins",))

    def test_a_missing_row_is_refused(self, db_path, tmp_path):
        path = tmp_path / "missing.csv"
        path.write_text("id,player_id,season,공식값\n999,1,2001,W=10\n", encoding="utf-8")
        engine = create_engine(_url(db_path))
        with engine.connect() as conn, pytest.raises(RuntimeError, match="does not exist"):
            plan_changes(conn, path, ("wins",))


class TestApply:
    def test_the_dry_run_writes_nothing(self, db_path, template, tmp_path):
        backup_dir = tmp_path / "backups"

        exit_code = main(["--database-url", _url(db_path), "--csv", str(template), "--backup-dir", str(backup_dir)])

        assert exit_code == 0
        assert _row(db_path)["wins"] == 134
        assert not backup_dir.exists()

    def test_apply_without_the_guard_is_refused(self, db_path, template, tmp_path, monkeypatch):
        monkeypatch.delenv(GUARD_ENV, raising=False)

        exit_code = main(
            ["--database-url", _url(db_path), "--csv", str(template), "--apply", "--backup-dir", str(tmp_path)],
        )

        assert exit_code == 3
        assert _row(db_path)["wins"] == 134

    def test_apply_updates_only_the_selected_columns_and_backs_them_up(self, db_path, template, tmp_path, monkeypatch):
        monkeypatch.setenv(GUARD_ENV, "1")
        backup_dir = tmp_path / "backups"

        exit_code = main(
            [
                "--database-url",
                _url(db_path),
                "--csv",
                str(template),
                "--apply",
                "--backup-dir",
                str(backup_dir),
                "--ledger-root",
                str(tmp_path / "ledger"),
            ],
        )

        row = _row(db_path)
        assert exit_code == 0
        assert (row["wins"], row["losses"]) == (10, 9)
        assert row["walks_allowed"] == 0
        backup = next(backup_dir.glob("external_pitching_values_*.csv"))
        lines = backup.read_text(encoding="utf-8").splitlines()
        assert lines[0] == "row_id,player_id,season,column,stored_value,official_value"
        assert "557,71123,2001,wins,134,10" in lines
        assert "557,71123,2001,losses,139,9" in lines

    def test_a_wider_column_selection_is_honoured(self, db_path, template, tmp_path, monkeypatch):
        monkeypatch.setenv(GUARD_ENV, "1")

        exit_code = main(
            [
                "--database-url",
                _url(db_path),
                "--csv",
                str(template),
                "--apply",
                "--columns",
                "wins,walks_allowed,innings_outs",
                "--backup-dir",
                str(tmp_path),
                "--ledger-root",
                str(tmp_path / "ledger"),
            ],
        )

        row = _row(db_path)
        assert exit_code == 0
        assert (row["wins"], row["walks_allowed"], row["innings_outs"]) == (10, 88, 494)
        assert row["losses"] == 139

    def test_a_row_changed_after_planning_aborts_the_write(self, db_path, template):
        engine = create_engine(_url(db_path))
        with engine.connect() as conn:
            changes = plan_changes(conn, template, ("wins",))
            conn.execute(text("UPDATE player_season_pitching SET wins = 5 WHERE id = 557"))

            with pytest.raises(RuntimeError, match="changed after planning"):
                apply_changes(conn, changes)

    def test_the_planned_preimage_is_rechecked(self, db_path):
        engine = create_engine(_url(db_path))
        change = PlannedChange(row_id=557, player_id=71123, season=2001, column="wins", stored=134, official=10)
        with engine.connect() as conn:
            conn.execute(text("UPDATE player_season_pitching SET wins = 7 WHERE id = 557"))
            with pytest.raises(RuntimeError, match="changed after planning"):
                apply_changes(conn, [change])

    def test_run_reports_no_changes_once_the_values_agree(self, db_path, template, tmp_path):
        engine = create_engine(_url(db_path))
        with engine.connect() as conn:
            conn.execute(text("UPDATE player_season_pitching SET wins = 10, losses = 9 WHERE id = 557"))
            exit_code = _run(
                conn,
                csv_path=template,
                columns=("wins", "losses"),
                apply=False,
                backup_dir=tmp_path,
                output=None,
                ledger_root=tmp_path / "ledger",
            )

        assert exit_code == 0
