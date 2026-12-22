"""Regression tests for player-identity remediation safety (2026-12-07 audit).

Covers the hardened merge tool (collision pairs are skipped whole, never
row-deleted; --apply needs an explicit env guard and writes a rollback
backup) and the resolver guard that refuses to mint surrogate identities
for names that already have official player_basic rows.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from scripts.maintenance.merge_duplicate_players import main as merge_main
from src.constants import SURROGATE_PLAYER_ID_BOUNDARY
from src.models.base import Base
from src.models.player import PlayerBasic
from src.services.player_id_resolver import PlayerIdResolver


def _merge_db(tmp_path: Path) -> tuple[str, str]:
    path = tmp_path / "players.db"
    url = f"sqlite:///{path}"
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE player_basic (player_id INTEGER PRIMARY KEY, name TEXT, "
                "birth_date TEXT, position TEXT, team TEXT)"
            )
        )
        for table in ("player_season_batting", "player_season_pitching"):
            conn.execute(
                text(
                    f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT)"
                )
            )
        for table in ("game_batting_stats", "game_pitching_stats"):
            conn.execute(
                text(
                    f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, player_id INTEGER, game_id TEXT, appearance_seq INTEGER)"
                )
            )
        for table in ("player_game_batting", "player_game_pitching"):
            conn.execute(text(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, player_id INTEGER, game_id TEXT)"))
        conn.execute(text("CREATE TABLE game_lineups (id INTEGER PRIMARY KEY, player_id INTEGER)"))
        conn.execute(text("CREATE TABLE player_identities (id INTEGER PRIMARY KEY, player_id INTEGER)"))
        conn.execute(
            text(
                "INSERT INTO player_basic VALUES (1001, '김철수', NULL, '투수', 'LT'), (70001, '김철수', NULL, '투수', 'LT')"
            )
        )
        conn.execute(
            text(
                "INSERT INTO player_basic VALUES (1002, '박충돌', NULL, '투수', 'LT'), (70002, '박충돌', NULL, '투수', 'LT')"
            )
        )
        conn.execute(text("INSERT INTO player_season_pitching VALUES (1, 1001, 2024, 'REGULAR', 'KBO1')"))
        conn.execute(text("INSERT INTO player_season_pitching VALUES (2, 1002, 2024, 'REGULAR', 'KBO1')"))
        conn.execute(text("INSERT INTO player_season_pitching VALUES (3, 70002, 2024, 'REGULAR', 'KBO1')"))
        conn.execute(text("INSERT INTO game_batting_stats VALUES (10, 1001, '20240101LT0', 1)"))
    return url, str(path)


def _count(url: str, sql: str) -> int:
    engine = create_engine(url)
    with engine.connect() as conn:
        return int(conn.execute(text(sql)).scalar_one())


def test_merge_apply_requires_env_guard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """--apply without KBO_ALLOW_PLAYER_MERGE=1 is refused before any write."""
    url, _path = _merge_db(tmp_path)
    monkeypatch.delenv("KBO_ALLOW_PLAYER_MERGE", raising=False)
    out_dir = tmp_path / "audit"
    exit_code = merge_main(["--database-url", url, "--apply", "--output-dir", str(out_dir)])
    assert exit_code == 3
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=1001") == 1
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=1001") == 1


def test_merge_skips_collision_pair_and_is_idempotent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Collision pairs are skipped whole; a second apply changes nothing."""
    url, _path = _merge_db(tmp_path)
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    out_dir = tmp_path / "audit"

    assert merge_main(["--database-url", url, "--apply", "--output-dir", str(out_dir)]) == 0

    # Clean pair merged: legacy re-pointed, legacy basic removed.
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=1001") == 0
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=70001") == 1
    assert _count(url, "SELECT count(*) FROM game_batting_stats WHERE player_id=70001") == 1
    # Collision pair untouched on both sides (no row deletion, no re-point).
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=1002") == 1
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=1002") == 1
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=70002") == 1

    backup_files = sorted(out_dir.glob("player_merge_backup_*_repoints.csv"))
    assert backup_files, "apply must write a rollback backup"

    # Second apply is a no-op for state (clean pair gone, collision pair skipped again).
    assert merge_main(["--database-url", url, "--apply", "--output-dir", str(out_dir)]) == 0
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=70001") == 1
    assert _count(url, "SELECT count(*) FROM player_basic") == 3


def test_merge_backup_supports_rollback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The backup manifest is sufficient to undo every re-point and deletion."""
    url, _path = _merge_db(tmp_path)
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    out_dir = tmp_path / "audit"
    assert merge_main(["--database-url", url, "--apply", "--output-dir", str(out_dir)]) == 0

    repoints = sorted(out_dir.glob("player_merge_backup_*_repoints.csv"))[0]
    basics = sorted(out_dir.glob("player_merge_backup_*_basics.csv"))[0]
    engine = create_engine(url)
    with engine.begin() as conn:
        with repoints.open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                conn.execute(
                    text(f"UPDATE {row['table']} SET player_id=:legacy WHERE id=:row_id"),
                    {"legacy": int(row["legacy_id"]), "row_id": int(row["row_id"])},
                )
        with basics.open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                conn.execute(
                    text("INSERT INTO player_basic VALUES (:pid, :name, :birth, :pos, :team)"),
                    {
                        "pid": int(row["player_id"]),
                        "name": row["name"],
                        "birth": row["birth_date"] or None,
                        "pos": row["position"] or None,
                        "team": row["team"] or None,
                    },
                )
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=1001") == 1
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=1001") == 1


def test_identity_history_is_out_of_the_merge_scope() -> None:
    """player_identities.player_id targets players.id, so a merge must not re-point it."""
    from scripts.maintenance.merge_duplicate_players import TABLES
    from src.models.player import PlayerIdentity

    fk = next(iter(PlayerIdentity.__table__.c.player_id.foreign_keys))
    assert fk.column.table.name == "players"
    assert "player_identities" not in TABLES


def test_register_unknown_player_refuses_surrogate_when_official_exists() -> None:
    """A name with official rows must stay unresolved rather than mint a duplicate."""
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    try:
        session.add_all(
            [
                PlayerBasic(player_id=301, name="김도현", team="KT", position="투수"),
                PlayerBasic(player_id=302, name="김도현", team="KIA", position="투수"),
            ]
        )
        session.commit()
        resolver = PlayerIdResolver(session, allow_unknown_registration=True)

        assert resolver.register_unknown_player("김도현", "LT", None) is None
        assert session.query(PlayerBasic).count() == 2

        new_id = resolver.register_unknown_player("완전새선수", "LT", None)
        assert new_id is not None
        assert new_id >= SURROGATE_PLAYER_ID_BOUNDARY
        assert session.query(PlayerBasic).count() == 3
    finally:
        session.close()


def test_merge_skips_pair_whose_legacy_row_has_identity_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A legacy row with identity history is skipped whole: no re-point, no delete."""
    url, _path = _merge_db(tmp_path)
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE players (id INTEGER PRIMARY KEY, player_basic_id INTEGER)"))
        conn.execute(text("INSERT INTO players VALUES (1, 1001)"))
        conn.execute(text("INSERT INTO player_identities VALUES (1, 1)"))
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")

    assert merge_main(["--database-url", url, "--apply", "--output-dir", str(tmp_path / "audit")]) == 0

    # Skipped: the legacy row keeps its stats and its registry row.
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=1001") == 1
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=1001") == 1
    assert _count(url, "SELECT count(*) FROM players WHERE player_basic_id=1001") == 1


def test_merge_deletes_players_row_before_player_basic_and_backs_it_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """players.player_basic_id is RESTRICT, so the registry row goes first -- and is backed up."""
    url, _path = _merge_db(tmp_path)
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE players (id INTEGER PRIMARY KEY, player_basic_id INTEGER)"))
        conn.execute(text("INSERT INTO players VALUES (1, 1001)"))
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    out_dir = tmp_path / "audit"

    assert merge_main(["--database-url", url, "--apply", "--output-dir", str(out_dir)]) == 0

    assert _count(url, "SELECT count(*) FROM players WHERE player_basic_id=1001") == 0
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=1001") == 0
    backups = sorted(out_dir.glob("player_merge_backup_*_players.json"))
    assert backups, "the deleted players row must be in the rollback manifest"


def test_active_specs_read_the_real_player_column_and_keys(tmp_path: Path) -> None:
    """player_movements points at player_basic_id, and season keys include team_code when present."""
    from scripts.maintenance.merge_duplicate_players import _active_table_specs

    engine = create_engine(f"sqlite:///{tmp_path / 'spec.db'}")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE player_movements (id INTEGER PRIMARY KEY, player_basic_id INTEGER)"))
        conn.execute(
            text(
                "CREATE TABLE player_season_batting "
                "(id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT, team_code TEXT)"
            )
        )
        specs = {table: (column, keys) for table, column, keys in _active_table_specs(conn)}

    assert specs["player_movements"] == ("player_basic_id", [])
    assert specs["player_season_batting"] == ("player_id", ["season", "league", "level", "team_code"])


def test_active_specs_discover_every_fk_to_player_basic(tmp_path: Path) -> None:
    """A table the curated list does not name is still re-pointed, with its real key.

    The hardcoded list missed ``player_season_baserunning``, and one row there made
    the whole merge roll back on the delete.
    """
    from scripts.maintenance.merge_duplicate_players import _active_table_specs

    engine = create_engine(f"sqlite:///{tmp_path / 'catalog.db'}")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE player_basic (player_id INTEGER PRIMARY KEY, name TEXT)"))
        conn.execute(
            text(
                "CREATE TABLE player_season_baserunning ("
                "id INTEGER PRIMARY KEY, player_id INTEGER REFERENCES player_basic(player_id), "
                "season INTEGER, stolen_bases INTEGER, UNIQUE(season, player_id))"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE player_movements (id INTEGER PRIMARY KEY, "
                "player_basic_id INTEGER REFERENCES player_basic(player_id))"
            )
        )
        specs = {(table, column): keys for table, column, keys in _active_table_specs(conn)}

    assert specs[("player_season_baserunning", "player_id")] == ["season"]
    assert specs[("player_movements", "player_basic_id")] == []
