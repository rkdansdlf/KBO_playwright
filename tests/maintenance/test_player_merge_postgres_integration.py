"""PostgreSQL rehearsal for the duplicate-player merge tool.

Runs the real ``merge_duplicate_players.main`` against a disposable
PostgreSQL schema (CI ``integration-test-postgres`` job provides
``KBO_TEST_PG_URL``; locally it is skipped unless ``KBO_E2E_DATABASE_URL``
points at a throwaway database). The production ``DATABASE_URL`` from .env
is deliberately never used here, so a local run cannot touch bega_prod.
"""

from __future__ import annotations

import csv
import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from scripts.maintenance.merge_duplicate_players import main as merge_main

PG_URL = (os.getenv("KBO_TEST_PG_URL") or os.getenv("KBO_E2E_DATABASE_URL") or "").strip()

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not PG_URL.startswith("postgresql"),
        reason="requires KBO_TEST_PG_URL/KBO_E2E_DATABASE_URL pointing at a throwaway PostgreSQL",
    ),
]

TABLES_DDL = [
    "CREATE TABLE player_basic (player_id INTEGER PRIMARY KEY, name TEXT, birth_date TEXT, position TEXT, team TEXT)",
    "CREATE TABLE player_season_batting (id SERIAL PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT)",
    "CREATE TABLE player_season_pitching (id SERIAL PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT)",
    "CREATE TABLE player_game_batting (id SERIAL PRIMARY KEY, player_id INTEGER, game_id TEXT)",
    "CREATE TABLE player_game_pitching (id SERIAL PRIMARY KEY, player_id INTEGER, game_id TEXT)",
    "CREATE TABLE game_batting_stats (id SERIAL PRIMARY KEY, player_id INTEGER, game_id TEXT, appearance_seq INTEGER)",
    "CREATE TABLE game_pitching_stats (id SERIAL PRIMARY KEY, player_id INTEGER, game_id TEXT, appearance_seq INTEGER)",
    "CREATE TABLE game_lineups (id SERIAL PRIMARY KEY, player_id INTEGER)",
    "CREATE TABLE player_identities (id SERIAL PRIMARY KEY, player_id INTEGER)",
]
TABLE_NAMES = [
    "player_basic",
    "player_season_batting",
    "player_season_pitching",
    "player_game_batting",
    "player_game_pitching",
    "game_batting_stats",
    "game_pitching_stats",
    "game_lineups",
    "player_identities",
]


@pytest.fixture
def pg_url() -> str:
    engine = create_engine(PG_URL)
    with engine.begin() as conn:
        for name in TABLE_NAMES:
            conn.execute(text(f"DROP TABLE IF EXISTS {name} CASCADE"))
        for ddl in TABLES_DDL:
            conn.execute(text(ddl))
        conn.execute(
            text("INSERT INTO player_basic VALUES (1001,'김철수',NULL,'투수','LT'),(70001,'김철수',NULL,'투수','LT')")
        )
        conn.execute(
            text("INSERT INTO player_basic VALUES (1002,'박충돌',NULL,'투수','LT'),(70002,'박충돌',NULL,'투수','LT')")
        )
        conn.execute(
            text(
                "INSERT INTO player_season_pitching (player_id,season,league,level) VALUES (1001,2024,'REGULAR','KBO1')"
            )
        )
        conn.execute(
            text(
                "INSERT INTO player_season_pitching (player_id,season,league,level) VALUES (1002,2024,'REGULAR','KBO1')"
            )
        )
        conn.execute(
            text(
                "INSERT INTO player_season_pitching (player_id,season,league,level) VALUES (70002,2024,'REGULAR','KBO1')"
            )
        )
    yield PG_URL
    with engine.begin() as conn:
        for name in TABLE_NAMES:
            conn.execute(text(f"DROP TABLE IF EXISTS {name} CASCADE"))


def _count(url: str, sql: str) -> int:
    engine = create_engine(url)
    with engine.connect() as conn:
        return int(conn.execute(text(sql)).scalar_one())


def test_merge_rehearsal_on_postgres(pg_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Dry-run, guard refusal, guarded apply, collision skip, rollback, idempotence."""
    out_dir = tmp_path / "audit"

    # Dry-run writes nothing.
    assert merge_main(["--database-url", pg_url, "--output-dir", str(out_dir)]) == 0
    assert _count(pg_url, "SELECT count(*) FROM player_basic WHERE player_id=1001") == 1

    # Apply without the env guard is refused.
    monkeypatch.delenv("KBO_ALLOW_PLAYER_MERGE", raising=False)
    assert merge_main(["--database-url", pg_url, "--apply", "--output-dir", str(out_dir)]) == 3
    assert _count(pg_url, "SELECT count(*) FROM player_basic WHERE player_id=1001") == 1

    # Guarded apply: clean pair merged, collision pair skipped whole.
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    assert merge_main(["--database-url", pg_url, "--apply", "--output-dir", str(out_dir)]) == 0
    assert _count(pg_url, "SELECT count(*) FROM player_basic WHERE player_id=1001") == 0
    assert _count(pg_url, "SELECT count(*) FROM player_season_pitching WHERE player_id=70001") == 1
    assert _count(pg_url, "SELECT count(*) FROM player_basic WHERE player_id=1002") == 1
    assert _count(pg_url, "SELECT count(*) FROM player_season_pitching WHERE player_id=1002") == 1
    assert _count(pg_url, "SELECT count(*) FROM player_season_pitching WHERE player_id=70002") == 1

    # Rollback from the backup manifest restores the pre-merge state.
    repoints = sorted(out_dir.glob("player_merge_backup_*_repoints.csv"))
    basics = sorted(out_dir.glob("player_merge_backup_*_basics.csv"))
    assert repoints and basics
    engine = create_engine(pg_url)
    with engine.begin() as conn:
        with repoints[0].open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                conn.execute(
                    text(f"UPDATE {row['table']} SET player_id=:legacy WHERE id=:row_id"),
                    {"legacy": int(row["legacy_id"]), "row_id": int(row["row_id"])},
                )
        with basics[0].open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                conn.execute(
                    text("INSERT INTO player_basic VALUES (:pid,:name,:birth,:pos,:team)"),
                    {
                        "pid": int(row["player_id"]),
                        "name": row["name"],
                        "birth": row["birth_date"] or None,
                        "pos": row["position"] or None,
                        "team": row["team"] or None,
                    },
                )
    assert _count(pg_url, "SELECT count(*) FROM player_season_pitching WHERE player_id=1001") == 1
    assert _count(pg_url, "SELECT count(*) FROM player_basic WHERE player_id=1001") == 1

    # Re-apply is idempotent in effect: clean pair merges again, collision pair still skipped.
    assert merge_main(["--database-url", pg_url, "--apply", "--output-dir", str(out_dir)]) == 0
    assert _count(pg_url, "SELECT count(*) FROM player_season_pitching WHERE player_id=70001") == 1
    assert _count(pg_url, "SELECT count(*) FROM player_basic WHERE player_id=1002") == 1
