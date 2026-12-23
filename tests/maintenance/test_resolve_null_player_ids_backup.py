"""Contract test: the NULL player_id resolver must back up server databases too.

The SQLite path copies the whole file. For PostgreSQL that copy is a no-op, so
the pre-image has to be captured as rows -- every row the resolver can change
satisfies ``player_id IS NULL``.
"""

from __future__ import annotations

import csv
import hashlib
from typing import TYPE_CHECKING

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from scripts.maintenance.resolve_null_player_ids_conservative import _backup_postgres_null_rows

if TYPE_CHECKING:
    from pathlib import Path


def test_backs_up_null_rows_and_skips_unknown_tables(tmp_path: Path) -> None:
    engine = create_engine(f"sqlite:///{tmp_path / 'probe.db'}")
    with engine.begin() as conn:
        conn.execute(text("create table game_pitching_stats (id integer primary key, game_id text, player_id integer)"))
        conn.execute(text("insert into game_pitching_stats values (1, 'G1', null), (2, 'G2', 5), (3, 'G3', null)"))

    with Session(engine) as session:
        manifest = _backup_postgres_null_rows(
            session,
            ("game_pitching_stats", "missing_table"),
            tmp_path,
            "STAMP",
        )

    lines = manifest.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1, "the table that does not exist must be skipped, not crash the backup"
    path_part, rows_part, sha_part = lines[0].split("\t")
    assert rows_part == "rows=2"

    backup = tmp_path / path_part.split("/")[-1]
    with backup.open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert [row["id"] for row in rows] == ["1", "3"], "only NULL player_id rows are the pre-image"
    assert sha_part == f"sha256={hashlib.sha256(backup.read_bytes()).hexdigest()}"
    engine.dispose()
