"""Read-only diagnostic for residual cross-contamination between Yang Hyeon-jong 77637 (KIA P) and 55370 (KH 3B).

Checks three open items from Docs/references/PLAYER_IDENTITY_MERGE_YANG_HYEONJONG_20261218.md:
1. ``77637`` batting rows/chunks (especially ``77637_2026_KH_REGULAR``) vs ``55370`` batting rows & game evidence.
2. ``55370`` pitching rows/chunks (especially ``player_season_pitching:55370_2026_KIA_REGULAR``) vs game evidence.
3. ``players`` / ``player_identities`` rows for ``77637`` (``players.id=3633``) and ``55370`` (``players.id=850``).

Strictly read-only (sets ``SET TRANSACTION READ ONLY`` on PostgreSQL).

Usage
-----
  python3 -m scripts.investigations.audit_yang_hyeonjong_77637_55370
  python3 -m scripts.investigations.audit_yang_hyeonjong_77637_55370 --output data/repair_backups/audit_77637_55370.json
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text

PLAYER_IDS = (77637, 55370)
PLAYER_ID_STRS = ("77637", "55370")


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def _fetch_all(conn: Any, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    return [dict(row) for row in conn.execute(text(sql), params or {}).mappings().all()]


def collect_audit(conn: Any) -> dict[str, Any]:
    """Run all read-only diagnostic queries for 77637 and 55370."""
    if conn.dialect.name == "postgresql":
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL statement_timeout = '120s'"))

    player_basic = _fetch_all(
        conn,
        """
        SELECT player_id, name, team, position, birth_date, status, updated_at
        FROM player_basic
        WHERE player_id IN (77637, 55370)
        ORDER BY player_id
        """,
    )

    players = _fetch_all(
        conn,
        """
        SELECT id, kbo_person_id, player_basic_id, birth_date, debut_year, status, notes
        FROM players
        WHERE player_basic_id IN (77637, 55370) OR id IN (850, 3633)
        ORDER BY id
        """,
    )

    player_identities = _fetch_all(
        conn,
        """
        SELECT pi.id, pi.player_id, p.player_basic_id, pi.name_kor, pi.name_eng,
               pi.start_date, pi.end_date, pi.is_primary, pi.notes
        FROM player_identities pi
        LEFT JOIN players p ON p.id = pi.player_id
        WHERE pi.name_kor = '양현종'
           OR pi.player_id IN (850, 3633)
           OR p.player_basic_id IN (77637, 55370)
        ORDER BY pi.player_id, pi.id
        """,
    )

    season_batting = _fetch_all(
        conn,
        """
        SELECT id, player_id, season, league, level, source, team_code, canonical_team_code,
               games, plate_appearances, at_bats, hits, home_runs, rbi, walks, avg, ops, updated_at
        FROM player_season_batting
        WHERE player_id IN (77637, 55370)
        ORDER BY season DESC, player_id, id
        """,
    )

    game_batting_summary = _fetch_all(
        conn,
        """
        SELECT gbs.player_id, ks.season_year AS season, ks.league_type_name,
               gbs.team_code,
               COUNT(*) AS game_rows,
               COUNT(DISTINCT gbs.game_id) AS distinct_games,
               SUM(COALESCE(gbs.plate_appearances, 0)) AS sum_pa,
               SUM(COALESCE(gbs.at_bats, 0)) AS sum_ab,
               SUM(COALESCE(gbs.hits, 0)) AS sum_h
        FROM game_batting_stats gbs
        JOIN game gm ON gm.game_id = gbs.game_id
        JOIN kbo_seasons ks ON ks.season_id = gm.season_id
        WHERE gbs.player_id IN (77637, 55370)
        GROUP BY gbs.player_id, ks.season_year, ks.league_type_name, gbs.team_code
        ORDER BY ks.season_year DESC, gbs.player_id, gbs.team_code
        """,
    )

    season_pitching_55370 = _fetch_all(
        conn,
        """
        SELECT id, player_id, season, league, level, source, team_code, canonical_team_code,
               games, innings_outs, innings_pitched, wins, losses, era
        FROM player_season_pitching
        WHERE player_id = 55370
        ORDER BY season DESC, id
        """,
    )

    game_pitching_55370 = _fetch_all(
        conn,
        """
        SELECT gps.player_id, ks.season_year AS season, ks.league_type_name,
               COUNT(*) AS game_rows,
               SUM(COALESCE(gps.innings_outs, 0)) AS sum_outs
        FROM game_pitching_stats gps
        JOIN game gm ON gm.game_id = gps.game_id
        JOIN kbo_seasons ks ON ks.season_id = gm.season_id
        WHERE gps.player_id = 55370
        GROUP BY gps.player_id, ks.season_year, ks.league_type_name
        ORDER BY ks.season_year DESC
        """,
    )

    rag_suspect_chunks = _fetch_all(
        conn,
        """
        SELECT id, player_id, season_year, team_id, document_type,
               source_table, source_row_id, index_status, title,
               LEFT(content, 160) AS content_preview,
               updated_at
        FROM rag_chunks
        WHERE (player_id = '77637' AND (source_table = 'player_season_batting' OR team_id = 'KH'))
           OR (player_id = '55370' AND (source_table = 'player_season_pitching' OR team_id = 'KIA'))
           OR source_row_id IN ('77637_2026_KH_REGULAR', '55370_2026_KIA_REGULAR')
        ORDER BY player_id, source_table, season_year DESC, id
        """,
    )

    return {
        "player_basic": player_basic,
        "players": players,
        "player_identities": player_identities,
        "season_batting_77637_55370": season_batting,
        "game_batting_summary_77637_55370": game_batting_summary,
        "season_pitching_55370": season_pitching_55370,
        "game_pitching_55370": game_pitching_55370,
        "rag_suspect_chunks": rag_suspect_chunks,
    }


def _print_report(report: dict[str, Any]) -> None:
    sys.stdout.write("=== 1. player_basic & players / player_identities ===\n")
    for row in report["player_basic"]:
        sys.stdout.write(
            f"  basic: {row['player_id']} {row['name']} team={row['team']} pos={row['position']} status={row['status']}\n"
        )
    for row in report["players"]:
        sys.stdout.write(
            f"  players: id={row['id']} basic={row['player_basic_id']} birth={row['birth_date']} debut={row['debut_year']}\n"
        )
    for row in report["player_identities"]:
        sys.stdout.write(
            f"  identity: id={row['id']} players.id={row['player_id']} (basic={row['player_basic_id']}) "
            f"kor={row['name_kor']} eng={row['name_eng']} primary={row['is_primary']}\n",
        )

    sys.stdout.write("\n=== 2. Batting rows (77637 vs 55370) ===\n")
    sys.stdout.write(f"  player_season_batting rows: {len(report['season_batting_77637_55370'])}\n")
    for row in report["season_batting_77637_55370"]:
        sys.stdout.write(
            f"    id={row['id']} pid={row['player_id']} {row['season']} {row['league']}/{row['level']} "
            f"team={row['team_code']} src={row['source']} G={row['games']} PA={row['plate_appearances']} "
            f"AB={row['at_bats']} H={row['hits']}\n",
        )
    sys.stdout.write(f"  game_batting_stats groups: {len(report['game_batting_summary_77637_55370'])}\n")
    for row in report["game_batting_summary_77637_55370"]:
        sys.stdout.write(
            f"    pid={row['player_id']} {row['season']} {row['league_type_name']} team={row['team_code']} "
            f"rows={row['game_rows']} games={row['distinct_games']} PA={row['sum_pa']} AB={row['sum_ab']} H={row['sum_h']}\n",
        )

    sys.stdout.write("\n=== 3. Pitching rows for 55370 ===\n")
    sys.stdout.write(
        f"  player_season_pitching(55370)={len(report['season_pitching_55370'])}, "
        f"game_pitching_stats(55370)={len(report['game_pitching_55370'])}\n",
    )

    sys.stdout.write("\n=== 4. Suspect RAG chunks ===\n")
    for row in report["rag_suspect_chunks"]:
        sys.stdout.write(
            f"  id={row['id']} [{row['index_status']}] {row['source_table']}:{row['source_row_id']} "
            f"pid={row['player_id']} year={row['season_year']} team={row['team_id']} title={row['title']!r}\n",
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--output", type=Path, default=None, help="Optional JSON output path.")
    args = parser.parse_args(argv)

    if args.database_url is None:
        # Repo convention: resolve DATABASE_URL from .env without mutating the
        # shell environment (and without ever printing the URL).
        from src.config.env_loader import load_project_env

        load_project_env()
    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")

    engine = create_engine(database_url)
    with engine.connect() as conn:
        report = collect_audit(conn)

    _print_report(report)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=_json_default), encoding="utf-8"
        )
        sys.stdout.write(f"\nwrote {args.output}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
