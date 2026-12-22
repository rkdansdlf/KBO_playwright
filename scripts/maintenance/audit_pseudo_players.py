"""Classify the pseudo player rows (``player_basic_id >= 900000``) by game evidence.

Pseudo rows are placeholders minted when a name could not be resolved. They hold
real game rows, so cleaning them means deciding which real player each one is.
A name alone is not evidence -- several players share one -- so this audit asks
which real same-name player appears in the very games the pseudo row appears in,
and reports the ones that can be decided from that overlap.

Every query runs inside a read-only transaction. The only file this writes is
the optional JSON report.

Usage
-----
  python3 -m scripts.maintenance.audit_pseudo_players
  python3 -m scripts.maintenance.audit_pseudo_players --output data/repair_backups/pseudo_players_audit.json
"""

from __future__ import annotations

import argparse
import json
import os
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import bindparam, create_engine, text

from src.config.env_loader import load_project_env
from src.constants import SURROGATE_PLAYER_ID_BOUNDARY

#: Game-level tables holding a player reference, as ``(table, column)``.
#: A row in any of them ties a player to one game. The audit starts from this
#: list and adds every other discovered reference to the per-row profile.
GAME_LEVEL_SOURCES: tuple[tuple[str, str], ...] = (
    ("game_play_by_play", "player_id"),
    ("game_events", "batter_id"),
    ("game_events", "pitcher_id"),
    ("game_summary", "player_id"),
    ("game_batting_stats", "player_id"),
    ("game_pitching_stats", "player_id"),
    ("game_lineups", "player_id"),
    ("player_game_batting", "player_id"),
    ("player_game_pitching", "player_id"),
)

#: Pseudo rows with no reference anywhere are placeholders with nothing to keep.
UNREFERENCED = "unreferenced_placeholder"

REAL_MIN = 10_000
REAL_MAX = 899_999
MAX_INT = 2**31 - 1

#: Verdicts.
UNIQUE_OVERLAP = "unique_game_overlap"
PARTIAL_OVERLAP = "partial_unique_overlap"
AMBIGUOUS = "ambiguous_game_overlap"
NO_OVERLAP = "no_game_overlap"
NO_GAME_REFS = "no_game_refs"
NO_COUNTERPART = "no_counterpart"


@dataclass
class PseudoRow:
    """One pseudo player and the evidence gathered for it."""

    players_id: int
    basic_id: int
    name: str
    team: str | None
    games: set[str] = field(default_factory=set)
    refs: dict[str, int] = field(default_factory=dict)
    candidates: dict[int, int] = field(default_factory=dict)
    verdict: str = NO_GAME_REFS


def classify(
    games: set[str],
    candidate_games: dict[int, set[str]],
) -> tuple[str, dict[int, int]]:
    """Return the verdict and the shared-game count per candidate.

    Args:
        games: Games the pseudo row appears in.
        candidate_games: Real same-name candidates mapped to their games.

    Returns:
        ``(verdict, {candidate: shared_games})``, keeping only candidates that
        share at least one game. A single candidate that does not explain every
        game is reported as partial, not as decided: one shared game out of
        thirteen is a hint, not proof.

    """
    shared = {candidate: len(games & other) for candidate, other in candidate_games.items()}
    shared = {candidate: count for candidate, count in shared.items() if count}
    if not games:
        return NO_GAME_REFS, {}
    if not candidate_games:
        return NO_COUNTERPART, {}
    if not shared:
        return NO_OVERLAP, {}
    if len(shared) == 1:
        shared_count = next(iter(shared.values()))
        return (UNIQUE_OVERLAP if shared_count == len(games) else PARTIAL_OVERLAP), shared
    return AMBIGUOUS, shared


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def _game_refs(conn: Any, source: tuple[str, str], params: dict[str, Any]) -> dict[int, set[str]]:
    """Return ``{player_id: {game_id}}`` for one game-level source.

    Args:
        conn: Open connection inside the read-only transaction.
        source: ``(table, column)`` to read.
        params: Bound player range and, for real players, the games to look in.

    Returns:
        Player ids mapped to the games they appear in.

    """
    table, column = source
    extra = " AND game_id IN :games" if "games" in params else ""
    # table/column come from GAME_LEVEL_SOURCES, never from input.
    statement = text(
        f"SELECT DISTINCT {column} AS player_id, game_id FROM {table} WHERE {column} BETWEEN :low AND :high{extra}"
    )
    if "games" in params:
        statement = statement.bindparams(bindparam("games", expanding=True))
    refs: dict[int, set[str]] = {}
    for player_id, game_id in conn.execute(statement, params):
        refs.setdefault(int(player_id), set()).add(str(game_id))
    return refs


def _ref_counts(conn: Any, source: tuple[str, str]) -> dict[int, int]:
    """Return ``{player_id: row_count}`` for one reference source, pseudo rows only.

    Args:
        conn: Open connection inside the read-only transaction.
        source: ``(table, column)`` to count.

    Returns:
        Pseudo player ids mapped to how many rows reference them.

    """
    table, column = source
    # table/column come from the catalog, never from input.
    statement = text(f"SELECT {column} AS player_id, COUNT(*) AS n FROM {table} WHERE {column} >= :boundary GROUP BY 1")
    return {int(pid): int(n) for pid, n in conn.execute(statement, {"boundary": SURROGATE_PLAYER_ID_BOUNDARY})}


def _reference_sources(conn: Any) -> list[tuple[str, str]]:
    """Return every ``(table, column)`` referencing player_basic, from the catalog.

    Args:
        conn: Open connection.

    Returns:
        Sorted source pairs, excluding the ``players`` registry table.

    """
    from sqlalchemy import inspect

    inspector = inspect(conn)
    sources: list[tuple[str, str]] = []
    for table in sorted(inspector.get_table_names()):
        if table == "players":
            continue
        for foreign_key in inspector.get_foreign_keys(table):
            if foreign_key.get("referred_table") != "player_basic":
                continue
            sources.extend((table, column) for column in foreign_key.get("constrained_columns") or ())
    return sources


def _rag_ref_counts(conn: Any) -> dict[int, int]:
    """Return ``{player_id: chunk_count}`` for RAG chunks pointing at pseudo ids.

    ``rag_chunks.player_id`` is text and has no foreign key, so the catalog walk
    cannot see it -- without this the "unreferenced" verdict would ignore the
    RAG index.

    Args:
        conn: Open connection inside the read-only transaction.

    Returns:
        Pseudo player ids mapped to their chunk count.

    """
    statement = text(
        "SELECT player_id::bigint AS pid, COUNT(*) AS n FROM rag_chunks "
        "WHERE player_id ~ '^[0-9]+$' AND player_id::bigint >= :boundary GROUP BY 1"
    )
    return {int(pid): int(n) for pid, n in conn.execute(statement, {"boundary": SURROGATE_PLAYER_ID_BOUNDARY})}


def _pseudo_games(conn: Any, known: set[int]) -> dict[int, set[str]]:
    """Return the games each pseudo player appears in."""
    games: dict[int, set[str]] = {}
    for source in GAME_LEVEL_SOURCES:
        refs = _game_refs(conn, source, {"low": SURROGATE_PLAYER_ID_BOUNDARY, "high": MAX_INT})
        for basic_id, found in refs.items():
            if basic_id in known:
                games.setdefault(basic_id, set()).update(found)
    return games


def _real_games(conn: Any, games: list[str]) -> dict[int, set[str]]:
    """Return the games each real player appears in, limited to ``games``."""
    if not games:
        return {}
    collected: dict[int, set[str]] = {}
    for source in GAME_LEVEL_SOURCES:
        refs = _game_refs(conn, source, {"low": REAL_MIN, "high": REAL_MAX, "games": games})
        for basic_id, found in refs.items():
            collected.setdefault(basic_id, set()).update(found)
    return collected


def _names(conn: Any, basic_ids: list[int]) -> dict[int, tuple[str, str | None]]:
    """Return ``{player_basic_id: (name, team)}``."""
    if not basic_ids:
        return {}
    statement = text("SELECT player_id, name, team FROM player_basic WHERE player_id IN :ids").bindparams(
        bindparam("ids", expanding=True)
    )
    return {int(r.player_id): (str(r.name or ""), r.team) for r in conn.execute(statement, {"ids": basic_ids})}


def _fill_reference_profile(conn: Any, by_basic: dict[int, PseudoRow]) -> None:
    """Record how many rows reference each pseudo player, per table.

    Args:
        conn: Open connection inside the read-only transaction.
        by_basic: Pseudo rows keyed by their player_basic id, updated in place.

    """
    for source in _reference_sources(conn):
        for basic_id, count in _ref_counts(conn, source).items():
            row = by_basic.get(basic_id)
            if row is not None:
                row.refs[source[0]] = row.refs.get(source[0], 0) + count
    for basic_id, count in _rag_ref_counts(conn).items():
        row = by_basic.get(basic_id)
        if row is not None:
            row.refs["rag_chunks"] = row.refs.get("rag_chunks", 0) + count


def collect_audit(conn: Any) -> list[PseudoRow]:
    """Gather game evidence for every pseudo row.

    Args:
        conn: Open connection; the caller starts the read-only transaction.

    Returns:
        One :class:`PseudoRow` per pseudo player, with its verdict.

    """
    rows = conn.execute(
        text(
            "SELECT p.id AS players_id, p.player_basic_id AS basic_id, pb.name, pb.team "
            "FROM players p JOIN player_basic pb ON pb.player_id = p.player_basic_id "
            "WHERE p.player_basic_id >= :boundary ORDER BY pb.name, p.id"
        ),
        {"boundary": SURROGATE_PLAYER_ID_BOUNDARY},
    ).all()
    audit = [PseudoRow(int(r.players_id), int(r.basic_id), str(r.name or ""), r.team) for r in rows]
    by_basic = {row.basic_id: row for row in audit}

    for basic_id, games in _pseudo_games(conn, set(by_basic)).items():
        by_basic[basic_id].games = games

    _fill_reference_profile(conn, by_basic)

    all_games = sorted(set().union(*(row.games for row in audit))) if audit else []
    real_games = _real_games(conn, all_games)
    names = _names(conn, sorted(real_games))

    candidates_by_name: dict[str, dict[int, set[str]]] = {}
    for basic_id, games in real_games.items():
        name = names.get(basic_id, ("", None))[0]
        if name:
            candidates_by_name.setdefault(name, {})[basic_id] = games

    for row in audit:
        verdict, shared = classify(row.games, candidates_by_name.get(row.name, {}))
        if verdict == NO_GAME_REFS and not row.refs:
            verdict = UNREFERENCED
        row.verdict = verdict
        row.candidates = dict(sorted(shared.items(), key=lambda item: (-item[1], item[0])))
    return audit


def summarize(audit: list[PseudoRow]) -> dict[str, int]:
    """Return the verdict distribution.

    Args:
        audit: Rows produced by :func:`collect_audit`.

    Returns:
        Verdict mapped to row count.

    """
    summary: dict[str, int] = {}
    for row in audit:
        summary[row.verdict] = summary.get(row.verdict, 0) + 1
    return dict(sorted(summary.items(), key=lambda item: (-item[1], item[0])))


def _print_report(audit: list[PseudoRow], summary: dict[str, int]) -> None:
    print(f"pseudo rows: {len(audit)}")
    for verdict, count in summary.items():
        print(f"  {verdict:24} {count}")
    decided = [row for row in audit if row.verdict == UNIQUE_OVERLAP]
    print(f"\n-- game 증거로 유일하게 결정된 행 {len(decided)}건 중 상위 15 --")
    for row in sorted(decided, key=lambda r: -max(r.candidates.values(), default=0))[:15]:
        candidate, shared = next(iter(row.candidates.items()))
        print(
            f"  {row.name:10} basic {row.basic_id} ({row.team}) -> {candidate} "
            f"({shared} shared of {len(row.games)} games)"
        )


def main(argv: list[str] | None = None) -> int:
    """Run the read-only pseudo-player audit.

    Args:
        argv: Command-line arguments.

    Returns:
        Process exit code.

    """
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--output", type=Path, default=None, help="Optional JSON output path.")
    args = parser.parse_args(argv)

    if args.database_url is None:
        load_project_env()
    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")

    engine = create_engine(database_url, connect_args={"connect_timeout": 10})
    try:
        with engine.connect() as conn:
            conn.execute(text("SET TRANSACTION READ ONLY"))
            audit = collect_audit(conn)
            conn.rollback()
    finally:
        engine.dispose()

    summary = summarize(audit)
    _print_report(audit, summary)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "summary": summary,
            "rows": [
                {
                    "players_id": row.players_id,
                    "basic_id": row.basic_id,
                    "name": row.name,
                    "team": row.team,
                    "verdict": row.verdict,
                    "game_count": len(row.games),
                    "refs": row.refs,
                    "candidates": row.candidates,
                }
                for row in audit
            ],
        }
        args.output.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, default=_json_default), encoding="utf-8"
        )
        print(f"\nwrote {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
