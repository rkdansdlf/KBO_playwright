"""Backfill undercounted season totals on ``player_season_*`` from regular-season game rows.

Why this exists
---------------
In specific historical and current seasons (e.g., 2001, 2007, 2011, 2012, 2026),
some single-row ``REGULAR`` / ``KBO1`` season records store a lower ``innings_outs``
(pitching) or ``plate_appearances`` (batting) total than the sum of the player's
regular-season game rows.

Contract
--------
* **Lower-bound repair only**: sets ``max(stored_value, regular_season_game_sum)``;
  never lowers a season value.
* **Single season row only**: targets ``(player_id, season)`` with exactly one
  ``league = 'REGULAR'`` and ``level = 'KBO1'`` row. Multi-row player-seasons
  (ambiguous split) and missing season rows (requires separate approval to insert)
  are skipped and reported.
* **Never lowers a stored figure**: when ``innings_pitched`` is present and
  implies more outs than the game rows sum to, the row is skipped and reported
  (``innings_pitched_exceeds_game_sum``) instead of raising ``innings_outs``
  while lowering ``innings_pitched``.
* **Fail-closed duplicate game guard**: if any ``(game_id, player_id)`` duplicate
  exists in the regular-season game rows for a player-season, that player-season
  is skipped and reported instead of summed.
* **Columns & consistency**:
  - Pitching: updates ``innings_outs`` and synchronizes ``innings_pitched`` to
    ``round(innings_outs / 3.0, 1)`` by default -- the convention 10,855 of the
    10,860 stored rows with both columns already follow (``parse_innings`` keeps
    the source's own notation, so it is not the model for this column).
  - Batting: updates ``plate_appearances`` together with the component columns
    the game rows raise (``at_bats``/``walks``/``hbp``/``sacrifice_hits``/
    ``sacrifice_flies``) -- a stored component is never lowered -- and only when
    the resulting row does not newly introduce a
    ``data_quality_regression_pack`` violation
    (``player_season_batting_unreconciled_pa`` or
    ``player_season_batting_unaccounted_pa``). Rows that would newly trigger a
    PA regression are skipped and reported unless ``--allow-pa-regression`` is
    explicitly passed.
* **Pre-image verification & backup**: writes a row-level backup CSV first, then
  re-reads every target row and confirms the single-row invariant and pre-image
  columns inside the write transaction before issuing any ``UPDATE``.

Safety
------
Dry run is the default. ``--apply`` requires
``KBO_ALLOW_SEASON_TOTALS_BACKFILL=1`` and exits with code 3 otherwise.
``--create-missing --apply`` additionally requires
``KBO_ALLOW_SEASON_ROW_CREATE=1``: a missing season is created as one row per
team the game rows name (a mid-season move produces two rows), with
``source = 'ROLLUP'`` and only the totals that team's game rows prove.

Usage
-----
  python3 -m scripts.maintenance.backfill_season_totals_from_game_rows
  KBO_ALLOW_SEASON_TOTALS_BACKFILL=1 python3 -m scripts.maintenance.backfill_season_totals_from_game_rows --apply
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from sqlalchemy import create_engine, text

from src.constants import KST

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

Domain = Literal["pitching", "batting"]

GUARD_ENV = "KBO_ALLOW_SEASON_TOTALS_BACKFILL"
CREATE_GUARD_ENV = "KBO_ALLOW_SEASON_ROW_CREATE"
DEFAULT_BACKUP_DIR = Path("data/repair_backups")
REGULAR_LEAGUE = "REGULAR"
KBO1_LEVEL = "KBO1"
REGULAR_LEAGUE_TYPE_NAME = "정규시즌"
EXCLUDED_GAME_STATUSES = ("CANCELLED", "NO_GAME")
FLOAT_TOLERANCE = 1e-6
OUTS_PER_INNING = 3

#: Source recorded on a season row created from game-row evidence. It is a
#: known value in the quality gate's source priority, not a new vocabulary.
CREATED_SOURCE = "ROLLUP"

#: Batting columns a PA update must move together with, in report order.
BATTING_COMPONENT_COLUMNS: tuple[str, ...] = (
    "at_bats",
    "walks",
    "hbp",
    "sacrifice_hits",
    "sacrifice_flies",
)


@dataclass(frozen=True)
class SeasonRowSnapshot:
    """Stored ``REGULAR`` / ``KBO1`` season row snapshot used for planning and CAS checks."""

    row_id: int
    player_id: int
    season: int
    source: str | None
    team_code: str | None
    stored_value: int | None
    stored_innings_pitched: float | None = None
    at_bats: int | None = None
    walks: int | None = None
    hbp: int | None = None
    sacrifice_hits: int | None = None
    sacrifice_flies: int | None = None


@dataclass(frozen=True)
class GameEvidence:
    """Aggregated regular-season game-row total for one ``(player_id, season)``."""

    player_id: int
    season: int
    game_rows: int
    distinct_games: int
    game_sum: int
    component_sums: dict[str, int] = field(default_factory=dict)

    @property
    def duplicate_game_rows(self) -> int:
        return self.game_rows - self.distinct_games


@dataclass(frozen=True)
class PlannedUpdate:
    """One verified single-row lower-bound update to apply."""

    domain: Domain
    table: str
    column: str
    row_id: int
    player_id: int
    season: int
    source: str | None
    team_code: str | None
    stored_value: int | None
    new_value: int
    game_rows: int
    stored_innings_pitched: float | None = None
    new_innings_pitched: float | None = None
    at_bats: int | None = None
    walks: int | None = None
    hbp: int | None = None
    sacrifice_hits: int | None = None
    sacrifice_flies: int | None = None
    component_updates: dict[str, int] = field(default_factory=dict)

    @property
    def stored_component_sum(self) -> int | None:
        if self.domain != "batting":
            return None
        return (
            (self.at_bats or 0)
            + (self.walks or 0)
            + (self.hbp or 0)
            + (self.sacrifice_hits or 0)
            + (self.sacrifice_flies or 0)
        )

    @property
    def post_component_sum(self) -> int | None:
        if self.domain != "batting":
            return None
        stored = {
            "at_bats": self.at_bats,
            "walks": self.walks,
            "hbp": self.hbp,
            "sacrifice_hits": self.sacrifice_hits,
            "sacrifice_flies": self.sacrifice_flies,
        }
        return sum(self.component_updates.get(column, value or 0) for column, value in stored.items())

    @property
    def pa_diff_before(self) -> int | None:
        comp = self.stored_component_sum
        if comp is None:
            return None
        return (self.stored_value or 0) - comp

    @property
    def pa_diff_after(self) -> int | None:
        comp = self.post_component_sum
        if comp is None:
            return None
        return self.new_value - comp


@dataclass(frozen=True)
class SkippedItem:
    """One undercounted or anomalous player-season intentionally skipped and reported."""

    domain: Domain
    reason: str
    player_id: int
    season: int
    row_ids: tuple[int, ...]
    sources: tuple[str, ...]
    stored_value: int | None
    game_sum: int
    game_rows: int
    duplicate_game_rows: int
    detail: str


@dataclass(frozen=True)
class PlannedCreation:
    """One missing season row to create from game-row evidence."""

    domain: Domain
    table: str
    player_id: int
    season: int
    team_code: str
    values: dict[str, Any]


@dataclass(frozen=True)
class BackfillPlan:
    """Complete dry-run plan separating writable updates from skipped reports."""

    updates: list[PlannedUpdate]
    skipped: list[SkippedItem]
    creations: list[PlannedCreation] = field(default_factory=list)


def outs_to_innings_pitched(outs: int) -> float:
    """Convert total outs to decimal innings pitched as the stored corpus does.

    Measured on ``player_season_pitching``: 10,855 of 10,860 rows carrying both
    columns equal ``round(innings_outs / 3.0, 1)``, so a three-decimal value
    would be the odd one out even though it is arithmetically closer.
    """
    return round(outs / OUTS_PER_INNING, 1)


def _is_unreconciled_pa(
    plate_appearances: int | None,
    at_bats: int | None,
    walks: int | None,
    hbp: int | None,
    sacrifice_hits: int | None,
    sacrifice_flies: int | None,
) -> bool:
    """Mirror ``player_season_batting_unreconciled_pa`` in ``data_quality_regression_pack``."""
    if plate_appearances is None:
        return False
    ab = at_bats or 0
    bb = walks or 0
    hp = hbp or 0
    sh = sacrifice_hits or 0
    sf = sacrifice_flies or 0
    total = ab + bb + hp + sh + sf
    if plate_appearances == total:
        return False
    return sh > 0 or sf > 0 or plate_appearances <= ab + bb + hp


def _is_unaccounted_pa(
    season: int,
    plate_appearances: int | None,
    at_bats: int | None,
    walks: int | None,
    hbp: int | None,
    sacrifice_hits: int | None,
    sacrifice_flies: int | None,
) -> bool:
    """Mirror ``player_season_batting_unaccounted_pa`` in ``data_quality_regression_pack``."""
    if season < 2001:
        return False
    pa = plate_appearances or 0
    ab = at_bats or 0
    bb = walks or 0
    hp = hbp or 0
    sh = sacrifice_hits or 0
    sf = sacrifice_flies or 0
    return pa > ab + bb + hp and sh == 0 and sf == 0


def _season_filter_clause(seasons: tuple[int, ...] | None, column_expr: str) -> tuple[str, dict[str, Any]]:
    if not seasons:
        return "", {}
    placeholders = ", ".join(f":season_{idx}" for idx in range(len(seasons)))
    params = {f"season_{idx}": year for idx, year in enumerate(seasons)}
    return f" AND {column_expr} IN ({placeholders})", params


def load_game_evidence(
    conn: Connection,
    domain: Domain,
    *,
    seasons: tuple[int, ...] | None = None,
) -> dict[tuple[int, int], GameEvidence]:
    """Load regular-season game-row totals grouped by ``(player_id, season)``."""
    if domain == "pitching":
        game_table = "game_pitching_stats"
        value_col = "innings_outs"
        component_cols: tuple[str, ...] = ()
    else:
        game_table = "game_batting_stats"
        value_col = "plate_appearances"
        component_cols = BATTING_COMPONENT_COLUMNS

    component_select = "".join(
        f",\n               SUM(COALESCE(s.{column}, 0)) AS sum_{column}" for column in component_cols
    )
    season_clause, season_params = _season_filter_clause(seasons, "ks.season_year")
    query = f"""
        SELECT s.player_id,
               ks.season_year AS season,
               COUNT(*) AS game_rows,
               COUNT(DISTINCT s.game_id) AS distinct_games,
               SUM(COALESCE(s.{value_col}, 0)) AS game_sum{component_select}
        FROM {game_table} s
        JOIN game gm ON gm.game_id = s.game_id
        JOIN kbo_seasons ks ON ks.season_id = gm.season_id
        WHERE s.player_id IS NOT NULL
          AND ks.league_type_name = :regular_league_type_name
          AND (gm.game_status IS NULL OR UPPER(gm.game_status) NOT IN ('CANCELLED', 'NO_GAME'))
          {season_clause}
        GROUP BY s.player_id, ks.season_year
        HAVING SUM(COALESCE(s.{value_col}, 0)) > 0
        ORDER BY ks.season_year, s.player_id
    """
    params: dict[str, Any] = {"regular_league_type_name": REGULAR_LEAGUE_TYPE_NAME, **season_params}
    evidence: dict[tuple[int, int], GameEvidence] = {}
    for row in conn.execute(text(query), params).mappings():
        key = (int(row["player_id"]), int(row["season"]))
        evidence[key] = GameEvidence(
            player_id=key[0],
            season=key[1],
            game_rows=int(row["game_rows"] or 0),
            distinct_games=int(row["distinct_games"] or 0),
            game_sum=int(row["game_sum"] or 0),
            component_sums={column: int(row[f"sum_{column}"] or 0) for column in component_cols},
        )
    return evidence


def load_season_rows(
    conn: Connection,
    domain: Domain,
    *,
    seasons: tuple[int, ...] | None = None,
) -> dict[tuple[int, int], list[SeasonRowSnapshot]]:
    """Load ``REGULAR`` / ``KBO1`` season rows grouped by ``(player_id, season)``."""
    season_clause, season_params = _season_filter_clause(seasons, "season")
    if domain == "pitching":
        query = f"""
            SELECT id, player_id, season, source, team_code, innings_outs, innings_pitched
            FROM player_season_pitching
            WHERE league = :league
              AND level = :level
              {season_clause}
            ORDER BY season, player_id, id
        """
    else:
        query = f"""
            SELECT id, player_id, season, source, team_code,
                   plate_appearances, at_bats, walks, hbp, sacrifice_hits, sacrifice_flies
            FROM player_season_batting
            WHERE league = :league
              AND level = :level
              {season_clause}
            ORDER BY season, player_id, id
        """
    params: dict[str, Any] = {"league": REGULAR_LEAGUE, "level": KBO1_LEVEL, **season_params}
    grouped: dict[tuple[int, int], list[SeasonRowSnapshot]] = {}
    for row in conn.execute(text(query), params).mappings():
        key = (int(row["player_id"]), int(row["season"]))
        if domain == "pitching":
            snap = SeasonRowSnapshot(
                row_id=int(row["id"]),
                player_id=key[0],
                season=key[1],
                source=row["source"],
                team_code=row["team_code"],
                stored_value=int(row["innings_outs"]) if row["innings_outs"] is not None else None,
                stored_innings_pitched=float(row["innings_pitched"]) if row["innings_pitched"] is not None else None,
            )
        else:
            snap = SeasonRowSnapshot(
                row_id=int(row["id"]),
                player_id=key[0],
                season=key[1],
                source=row["source"],
                team_code=row["team_code"],
                stored_value=int(row["plate_appearances"]) if row["plate_appearances"] is not None else None,
                at_bats=int(row["at_bats"]) if row["at_bats"] is not None else None,
                walks=int(row["walks"]) if row["walks"] is not None else None,
                hbp=int(row["hbp"]) if row["hbp"] is not None else None,
                sacrifice_hits=int(row["sacrifice_hits"]) if row["sacrifice_hits"] is not None else None,
                sacrifice_flies=int(row["sacrifice_flies"]) if row["sacrifice_flies"] is not None else None,
            )
        grouped.setdefault(key, []).append(snap)
    return grouped


def _missing_row_skip(domain: Domain, ev: GameEvidence) -> SkippedItem:
    return SkippedItem(
        domain=domain,
        reason="missing_season_row",
        player_id=ev.player_id,
        season=ev.season,
        row_ids=(),
        sources=(),
        stored_value=None,
        game_sum=ev.game_sum,
        game_rows=ev.game_rows,
        duplicate_game_rows=ev.duplicate_game_rows,
        detail="no REGULAR/KBO1 season row exists (row creation requires separate approval)",
    )


def _multi_row_skips(domain: Domain, ev: GameEvidence, rows: list[SeasonRowSnapshot]) -> list[SkippedItem]:
    combined_stored = sum(r.stored_value or 0 for r in rows)
    if combined_stored >= ev.game_sum:
        return []
    return [
        SkippedItem(
            domain=domain,
            reason="multi_season_rows",
            player_id=ev.player_id,
            season=ev.season,
            row_ids=tuple(r.row_id for r in rows),
            sources=tuple(str(r.source or "") for r in rows),
            stored_value=combined_stored,
            game_sum=ev.game_sum,
            game_rows=ev.game_rows,
            duplicate_game_rows=ev.duplicate_game_rows,
            detail=f"{len(rows)} REGULAR/KBO1 season rows exist; combined={combined_stored} < game_sum={ev.game_sum}",
        ),
    ]


def _duplicate_rows_skip(domain: Domain, ev: GameEvidence, row: SeasonRowSnapshot) -> SkippedItem:
    return SkippedItem(
        domain=domain,
        reason="duplicate_game_rows",
        player_id=ev.player_id,
        season=ev.season,
        row_ids=(row.row_id,),
        sources=(str(row.source or ""),),
        stored_value=row.stored_value,
        game_sum=ev.game_sum,
        game_rows=ev.game_rows,
        duplicate_game_rows=ev.duplicate_game_rows,
        detail=(
            f"fail-closed: {ev.game_rows} game rows across {ev.distinct_games} distinct games "
            f"({ev.duplicate_game_rows} duplicate)"
        ),
    )


def _innings_pitched_skip(ev: GameEvidence, row: SeasonRowSnapshot) -> SkippedItem | None:
    if row.stored_innings_pitched is None:
        return None
    implied_outs = round(row.stored_innings_pitched * OUTS_PER_INNING)
    if implied_outs <= ev.game_sum:
        return None
    return SkippedItem(
        domain="pitching",
        reason="innings_pitched_exceeds_game_sum",
        player_id=ev.player_id,
        season=ev.season,
        row_ids=(row.row_id,),
        sources=(str(row.source or ""),),
        stored_value=row.stored_value,
        game_sum=ev.game_sum,
        game_rows=ev.game_rows,
        duplicate_game_rows=0,
        detail=(
            f"stored innings_pitched={row.stored_innings_pitched!r} implies {implied_outs} outs "
            f"> game_sum={ev.game_sum}; raising innings_outs would lower innings_pitched"
        ),
    )


def _post_component(column: str, row: SeasonRowSnapshot, raised: dict[str, int]) -> int:
    return raised.get(column, getattr(row, column) or 0)


def _raised_batting_components(ev: GameEvidence, row: SeasonRowSnapshot) -> dict[str, int]:
    """Component columns the game rows raise; a stored value is never lowered."""
    raised: dict[str, int] = {}
    for column in BATTING_COMPONENT_COLUMNS:
        game_value = ev.component_sums.get(column)
        if game_value is not None and game_value > (getattr(row, column) or 0):
            raised[column] = game_value
    return raised


def _pa_regression_skip(
    ev: GameEvidence,
    row: SeasonRowSnapshot,
    raised: dict[str, int],
) -> SkippedItem | None:
    unrec_before = _is_unreconciled_pa(
        row.stored_value,
        row.at_bats,
        row.walks,
        row.hbp,
        row.sacrifice_hits,
        row.sacrifice_flies,
    )
    unrec_after = _is_unreconciled_pa(
        ev.game_sum,
        _post_component("at_bats", row, raised),
        _post_component("walks", row, raised),
        _post_component("hbp", row, raised),
        _post_component("sacrifice_hits", row, raised),
        _post_component("sacrifice_flies", row, raised),
    )
    unacc_before = _is_unaccounted_pa(
        row.season,
        row.stored_value,
        row.at_bats,
        row.walks,
        row.hbp,
        row.sacrifice_hits,
        row.sacrifice_flies,
    )
    unacc_after = _is_unaccounted_pa(
        row.season,
        ev.game_sum,
        _post_component("at_bats", row, raised),
        _post_component("walks", row, raised),
        _post_component("hbp", row, raised),
        _post_component("sacrifice_hits", row, raised),
        _post_component("sacrifice_flies", row, raised),
    )
    comp_sum = sum(_post_component(column, row, raised) for column in BATTING_COMPONENT_COLUMNS)
    if unrec_after and not unrec_before:
        return SkippedItem(
            domain="batting",
            reason="pa_regression_unreconciled",
            player_id=ev.player_id,
            season=ev.season,
            row_ids=(row.row_id,),
            sources=(str(row.source or ""),),
            stored_value=row.stored_value,
            game_sum=ev.game_sum,
            game_rows=ev.game_rows,
            duplicate_game_rows=0,
            detail=(
                f"PA {row.stored_value!r} -> {ev.game_sum} would newly fail unreconciled_pa "
                f"(AB+BB+HBP+SH+SF={comp_sum})"
            ),
        )
    if unacc_after and not unacc_before:
        return SkippedItem(
            domain="batting",
            reason="pa_regression_unaccounted",
            player_id=ev.player_id,
            season=ev.season,
            row_ids=(row.row_id,),
            sources=(str(row.source or ""),),
            stored_value=row.stored_value,
            game_sum=ev.game_sum,
            game_rows=ev.game_rows,
            duplicate_game_rows=0,
            detail=(
                f"PA {row.stored_value!r} -> {ev.game_sum} would newly fail unaccounted_pa "
                f"(AB+BB+HBP={comp_sum}, SH=SF=0)"
            ),
        )
    return None


def _plan_batting(
    domain: Domain,
    ev: GameEvidence,
    row: SeasonRowSnapshot,
    *,
    allow_pa_regression: bool,
) -> tuple[dict[str, int], SkippedItem | None]:
    """Return the component raises to write with PA, plus any reason to skip."""
    if domain != "batting":
        return {}, None
    raised = _raised_batting_components(ev, row)
    if allow_pa_regression:
        return raised, None
    return raised, _pa_regression_skip(ev, row, raised)


def _build_update(
    domain: Domain,
    table: str,
    column: str,
    ev: GameEvidence,
    row: SeasonRowSnapshot,
    *,
    sync_innings_pitched: bool,
    component_updates: dict[str, int],
) -> PlannedUpdate:
    new_ip = outs_to_innings_pitched(ev.game_sum) if (domain == "pitching" and sync_innings_pitched) else None
    return PlannedUpdate(
        domain=domain,
        table=table,
        column=column,
        row_id=row.row_id,
        player_id=row.player_id,
        season=row.season,
        source=row.source,
        team_code=row.team_code,
        stored_value=row.stored_value,
        new_value=ev.game_sum,
        game_rows=ev.game_rows,
        stored_innings_pitched=row.stored_innings_pitched if domain == "pitching" else None,
        new_innings_pitched=new_ip,
        at_bats=row.at_bats,
        walks=row.walks,
        hbp=row.hbp,
        sacrifice_hits=row.sacrifice_hits,
        sacrifice_flies=row.sacrifice_flies,
        component_updates=component_updates,
    )


def plan_domain_updates(
    domain: Domain,
    evidence_by_key: dict[tuple[int, int], GameEvidence],
    season_rows_by_key: dict[tuple[int, int], list[SeasonRowSnapshot]],
    *,
    sync_innings_pitched: bool = True,
    allow_pa_regression: bool = False,
) -> BackfillPlan:
    """Build the lower-bound update plan and skip report for one domain."""
    table = "player_season_pitching" if domain == "pitching" else "player_season_batting"
    column = "innings_outs" if domain == "pitching" else "plate_appearances"
    updates: list[PlannedUpdate] = []
    skipped: list[SkippedItem] = []

    for key in sorted(evidence_by_key, key=lambda item: (item[1], item[0])):
        ev = evidence_by_key[key]
        rows = season_rows_by_key.get(key, [])

        if not rows:
            skipped.append(_missing_row_skip(domain, ev))
            continue

        if len(rows) > 1:
            skipped.extend(_multi_row_skips(domain, ev, rows))
            continue

        row = rows[0]
        stored_int = row.stored_value or 0
        if stored_int >= ev.game_sum:
            continue

        if ev.duplicate_game_rows > 0:
            skipped.append(_duplicate_rows_skip(domain, ev, row))
            continue

        if domain == "pitching":
            innings_skip = _innings_pitched_skip(ev, row)
            if innings_skip is not None:
                skipped.append(innings_skip)
                continue

        component_updates, pa_skip = _plan_batting(domain, ev, row, allow_pa_regression=allow_pa_regression)
        if pa_skip is not None:
            skipped.append(pa_skip)
            continue

        updates.append(
            _build_update(
                domain,
                table,
                column,
                ev,
                row,
                sync_innings_pitched=sync_innings_pitched,
                component_updates=component_updates,
            ),
        )

    return BackfillPlan(updates=updates, skipped=skipped)


@dataclass(frozen=True)
class TeamEvidence:
    """Regular-season game-row totals for one team of one player-season."""

    team_code: str
    game_rows: int
    game_sum: int
    component_sums: dict[str, int] = field(default_factory=dict)


def load_game_team_evidence(
    conn: Connection,
    domain: Domain,
    *,
    seasons: tuple[int, ...] | None = None,
) -> dict[tuple[int, int], dict[str, TeamEvidence]]:
    """Load per-team game-row totals so a split season can become one row per team."""
    if domain == "pitching":
        game_table = "game_pitching_stats"
        value_col = "innings_outs"
        component_cols: tuple[str, ...] = ()
    else:
        game_table = "game_batting_stats"
        value_col = "plate_appearances"
        component_cols = BATTING_COMPONENT_COLUMNS

    component_select = "".join(
        f",\n               SUM(COALESCE(s.{column}, 0)) AS sum_{column}" for column in component_cols
    )
    season_clause, season_params = _season_filter_clause(seasons, "ks.season_year")
    query = f"""
        SELECT s.player_id, ks.season_year AS season,
               COALESCE(s.canonical_team_code, s.team_code) AS team_code,
               COUNT(*) AS game_rows,
               SUM(COALESCE(s.{value_col}, 0)) AS game_sum{component_select}
        FROM {game_table} s
        JOIN game gm ON gm.game_id = s.game_id
        JOIN kbo_seasons ks ON ks.season_id = gm.season_id
        WHERE s.player_id IS NOT NULL
          AND ks.league_type_name = :regular_league_type_name
          AND (gm.game_status IS NULL OR UPPER(gm.game_status) NOT IN ('CANCELLED', 'NO_GAME'))
          {season_clause}
        GROUP BY 1, 2, 3
    """
    params: dict[str, Any] = {"regular_league_type_name": REGULAR_LEAGUE_TYPE_NAME, **season_params}
    evidence: dict[tuple[int, int], dict[str, TeamEvidence]] = {}
    for row in conn.execute(text(query), params).mappings():
        if not row["team_code"]:
            continue
        key = (int(row["player_id"]), int(row["season"]))
        team = str(row["team_code"])
        evidence.setdefault(key, {})[team] = TeamEvidence(
            team_code=team,
            game_rows=int(row["game_rows"] or 0),
            game_sum=int(row["game_sum"] or 0),
            component_sums={column: int(row[f"sum_{column}"] or 0) for column in component_cols},
        )
    return evidence


def _creation_values(domain: Domain, evidence: TeamEvidence) -> dict[str, Any]:
    if domain == "pitching":
        return {
            "innings_outs": evidence.game_sum,
            "innings_pitched": outs_to_innings_pitched(evidence.game_sum),
        }
    values: dict[str, Any] = {"plate_appearances": evidence.game_sum}
    for column in BATTING_COMPONENT_COLUMNS:
        if evidence.component_sums.get(column):
            values[column] = evidence.component_sums[column]
    return values


def plan_creations(
    domain: Domain,
    evidence_by_key: dict[tuple[int, int], GameEvidence],
    season_rows_by_key: dict[tuple[int, int], list[SeasonRowSnapshot]],
    team_evidence_by_key: dict[tuple[int, int], dict[str, TeamEvidence]],
) -> tuple[list[PlannedCreation], list[SkippedItem]]:
    """Plan one row per team of a missing player-season, from that team's game rows."""
    table = "player_season_pitching" if domain == "pitching" else "player_season_batting"
    creations: list[PlannedCreation] = []
    skipped: list[SkippedItem] = []
    for key in sorted(evidence_by_key, key=lambda item: (item[1], item[0])):
        if season_rows_by_key.get(key):
            continue
        ev = evidence_by_key[key]
        teams = {
            team: evidence for team, evidence in team_evidence_by_key.get(key, {}).items() if evidence.game_sum > 0
        }
        if not teams:
            skipped.append(
                SkippedItem(
                    domain=domain,
                    reason="no_team_evidence",
                    player_id=ev.player_id,
                    season=ev.season,
                    row_ids=(),
                    sources=(),
                    stored_value=None,
                    game_sum=ev.game_sum,
                    game_rows=ev.game_rows,
                    duplicate_game_rows=ev.duplicate_game_rows,
                    detail="game rows name no team with recorded innings",
                ),
            )
            continue
        creations.extend(
            PlannedCreation(
                domain=domain,
                table=table,
                player_id=ev.player_id,
                season=ev.season,
                team_code=team,
                values=_creation_values(domain, evidence),
            )
            for team, evidence in sorted(teams.items())
        )
    return creations, skipped


def write_creation_backup(creations: list[PlannedCreation], backup_dir: Path) -> Path:
    """Write the key and values of every row that is about to be created."""
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    path = backup_dir / f"season_row_create_{stamp}.csv"
    backup_dir.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["domain", "table", "player_id", "season", "team_code", "column", "value"])
        for creation in creations:
            for column, value in creation.values.items():
                writer.writerow(
                    [
                        creation.domain,
                        creation.table,
                        creation.player_id,
                        creation.season,
                        creation.team_code,
                        column,
                        value,
                    ],
                )
    return path


def apply_creations(conn: Connection, creations: list[PlannedCreation]) -> int:
    """Insert the planned rows after confirming none of them appeared meanwhile."""
    for creation in creations:
        row_count = conn.execute(
            text(
                f"SELECT COUNT(*) FROM {creation.table} "
                "WHERE player_id = :player_id AND season = :season "
                "AND league = :league AND level = :level",
            ),
            {
                "player_id": creation.player_id,
                "season": creation.season,
                "league": REGULAR_LEAGUE,
                "level": KBO1_LEVEL,
            },
        ).scalar_one()
        if int(row_count) != 0:
            msg = (
                f"{creation.table} player={creation.player_id} season={creation.season} gained a "
                "REGULAR/KBO1 row after planning -- re-run the dry run"
            )
            raise RuntimeError(msg)

    for creation in creations:
        columns = ["player_id", "season", "league", "level", "team_code", "source", *creation.values]
        params: dict[str, Any] = {
            "player_id": creation.player_id,
            "season": creation.season,
            "league": REGULAR_LEAGUE,
            "level": KBO1_LEVEL,
            "team_code": creation.team_code,
            "source": CREATED_SOURCE,
            **creation.values,
        }
        placeholders = ", ".join(f":{column}" for column in columns)
        conn.execute(
            text(f"INSERT INTO {creation.table} ({', '.join(columns)}) VALUES ({placeholders})"),
            params,
        )
    return len(creations)


def build_plan(
    conn: Connection,
    *,
    domains: tuple[Domain, ...] = ("pitching", "batting"),
    seasons: tuple[int, ...] | None = None,
    sync_innings_pitched: bool = True,
    allow_pa_regression: bool = False,
    create_missing: bool = False,
) -> BackfillPlan:
    """Load database state and build the combined backfill plan across domains."""
    all_updates: list[PlannedUpdate] = []
    all_skipped: list[SkippedItem] = []
    all_creations: list[PlannedCreation] = []
    for domain in domains:
        evidence = load_game_evidence(conn, domain, seasons=seasons)
        season_rows = load_season_rows(conn, domain, seasons=seasons)
        plan = plan_domain_updates(
            domain,
            evidence,
            season_rows,
            sync_innings_pitched=sync_innings_pitched,
            allow_pa_regression=allow_pa_regression,
        )
        all_updates.extend(plan.updates)
        domain_skips = plan.skipped
        if create_missing:
            # A missing row is either created or reported by the creation planner;
            # repeating it from the update path would count it twice.
            domain_skips = [skip for skip in domain_skips if skip.reason != "missing_season_row"]
        all_skipped.extend(domain_skips)
        if create_missing:
            creations, creation_skips = plan_creations(
                domain,
                evidence,
                season_rows,
                load_game_team_evidence(conn, domain, seasons=seasons),
            )
            all_creations.extend(creations)
            all_skipped.extend(creation_skips)
    return BackfillPlan(updates=all_updates, skipped=all_skipped, creations=all_creations)


def write_backup(updates: list[PlannedUpdate], backup_dir: Path) -> Path:
    """Write the row-level pre-image CSV before any row is updated."""
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    path = backup_dir / f"season_totals_backfill_{stamp}.csv"
    backup_dir.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "domain",
                "table",
                "row_id",
                "player_id",
                "season",
                "source",
                "team_code",
                "column",
                "stored_value",
                "new_value",
                "stored_innings_pitched",
                "new_innings_pitched",
                "component_updates",
                "game_rows",
            ],
        )
        for upd in updates:
            writer.writerow(
                [
                    upd.domain,
                    upd.table,
                    upd.row_id,
                    upd.player_id,
                    upd.season,
                    upd.source or "",
                    upd.team_code or "",
                    upd.column,
                    upd.stored_value,
                    upd.new_value,
                    upd.stored_innings_pitched,
                    upd.new_innings_pitched,
                    ";".join(f"{column}={value}" for column, value in upd.component_updates.items()),
                    upd.game_rows,
                ],
            )
    return path


def write_plan_csv(plan: BackfillPlan, output: Path) -> None:
    """Write both planned updates and skipped items to a review CSV."""
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "action",
                "reason",
                "domain",
                "row_ids",
                "player_id",
                "season",
                "team_code",
                "sources",
                "column",
                "stored_value",
                "game_sum",
                "stored_innings_pitched",
                "new_innings_pitched",
                "pa_diff_before",
                "pa_diff_after",
                "component_updates",
                "game_rows",
                "duplicate_game_rows",
                "detail",
            ],
        )
        for upd in plan.updates:
            writer.writerow(
                [
                    "update",
                    "lower_bound_backfill",
                    upd.domain,
                    str(upd.row_id),
                    upd.player_id,
                    upd.season,
                    upd.team_code or "",
                    upd.source or "",
                    upd.column,
                    upd.stored_value,
                    upd.new_value,
                    upd.stored_innings_pitched,
                    upd.new_innings_pitched,
                    upd.pa_diff_before,
                    upd.pa_diff_after,
                    ";".join(f"{column}={value}" for column, value in upd.component_updates.items()),
                    upd.game_rows,
                    0,
                    "",
                ],
            )
        for skip in plan.skipped:
            col = "innings_outs" if skip.domain == "pitching" else "plate_appearances"
            writer.writerow(
                [
                    "skip",
                    skip.reason,
                    skip.domain,
                    ";".join(str(rid) for rid in skip.row_ids),
                    skip.player_id,
                    skip.season,
                    "",
                    ";".join(skip.sources),
                    col,
                    skip.stored_value,
                    skip.game_sum,
                    "",
                    "",
                    "",
                    "",
                    "",
                    skip.game_rows,
                    skip.duplicate_game_rows,
                    skip.detail,
                ],
            )
        for creation in plan.creations:
            writer.writerow(
                [
                    "create",
                    "game_row_rollup",
                    creation.domain,
                    "",
                    creation.player_id,
                    creation.season,
                    creation.team_code,
                    "",
                    "",
                    "",
                    creation.values.get("innings_outs", creation.values.get("plate_appearances")),
                    creation.values.get("innings_pitched", ""),
                    "",
                    "",
                    ";".join(f"{column}={value}" for column, value in creation.values.items()),
                    "",
                    0,
                    f"source={CREATED_SOURCE}",
                ],
            )


def _float_unchanged(current: Any, planned: float | None) -> bool:
    if current is None or planned is None:
        return current is planned
    return abs(float(current) - float(planned)) <= FLOAT_TOLERANCE


def _int_unchanged(current: Any, planned: int | None) -> bool:
    if current is None or planned is None:
        return current is planned
    return int(current) == int(planned)


def _verify_single_row_invariant(conn: Connection, upd: PlannedUpdate) -> None:
    row_count = conn.execute(
        text(
            f"SELECT COUNT(*) FROM {upd.table} "
            "WHERE player_id = :player_id AND season = :season "
            "AND league = :league AND level = :level",
        ),
        {
            "player_id": upd.player_id,
            "season": upd.season,
            "league": REGULAR_LEAGUE,
            "level": KBO1_LEVEL,
        },
    ).scalar_one()
    if int(row_count) != 1:
        msg = (
            f"{upd.table} player={upd.player_id} season={upd.season} now has {row_count} "
            "REGULAR/KBO1 row(s) after planning -- re-run the dry run"
        )
        raise RuntimeError(msg)


def _verify_innings_pitched_preimage(current: Any, upd: PlannedUpdate) -> None:
    if upd.new_innings_pitched is None:
        return
    if not _float_unchanged(current.get("innings_pitched"), upd.stored_innings_pitched):
        msg = (
            f"{upd.table} id={upd.row_id} innings_pitched changed after planning "
            f"(planned from {upd.stored_innings_pitched!r}, now {current.get('innings_pitched')!r}) "
            "-- re-run the dry run"
        )
        raise RuntimeError(msg)


def _verify_batting_components_preimage(current: Any, upd: PlannedUpdate) -> None:
    for comp_col, planned_val in (
        ("at_bats", upd.at_bats),
        ("walks", upd.walks),
        ("hbp", upd.hbp),
        ("sacrifice_hits", upd.sacrifice_hits),
        ("sacrifice_flies", upd.sacrifice_flies),
    ):
        if not _int_unchanged(current.get(comp_col), planned_val):
            msg = (
                f"{upd.table} id={upd.row_id} {comp_col} changed after planning "
                f"(planned from {planned_val!r}, now {current.get(comp_col)!r}) -- re-run the dry run"
            )
            raise RuntimeError(msg)


def _verify_preimage(conn: Connection, upd: PlannedUpdate) -> bool:
    """Re-read one target row and confirm its pre-image; return whether it has ``updated_at``."""
    current = (
        conn.execute(text(f"SELECT * FROM {upd.table} WHERE id = :row_id"), {"row_id": upd.row_id}).mappings().first()
    )
    if current is None:
        msg = f"{upd.table} id={upd.row_id} disappeared after planning"
        raise RuntimeError(msg)

    _verify_single_row_invariant(conn, upd)

    if not _int_unchanged(current[upd.column], upd.stored_value):
        msg = (
            f"{upd.table} id={upd.row_id} {upd.column} changed after planning "
            f"(planned from {upd.stored_value!r}, now {current[upd.column]!r}) -- re-run the dry run"
        )
        raise RuntimeError(msg)

    if upd.domain == "pitching":
        _verify_innings_pitched_preimage(current, upd)
    else:
        _verify_batting_components_preimage(current, upd)
    return "updated_at" in current


def _write_update(conn: Connection, upd: PlannedUpdate, *, has_updated_at: bool) -> None:
    assignments = [f"{upd.column} = :new_value"]
    params: dict[str, Any] = {"new_value": upd.new_value, "row_id": upd.row_id}
    if upd.domain == "pitching" and upd.new_innings_pitched is not None:
        assignments.append("innings_pitched = :new_innings_pitched")
        params["new_innings_pitched"] = upd.new_innings_pitched
    for column, value in upd.component_updates.items():
        assignments.append(f"{column} = :component_{column}")
        params[f"component_{column}"] = value
    if has_updated_at:
        assignments.append("updated_at = CURRENT_TIMESTAMP")
    conn.execute(
        text(f"UPDATE {upd.table} SET {', '.join(assignments)} WHERE id = :row_id"),
        params,
    )


def apply_updates(conn: Connection, updates: list[PlannedUpdate]) -> int:
    """Re-verify pre-images and single-row invariants, then apply updates atomically."""
    verified_rows = [(upd, _verify_preimage(conn, upd)) for upd in updates]
    for upd, has_updated_at in verified_rows:
        _write_update(conn, upd, has_updated_at=has_updated_at)
    return len(verified_rows)


def _component_summary(upd: PlannedUpdate) -> str:
    if not upd.component_updates:
        return "none"
    return ",".join(f"{column}:{value}" for column, value in upd.component_updates.items())


def _format_summary(plan: BackfillPlan) -> str:
    lines: list[str] = []
    by_domain = Counter(upd.domain for upd in plan.updates)
    skip_by_domain_reason = Counter((skip.domain, skip.reason) for skip in plan.skipped)
    source_counts = Counter((upd.domain, upd.season, upd.source or "NULL") for upd in plan.updates)

    lines.append(
        f"planned updates: {len(plan.updates)} row(s) "
        f"(pitching={by_domain['pitching']}, batting={by_domain['batting']}); "
        f"planned creations: {len(plan.creations)} row(s); "
        f"skipped: {len(plan.skipped)}",
    )
    if source_counts:
        lines.append("update source breakdown (domain/season/source):")
        for (domain, season, source), count in sorted(source_counts.items()):
            lines.append(f"  {domain} {season} [{source}]: {count}")

    for creation in plan.creations:
        values = ", ".join(f"{column}={value}" for column, value in creation.values.items())
        lines.append(
            f"  [create {creation.domain}] player={creation.player_id} season={creation.season} "
            f"team={creation.team_code} source={CREATED_SOURCE} {values}",
        )

    for upd in plan.updates:
        if upd.domain == "pitching":
            ip_note = (
                f", innings_pitched: {upd.stored_innings_pitched!r} -> {upd.new_innings_pitched!r}"
                if upd.new_innings_pitched is not None
                else ""
            )
            lines.append(
                f"  [update pitching] id={upd.row_id} player={upd.player_id} season={upd.season} "
                f"source={upd.source or 'NULL'} team={upd.team_code or 'NULL'} "
                f"innings_outs: {upd.stored_value!r} -> {upd.new_value}{ip_note} ({upd.game_rows} game rows)",
            )
        else:
            lines.append(
                f"  [update batting] id={upd.row_id} player={upd.player_id} season={upd.season} "
                f"source={upd.source or 'NULL'} team={upd.team_code or 'NULL'} "
                f"plate_appearances: {upd.stored_value!r} -> {upd.new_value} "
                f"(pa_diff {upd.pa_diff_before} -> {upd.pa_diff_after}, {upd.game_rows} game rows, "
                f"components {_component_summary(upd)})",
            )

    if skip_by_domain_reason:
        lines.append("skipped breakdown:")
        for (domain, reason), count in sorted(skip_by_domain_reason.items()):
            lines.append(f"  {domain} {reason}: {count}")
        for skip in plan.skipped:
            ids_text = ",".join(str(rid) for rid in skip.row_ids) or "NONE"
            lines.append(
                f"  [skip {skip.domain}:{skip.reason}] player={skip.player_id} season={skip.season} "
                f"row_ids=[{ids_text}] stored={skip.stored_value!r} game_sum={skip.game_sum} "
                f"({skip.detail})",
            )

    return "\n".join(lines) + "\n"


def _parse_seasons(raw: list[str] | None) -> tuple[int, ...] | None:
    if not raw:
        return None
    years: list[int] = []
    for item in raw:
        for token in item.split(","):
            stripped = token.strip()
            if stripped:
                years.append(int(stripped))
    return tuple(sorted(set(years))) if years else None


def _execute(conn: Connection, plan: BackfillPlan, backup_dir: Path) -> None:
    if plan.updates:
        backup = write_backup(plan.updates, backup_dir)
        sys.stdout.write(f"backup written: {backup}\n")
    if plan.creations:
        creation_backup = write_creation_backup(plan.creations, backup_dir)
        sys.stdout.write(f"creation backup written: {creation_backup}\n")
    written = apply_updates(conn, plan.updates) if plan.updates else 0
    created = apply_creations(conn, plan.creations) if plan.creations else 0
    conn.commit()
    sys.stdout.write(f"applied {written} update(s), created {created} row(s)\n")


def _run(
    conn: Connection,
    *,
    domains: tuple[Domain, ...],
    seasons: tuple[int, ...] | None,
    sync_innings_pitched: bool,
    allow_pa_regression: bool,
    create_missing: bool,
    apply: bool,
    backup_dir: Path,
    output: Path | None,
) -> int:
    if not apply and conn.dialect.name == "postgresql":
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL statement_timeout = '1800s'"))

    plan = build_plan(
        conn,
        domains=domains,
        seasons=seasons,
        sync_innings_pitched=sync_innings_pitched,
        allow_pa_regression=allow_pa_regression,
        create_missing=create_missing,
    )
    sys.stdout.write(_format_summary(plan))

    if output is not None:
        write_plan_csv(plan, output)
        sys.stdout.write(f"wrote {output}\n")

    if not plan.updates and not plan.creations:
        sys.stdout.write("nothing to update\n")
        return 0
    if not apply:
        sys.stdout.write(f"dry run: no rows written (pass --apply with {GUARD_ENV}=1 to write)\n")
        return 0

    _execute(conn, plan, backup_dir)
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the dry run, or the guarded backfill when ``--apply`` is allowed."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument(
        "--domain",
        choices=("all", "pitching", "batting"),
        default="all",
        help="Which season table(s) to inspect/update.",
    )
    parser.add_argument(
        "--seasons",
        action="append",
        default=None,
        help="Optional season year(s), repeatable or comma-separated (e.g. --seasons 2001,2026).",
    )
    parser.add_argument(
        "--no-sync-innings-pitched",
        action="store_true",
        help="Update only innings_outs without synchronizing innings_pitched.",
    )
    parser.add_argument(
        "--allow-pa-regression",
        action="store_true",
        help="Allow plate_appearances updates even when they would newly trigger unreconciled_pa/unaccounted_pa.",
    )
    parser.add_argument(
        "--create-missing",
        action="store_true",
        help=f"Also plan season rows that are missing entirely. Requires {CREATE_GUARD_ENV}=1 to apply.",
    )
    parser.add_argument("--apply", action="store_true", help=f"Write updates. Requires {GUARD_ENV}=1.")
    parser.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--output", type=Path, default=None, help="Write the planned updates and skip report as CSV.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")

    if args.apply and os.getenv(GUARD_ENV) != "1":
        sys.stdout.write(
            f"refusing to write: --apply requires {GUARD_ENV}=1\n"
            "the dry run is available without it (re-run without --apply)\n",
        )
        return 3
    if args.apply and args.create_missing and os.getenv(CREATE_GUARD_ENV) != "1":
        sys.stdout.write(
            f"refusing to create rows: --create-missing --apply requires {CREATE_GUARD_ENV}=1\n"
            "the dry run is available without it (re-run without --apply)\n",
        )
        return 3

    domains: tuple[Domain, ...] = ("pitching", "batting") if args.domain == "all" else (args.domain,)
    seasons = _parse_seasons(args.seasons)

    engine = create_engine(database_url)
    with engine.connect() as conn:
        return _run(
            conn,
            domains=domains,
            seasons=seasons,
            sync_innings_pitched=not args.no_sync_innings_pitched,
            allow_pa_regression=args.allow_pa_regression,
            create_missing=args.create_missing,
            apply=args.apply,
            backup_dir=args.backup_dir,
            output=args.output,
        )


if __name__ == "__main__":
    raise SystemExit(main())
