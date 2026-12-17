"""Tests for the ``kbo_seasons`` merge script.

The rule under test is which row survives, because the script deletes the other
rows from the production table and moves every reference onto the survivor.

The population that makes this non-obvious is 1982-1998. There, three writers
minted ids three ways -- ``year * 100 + code`` (``198200``), ``year * 10``
(``19820``) and a legacy counter (``1``-``99``) -- and each checked for an
existing row before inserting, so the duplicates are the residue of writers that
disagreed about the convention. ``_query_db_season_by_code`` resolves a season
with ``MIN(season_id)``, which in those seasons is the counter row: a row that
holds **no games**, while ``198200`` holds 241-532 of them. A game saved today
therefore lands on the empty id and the season splits across two ids with data
on both sides.

So the survivor is the row that already holds the season, and games come before
everything else:

1. the most ``game`` rows -- games are the data, a label can be copied;
2. then a complete span -- ``LeagueStageResolver`` reads it for stage dates;
3. then the most ``rag_chunks`` rows -- search metadata, cheap to move;
4. then the ``year * 100 + code`` id, then the lowest id -- determinism.

Measured against production the two candidate rules ("games first" and "span
first") never disagree, and no group moves a single ``game`` row. These tests
pin the ordering anyway, because the next writer to mint an id will not
necessarily agree with this one.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from sqlalchemy import create_engine, text

from scripts.maintenance import dedupe_kbo_seasons as dedupe
from scripts.maintenance.dedupe_kbo_seasons import (
    DedupePlan,
    RetiredRow,
    SeasonMerge,
    SeasonRow,
    apply_plan,
    build_plan,
    load_plan,
    load_rows,
    main,
    plan_digest,
    rollback,
    survivor_key,
    write_plan,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.engine import Connection, Engine

    from scripts.maintenance.dedupe_kbo_seasons import ReviewGroup

_NOW = datetime(2026, 12, 16, 3, 0, tzinfo=UTC)

_DDL = (
    (
        "create table kbo_seasons ("
        "season_id integer primary key, "
        "season_year integer not null, "
        "league_type_code integer not null, "
        "league_type_name text, "
        "start_date date, "
        "end_date date)"
    ),
    "create table game (id integer primary key, season_id integer)",
    "create table rag_chunks (id integer primary key, season_id integer)",
)


def _season(
    season_id: int,
    year: int,
    code: int,
    *,
    name: str | None = None,
    start: str | None = None,
    end: str | None = None,
    games: int = 0,
    chunks: int = 0,
) -> SeasonRow:
    return SeasonRow(
        season_id=season_id,
        season_year=year,
        league_type_code=code,
        league_type_name=name,
        start_date=date.fromisoformat(start) if start else None,
        end_date=date.fromisoformat(end) if end else None,
        game_refs=games,
        rag_refs=chunks,
    )


class _Store:
    """A SQLite stand-in for the three tables the merge touches."""

    def __init__(self, path: Path) -> None:
        self.url = f"sqlite:///{path}"
        self.engine: Engine = create_engine(self.url)
        with self.engine.begin() as connection:
            for statement in _DDL:
                connection.execute(text(statement))

    def connect(self) -> Connection:
        return self.engine.connect()

    def add_season(
        self,
        season_id: int,
        year: int,
        code: int,
        *,
        name: str | None = None,
        start: str | None = None,
        end: str | None = None,
    ) -> None:
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "insert into kbo_seasons "
                    "(season_id, season_year, league_type_code, league_type_name, start_date, end_date) "
                    "values (:season_id, :year, :code, :name, :start, :end)",
                ),
                {"season_id": season_id, "year": year, "code": code, "name": name, "start": start, "end": end},
            )

    def add_games(self, season_id: int, count: int) -> None:
        with self.engine.begin() as connection:
            for _ in range(count):
                connection.execute(text("insert into game (season_id) values (:season_id)"), {"season_id": season_id})

    def add_chunks(self, season_id: int, count: int) -> None:
        with self.engine.begin() as connection:
            for _ in range(count):
                connection.execute(
                    text("insert into rag_chunks (season_id) values (:season_id)"),
                    {"season_id": season_id},
                )

    def _counter(self, table: str) -> dict[int, int]:
        with self.engine.connect() as connection:
            rows = connection.execute(
                text(f"select season_id, count(*) from {table} where season_id is not null group by season_id"),
            ).all()
        return {int(season_id): int(count) for season_id, count in rows}

    def games(self) -> dict[int, int]:
        return self._counter("game")

    def chunks(self) -> dict[int, int]:
        return self._counter("rag_chunks")

    def season_ids(self) -> list[int]:
        with self.engine.connect() as connection:
            return [int(row[0]) for row in connection.execute(text("select season_id from kbo_seasons order by 1"))]

    def season_row(self, season_id: int) -> tuple[Any, Any, Any]:
        with self.engine.connect() as connection:
            row = connection.execute(
                text(
                    "select league_type_name, start_date, end_date from kbo_seasons where season_id = :season_id",
                ),
                {"season_id": season_id},
            ).one()
        return row[0], row[1], row[2]

    def total_games(self) -> int:
        with self.engine.connect() as connection:
            return int(connection.execute(text("select count(*) from game")).scalar_one())


@pytest.fixture()
def store(tmp_path: Path) -> _Store:
    return _Store(tmp_path / "seasons.db")


def _plan(rows: Sequence[SeasonRow], **kwargs: Any) -> DedupePlan:
    return build_plan(rows, now=_NOW, git_commit="test-sha", **kwargs)


def _single(plan: DedupePlan) -> SeasonMerge:
    assert len(plan.merges) == 1, plan.to_dict()["merges"]
    return plan.merges[0]


def _review(plan: DedupePlan) -> ReviewGroup:
    assert not plan.merges, plan.to_dict()["merges"]
    assert len(plan.review) == 1, plan.to_dict()["review"]
    return plan.review[0]


def _read_plan(store: _Store, **kwargs: Any) -> DedupePlan:
    """Build a plan on a connection of its own: reading autobegins a transaction."""
    connection = store.connect()
    try:
        return build_plan(load_rows(connection), now=_NOW, git_commit="test-sha", **kwargs)
    finally:
        connection.close()


def _apply(store: _Store, plan: DedupePlan, tmp_path: Path) -> dict[str, Any]:
    connection = store.connect()
    try:
        with connection.begin():
            return apply_plan(connection, plan, archive_dir=tmp_path / "backups", now=_NOW)
    finally:
        connection.close()


def _rollback(store: _Store, snapshot: Path) -> dict[str, Any]:
    connection = store.connect()
    try:
        with connection.begin():
            return rollback(connection, snapshot)
    finally:
        connection.close()


class TestSurvivorRule:
    """Games first, then the span, then chunks, then convention, then id."""

    def test_the_row_that_holds_the_games_survives(self) -> None:
        """1982: the counter row ``1`` is empty, ``198200`` holds 241 games."""
        plan = _plan([_season(1, 1982, 0, games=0), _season(198200, 1982, 0, games=241)])

        merge = _single(plan)
        assert merge.canonical == 198200
        assert [row.season_id for row in merge.retired] == [1]
        assert merge.reassign_game == 0, "the survivor already holds every game"

    def test_games_outrank_a_span(self) -> None:
        """A span is a label that can be copied; 300 game rows cannot be moved for free."""
        rows = [
            _season(20250, 2025, 0, start="2025-03-22", end="2025-10-31", games=0),
            _season(259, 2025, 0, games=300),
        ]

        merge = _single(_plan(rows))
        assert merge.canonical == 259
        assert merge.inherited == {"start_date": "2025-03-22", "end_date": "2025-10-31"}

    def test_a_complete_span_breaks_a_tie(self) -> None:
        rows = [
            _season(202500, 2025, 0),
            _season(20250, 2025, 0, start="2025-03-22", end="2025-10-31"),
        ]

        assert _single(_plan(rows)).canonical == 20250

    def test_a_half_span_is_not_a_span(self) -> None:
        """``LeagueStageResolver`` needs both ends; one end says nothing."""
        rows = [_season(202500, 2025, 0), _season(20250, 2025, 0, start="2025-03-22")]

        assert _single(_plan(rows)).canonical == 202500

    def test_chunks_break_a_tie_after_the_span(self) -> None:
        rows = [_season(202500, 2025, 0), _season(20250, 2025, 0, chunks=40)]

        assert _single(_plan(rows)).canonical == 20250

    def test_the_convention_id_breaks_a_tie(self) -> None:
        """Neither row holds anything, so keep the id the current writers create."""
        rows = [_season(20250, 2025, 0), _season(202500, 2025, 0)]

        assert _single(_plan(rows)).canonical == 202500

    def test_the_lowest_id_breaks_the_last_tie(self) -> None:
        rows = [_season(20250, 2025, 0), _season(259, 2025, 0)]

        assert _single(_plan(rows)).canonical == 259

    def test_a_two_digit_id_survives_when_it_holds_the_games(self) -> None:
        """99 counter rows exist; a small number is not evidence of an empty row."""
        rows = [_season(198200, 1982, 0), _season(7, 1982, 0, games=300)]

        assert _single(_plan(rows)).canonical == 7

    def test_the_rule_is_a_total_order(self) -> None:
        """Two rows that differ in nothing but id still get a deterministic answer."""
        rows = [_season(500, 2025, 0), _season(400, 2025, 0)]

        assert survivor_key(rows[1]) > survivor_key(rows[0])

    def test_a_group_of_one_is_not_a_merge(self) -> None:
        plan = _plan([_season(202500, 2025, 0, games=100)])

        assert plan.merges == ()
        assert plan.review == ()
        assert plan.retired_rows == 0

    def test_every_row_but_the_survivor_is_retired(self) -> None:
        rows = [
            _season(202500, 2025, 0, games=100),
            _season(20250, 2025, 0, chunks=3),
            _season(259, 2025, 0, chunks=1),
        ]

        merge = _single(_plan(rows))
        assert [row.season_id for row in merge.retired] == [259, 20250]
        assert merge.reassign_rag == 4


class TestReviewGroups:
    """Some groups need a person, and the script says so instead of guessing."""

    def test_two_different_spans_go_to_review(self) -> None:
        rows = [
            _season(202600, 2026, 0, start="2026-03-22", end="2026-10-05"),
            _season(2026, 2026, 0, start="2026-03-22", end="2026-10-12"),
        ]

        review = _review(_plan(rows))
        assert review.reason == "two complete spans disagree"
        assert {row["season_id"] for row in review.rows} == {2026, 202600}

    def test_identical_spans_are_not_a_conflict(self) -> None:
        rows = [
            _season(202600, 2026, 0, start="2026-03-22", end="2026-10-12", games=700),
            _season(2026, 2026, 0, start="2026-03-22", end="2026-10-12"),
        ]

        assert _single(_plan(rows)).canonical == 202600

    def test_a_differing_name_is_merged_with_a_note(self) -> None:
        """``(2024, 9)`` carries two names; no reference points at the retired one."""
        rows = [
            _season(202490, 2024, 9, name="포스트시즌", games=0),
            _season(202491, 2024, 9, name="Postseason", games=12),
        ]

        merge = _single(_plan(rows))
        assert merge.canonical == 202491
        assert merge.notes == ("retires a row whose league_type_name='포스트시즌'; keeping 'Postseason'",)

    def test_an_unnameable_inheritance_goes_to_review(self) -> None:
        """Two retired rows disagree and the survivor is blank: pick neither."""
        rows = [
            _season(900, 2025, 0, name=None, games=10),
            _season(901, 2025, 0, name="정규시즌"),
            _season(902, 2025, 0, name="Regular Season"),
        ]

        review = _review(_plan(rows))
        assert review.reason.startswith("cannot inherit league_type_name")
        assert review.rows[0]["season_id"] == 900

    def test_a_reviewed_group_is_not_retired(self) -> None:
        rows = [
            _season(202600, 2026, 0, start="2026-03-22", end="2026-10-05", games=700),
            _season(2026, 2026, 0, start="2026-03-22", end="2026-10-12", games=10),
        ]

        plan = _plan(rows)
        assert plan.merges == ()
        assert plan.retired_rows == 0


class TestScope:
    """``--year`` must not silently touch the seasons nobody looked at."""

    def test_scope_limits_the_plan(self) -> None:
        rows = [
            _season(202500, 2025, 0, games=10),
            _season(20250, 2025, 0),
            _season(202400, 2024, 0, games=10),
            _season(20240, 2024, 0),
        ]

        plan = _plan(rows, years=[2025])
        assert [merge.season_year for merge in plan.merges] == [2025]
        assert plan.scope_years == (2025,)

    def test_repeated_years_collapse(self) -> None:
        assert _plan([_season(202500, 2025, 0), _season(20250, 2025, 0)], years=[2025, 2025]).scope_years == (2025,)


class TestPlanDigest:
    """The plan that was reviewed is the plan that gets applied."""

    def test_the_digest_covers_only_the_identity_moves(self) -> None:
        """Counts are evidence, not decisions; the apply step re-reads them anyway."""
        first = SeasonMerge(
            season_year=2025,
            league_type_code=0,
            canonical=202500,
            retired=(RetiredRow(season_id=20250, game_refs=0, rag_refs=0),),
        )
        second = SeasonMerge(
            season_year=2025,
            league_type_code=0,
            canonical=202500,
            retired=(RetiredRow(season_id=20250, game_refs=99, rag_refs=99),),
        )

        assert plan_digest([first]) == plan_digest([second])

    def test_the_digest_changes_when_a_retirement_changes(self) -> None:
        first = SeasonMerge(
            season_year=2025,
            league_type_code=0,
            canonical=202500,
            retired=(RetiredRow(season_id=20250, game_refs=0, rag_refs=0),),
        )
        second = SeasonMerge(
            season_year=2025,
            league_type_code=0,
            canonical=202500,
            retired=(RetiredRow(season_id=259, game_refs=0, rag_refs=0),),
        )

        assert plan_digest([first]) != plan_digest([second])

    def test_a_plan_round_trips_through_a_file(self, tmp_path: Path) -> None:
        plan = _plan([_season(202500, 2025, 0, games=10), _season(20250, 2025, 0, chunks=2)])
        path = write_plan(plan, tmp_path / "plan.json")

        loaded = load_plan(path)
        assert loaded.plan_sha256 == plan.plan_sha256
        assert loaded.merges == plan.merges

    def test_an_edited_plan_is_refused(self, tmp_path: Path) -> None:
        plan = _plan([_season(202500, 2025, 0, games=10), _season(20250, 2025, 0, chunks=2)])
        path = write_plan(plan, tmp_path / "plan.json")
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["merges"][0]["canonical"] = 20250
        path.write_text(json.dumps(payload), encoding="utf-8")

        with pytest.raises(ValueError, match="digest mismatch"):
            load_plan(path)

    def test_an_unreadable_plan_is_refused(self, tmp_path: Path) -> None:
        path = tmp_path / "plan.json"
        path.write_text("{not json", encoding="utf-8")

        with pytest.raises(ValueError, match="invalid JSON"):
            load_plan(path)

    def test_the_same_rows_produce_the_same_digest_on_another_day(self) -> None:
        rows = [_season(202500, 2025, 0, games=10), _season(20250, 2025, 0, chunks=2)]

        first = build_plan(rows, now=_NOW)
        second = build_plan(rows, now=datetime(2027, 1, 1, tzinfo=UTC))

        assert first.plan_sha256 == second.plan_sha256
        assert first.generated_at_utc != second.generated_at_utc


class TestReferenceTables:
    """The set of tables that can hold a season id is a contract, not a comment."""

    def test_only_the_live_reference_tables_are_moved(self) -> None:
        assert set(dedupe._REF_ROWS_SQL) == set(dedupe.REFERENCE_TABLES) == {"game", "rag_chunks"}

    def test_the_inactive_backup_table_is_left_alone(self) -> None:
        """``rag_chunks_bak_20261021`` is a snapshot; rewriting it would backdate the repair."""
        assert "rag_chunks_bak_20261021" not in dedupe.REFERENCE_TABLES


class TestApply:
    """The merge itself, against a real database."""

    def _store_with_duplicates(self, store: _Store) -> None:
        store.add_season(202500, 2025, 0, name="정규시즌")
        store.add_season(20250, 2025, 0, name="정규시즌", start="2025-03-22", end="2025-10-31")
        store.add_games(202500, 3)
        store.add_chunks(20250, 4)

    def test_apply_moves_the_chunks_and_deletes_the_extra_row(self, store: _Store, tmp_path: Path) -> None:
        self._store_with_duplicates(store)
        plan = _read_plan(store)

        report = _apply(store, plan, tmp_path)

        assert report["status"] == "MERGED"
        assert report["retired"] == 1
        assert report["reassign_rag"] == 4
        assert report["reassign_game"] == 0
        assert store.season_ids() == [202500]
        assert store.chunks() == {202500: 4}
        assert store.games() == {202500: 3}

    def test_apply_keeps_every_game_row(self, store: _Store, tmp_path: Path) -> None:
        self._store_with_duplicates(store)
        before = store.total_games()
        plan = _read_plan(store)

        _apply(store, plan, tmp_path)

        assert store.total_games() == before

    def test_apply_copies_the_span_the_survivor_lacked(self, store: _Store, tmp_path: Path) -> None:
        store.add_season(202500, 2025, 0, name="정규시즌")
        store.add_season(20250, 2025, 0, name="정규시즌", start="2025-03-22", end="2025-10-31")
        store.add_games(202500, 3)
        plan = _read_plan(store)

        report = _apply(store, plan, tmp_path)

        assert report["filled"] == {"start_date": 1, "end_date": 1}
        name, start, end = store.season_row(202500)
        assert name == "정규시즌"
        assert str(start) == "2025-03-22"
        assert str(end) == "2025-10-31"

    def test_the_snapshot_is_written_before_the_delete(self, store: _Store, tmp_path: Path) -> None:
        self._store_with_duplicates(store)
        plan = _read_plan(store)

        report = _apply(store, plan, tmp_path)

        snapshot = json.loads(Path(report["snapshot"]).read_text(encoding="utf-8"))
        assert snapshot["plan_sha256"] == plan.plan_sha256
        assert {row["season_id"] for row in snapshot["seasons"]} == {202500, 20250}
        assert snapshot["references"]["rag_chunks"] == [[1, 20250], [2, 20250], [3, 20250], [4, 20250]]

    def test_a_second_apply_is_refused_as_stale(self, store: _Store, tmp_path: Path) -> None:
        self._store_with_duplicates(store)
        plan = _read_plan(store)
        _apply(store, plan, tmp_path)

        with pytest.raises(ValueError, match="already gone"):
            _apply(store, plan, tmp_path)

    def test_a_changed_reference_count_is_refused(self, store: _Store, tmp_path: Path) -> None:
        self._store_with_duplicates(store)
        plan = _read_plan(store)
        store.add_chunks(20250, 1)

        with pytest.raises(ValueError, match="re-plan"):
            _apply(store, plan, tmp_path)

        assert sorted(store.season_ids()) == [20250, 202500]

    def test_a_missing_survivor_is_refused(self, store: _Store, tmp_path: Path) -> None:
        self._store_with_duplicates(store)
        plan = _read_plan(store)
        with store.engine.begin() as other:
            other.execute(text("delete from kbo_seasons where season_id = 202500"))

        with pytest.raises(ValueError, match="canonical season 202500 is not in kbo_seasons"):
            _apply(store, plan, tmp_path)

    def test_a_plan_that_retires_its_own_survivor_is_refused(self, store: _Store, tmp_path: Path) -> None:
        self._store_with_duplicates(store)
        merge = SeasonMerge(
            season_year=2025,
            league_type_code=0,
            canonical=202500,
            retired=(RetiredRow(season_id=202500, game_refs=3, rag_refs=0),),
        )
        plan = DedupePlan(
            generated_at_utc=_NOW.isoformat(),
            git_commit="test-sha",
            scope_years=None,
            merges=(merge,),
            review=(),
            plan_sha256=plan_digest([merge]),
        )

        with pytest.raises(ValueError, match="plan retires a survivor"):
            _apply(store, plan, tmp_path)

    def test_a_group_that_is_already_gone_is_not_an_error(self, store: _Store, tmp_path: Path) -> None:
        report = _apply(store, build_plan([], now=_NOW), tmp_path)

        assert report["status"] == "NOTHING_TO_DO"

    def test_the_merge_leaves_one_row_per_group(self, store: _Store, tmp_path: Path) -> None:
        store.add_season(202500, 2025, 0)
        store.add_season(20250, 2025, 0)
        store.add_season(259, 2025, 0)
        plan = _read_plan(store)

        _apply(store, plan, tmp_path)

        with store.engine.connect() as check:
            groups = check.execute(
                text(
                    "select season_year, league_type_code, count(*) from kbo_seasons "
                    "group by season_year, league_type_code having count(*) > 1",
                ),
            ).all()
        assert groups == []


class TestRollback:
    """The undo has to put the rows and the references back where they were."""

    def test_the_snapshot_restores_the_retired_row_and_its_chunks(self, store: _Store, tmp_path: Path) -> None:
        store.add_season(202500, 2025, 0, name="정규시즌")
        store.add_season(20250, 2025, 0, name="정규시즌", start="2025-03-22", end="2025-10-31")
        store.add_games(202500, 3)
        store.add_chunks(20250, 4)
        report = _apply(store, _read_plan(store), tmp_path)

        restored = _rollback(store, Path(report["snapshot"]))

        assert restored["restored_seasons"] == 1
        assert restored["restored_refs"] == 4
        assert sorted(store.season_ids()) == [20250, 202500]
        assert store.chunks() == {20250: 4}
        assert store.games() == {202500: 3}
        _, start, end = store.season_row(20250)
        assert str(start) == "2025-03-22"
        assert str(end) == "2025-10-31"

    def test_the_rollback_clears_the_span_it_copied_onto_the_survivor(
        self,
        store: _Store,
        tmp_path: Path,
    ) -> None:
        store.add_season(202500, 2025, 0)
        store.add_season(20250, 2025, 0, start="2025-03-22", end="2025-10-31")
        store.add_games(202500, 3)
        report = _apply(store, _read_plan(store), tmp_path)
        assert store.season_row(202500)[1] is not None

        _rollback(store, Path(report["snapshot"]))

        assert store.season_row(202500)[1] is None
        assert store.season_row(202500)[2] is None

    def test_rollback_refuses_to_overwrite_a_different_season(self, store: _Store, tmp_path: Path) -> None:
        store.add_season(202500, 2025, 0)
        store.add_season(20250, 2025, 0)
        report = _apply(store, _read_plan(store), tmp_path)
        with store.engine.begin() as other:
            other.execute(
                text(
                    "insert into kbo_seasons (season_id, season_year, league_type_code) values (20250, 2024, 0)",
                ),
            )

        with pytest.raises(ValueError, match="another year/code"):
            _rollback(store, Path(report["snapshot"]))

    def test_an_unreadable_snapshot_is_refused(self, store: _Store, tmp_path: Path) -> None:
        path = tmp_path / "snapshot.json"
        path.write_text("[]", encoding="utf-8")

        with pytest.raises(ValueError, match="not a dedupe snapshot"):
            _rollback(store, path)

    def test_a_snapshot_missing_its_references_is_refused(self, store: _Store, tmp_path: Path) -> None:
        path = tmp_path / "snapshot.json"
        path.write_text(json.dumps({"seasons": []}), encoding="utf-8")

        with pytest.raises(ValueError, match="not a dedupe snapshot"):
            _rollback(store, path)


class TestCommandLine:
    """The guards are the only thing between a dry run and a production write."""

    def _store_with_duplicates(self, store: _Store) -> None:
        store.add_season(202500, 2025, 0)
        store.add_season(20250, 2025, 0, start="2025-03-22", end="2025-10-31")
        store.add_games(202500, 3)
        store.add_chunks(20250, 2)

    def test_a_dry_run_writes_a_plan_and_no_rows(self, store: _Store, tmp_path: Path) -> None:
        self._store_with_duplicates(store)
        plan_path = tmp_path / "plan.json"

        code = main(["--db-url", store.url, "--plan-out", str(plan_path)])

        assert code == 0
        assert plan_path.is_file()
        assert sorted(store.season_ids()) == [20250, 202500]
        assert store.chunks() == {20250: 2}

    def test_apply_without_the_env_gate_writes_nothing(
        self, store: _Store, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._store_with_duplicates(store)
        monkeypatch.delenv(dedupe.ENV_GATE, raising=False)
        plan_path = tmp_path / "plan.json"
        main(["--db-url", store.url, "--plan-out", str(plan_path)])

        code = main(["--db-url", store.url, "--apply", "--plan", str(plan_path)])

        assert code == dedupe.EXIT_DENIED
        assert sorted(store.season_ids()) == [20250, 202500]

    def test_apply_without_a_plan_is_invalid(self, store: _Store, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(dedupe.ENV_GATE, "1")

        assert main(["--db-url", store.url, "--apply"]) == dedupe.EXIT_INVALID

    def test_rollback_needs_apply(self, store: _Store, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(dedupe.ENV_GATE, "1")
        snapshot = tmp_path / "snapshot.json"
        snapshot.write_text("{}", encoding="utf-8")

        assert main(["--db-url", store.url, "--rollback", str(snapshot)]) == dedupe.EXIT_INVALID

    def test_plan_and_rollback_are_exclusive(
        self, store: _Store, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(dedupe.ENV_GATE, "1")

        code = main(
            [
                "--db-url",
                store.url,
                "--apply",
                "--plan",
                str(tmp_path / "a.json"),
                "--rollback",
                str(tmp_path / "b.json"),
            ],
        )

        assert code == dedupe.EXIT_INVALID

    def test_a_reviewed_plan_applies_end_to_end(
        self,
        store: _Store,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        self._store_with_duplicates(store)
        plan_path = tmp_path / "plan.json"
        main(["--db-url", store.url, "--plan-out", str(plan_path)])
        capsys.readouterr()
        monkeypatch.setenv(dedupe.ENV_GATE, "1")

        code = main(["--db-url", store.url, "--apply", "--plan", str(plan_path), "--json"])

        assert code == 0
        report = json.loads(capsys.readouterr().out)
        assert report["status"] == "MERGED"
        assert report["retired"] == 1
        assert report["reassign_rag"] == 2
        assert store.season_ids() == [202500]
        assert store.chunks() == {202500: 2}

    def test_a_dry_run_reports_the_review_groups(
        self,
        store: _Store,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        store.add_season(202600, 2026, 0, start="2026-03-22", end="2026-10-05")
        store.add_season(2026, 2026, 0, start="2026-03-22", end="2026-10-12")

        code = main(["--db-url", store.url, "--plan-out", str(tmp_path / "plan.json"), "--json"])

        assert code == 0
        summary = json.loads(capsys.readouterr().out)
        assert summary["groups"] == 0
        assert summary["review_groups"] == 1
        assert summary["review"][0]["reason"] == "two complete spans disagree"

    def test_the_dry_run_prints_the_next_command(
        self, store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        self._store_with_duplicates(store)

        main(["--db-url", store.url, "--plan-out", str(tmp_path / "plan.json")])

        out = capsys.readouterr().out
        assert "status=DRY_RUN" in out
        assert "KBO_ALLOW_SEASON_DEDUPE=1" in out
