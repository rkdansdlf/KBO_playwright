"""Contracts for the single-row pitcher season repair planner."""

from __future__ import annotations

from scripts.maintenance.repair_pitcher_season_single_row import (
    _build_guarded_where,
    _is_downgrade,
    build_column_plan,
)

BASE_ROW = {
    "id": 7,
    "player_id": 77637,
    "season": 2020,
    "league": "REGULAR",
    "level": "KBO1",
    "source": "MANUAL_RECALC",
    "team_code": "KIA",
    "canonical_team_code": "KIA",
    "franchise_id": 5,
    "games": 29,
    "innings_outs": 480,
    "walks_allowed": 60,
    "strikeouts": 135,
}


def _payload(**overrides: object) -> dict[str, object]:
    payload = {
        "player_id": 77637,
        "season": 2020,
        "league": "REGULAR",
        "level": "KBO1",
        "source": "AGGREGATED",
        "team_code": "HT",
        "canonical_team_code": "HT",
        "franchise_id": 99,
        "games": 31,
        "innings_outs": 517,
        "walks_allowed": 64,
        "strikeouts": 149,
    }
    payload.update(overrides)
    return payload


def test_normal_columns_update_while_meta_columns_are_preserved() -> None:
    updates, diff = build_column_plan(BASE_ROW, _payload())
    assert updates == {
        "games": 31,
        "innings_outs": 517,
        "walks_allowed": 64,
        "strikeouts": 149,
    }
    actions = {column: action for column, _stored, _candidate, action in diff}
    assert actions["source"] == "preserve_meta"
    assert actions["team_code"] == "preserve_meta"
    assert actions["canonical_team_code"] == "preserve_meta"
    assert actions["franchise_id"] == "preserve_meta"


def test_source_can_be_updated_only_with_the_opt_in() -> None:
    updates, _ = build_column_plan(BASE_ROW, _payload(), update_source=True)
    assert updates["source"] == "AGGREGATED"
    assert "team_code" not in updates


def test_a_positive_stored_value_is_not_zeroed_by_default() -> None:
    assert _is_downgrade(149, 0)
    assert _is_downgrade(149, None)
    assert not _is_downgrade(0, None)
    assert not _is_downgrade("PROFILE", "AGGREGATED")

    updates, diff = build_column_plan(BASE_ROW, _payload(strikeouts=0))
    assert "strikeouts" not in updates
    assert any(column == "strikeouts" and action == "skip_downgrade" for column, _s, _c, action in diff)

    allowed, _ = build_column_plan(BASE_ROW, _payload(strikeouts=0), allow_downgrade=True)
    assert allowed["strikeouts"] == 0


def test_column_allowlist_limits_the_update() -> None:
    updates, _ = build_column_plan(BASE_ROW, _payload(), only_columns={"games"})
    assert updates == {"games": 31}


def test_guarded_where_uses_the_pk_and_null_safe_pre_image() -> None:
    where, params = _build_guarded_where({"id": 7, "innings_outs": None, "games": 29}, ["games", "innings_outs"])
    assert where == "id = :guard_pk AND games = :guard_col_0 AND innings_outs IS NULL"
    assert params == {"guard_pk": 7, "guard_col_0": 29}
