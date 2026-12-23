"""Contracts for the batting chunk formatting helpers."""

from __future__ import annotations

from types import SimpleNamespace

from src.cli.rag.build_rag_chunk_formatting import _derive_batting_metrics


def _row(**overrides: object) -> SimpleNamespace:
    base = {
        "plate_appearances": 0,
        "at_bats": 0,
        "avg": None,
        "obp": None,
        "slg": None,
        "ops": None,
        "extra_stats": None,
        "hits": None,
        "doubles": None,
        "triples": None,
        "home_runs": None,
        "walks": None,
        "intentional_walks": None,
        "hbp": None,
        "sacrifice_flies": None,
        "sacrifice_hits": None,
        "strikeouts": None,
        "stolen_bases": None,
        "caught_stealing": None,
        "gdp": None,
        "iso": None,
        "babip": None,
    }
    base.update(overrides)
    return SimpleNamespace(**base)


def test_xr_is_kept_when_pa_and_ab_are_zero_but_events_exist() -> None:
    metrics = _derive_batting_metrics(_row(hits=1, walks=1))
    assert metrics["xr"] is not None
    assert metrics["xr"] > 0


def test_xr_is_absent_when_no_event_input_exists() -> None:
    assert _derive_batting_metrics(_row())["xr"] is None


def test_xr_still_comes_from_the_ratio_path_with_plate_appearances() -> None:
    metrics = _derive_batting_metrics(_row(plate_appearances=10, at_bats=10, hits=3, walks=1))
    assert metrics["xr"] is not None
