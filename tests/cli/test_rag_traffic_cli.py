"""The traffic CLI must read real rows and keep unknown out of the prose bucket."""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import src.cli.rag.traffic as module
from src.models.rag_query_event import (
    RAG_QUERY_OUTCOME_DOCUMENT_PROSE,
    RAG_QUERY_OUTCOME_DOCUMENT_TABLE_ROWS,
    RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED,
    RAG_QUERY_OUTCOME_UNKNOWN,
    RagQueryEvent,
)
from src.cli.rag.traffic import collect_traffic, main, summarise_latency, wilson_interval


@pytest.fixture
def factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    RagQueryEvent.__table__.create(engine)
    return sessionmaker(bind=engine)


@pytest.fixture
def patch_session(monkeypatch: pytest.MonkeyPatch, factory: sessionmaker[Session]) -> sessionmaker[Session]:
    @contextmanager
    def fake_session() -> Iterator[Session]:
        with factory() as session:
            yield session

    monkeypatch.setattr(module, "get_db_session", fake_session)
    return factory


def _seed(factory: sessionmaker[Session], outcomes: list[str]) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    with factory() as session:
        for index, outcome in enumerate(outcomes):
            session.add(
                RagQueryEvent(
                    created_at=now,
                    query_hash=f"{outcome}-{index}",
                    query_chars=10,
                    route="DOCUMENT",
                    outcome=outcome,
                    result_count=1,
                )
            )
        session.commit()


def test_json_report_keeps_unknown_separate(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    _seed(
        patch_session,
        [RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED] * 9 + [RAG_QUERY_OUTCOME_DOCUMENT_PROSE, RAG_QUERY_OUTCOME_UNKNOWN],
    )
    assert main(["--json", "--min-events", "1"]) == 0
    report = json.loads(capsys.readouterr().out)

    assert report["basis"] == "served_chunks"
    assert report["total"] == 11
    assert report["unknown"] == 1
    assert report["classified"] == 10
    assert report["shares"]["unknown_share"] == round(1 / 11, 4)
    assert report["shares"]["prose_share_of_classified"] == 0.1
    assert report["shares"]["sql_answerable_share"] == 0.9
    assert report["verdict"] == "sql_expansion_warranted"
    assert report["measurement_versions"] == []
    assert report["unstamped"] == 11


def test_too_few_events_is_undetermined(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    _seed(patch_session, [RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED])
    assert main(["--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["verdict"] == "undetermined"
    assert "min-events" in report["undetermined_reason"]


def test_high_unknown_share_overrides_the_verdict(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    _seed(patch_session, [RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED, RAG_QUERY_OUTCOME_UNKNOWN] * 2)
    assert main(["--json", "--min-events", "1"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["shares"]["unknown_share"] == 0.5
    assert report["verdict"] == "undetermined"


def test_table_rows_count_as_sql_answerable(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    _seed(
        patch_session,
        [
            RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED,
            RAG_QUERY_OUTCOME_DOCUMENT_TABLE_ROWS,
            RAG_QUERY_OUTCOME_DOCUMENT_PROSE,
        ],
    )
    assert main(["--json", "--min-events", "1"]) == 0
    report = json.loads(capsys.readouterr().out)
    share = report["shares"]
    assert share["structured_answered_share"] == round(1 / 3, 4)
    assert share["document_table_rows_share"] == round(1 / 3, 4)
    assert share["sql_answerable_share"] == round(2 / 3, 4)


def test_mixed_measurement_versions_are_reported_not_merged(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    with patch_session() as session:
        for index, version in enumerate(("version-a", "version-b", "version-a")):
            session.add(
                RagQueryEvent(
                    created_at=now,
                    query_hash=f"q-{index}",
                    query_chars=10,
                    route="DOCUMENT",
                    outcome=RAG_QUERY_OUTCOME_DOCUMENT_PROSE,
                    measurement_version=version,
                )
            )
        session.commit()

    assert main(["--json", "--min-events", "1"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["measurement_versions"] == ["version-a", "version-b"]
    assert report["unstamped"] == 0

    assert main(["--min-events", "1"]) == 0
    text = capsys.readouterr().out
    assert "several system versions are mixed" in text


def test_text_report_states_the_measurement_limits(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    _seed(patch_session, [RAG_QUERY_OUTCOME_DOCUMENT_PROSE])
    assert main(["--min-events", "1"]) == 0
    text = capsys.readouterr().out
    assert "basis=served_chunks" in text
    assert "never counted as prose" in text
    assert "proxy for SQL-answerability" in text


def test_wilson_interval_bounds_and_validation() -> None:
    assert wilson_interval(0, 0) is None

    at_10_of_100 = wilson_interval(10, 100)
    assert at_10_of_100 is not None
    assert 0.05 < float(at_10_of_100["low"]) < 0.06
    assert 0.17 < float(at_10_of_100["high"]) < 0.18
    assert at_10_of_100["n"] == 100

    at_zero = wilson_interval(0, 100)
    assert at_zero is not None
    assert at_zero["low"] == 0.0
    assert float(at_zero["high"]) > 0.03

    at_all = wilson_interval(100, 100)
    assert at_all is not None
    assert at_all["high"] == 1.0
    assert float(at_all["low"]) < 0.97

    with pytest.raises(ValueError, match="invalid binomial counts"):
        wilson_interval(5, 4)
    with pytest.raises(ValueError, match="invalid binomial counts"):
        wilson_interval(-1, 10)


def test_100_events_with_10pct_prose_flags_wilson_band_crossing(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    """100 events at 10% prose still has a 95% Wilson upper bound above 15%."""
    _seed(
        patch_session,
        [RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED] * 90 + [RAG_QUERY_OUTCOME_DOCUMENT_PROSE] * 10,
    )
    assert main(["--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["verdict"] == "sql_expansion_warranted"
    ci = report["confidence_intervals"]
    assert ci["method"] == "wilson"
    assert ci["level"] == 0.95
    assert ci["prose_share_of_classified"]["high"] > 0.15
    assert ci["prose_ci_crosses_verdict_band"] is True
    assert report["unknown_sensitivity"]["verdict_changes"] is False

    assert main([]) == 0
    text = capsys.readouterr().out
    assert "prose_share_95ci (wilson, n=100):" in text
    assert "95% Wilson CI spans multiple verdict bands" in text


def test_unknown_sensitivity_flags_verdict_flip_when_unknown_can_cross_band(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    """8% unknown is below the 10% tolerance, yet reassigning it flips <=15% to 18%."""
    _seed(
        patch_session,
        [RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED] * 82
        + [RAG_QUERY_OUTCOME_DOCUMENT_PROSE] * 10
        + [RAG_QUERY_OUTCOME_UNKNOWN] * 8,
    )
    assert main(["--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    sensitivity = report["unknown_sensitivity"]
    assert sensitivity["prose_share_min"] == 0.1
    assert sensitivity["prose_share_max"] == 0.18
    assert sensitivity["verdict_if_unknown_non_prose"] == "sql_expansion_warranted"
    assert sensitivity["verdict_if_unknown_prose"] == "decompose_by_source_table"
    assert sensitivity["verdict_changes"] is True

    assert main([]) == 0
    text = capsys.readouterr().out
    assert "unknown_sensitivity (prose_share bounds): [0.1, 0.18]" in text
    assert "reassigning unknown rows can flip the verdict" in text


def test_large_unambiguous_sample_keeps_wilson_ci_within_one_band(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    _seed(
        patch_session,
        [RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED] * 295 + [RAG_QUERY_OUTCOME_DOCUMENT_PROSE] * 5,
    )
    assert main(["--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["confidence_intervals"]["prose_share_of_classified"]["high"] <= 0.15
    assert report["confidence_intervals"]["prose_ci_crosses_verdict_band"] is False
    assert report["unknown_sensitivity"]["verdict_changes"] is False


# --- latency attribution ----------------------------------------------------
#
# `latency_ms` says how long retrieval took. These contracts pin that the report
# answers *which leg* dominated, that an unmeasured remainder is reported rather
# than distributed, and that a leg measured on only some rows keeps its own
# denominator.


def _seed_latency(factory: sessionmaker[Session], rows: list[tuple[float | None, object]]) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    with factory() as session:
        for index, (latency_ms, breakdown) in enumerate(rows):
            session.add(
                RagQueryEvent(
                    created_at=now,
                    query_hash=f"latency-{index}",
                    query_chars=10,
                    route="DOCUMENT",
                    outcome=RAG_QUERY_OUTCOME_DOCUMENT_PROSE,
                    result_count=1,
                    latency_ms=latency_ms,
                    latency_breakdown=breakdown,
                )
            )
        session.commit()


def test_nothing_timed_is_none_not_zero() -> None:
    """No timed rows is ``None``; a fabricated 0.0 would claim sub-millisecond work."""
    assert summarise_latency([]) is None
    assert summarise_latency([(None, None), (None, {})]) is None


def test_a_total_without_legs_reports_no_dominant_leg() -> None:
    summary = summarise_latency([(12.5, None), (7.5, {})])
    assert summary is not None
    assert summary.total == {"p50": 7.5, "p95": 12.5, "max": 12.5}
    assert summary.legs == {}
    assert summary.dominant_leg is None
    assert summary.residual is None
    assert summary.with_breakdown == 0


def test_the_dominant_leg_is_the_one_that_consumed_the_most_milliseconds() -> None:
    summary = summarise_latency([(1000.0, {"embedding": 800.0, "vector": 100.0})])
    assert summary is not None
    assert summary.dominant_leg == "embedding"
    assert summary.total == {"p50": 1000.0, "p95": 1000.0, "max": 1000.0}
    # Ordering is by absolute time, which is how "what dominated 131 seconds" is
    # asked; a share-of-its-own-row ordering would rank a small leg first when
    # its rows happened to be fast.
    assert list(summary.legs) == ["embedding", "vector"]
    assert summary.legs["embedding"]["share_of_row_total"] == 0.8
    assert summary.residual == {"p50": 100.0, "p95": 100.0, "max": 100.0}


def test_a_leg_measured_on_fewer_rows_keeps_its_own_denominator() -> None:
    """A hybrid-only leg must not be diluted by the structured answers beside it."""
    summary = summarise_latency(
        [
            (1000.0, {"embedding": 800.0, "fusion": 100.0}),
            (100.0, {"embedding": 50.0}),
            (20.0, None),
        ]
    )
    assert summary is not None
    assert summary.with_breakdown == 2
    assert summary.legs["embedding"]["n"] == 2
    assert summary.legs["fusion"]["n"] == 1
    # The share is measured against the rows that reported the leg: the mean of
    # 800 and 50 over the mean of their own totals (1000 and 100), not over the
    # window's largest total. Dividing by 1000 would report 0.425 for the same
    # 850ms of embedding work.
    assert summary.legs["embedding"]["share_of_row_total"] == 0.7727
    assert summary.legs["fusion"]["share_of_row_total"] == 0.1
    assert summary.residual is not None
    # 1000-(800+100)=100 and 100-50=50; the row without a breakdown is not one.
    assert summary.residual["max"] == 100.0


def test_stored_values_that_are_not_numbers_are_ignored() -> None:
    """A corrupted or hand-edited JSON cell must not become a fabricated 0.0ms."""
    summary = summarise_latency(
        [
            (
                10.0,
                {
                    "embedding": "8",
                    "fusion": 5.0,
                    "vector": True,
                    "bm25": None,
                    "reranker": float("nan"),
                    "router": float("inf"),
                },
            )
        ]
    )
    assert summary is not None
    assert set(summary.legs) == {"fusion"}
    assert summary.residual == {"p50": 5.0, "p95": 5.0, "max": 5.0}


def test_a_non_mapping_breakdown_is_not_an_error() -> None:
    summary = summarise_latency([(10.0, "[1, 2]")])
    assert summary is not None
    assert summary.legs == {}
    assert summary.with_breakdown == 0


def test_the_json_report_exposes_where_the_time_went(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    _seed_latency(
        patch_session,
        [
            (1000.0, {"embedding": 800.0, "vector": 100.0}),
            (2000.0, {"embedding": 1500.0, "fusion": 300.0}),
            (50.0, None),
        ],
    )
    assert main(["--json", "--min-events", "1"]) == 0
    report = json.loads(capsys.readouterr().out)
    latency = report["latency"]

    assert latency["samples"] == 3
    assert latency["with_breakdown"] == 2
    assert latency["dominant_leg"] == "embedding"
    assert latency["total_ms"] == {"p50": 1000.0, "p95": 2000.0, "max": 2000.0}
    assert latency["legs"]["embedding"]["n"] == 2
    assert latency["legs"]["embedding"]["mean"] == 1150.0
    # 1150ms of embedding work over the mean of the two rows that reported it
    # (1000ms and 2000ms), not over the window's largest total.
    assert latency["legs"]["embedding"]["share_of_row_total"] == 0.7667
    assert latency["legs"]["fusion"]["n"] == 1
    # 1000-900 and 2000-1800; the row without a breakdown contributes nothing.
    assert latency["residual_ms"] == {"p50": 100.0, "p95": 200.0, "max": 200.0}


def test_the_text_report_names_the_dominant_leg_and_its_remainder(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    _seed_latency(patch_session, [(1000.0, {"embedding": 800.0, "vector": 100.0})])
    assert main(["--min-events", "1"]) == 0
    text = capsys.readouterr().out
    assert "latency_total_ms: p50=1000.0 p95=1000.0 max=1000.0 (n=1)" in text
    assert "latency_dominant_leg: embedding" in text
    assert "embedding: mean=800.0ms" in text
    assert "latency_residual_ms" in text
    assert "time no leg accounts for" in text


def test_rows_without_a_breakdown_say_the_total_cannot_be_attributed(
    patch_session: sessionmaker[Session], capsys: pytest.CaptureFixture[str]
) -> None:
    """Before migration 072 the ledger has totals only; the report must say so."""
    _seed_latency(patch_session, [(131099.0, None)])
    assert main(["--min-events", "1"]) == 0
    text = capsys.readouterr().out
    assert "latency_total_ms: p50=131099.0" in text
    assert "the total cannot be attributed to a leg" in text
    assert "latency_dominant_leg" not in text


def test_collect_traffic_reads_the_leg_vector_from_the_same_window(patch_session: sessionmaker[Session]) -> None:
    _seed_latency(patch_session, [(100.0, {"embedding": 60.0})])
    with patch_session() as session:
        report = collect_traffic(session, days=7, min_events=1)
    assert report.latency is not None
    assert report.latency.dominant_leg == "embedding"
    assert report.latency.with_breakdown == 1
