"""Contract tests for the L3 measurement version stamp."""

from __future__ import annotations

import pytest

from src.repositories.vector_search_repository import ANN_EF_SEARCH, ANN_PROBES
from src.services.query_router import STRUCTURED_SOURCE_TABLES
from src.services.rag_measurement import (
    BASIS,
    CLASSIFICATION_VERSION,
    MEASUREMENT_LABEL,
    PIPELINE_VERSION,
    ROUTER_VERSION,
    measurement_stamp,
)

REQUIRED = frozenset(
    {
        "pipeline_version",
        "router_version",
        "classification_version",
        "embedding_model",
        "structured_sources_hash",
        "router_signals_hash",
        "retrieval_config_hash",
        "measurement_version",
    }
)


def test_stamp_is_complete_and_stable() -> None:
    first = measurement_stamp()
    second = measurement_stamp()
    assert set(first) == REQUIRED
    assert first == second
    assert first["pipeline_version"] == PIPELINE_VERSION
    assert first["router_version"] == ROUTER_VERSION
    assert first["classification_version"] == CLASSIFICATION_VERSION
    assert BASIS == "served_chunks"


def test_hashes_are_short_and_are_digests_not_raw_values() -> None:
    stamp = measurement_stamp()
    for name in ("structured_sources_hash", "router_signals_hash", "retrieval_config_hash", "measurement_version"):
        assert len(stamp[name]) == 16
        assert all(c in "0123456789abcdef" for c in stamp[name])
    # The table names are deliberately not copied into the row, but the hash
    # must still change when the owning module's set changes (mutation M2).
    assert all(table not in str(stamp) for table in sorted(STRUCTURED_SOURCE_TABLES))


def test_stamp_follows_the_owning_modules_not_a_copy(monkeypatch: pytest.MonkeyPatch) -> None:
    import src.services.query_router as router

    original = measurement_stamp()
    monkeypatch.setattr(router, "STRUCTURED_SOURCE_TABLES", frozenset({"awards", "game", "team_history"}))
    changed = measurement_stamp()

    assert changed["structured_sources_hash"] != original["structured_sources_hash"]
    assert changed["measurement_version"] != original["measurement_version"]


def test_stamp_follows_retrieval_config(monkeypatch: pytest.MonkeyPatch) -> None:
    import src.repositories.vector_search_repository as repository

    original = measurement_stamp()
    monkeypatch.setattr(repository, "ANN_PROBES", ANN_PROBES + 1)
    monkeypatch.setattr(repository, "ANN_EF_SEARCH", ANN_EF_SEARCH + 1)
    changed = measurement_stamp()

    assert changed["retrieval_config_hash"] != original["retrieval_config_hash"]
    assert changed["measurement_version"] != original["measurement_version"]


def test_stamp_follows_the_dense_query_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    """The distance shape decides which rows come back, so it splits the population.

    Two processes ordering by different expressions answer the same question with
    different chunks. The operator class carries both halves of the shape -- the
    cast type and the metric -- so a swap in either moves the hash.
    """
    import src.constants as constants

    original = measurement_stamp()
    monkeypatch.setattr(constants, "RAG_DENSE_INDEX_OPERATOR_CLASS", "halfvec_cosine_ops")
    changed = measurement_stamp()

    assert changed["retrieval_config_hash"] != original["retrieval_config_hash"]
    assert changed["measurement_version"] != original["measurement_version"]


def test_stamp_follows_embedding_model(monkeypatch: pytest.MonkeyPatch) -> None:
    original = measurement_stamp()
    monkeypatch.setenv("EMBEDDING_MODEL", "some-other-model")
    changed = measurement_stamp()
    assert changed["embedding_model"] == "some-other-model"
    assert changed["measurement_version"] != original["measurement_version"]


def test_labels_are_declared_not_derived_from_code_text() -> None:
    # A reformat must not silently split one measurement population into two.
    assert MEASUREMENT_LABEL == "l3-v2"
    assert PIPELINE_VERSION == "hybrid-v2"
    assert ROUTER_VERSION == "router-v2"
    assert CLASSIFICATION_VERSION == "served-chunks-v2"
