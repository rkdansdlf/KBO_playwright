"""Tests for the required-search-index contract.

The definitions below are the live ``pg_get_indexdef`` output for the
``rag_chunks`` indexes, kept verbatim so the contract is checked against the
formatting PostgreSQL actually produces rather than a tidy approximation.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from src.constants import (
    RAG_DENSE_DISTANCE_OPERATOR,
    RAG_DENSE_INDEX_OPERATOR_CLASS,
    RAG_DENSE_VECTOR_TYPE,
    RAG_EMBEDDING_DIMENSION,
)
from src.repositories.vector_search_repository import _dense_distance_expr
from src.services.rag_search_index_contract import (
    REQUIRED_SEARCH_INDEXES,
    missing_search_indexes,
)

LEXICAL = (
    "idx_rag_chunks_search_tsvector",
    (
        "CREATE INDEX idx_rag_chunks_search_tsvector ON public.rag_chunks USING gin "
        "(to_tsvector('simple'::regconfig, ((COALESCE(title, ''::text) || ' '::text) || content)))"
    ),
)
GAME_DATE = (
    "idx_rag_chunks_meta_game_date",
    ("CREATE INDEX idx_rag_chunks_meta_game_date ON public.rag_chunks USING btree (((meta ->> 'game_date'::text)))"),
)
DENSE = (
    "idx_rag_chunks_embedding_ivfflat",
    (
        "CREATE INDEX idx_rag_chunks_embedding_ivfflat ON public.rag_chunks USING ivfflat "
        "(embedding vector_cosine_ops) WITH (lists='100')"
    ),
)
# The expression index production carried from 2026-12-07 until the database was
# restored to its 2026-11-02 snapshot on 2026-12-13. The current query orders by
# the bare column, so neither halfvec shape can serve it.
DENSE_HALFVEC_HNSW = (
    "idx_rag_chunks_embedding_halfvec_hnsw",
    (
        "CREATE INDEX idx_rag_chunks_embedding_halfvec_hnsw ON public.rag_chunks USING hnsw "
        "(((embedding)::halfvec(1536)) halfvec_cosine_ops) WITH (m='16', ef_construction='64') "
        "WHERE (embedding IS NOT NULL)"
    ),
)
DENSE_HALFVEC_IVFFLAT = (
    "idx_rag_chunks_embedding_halfvec_ivfflat",
    (
        "CREATE INDEX idx_rag_chunks_embedding_halfvec_ivfflat ON public.rag_chunks USING ivfflat "
        "(((embedding)::halfvec(1536)) halfvec_cosine_ops) WITH (lists='100')"
    ),
)
SOURCE = (
    "idx_rag_chunks_source",
    "CREATE UNIQUE INDEX idx_rag_chunks_source ON public.rag_chunks USING btree (source_table, source_row_id)",
)
PRODUCTION = [LEXICAL, GAME_DATE, DENSE, SOURCE]


def test_the_production_indexes_satisfy_the_contract() -> None:
    """Recognize the four indexes the live catalog carries."""
    assert missing_search_indexes(PRODUCTION) == []


def test_an_empty_catalog_names_every_requirement() -> None:
    """An empty catalog is an answer, not a measurement failure."""
    assert missing_search_indexes([]) == [label for label, _ in REQUIRED_SEARCH_INDEXES]


def test_a_renamed_index_still_satisfies_the_contract() -> None:
    """Coverage is the expression, not the name — 053's index was never built."""
    renamed = [("some_other_name", LEXICAL[1]), *PRODUCTION[1:]]
    assert missing_search_indexes(renamed) == []


def test_a_same_named_index_covering_something_else_does_not() -> None:
    """A name without the expression is not coverage — the trap that hid for weeks."""
    decoy = [(LEXICAL[0], "CREATE INDEX idx_rag_chunks_search_tsvector ON rag_chunks USING gin (content_tsv)")]
    missing = missing_search_indexes([*decoy, *PRODUCTION[1:]])
    assert missing == ["lexical candidate index (RagSearchEngine._postgresql_candidates)"]


def test_a_dropped_lexical_index_is_named() -> None:
    """Name the lexical requirement on its own when only it is absent."""
    missing = missing_search_indexes(PRODUCTION[1:])
    assert missing == ["lexical candidate index (RagSearchEngine._postgresql_candidates)"]


def test_a_dropped_game_date_index_is_named() -> None:
    """Name the game_date requirement on its own."""
    missing = missing_search_indexes([LEXICAL, DENSE, SOURCE])
    assert missing == ["game_date filter index (RagSearchEngine._apply_postgresql_filters)"]


def test_a_dropped_dense_index_is_named() -> None:
    """Name the dense vector requirement on its own."""
    missing = missing_search_indexes([LEXICAL, GAME_DATE, SOURCE])
    assert missing == ["dense vector index (VectorSearchRepository)"]


def test_a_dropped_source_identity_index_is_named() -> None:
    """Name the identity requirement on its own — ON CONFLICT depends on it."""
    missing = missing_search_indexes([LEXICAL, GAME_DATE, DENSE])
    assert missing == ["source identity index (ON CONFLICT upserts)"]


def test_whitespace_and_case_do_not_hide_an_index() -> None:
    """Normalize formatting so a reformatted definition is still recognized."""
    reformatted = (
        "catalog_restored_name",
        (
            "CREATE INDEX catalog_restored_name ON rag_chunks USING gin (\n"
            "    TO_TSVECTOR('simple'::regconfig,\n"
            "        COALESCE(Title, ''::text) || ' '::text || Content)\n"
            ")"
        ),
    )
    assert missing_search_indexes([reformatted, *PRODUCTION[1:]]) == []


def test_a_halfvec_expression_index_does_not_satisfy_the_vector_query_shape() -> None:
    """A halfvec expression index cannot serve the bare-column query.

    pgvector matches by expression, cast included. Both halfvec shapes below
    were correct requirements while the repository cast the column, and both
    stopped being able to serve the query when it stopped. Accepting either
    shape is what let a sequential scan look like coverage in both directions.
    """
    assert missing_search_indexes([LEXICAL, GAME_DATE, DENSE_HALFVEC_HNSW, SOURCE]) == [
        "dense vector index (VectorSearchRepository)"
    ]
    assert missing_search_indexes([LEXICAL, GAME_DATE, DENSE_HALFVEC_IVFFLAT, SOURCE]) == [
        "dense vector index (VectorSearchRepository)"
    ]


def test_a_lexical_index_without_the_title_is_not_coverage() -> None:
    """The search expression includes the title; a content-only index misses candidates."""
    content_only = (
        "idx_only_content",
        "CREATE INDEX idx_only_content ON public.rag_chunks USING gin (to_tsvector('simple'::regconfig, content))",
    )
    missing = missing_search_indexes([content_only, GAME_DATE, DENSE, SOURCE])
    assert missing == ["lexical candidate index (RagSearchEngine._postgresql_candidates)"]


# --- the files that build the indexes ---------------------------------------
#
# The contract above is only worth anything if some committed migration builds
# the shape it requires. Until 2026-12-10 none did: the halfvec HNSW index
# production then carried had been built outside the chain, `006` created the
# ivfflat index that shape could not use, and CI's rag-acceptance job applied
# 006 and then failed the audit. The checks below read the chain itself, so a
# shape change has to reach a migration file rather than only the code.

REPO_ROOT = Path(__file__).resolve().parents[2]
PGVECTOR_MIGRATIONS = REPO_ROOT / "migrations" / "pgvector"
_CREATE_INDEX = re.compile(r"CREATE\s+(?:UNIQUE\s+)?INDEX\b.*?;", re.IGNORECASE | re.DOTALL)


def _chain_index_definitions(*names: str) -> list[tuple[str, str]]:
    """Return ``(file name, CREATE INDEX statement)`` pairs from the pgvector chain."""
    definitions: list[tuple[str, str]] = []
    for name in names:
        sql = (PGVECTOR_MIGRATIONS / name).read_text(encoding="utf-8")
        definitions.extend((name, statement) for statement in _CREATE_INDEX.findall(sql))
    return definitions


def test_the_pgvector_chain_builds_the_dense_index_the_contract_requires() -> None:
    """A fresh environment must be able to reproduce production's dense index."""
    missing = missing_search_indexes(_chain_index_definitions("006_embedding_ivfflat_index.sql"))
    assert "dense vector index (VectorSearchRepository)" not in missing


def test_the_retired_halfvec_expression_index_is_not_coverage() -> None:
    """Documents why 006 is operative: 007's shape cannot serve the current query.

    The halfvec file is kept as a record of an index production briefly carried,
    and applying it is not required. If this assertion ever flips it means the
    query went back to a cast on the indexed column, which needs the migration
    chain, CI and the audit to move together.
    """
    retired = _chain_index_definitions("007_embedding_halfvec_index.sql")
    assert "dense vector index (VectorSearchRepository)" in missing_search_indexes(retired)


def test_the_retired_halfvec_index_keeps_the_parameters_it_was_recorded_with() -> None:
    """m/ef_construction and the partial predicate decide which rows the index covers."""
    ((_, statement),) = [
        pair for pair in _chain_index_definitions("007_embedding_halfvec_index.sql") if "halfvec_cosine_ops" in pair[1]
    ]
    normalized = " ".join(statement.lower().split())
    assert "using hnsw" in normalized
    assert "m = 16" in normalized
    assert "ef_construction = 64" in normalized
    assert "where embedding is not null" in normalized


# --- the contract and the query shape are one declaration -------------------
#
# The dense requirement is the only one that is a property of the query rather
# than of the table, so it is the only one that can drift. It has drifted twice
# in the same direction and been fixed twice in the opposite one (2026-12-07
# cast the query to halfvec to match an index, 2026-12-14 removed the cast to
# match the restored index). Each time the signal was a sequential scan and
# nothing else. These tests bind the three copies -- the expression builder,
# the token the audit matches, and the constants both read -- so the next swap
# has to move all three.


def test_the_dense_token_is_the_operator_class_the_shape_declares() -> None:
    """The audit's token is the derived declaration, not a restatement of it."""
    dense_groups = dict(REQUIRED_SEARCH_INDEXES)["dense vector index (VectorSearchRepository)"]
    assert dense_groups == (("embedding", RAG_DENSE_INDEX_OPERATOR_CLASS),)


def test_the_distance_expression_is_the_bare_column_shape() -> None:
    """The query orders by the uncast column, which is what the ivfflat index covers."""
    expression = _dense_distance_expr([0.5, -0.25]).text
    assert "halfvec" not in expression
    assert f"rag_chunks.embedding {RAG_DENSE_DISTANCE_OPERATOR} " in expression
    assert f"AS {RAG_DENSE_VECTOR_TYPE}({RAG_EMBEDDING_DIMENSION})" in expression


def test_the_declared_operator_class_matches_the_operator_it_derives_from() -> None:
    """An operator swap without its operator class is a silent sequential scan."""
    assert RAG_DENSE_DISTANCE_OPERATOR == "<=>"
    assert f"{RAG_DENSE_VECTOR_TYPE}_cosine_ops" == RAG_DENSE_INDEX_OPERATOR_CLASS


def test_the_contract_reads_the_declaration_rather_than_restating_it() -> None:
    """A literal here would be a second copy, and the copies are what drifted.

    Value assertions cannot tell the two apart: ``vector_cosine_ops`` is the
    current answer either way. What distinguishes a derived token is the import
    that produces it, so the module's own source is the thing to read. This is
    the same coupling style as ``FINAL_PBP_MARKER in check.count_sql``: a
    constant that must be *reached for*, not coincidentally matched.
    """
    source = (REPO_ROOT / "src" / "services" / "rag_search_index_contract.py").read_text(encoding="utf-8")
    tree = ast.parse(source)

    imported = {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == "src.constants"
        for alias in node.names
    }
    assert "RAG_DENSE_INDEX_OPERATOR_CLASS" in imported

    # A restated operator class is any operator-class shaped string in this
    # module. The derivation lives in src/constants, so none belongs here.
    literals = {node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    restated = [literal for literal in literals if literal.endswith(("_cosine_ops", "_l2_ops", "_ip_ops"))]
    assert restated == []


def test_the_expression_builder_reads_the_declaration(monkeypatch: pytest.MonkeyPatch) -> None:
    """The builder must move when the declaration moves, not restate it either."""
    import src.repositories.vector_search_repository as repository

    changed = repository._dense_distance_expr([0.5]).text
    assert "halfvec" not in changed

    monkeypatch.setattr(repository, "RAG_DENSE_VECTOR_TYPE", "halfvec")
    assert "halfvec(1536)" in repository._dense_distance_expr([0.5]).text
