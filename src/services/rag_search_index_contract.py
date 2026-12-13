"""Physical indexes the RAG search paths require, and how to tell they are present.

The migration history records what was *applied*; it never records what *exists*.
On 2026-10-30 `053_rag_search_text_index.sql` was listed as applied since
2026-09-22 while its expression index was absent, so every BM25 candidate query
ran a sequential scan over 3.1 GB — 116 s for one keyword where 0.26 s was
available — for five weeks and produced no signal at all. Two tools could have
noticed and neither did: `apply_postgres_migrations --check` compares the history
table against the files on disk, and the index audit compares the sparse and
vector stores to each other. Nothing asked the database what it had built.

The same week, a second filter (`meta->>'game_date'`) turned out to have no index
either, which left `prod_pbp_028` collecting 325,953 candidates to return 9.

Matching is done on index *definitions*, not names: a renamed index that still
covers the expression satisfies the contract, and a same-named one that covers
something else does not.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from src.constants import RAG_DENSE_INDEX_OPERATOR_CLASS

if TYPE_CHECKING:
    from collections.abc import Iterable

#: ``(label, token_groups)`` — a requirement is covered when one index
#: definition contains every token of at least one group. Tokens are matched
#: against normalized ``pg_get_indexdef`` output, so they must survive case
#: folding and whitespace collapsing.
#:
#: The dense requirement follows the query shape in ``VectorSearchRepository``
#: and is *derived* from the declaration the expression builder reads
#: (``src.constants.RAG_DENSE_INDEX_OPERATOR_CLASS``): pgvector matches an index
#: to a query by expression, including any cast on the indexed column, so the
#: operator class an index must carry is a property of the query, not a separate
#: fact about the database. Restating it here is how the two drifted apart twice
#: -- halfvec in the code against a plain vector index (2026-12-07), then plain
#: vector in the code against a halfvec index (2026-12-13 restore) -- with the
#: only symptom a sequential scan. A halfvec expression index therefore
#: deliberately does **not** satisfy this requirement.
REQUIRED_SEARCH_INDEXES: tuple[tuple[str, tuple[tuple[str, ...], ...]], ...] = (
    (
        "lexical candidate index (RagSearchEngine._postgresql_candidates)",
        (("to_tsvector('simple'", "coalesce(title", "content"),),
    ),
    (
        "game_date filter index (RagSearchEngine._apply_postgresql_filters)",
        (("(meta ->> 'game_date'",),),
    ),
    (
        "dense vector index (VectorSearchRepository)",
        (("embedding", RAG_DENSE_INDEX_OPERATOR_CLASS),),
    ),
    (
        "source identity index (ON CONFLICT upserts)",
        (("source_table", "source_row_id"),),
    ),
)


def _normalize(definition: str) -> str:
    """Collapse whitespace and fold case so token matching survives formatting."""
    return " ".join(definition.split()).lower()


def missing_search_indexes(index_definitions: Iterable[tuple[str, str]]) -> list[str]:
    """Return the labels of required search expressions that no index covers.

    Args:
        index_definitions: ``(index_name, definition)`` pairs read from the live
            catalog. Callers pass only *valid* indexes — an INVALID index left by
            a failed ``CONCURRENTLY`` build is not coverage.

    Returns:
        The labels of the requirements nothing matched, in declaration order. An
        empty list means every requirement is covered.

    """
    normalized = [_normalize(definition) for _, definition in index_definitions]
    missing: list[str] = []
    for label, token_groups in REQUIRED_SEARCH_INDEXES:
        covered = any(
            all(token in definition for token in group) for definition in normalized for group in token_groups
        )
        if not covered:
            missing.append(label)
    return missing
