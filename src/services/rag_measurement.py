"""Version stamp for the L3 query ledger.

A hundred events are only evidence about one system if the system did not
change while they were collected. In this repository it does: the router
gained new signals, the structured retriever gained new tables, and the vector
index was rebuilt mid-flight by a separate session. Without a stamp on each
row, those events are silently treated as one population.

The stamp is deliberately built from **imported** declarations rather than
copied lists. A copied ``STRUCTURED_SOURCE_TABLES`` would go stale the same way
the postseason chunks went missing for four months. The explicit version labels
are meant to be bumped by a human when a change alters what an ``outcome``
means; the hashes catch everything else.
"""

from __future__ import annotations

import hashlib
import json
import os

#: Bump when the meaning of an outcome or the verdict bands changes.
MEASUREMENT_LABEL = "l3-v2"

#: Bump when the retrieval path changes in a way that affects what was served.
PIPELINE_VERSION = "hybrid-v2"

#: Bump when routing signals change.
ROUTER_VERSION = "router-v2"

#: Bump when the classification rule changes (unknown handling, dominant
#: source, what counts as a structured hit).
CLASSIFICATION_VERSION = "served-chunks-v2"

#: The report says this explicitly because the golden-set tool uses a different
#: basis with the same verdict bands.
BASIS = "served_chunks"


def _fingerprint(value: object) -> str:
    """Short stable digest of a declared value; never a raw question."""
    payload = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def measurement_stamp() -> dict[str, str]:
    """Derive the current stamp from the owning modules at call time.

    Located in a service rather than in the recorder so the same stamp can be
    shown by the read-only traffic report. Import failures are intentionally
    allowed to escape: the recorder contains them and counts a failed write,
    which the capture alerts now make visible. A stamp built from guesses would
    be worse than a missing event.
    """
    from src.constants import RAG_DENSE_INDEX_OPERATOR_CLASS
    from src.repositories.vector_search_repository import ANN_EF_SEARCH, ANN_PROBES
    from src.services.embedding_service import DEFAULT_OPENROUTER_EMBEDDING_MODEL
    from src.services.query_router import (
        AWARD_TERMS,
        GAME_RESULT_TERMS,
        STRUCTURED_SOURCE_TABLES,
        TEAM_HISTORY_TERMS,
        TEAM_INFO_TERMS,
    )

    embedding_model = os.getenv("EMBEDDING_MODEL", DEFAULT_OPENROUTER_EMBEDDING_MODEL)
    sources_hash = _fingerprint(sorted(STRUCTURED_SOURCE_TABLES))
    router_hash = _fingerprint((AWARD_TERMS, GAME_RESULT_TERMS, TEAM_HISTORY_TERMS, TEAM_INFO_TERMS))
    # The dense shape belongs here even though it is a constant rather than a
    # knob: two processes with different distance expressions answer the same
    # question with different rows, so their events are not one population. The
    # operator class carries both halves of the shape -- the cast type and the
    # metric -- because the second is derived from it.
    retrieval_hash = _fingerprint((ANN_PROBES, ANN_EF_SEARCH, RAG_DENSE_INDEX_OPERATOR_CLASS))

    return {
        "pipeline_version": PIPELINE_VERSION,
        "router_version": ROUTER_VERSION,
        "classification_version": CLASSIFICATION_VERSION,
        "embedding_model": embedding_model,
        "structured_sources_hash": sources_hash,
        "router_signals_hash": router_hash,
        "retrieval_config_hash": retrieval_hash,
        "measurement_version": _fingerprint(
            (
                MEASUREMENT_LABEL,
                PIPELINE_VERSION,
                ROUTER_VERSION,
                CLASSIFICATION_VERSION,
                embedding_model,
                sources_hash,
                router_hash,
                retrieval_hash,
            )
        ),
    }
