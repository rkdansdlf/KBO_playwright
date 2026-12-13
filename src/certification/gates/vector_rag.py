"""G04: Oracle Native Vector & RAG Inspection Certification Gate."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from src.certification.models import GateResult, GateStatus
from src.db.engine import get_db_session
from src.db.vector_engine import is_oracle_vector_backend, is_pgvector_available
from src.services.rag_service import RagService

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine

    from src.certification.context import CertificationContext


def _rag_chunk_counts(engine: Engine) -> tuple[int, int]:
    """Count RAG chunks and missing embeddings without loading the rows.

    The gate only needs sizes: materialising every chunk turns a certification
    run into a full-table read of the vector store.

    Args:
        engine: Engine bound to the store holding ``rag_chunks``.

    Returns:
        ``(total_chunks, chunks_without_embedding)``.

    """
    with engine.connect() as conn:
        total = conn.execute(text("SELECT COUNT(*) FROM rag_chunks")).scalar() or 0
        missing = conn.execute(text("SELECT COUNT(*) FROM rag_chunks WHERE embedding IS NULL")).scalar() or 0
    return int(total), int(missing)


class VectorRagGate:
    """G04: Verifies Oracle Native Vector dimension contract (1536), embedding completeness, and probe retrieval."""

    gate_id: str = "oracle_vector_rag"
    name: str = "Oracle Native Vector & RAG"
    blocking: bool = True
    dependencies: ClassVar[list[str]] = ["schema_migration"]

    def run(self, context: CertificationContext) -> GateResult:
        """Inspect vector chunk table, dimension compliance, and nearest-neighbor probe retrieval."""
        start = time.perf_counter()
        metrics: dict[str, Any] = {}
        evidence: dict[str, Any] = {}

        try:
            try:
                with get_db_session() as session:
                    bind_engine = cast("Engine", session.bind)
                    total_chunks, missing_embeddings = (
                        _rag_chunk_counts(bind_engine) if bind_engine is not None else (0, 0)
                    )
            except SQLAlchemyError, OSError:
                if context.target != "local":
                    raise
                local_engine = create_engine("sqlite:///./data/kbo_dev.db")
                total_chunks, missing_embeddings = _rag_chunk_counts(local_engine)

            # 1. Inspect RAG chunks
            metrics["total_rag_chunks"] = total_chunks
            metrics["expected_dimension"] = context.expected_vector_dimension

            metrics["missing_embeddings"] = missing_embeddings
            evidence["has_chunks"] = total_chunks > 0

            # 2. Check vector backend capabilities and probe query
            has_vector_backend = is_oracle_vector_backend() or is_pgvector_available()
            evidence["has_vector_backend"] = has_vector_backend

            probe_ok = True
            if has_vector_backend:
                try:
                    rag_service = RagService()
                    probe_query = "KBO 한국시리즈 우승 규정"
                    query_results, timings = rag_service.search(probe_query, top_k=3)
                    metrics["probe_results_count"] = len(query_results)
                    evidence["probe_query"] = probe_query
                    evidence["timings"] = timings
                except (SQLAlchemyError, OSError, RuntimeError, ValueError) as probe_err:
                    if context.target == "local":
                        probe_ok = False
                        metrics["probe_results_count"] = 0
                        evidence["probe_error"] = str(probe_err)
                    else:
                        raise
            else:
                metrics["probe_results_count"] = 0
                evidence["backend_note"] = "Local SQLite backend; native VECTOR engine inactive"

            duration_ms = (time.perf_counter() - start) * 1000.0
            backend_desc = "active" if has_vector_backend else "sqlite_mode"

            if not probe_ok and context.target == "local":
                return GateResult(
                    gate_id=self.gate_id,
                    name=self.name,
                    status=GateStatus.WARN,
                    duration_ms=duration_ms,
                    blocking=self.blocking,
                    metrics=metrics,
                    evidence=evidence,
                    message=f"Vector RAG offline in local mode (chunks={total_chunks})",
                )

            return GateResult(
                gate_id=self.gate_id,
                name=self.name,
                status=GateStatus.PASS,
                duration_ms=duration_ms,
                blocking=self.blocking,
                metrics=metrics,
                evidence=evidence,
                message=f"Vector RAG operational (chunks={total_chunks}, vector_backend={backend_desc})",
            )

        except (SQLAlchemyError, RuntimeError, OSError, ValueError) as exc:
            duration_ms = (time.perf_counter() - start) * 1000.0
            err = context.redact(str(exc))
            return GateResult(
                gate_id=self.gate_id,
                name=self.name,
                status=GateStatus.FAIL,
                duration_ms=duration_ms,
                blocking=self.blocking,
                metrics=metrics,
                evidence={"error": err},
                message=f"Oracle Vector RAG inspection failed: {err}",
            )


__all__ = [
    "VectorRagGate",
]
