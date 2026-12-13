-- 006_embedding_ivfflat_index.sql
-- The dense index the search path queries, and therefore the operative dense
-- migration in the chain.
--
-- `VectorSearchRepository._dense_distance_expr` orders by the bare column:
-- `rag_chunks.embedding <=> CAST(:qv_text AS vector(1536))`. pgvector matches an
-- index to a query by expression, so the cast type and the operator are part of
-- the shape, and this file has to carry both. The declaration they come from is
-- `src/constants.RAG_DENSE_VECTOR_TYPE` / `RAG_DENSE_DISTANCE_OPERATOR` (the
-- operator class below is derived from those), and
-- `src/services/rag_search_index_contract.py` derives the audit requirement from
-- the same place -- so this index and the code that uses it cannot describe
-- different shapes without the audit saying so.
--
-- `lists = 100` is the list count the live index has, and `ANN_PROBES = 5` is
-- calibrated for it: raising `lists` lowers the fraction of the index one probe
-- visits, so a rebuild with a different list count has to re-measure that
-- constant rather than carry it over.
--
-- History: this index was built 2026-10-30, replaced outside the chain on
-- 2026-12-07 by a halfvec HNSW expression index (`007`, kept as a record), and
-- came back with the database restore to its 2026-11-02 snapshot on 2026-12-13.
-- Every one of those transitions left the code querying a shape the catalog did
-- not have, and the only signal was a sequential scan.

CREATE INDEX IF NOT EXISTS idx_rag_chunks_embedding_ivfflat
    ON rag_chunks
    USING ivfflat (embedding vector_cosine_ops)
    WITH (lists = 100);
