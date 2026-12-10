-- 007_embedding_halfvec_index.sql
-- The dense index the search path actually queries.
--
-- `VectorSearchRepository` casts both sides of the distance expression to
-- `halfvec(1536)` (the D-1 fix, 2026-12-07), so a plain `vector_cosine_ops`
-- index cannot serve that query and the planner falls back to a sequential
-- scan. The audit contract in `src/services/rag_search_index_contract.py`
-- therefore requires `halfvec_cosine_ops`, and `006_embedding_ivfflat_index.sql`
-- no longer satisfies it — applying 006 alone leaves the audit red with
-- "required search indexes are missing: dense vector index".
--
-- Production carries this index as `idx_rag_chunks_embedding_halfvec_hnsw`.
-- It was built outside the chain (`ANN_CONTRACT_RECOVERY_20261207.md` §1 records
-- "저장소 이력 없음"), which is why every fresh environment had no file that
-- reproduces it. This file is that file: same HNSW parameters (m=16,
-- ef_construction=64) and the same partial predicate the live index has.
--
-- 006 is left in place as the historical record of the ivfflat era. It is not
-- dropped from an existing database by this file: removing a 3 GB index is an
-- operator decision, and the contract only asks that the halfvec shape exist.

CREATE INDEX IF NOT EXISTS idx_rag_chunks_embedding_halfvec_hnsw
    ON rag_chunks
    USING hnsw ((embedding::halfvec(1536)) halfvec_cosine_ops)
    WITH (m = 16, ef_construction = 64)
    WHERE embedding IS NOT NULL;
