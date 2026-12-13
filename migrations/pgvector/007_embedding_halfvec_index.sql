-- 007_embedding_halfvec_index.sql
-- The dense index the search path queried between 2026-12-07 and 2026-12-13.
--
-- History, because this file is now a record rather than a requirement:
-- `VectorSearchRepository` cast both sides of the distance expression to
-- `halfvec(1536)` (the D-1 fix, 2026-12-07) because the only dense index at the
-- time was this expression index, built outside the chain
-- (`ANN_CONTRACT_RECOVERY_20261207.md` §1 records "저장소 이력 없음"). That is
-- why every fresh environment had no file reproducing it, and this file became
-- that file.
--
-- The database was then restored to its 2026-11-02 snapshot (2026-12-13), which
-- carries the plain-vector ivfflat index from `006` and not this one. The query
-- was reverted to the plain-vector shape on 2026-12-14 so it matches that index
-- again.
--
-- The audit contract (`src/services/rag_search_index_contract.py`) derives its
-- dense requirement from the shape the repository queries, so `006` is the
-- operative file today and this one does not satisfy the requirement.
--
-- The file is kept because it reproduces the index production briefly carried
-- with the parameters it was recorded with (m=16, ef_construction=64, and the
-- partial predicate), and because deleting a file does not drop a built index
-- from a database that already has one. Applying it is not required, and on the
-- current corpus it builds a 1.5 GB index no query can use.

CREATE INDEX IF NOT EXISTS idx_rag_chunks_embedding_halfvec_hnsw
    ON rag_chunks
    USING hnsw ((embedding::halfvec(1536)) halfvec_cosine_ops)
    WITH (m = 16, ef_construction = 64)
    WHERE embedding IS NOT NULL;
