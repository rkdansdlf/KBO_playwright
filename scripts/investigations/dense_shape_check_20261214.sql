-- Reproduce the dense-shape rule locally: which query shapes can use the
-- ivfflat index the restored production catalog carries.
--
--   docker run -d --name kbo-dense-shape-verify -e POSTGRES_PASSWORD=postgres \
--       -p 5439:5432 pgvector/pgvector:pg16
--   docker exec -i kbo-dense-shape-verify psql -U postgres -v ON_ERROR_STOP=1 < \
--       scripts/investigations/dense_shape_check_20261214.sql
--
-- This is evidence for the *shape* rule only. It is not a substitute for
-- EXPLAIN on production: row count (8,000 vs ~380,000), parallelism and cache
-- state all differ. See Docs/references/ANN_CONTRACT_RECOVERY_20261207.md §6.1.

CREATE EXTENSION IF NOT EXISTS vector;

DROP TABLE IF EXISTS rag_chunks;
CREATE TABLE rag_chunks (
    id bigserial PRIMARY KEY,
    embedding vector(1536)
);

-- Deterministic pseudo-random vectors: reproducible without a seed table.
INSERT INTO rag_chunks (embedding)
SELECT array_agg(((g * 31 + d * 7) % 997)::float8 / 997.0 - 0.5 ORDER BY d)::vector
FROM generate_series(1, 8000) AS g, generate_series(1, 1536) AS d
GROUP BY g;

-- The index production has: migrations/pgvector/006_embedding_ivfflat_index.sql
CREATE INDEX idx_rag_chunks_embedding_ivfflat
    ON rag_chunks USING ivfflat (embedding vector_cosine_ops)
    WITH (lists = 100);

ANALYZE rag_chunks;
SET ivfflat.probes = 5;  -- src/repositories/vector_search_repository.py: ANN_PROBES

\echo '=== catalog'
SELECT indexrelname, pg_get_indexdef(indexrelid) AS definition
FROM pg_stat_user_indexes WHERE relname = 'rag_chunks';

-- A. plain vector: the shape the repository builds. Expect Index Scan.
\echo '=== A. plain vector'
EXPLAIN (COSTS OFF)
SELECT id FROM rag_chunks
ORDER BY embedding <=> (SELECT embedding FROM rag_chunks WHERE id = 1)
LIMIT 10;

-- B. halfvec expression: the 2026-12-07 shape. Expect Sort + Seq Scan.
\echo '=== B. halfvec expression'
EXPLAIN (COSTS OFF)
SELECT id FROM rag_chunks
ORDER BY CAST(embedding AS halfvec(1536)) <=> CAST((SELECT embedding FROM rag_chunks WHERE id = 1) AS halfvec(1536))
LIMIT 10;

-- C. plain vector with the text bind cast: _dense_distance_expr exactly.
-- Expect Index Scan.
\echo '=== C. text bind cast'
EXPLAIN (COSTS OFF)
SELECT id FROM rag_chunks
ORDER BY embedding <=> CAST((SELECT embedding::text FROM rag_chunks WHERE id = 1) AS vector(1536))
LIMIT 10;

-- D. L2 operator against a cosine index: an operator swap without its index.
-- Expect Sort + Seq Scan -- why the operator class is derived, not restated.
\echo '=== D. L2 operator'
EXPLAIN (COSTS OFF)
SELECT id FROM rag_chunks
ORDER BY embedding <-> (SELECT embedding FROM rag_chunks WHERE id = 1)
LIMIT 10;
