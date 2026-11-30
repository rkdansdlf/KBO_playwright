-- 071_rag_query_event_versions.sql
-- L3 원장에 측정 버전 스탬프를 추가한다.
--
-- 100건은 그동안 시스템이 바뀌지 않았을 때만 하나의 모집단이다. 라우터 신호,
-- StructuredRetriever 테이블, 임베딩 모델, ANN 파라미터가 수집 중 바뀌면
-- 같은 verdict 밴드로 비교할 수 없다. 각 행에 스탬프를 남기면 다른 버전을
-- 분리해서 집계할 수 있다.
--
-- 신규 컬럼만 추가한다. IF NOT EXISTS라 재실행해도 안전하고, 이전 행은 NULL로
-- 남아 "스탬프 없는 데이터"로 명확히 구분된다(현재 버전으로 추정하지 않는다).

ALTER TABLE rag_query_events ADD COLUMN IF NOT EXISTS pipeline_version VARCHAR(32);
ALTER TABLE rag_query_events ADD COLUMN IF NOT EXISTS router_version VARCHAR(32);
ALTER TABLE rag_query_events ADD COLUMN IF NOT EXISTS classification_version VARCHAR(32);
ALTER TABLE rag_query_events ADD COLUMN IF NOT EXISTS embedding_model VARCHAR(128);
ALTER TABLE rag_query_events ADD COLUMN IF NOT EXISTS structured_sources_hash VARCHAR(16);
ALTER TABLE rag_query_events ADD COLUMN IF NOT EXISTS router_signals_hash VARCHAR(16);
ALTER TABLE rag_query_events ADD COLUMN IF NOT EXISTS retrieval_config_hash VARCHAR(16);
ALTER TABLE rag_query_events ADD COLUMN IF NOT EXISTS measurement_version VARCHAR(16);

CREATE INDEX IF NOT EXISTS idx_rag_query_events_measurement_version
    ON rag_query_events (measurement_version);
