-- 072_rag_query_event_versions.sql
-- PostgreSQL 071과 같은 계약이다. SQLite는 init_db의 create_all로도 새 컬럼을
-- 만들지만, 체인을 그대로 두면 PG 서버 없이 스탬프 컬럼 계약을 검사할 수 있다.
--
-- SQLite의 ALTER TABLE ADD COLUMN에는 IF NOT EXISTS가 없다. 마이그레이션
-- 엔진이 버전을 기록해 한 번만 적용하므로 여기서는 무조건 ADD를 쓴다.
-- create_all로 이미 컬럼이 생긴 DB에 이 파일을 직접 실행하면 안 된다.

ALTER TABLE rag_query_events ADD COLUMN pipeline_version VARCHAR(32);
ALTER TABLE rag_query_events ADD COLUMN router_version VARCHAR(32);
ALTER TABLE rag_query_events ADD COLUMN classification_version VARCHAR(32);
ALTER TABLE rag_query_events ADD COLUMN embedding_model VARCHAR(128);
ALTER TABLE rag_query_events ADD COLUMN structured_sources_hash VARCHAR(16);
ALTER TABLE rag_query_events ADD COLUMN router_signals_hash VARCHAR(16);
ALTER TABLE rag_query_events ADD COLUMN retrieval_config_hash VARCHAR(16);
ALTER TABLE rag_query_events ADD COLUMN measurement_version VARCHAR(16);

CREATE INDEX IF NOT EXISTS idx_rag_query_events_measurement_version ON rag_query_events (measurement_version);
