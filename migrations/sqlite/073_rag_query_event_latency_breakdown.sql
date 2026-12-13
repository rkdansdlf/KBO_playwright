-- 073_rag_query_event_latency_breakdown.sql
-- PostgreSQL 072와 같은 계약이다. SQLite는 init_db의 create_all로도 이 컬럼을
-- 만들지만, 체인을 그대로 두면 PG 서버 없이 breakdown 계약을 검사할 수 있다.
--
-- SQLite의 ALTER TABLE ADD COLUMN에는 IF NOT EXISTS가 없다. 마이그레이션 엔진이
-- 버전을 기록해 한 번만 적용하므로 여기서는 무조건 ADD를 쓴다. create_all로
-- 이미 컬럼이 생긴 DB에 이 파일을 직접 실행하면 안 된다.
--
-- SQLite의 JSON 타입은 TEXT 선호도(affinity)를 갖는다. SQLAlchemy JSON 타입이
-- 직렬화/역직렬화를 담당하므로 PG의 JSON과 같은 파이썬 값을 왕복한다.

ALTER TABLE rag_query_events ADD COLUMN latency_breakdown JSON;
