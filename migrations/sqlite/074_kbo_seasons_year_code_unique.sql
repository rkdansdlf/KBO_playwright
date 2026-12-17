-- 074_kbo_seasons_year_code_unique.sql
-- PostgreSQL 073과 같은 계약이다: (season_year, league_type_code)는 유일하다.
--
-- SQLite의 ALTER TABLE은 제약 추가를 지원하지 않으므로 테이블 재생성 대신
-- UNIQUE 인덱스를 만든다. 인덱스도 ON CONFLICT의 대상이 되고 INSERT OR IGNORE /
-- ORM flush에서 같은 제약을 만든다.
--
-- 중복 행이 남아 있으면 CREATE UNIQUE INDEX가 실패한다. 그것이 의도다 --
-- 정리는 scripts.maintenance.dedupe_kbo_seasons가 참조 재배정과 함께 한다.
CREATE UNIQUE INDEX IF NOT EXISTS uq_kbo_seasons_year_code
    ON kbo_seasons (season_year, league_type_code);
