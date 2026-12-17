-- 073_kbo_seasons_year_code_unique.sql
-- (season_year, league_type_code) 한 쌍당 kbo_seasons 행 하나만 허용한다.
--
-- 2026-12-17에 290개 그룹 / 343개 중복 행을 scripts.maintenance.dedupe_kbo_seasons로
-- 병합했다. 제약이 없으면 세 규약(year*100+code, year*10, 레거시 카운터)의
-- check-then-insert 쓰기 경로가 다시 병렬 행을 만들고, MIN(season_id)로 시즌을
-- 찾는 game 저장 경로가 데이터 없는 행을 집는다.
--
-- 이 파일은 중복 행을 지우지 않는다. 중복이 남아 있으면 ADD CONSTRAINT가 실패하고,
-- 그 실패가 곧 "dedupe를 먼저 돌려야 한다"는 신호다. 삭제는 rag_chunks.season_id
-- 재배정을 동반해야 하므로 마이그레이션이 아니라 dedupe 도구의 몫이다.
--
-- DROP ... IF EXISTS를 먼저 두는 이유: init_db()의 create_all이 ORM 모델에서 같은
-- 이름의 제약을 이미 만들 수 있다(067_unique_game_player_stats와 같은 이유).
ALTER TABLE kbo_seasons
    DROP CONSTRAINT IF EXISTS uq_kbo_seasons_year_code,
    ADD CONSTRAINT uq_kbo_seasons_year_code UNIQUE (season_year, league_type_code);
