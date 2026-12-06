-- 근거 쿼리: 시즌 x 컬럼 결측 매트릭스 (bega_prod, PostgreSQL)
-- 판정은 안타 대비 컬럼 합계 비율 휴리스틱(의심 목록).
-- 매트릭스 본체는 `python3 -m src.cli.reports.missing_data_matrix` 가 생성한다.
-- 이 파일은 그 판정 근거가 되는 질의를 남긴다.

-- Q1. 시즌별 경기 수 (game)
-- 1982~2000의 game_status는 날짜순 크롤러 스윕이 재작성했으므로
-- 완료 경기 수(status 기준)로 시즌 길이를 판단하면 안 된다.
-- 일정은 스윕이 건드리지 않았으므로 행 수와 팀 수로 시즌 길이를 읽는다.
SELECT EXTRACT(YEAR FROM game_date)::int AS season,
       COUNT(*) AS game_rows,
       COUNT(DISTINCT team) AS teams,
       CASE WHEN COUNT(DISTINCT team) > 0
            THEN COUNT(*) * 2.0 / COUNT(DISTINCT team) END AS games_per_team
FROM game, LATERAL (VALUES (home_team), (away_team)) AS v(team)
GROUP BY season
ORDER BY season;

-- Q2. player_season_batting (REGULAR) 시즌별 컬럼 합계
SELECT season,
       COUNT(*) AS rows,
       COALESCE(SUM(runs),0) AS runs,
       COALESCE(SUM(hits),0) AS hits,
       COALESCE(SUM(doubles),0) AS doubles,
       COALESCE(SUM(triples),0) AS triples,
       COALESCE(SUM(home_runs),0) AS home_runs,
       COALESCE(SUM(rbi),0) AS rbi,
       COALESCE(SUM(walks),0) AS walks,
       COALESCE(SUM(hbp),0) AS hbp,
       COALESCE(SUM(strikeouts),0) AS strikeouts,
       COALESCE(SUM(stolen_bases),0) AS stolen_bases,
       COALESCE(SUM(caught_stealing),0) AS caught_stealing,
       COALESCE(SUM(sacrifice_hits),0) AS sacrifice_hits,
       COALESCE(SUM(sacrifice_flies),0) AS sacrifice_flies,
       COALESCE(SUM(gdp),0) AS gdp,
       COALESCE(SUM(plate_appearances),0) AS pa,
       COALESCE(SUM(at_bats),0) AS ab
FROM player_season_batting
WHERE league = 'REGULAR'
GROUP BY season
ORDER BY season;

-- Q3. game_batting_stats 시즌별 컬럼 합계 (경기 단위 팀 타격)
SELECT SUBSTRING(game_id,1,4)::int AS season,
       COUNT(*) AS rows,
       COALESCE(SUM(hits),0) AS hits,
       COALESCE(SUM(doubles),0) AS doubles,
       COALESCE(SUM(triples),0) AS triples,
       COALESCE(SUM(home_runs),0) AS home_runs,
       COALESCE(SUM(walks),0) AS walks,
       COALESCE(SUM(strikeouts),0) AS strikeouts,
       COALESCE(SUM(hbp),0) AS hbp,
       COALESCE(SUM(stolen_bases),0) AS stolen_bases,
       COALESCE(SUM(runs),0) AS runs
FROM game_batting_stats
GROUP BY season
ORDER BY season;

-- Q4. 기록행 커버리지: 기록행이 있는 경기 수 / 완료 경기 수
-- P1 판정 근거. 2010은 1.7%로 절반이 아니라 사실상 전량 결측이다.
WITH per_season AS (
  SELECT EXTRACT(YEAR FROM game_date)::int AS season,
         COUNT(*) FILTER (WHERE game_status IN ('COMPLETED','DRAW')) AS completed_games
  FROM game GROUP BY 1
), with_body AS (
  SELECT SUBSTRING(game_id,1,4)::int AS season, COUNT(DISTINCT game_id) AS games_with_body
  FROM game_batting_stats GROUP BY 1
)
SELECT p.season, p.completed_games, COALESCE(w.games_with_body,0) AS games_with_body,
       ROUND(100.0 * COALESCE(w.games_with_body,0) / NULLIF(p.completed_games,0), 1) AS coverage_pct
FROM per_season p LEFT JOIN with_body w USING (season)
ORDER BY p.season;

-- Q5. 2026 시즌 2루타/3루타 결측 확인 (운영자 요청 범위 밖 발견분)
-- 해당 컬럼을 가진 행이 0건인지, 다른 컬럼은 채워져 있는지 함께 본다.
SELECT SUBSTRING(game_id,1,4)::int AS season,
       COUNT(*) AS rows,
       COUNT(*) FILTER (WHERE hits > 0)        AS with_hits,
       COUNT(*) FILTER (WHERE doubles > 0)     AS with_doubles,
       COUNT(*) FILTER (WHERE triples > 0)     AS with_triples,
       COUNT(*) FILTER (WHERE home_runs > 0)   AS with_home_runs,
       COUNT(*) FILTER (WHERE stolen_bases > 0) AS with_stolen_bases,
       COUNT(*) FILTER (WHERE walks > 0)       AS with_walks,
       COUNT(*) FILTER (WHERE runs > 0)        AS with_runs
FROM game_batting_stats
WHERE SUBSTRING(game_id,1,4) BETWEEN '2020' AND '2026'
GROUP BY season ORDER BY season;

-- Q6. 1982~1988 득점(R) 잔존 여부 (P4 범위 확장 근거)
SELECT season,
       COUNT(*) AS players,
       SUM(hits) AS hits,
       SUM(runs) AS runs,
       ROUND(SUM(runs)::numeric / NULLIF(SUM(hits),0), 4) AS runs_per_hit,
       COUNT(*) FILTER (WHERE runs > 0) AS players_with_runs
FROM player_season_batting
WHERE league = 'REGULAR' AND season BETWEEN 1982 AND 2001
GROUP BY season ORDER BY season;

-- Q7. 순위표 1위의 타석이 극단값인지 (완료 판정 기준 3)
-- P5 수정 전에는 1982~2000에서 1위 PA가 30~98이었다.
-- 수정 후에는 248 이상이어야 한다.
WITH era AS (
  SELECT g.season, ROUND(g.game_rows * 2.0 / t.teams)::int AS games_per_team
  FROM (SELECT EXTRACT(YEAR FROM game_date)::int AS season, COUNT(*) AS game_rows
        FROM game WHERE EXTRACT(YEAR FROM game_date) BETWEEN 1982 AND 2000 GROUP BY 1) g
  JOIN (SELECT EXTRACT(YEAR FROM game_date)::int AS season, COUNT(DISTINCT tm) AS teams
        FROM (SELECT game_date, home_team AS tm FROM game WHERE EXTRACT(YEAR FROM game_date) BETWEEN 1982 AND 2000
              UNION ALL
              SELECT game_date, away_team AS tm FROM game WHERE EXTRACT(YEAR FROM game_date) BETWEEN 1982 AND 2000) u
        GROUP BY 1) t USING (season)
), ranked AS (
  SELECT b.season, b.avg, b.plate_appearances,
         ROW_NUMBER() OVER (PARTITION BY b.season ORDER BY b.avg DESC, b.plate_appearances DESC) AS rn
  FROM player_season_batting b JOIN era e USING (season)
  WHERE b.league = 'REGULAR' AND b.avg IS NOT NULL
    AND b.plate_appearances >= (e.games_per_team * 3.1)::int
)
SELECT season, avg, plate_appearances FROM ranked WHERE rn = 1 ORDER BY season;

-- Q8. 저장된 순위표의 1위 PA (수정 전 값 확인용)
SELECT r1.season, r1.value AS avg, b.plate_appearances AS pa,
       r1.extra::jsonb ->> 'min_pa' AS recorded_min_pa
FROM (SELECT season, entity_id, value, extra FROM stat_rankings
      WHERE metric = 'avg' AND season BETWEEN 1982 AND 2000 AND rank = 1) r1
JOIN player_season_batting b
  ON b.season = r1.season AND b.player_id::text = r1.entity_id AND b.league = 'REGULAR'
ORDER BY r1.season;
