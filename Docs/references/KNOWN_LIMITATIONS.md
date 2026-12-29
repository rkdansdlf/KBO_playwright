# Known Data Limitations

Last updated: 2026-12-30

This document tracks known data quality issues and their current status.

---

## Historical pitching walks/home runs: 640 season rows still source-limited (2026-12-22)

**Status**: Partially repaired, remainder blocked on the source.

### What was wrong
`player_season_pitching` stored `walks_allowed = 0` (and often
`home_runs_allowed = 0`) for rows with 30+ innings, while the per-game rows still
carried the real values in `game_pitching_stats.extra_stats` (`4사구`, `홈런`).
A second class stored season innings/PA *below* the sum of the game rows.

### What was repaired
- `scripts/maintenance/backfill_pitching_walks_from_game_rows.py` filled
  walks/home runs for 322 player-seasons at exact 100% inning and key coverage,
  then 80 more at 95-99% coverage (approved separately). The remaining 640 rows
  have less than 95% coverage or no game rows at all.
- `scripts/maintenance/backfill_season_totals_from_game_rows.py` raised 60 rows
  to the game-row sum (syncing `innings_pitched`) and created 8 missing
  `REGULAR`/`KBO1` rows from single-team game evidence (`source = 'ROLLUP'`).
- Team rollups were recalculated after each write and the team cross-check
  passed for the affected seasons.

### What is still missing
- **640 season rows** still carry `walks_allowed = 0` (plus their home runs).
  Recovering them needs the missing game details or an external season record.
- **Re-collection is blocked as of 2026-12-22**: the Naver schedule/record API
  read-times-out for every date probed (2001, 2007, 2011, 2019), and the KBO
  official site serves `User-agent: * / Disallow: /` in `robots.txt`.
  `crawl_evidence` holds only 140 game-detail entries, so local re-parsing cannot
  fill the gap either.
- Reported only, not repaired: 5 rows whose stored `innings_pitched` implies more
  outs than the game rows prove (`innings_pitched_exceeds_game_sum`), 1
  player-season whose game rows name two teams (`2453/2001`), and 50
  player-seasons with more than one `REGULAR`/`KBO1` row.

### How to resume
1. Probe the Naver API. If it responds, re-collect the missing game details
   (2001-2007 have the largest gap, 334-399 games per season without detail).
2. Re-run both backfill tools without `--apply` first, review the plan CSV, then
   apply with their guards and recalculate the affected team rollups.
3. For player-seasons with no game rows, an external season record can be fed
   through `apply_external_pitching_values.py` using
   `data/manifests/t2_pitching_external_comparison_template.csv`.

---

## Freshness gate `missing_review_wpa`: 30-day operational window (2026-12-23)

**Status**: Policy codified (`f1d80813`). Historical gap accepted.

`daily_review_batch` generates `리뷰_WPA` summaries only for same-day games
whose relay validation is trusted, and it does not backfill historical seasons
(283 rows total in `game_summary`, including 111 across Aug-Oct 2026).
`src/services/freshness_gate.py::_check_review_summary` now restricts the
`missing_review_wpa` check to games within the last 30 days
(`REVIEW_WPA_WINDOW_DAYS`), while undated rows are still checked. This aligns
the gate with its 12-hour operational freshness SLA; historical seasons
without `리뷰_WPA` remain a known limitation rather than a freshness failure.

---

## QualityGate row selection, 0-PA appearances, and team rollup preservation (2026-12-23)

**Status**: Documented; no gate-rule rewrite.

- **Traded-player single-row selection (1 case across 45 seasons):**
  `QualityGate._cumulative_map` deterministically collapses multiple rows per
  player-season to one row before comparing against the player's full-season
  game sum. Across all 45 seasons, only **1** mismatch is a pure multi-team
  split illusion (`2001` player `2453`: `LG` 59 outs + `SSG` 86 outs = 145,
  matching the game sum; the rows are also noted in the pitching section
  above). Keeping the determinism contract avoids weakening the source-priority
  and duplicate-code tiebreaks; traded-player splits are read by summing valid
  distinct-team rows operationally.
- **0-PA pitcher batting appearances (3 cases):** `2018` 함덕주 (3G),
  `2018` 장필준 (1G) and `2023` 고우석 (1G) appear in `game_batting_stats` with
  `0 PA / 0 AB / 0 H`. All-zero `player_season_batting` rows are intentionally
  not created, so the gate's `Missing cumulative record` for these three is
  expected. Genuine missing rows created on 2026-12-23 (4 rows: `2017` 박성한
  4 PA, `2007` 신승현 3 outs, `2014` 박정배 105 outs, `2025` 서진용 4 outs)
  used `--create-missing` with two guards; backup
  `season_row_create_20261223T011023.csv`.
- **Team rollup preservation after the 4-row creation:**
  `recalc_team_stats --save` was intentionally withheld for `2014` and `2025`.
  It would reconcile `2014` SSG (+105 outs) and `2025` SSG (+4 outs) but would
  overwrite official team W/L (`2014` 65/70, `2025` 76/68) with incomplete
  player-summed W/L (`73/82`, `46/31`).

---

## All-Star game stats are not merged into regular-season rows (2026-12-23)

**Status**: Investigated; no regular-season stat contamination found, no
season-stat repair made.

### What was asked
Whether an All-Star game (`EA`/`WE`) line was summed into a player's
regular-season `player_season_*` row, which would justify subtracting it.

### What was measured
- **No `EA`/`WE` season rows exist today** in `player_season_batting`,
  `player_season_pitching`, `team_season_batting` or `team_season_pitching`:
  0 rows for `TRIM(team_code/team_id) IN ('EA','WE')`, for the upper-cased form,
  for a `LIKE '%EA%'/'%WE%'` probe, and for `canonical_team_code` (13 All-Star
  games exist in `game`, 2010-2026). An earlier check on 2026-12-22 recorded
  11/23/9/13. That figure is not reproducible under any of those filters now and
  is kept as a dated observation, not as a count of rows removed since. The RAG
  index still holds ACTIVE chunks keyed to EA/WE player-season identities
  (14 batting, 24 pitching); of those player-seasons 11 now exist under a real
  team code and 27 have no season row left, so the rows were re-keyed or removed
  at different times rather than missed by a filter.
- Every `league = 'REGULAR'` row of a player who appeared in an All-Star game
  was classified against the regular-season game sum. **Exact All-Star
  contamination was 0 rows** (`stored - regular` matching the All-Star line
  across games, PA/outs, AB/ER and hits/SO together). Batting: 90 clean, 172
  review. Pitching: 62 clean, 119 review.
- A second pass looked at the 25 rows whose PA/outs difference happened to
  equal the All-Star line (batting 4, pitching 21). In every one of them
  **`games` delta = 0 while the All-Star appearance is 1**: season `games`
  does not include the All-Star game. The numeric match is a coincidence -- a
  one-inning game-sum gap matches a typical one-inning All-Star outing, and a
  small PA gap matches an All-Star plate appearance.

### Conclusion
Do not apply automatic All-Star subtraction; the All-Star contamination
hypothesis is closed. Remaining deltas belong to the pre-existing season-row vs
game-sum gap documented in the pitching section above and in
`H07-SEASON-TOTALS-RECONCILIATION` below.

---

## Per-batter doubles and triples: a collection-path gap, not a source gap (2026-10-22)

**Status**: Root cause found and the crawler fixed. The already-stored rows
still need a backfill (2026) or a re-crawl (2021-2025).

### What was wrong

`game_batting_stats.doubles` and `.triples` are zero for every Naver-sourced
game (all of 2026) and for every KBO-page-sourced game from 2021 onward. It
looked like a source limitation, but the split exists in the source and the
collection simply discarded it:

- The Naver record API's batter rows carry `hit` (the hit total) and no
  doubles or triples field.
- The KBO boxscore's per-batter table carries only 타수/안타/타점/득점/타율.
- Both carry the **inning-by-inning breakdown**, which does spell the split
  out: `<position>2` is a double, `<position>3` a triple, `<position>안` a
  single, `<position>홈` a home run. A cell holds one plate appearance, and
  a batter who batted twice in an inning has both results separated by `/`.

### What was done

`src/utils/inning_cells.py` decodes that vocabulary and
`src/crawlers/game_detail_crawler.py` counts the base hits from it, for both
the Naver and the KBO page paths. The decoding was checked against the
sources' own per-game player lists: 755 of 781 games agree exactly, and
every remaining game went to an extra inning, whose cells are not part of the
nine-inning breakdown.

`src/cli/backfill/backfill_base_hits_from_innings.py` re-derives the counts
from the breakdown already stored on each row. It is read-only unless
`--apply` and `KBO_ALLOW_BASE_HIT_BACKFILL=1` are both given. For 2026 it
covers 2,482 rows, adding 2,464 doubles and 220 triples.

### What is still missing

- Extra innings (10th and beyond) are not stored, so doubles and triples hit
  there stay uncounted until those games are crawled again.
- 2021-2025 stored rows carry no inning breakdown, so the backfill cannot
  reach them; they need a re-crawl.

---

## 1982 Season: scores restored, but 482 rows held every game twice (2026-10-12)

**Status**: Duplication merged — 241 canonical games with scores, winners and
stadiums. The per-player bodies are absent and stay reported as absent.

### What was wrong

1982 held **482 rows for 241 games**. Every game appeared twice, as opposite
home/away rows under different game ids:

```
19820327MBSS0  UNRESOLVED_MISSING  away=SS home=MB  winner —    metadata —
19820327SSMB0  CANCELLED           away=SS home=MB  winner=MB   metadata —
```

`game_id` encodes the home team first, so `MBSS0` says home is MBC and `SSMB0`
says home is Samsung. The KBO schedule crawl and the namu.wiki answer-set apply
each contributed one row, and `apply_season_to_db.py` `delete_existing` removed
only one of the pair. The segment rule in that script is the likely cause — MBC
is the only three-letter team and gets shortened to `MB` (line 31 comment).
**1983 onward has zero such duplicates.**

### What was done

Merged rather than deleted, so the collected data followed the id that follows
the convention:

| Step | Rows |
|---|---|
| `game_metadata` moved to the canonical id | 241 |
| `winning_team` moved to the canonical id | 240 |
| duplicate rows set `is_primary = false` | 241 |

**No row was deleted.** The canonical set is identified by
`data/archives/1982_answer_set_final.json`; its 241 game ids match the database
exactly on date, teams and score. Pre-change snapshot:
`data/archive/1982_dedup_backup_20261012_124010.json`. To reverse:

```sql
UPDATE game SET is_primary = true
WHERE NOT is_primary
  AND REPLACE(CAST(game_date AS TEXT), '-', '') LIKE '1982%';
```

1982 is now `241 games, 241 scores, 240 winners (one 7-7 draw), 241 stadiums`.
`UNRESOLVED_MISSING` is kept deliberately: the bodies are still missing and
reporting the season as complete would hide that.

### Why the bodies cannot be collected

`scripts/historical/1982_namu_boxscores.py:155-192` reads the `R` (runs) column
of the score table and nothing else. Its own saved output confirms it —
`1982_namu_raw.json` carries exactly `date, month_doc, score1, score2, stadium,
team1, team2, team_doc`. No batter, pitcher or inning line was ever read, and
the same holds for the raw files of 1990, 1992–1995 and 2000, so this is a limit
of the collection path rather than of the 1982 season.
`namu_season_boxscores.py` reads one step further (team-level inning lines, with
an `r_mismatch` marker for R-column errors) but still no individual records.

### Coverage by era (measured 2026-10-12)

| Season | Games | Innings | Batter records |
|---|---|---|---|
| 1982 | 482 rows / 241 games | 0 | 0 |
| 1983–2000 | 7,996 | **0** | 0 |
| 2001–2026 | 18,915 | 12,005 | 11,984 |

**The 1983–2000 gap is the wider one.** `game_inning_scores` holds nothing
before 2001, while 7,996 games sit in that era. Re-collecting 1982 would add
nothing — its raw has no inning field at all.

The 1983–2000 raw files are more promising but **not usable as they stand**.
Eleven of those seasons (1983–1988, 1991, 1996–1999; 8,987 boxes) carry an
`inning_sum1/2` field, but that is the **team's run total**, not the inning
line: it equals `score1/2` in 8,886 of 8,987 boxes (98.9%), and the remaining
101 are the `r_mismatch` cases the parser flags when the R column disagrees with
the summed innings. `namu_season_boxscores.py:529-533` does read the per-inning
cells (`for cell in r[1:r_idx]`), sums them, and then **discards the individual
values**, keeping only the total.

So `game_inning_scores` cannot be backfilled from the archived raw files — the
per-inning numbers it needs were never saved. Filling it requires re-collecting
the source pages and changing the parser to keep `cell` rather than just its
sum. Both need a source-availability decision first (namu.wiki robots/ToS),
which this document does not presume.

---

## 1982–2000 Historical Seasons: Synthetic → Measured (namu.wiki boxscores) Replacement (2026-08-28)

**Status**: ✅ Resolved — 1982~2000 과거 19개 전 시즌 정규시즌 경기결과(8,237경기)를 합성 데이터에서 실측으로 100% 교체 완료.

**배경**: KBO 공식 채널은 2000년 이전 시즌 경기별 기록을 제공하지 않고, 스탯티즈
(1982 일정 404/로그인 필요)와 위키백과(경기별 점수 미기재)는 부적합이었다.
나무위키 팀별 월별 문서의 박스스코어가 유일한 경기별 실측 소스로 확정되었다.

**단일 소스**: `https://namu.moe/w/{팀 문서명}/{연도}년/{월 문서}` 기반 수집 및
`scripts/historical/namu_season_boxscores.py`를 통한 파싱/검증. 캘린더 표는 날짜
시프트/스코어 방향 혼재로 박스스코어의 날짜/스코어를 진실로 취급.

**교체 내용** (local SQLite + PostgreSQL 운영 DB 동일 적용):
- 1982~2000 과거 19개 시즌 총 **8,237경기** 실측 정답셋 DB 적재 (`season_id=YYYY00`, `game_status=COMPLETED`).
- 19개 시즌 전체 `game_metadata` 8,237건 생성 및 `stadium_code` 정규화 완료 (NULL 구장 0건).
- 위키백과 공식 최종순위(승/무/패) 앵커 대조 전 시즌 100% 일치 (총 86 무승부 및 더블헤더 정밀 반영).
- 잔여 7개 시즌(1990, 1992, 1995, 1996, 1997, 1998, 1999 — 총 3,468경기) 교체 완료로 과거 19개 시즌 전수 해결.

**재현 파이프라인**: `scripts/historical/namu_season_boxscores.py` (`--year YYYY --verify-only`),
`scripts/historical/apply_season_to_db.py` (`--year YYYY --apply`),
`scripts/maintenance/backfill_historical_stadium_codes.py` (`--all --apply`).
산출물: `data/archives/{YYYY}_answer_set_final.json`, `data/archives/oci_{YYYY}_pre_replace_backup.json`.

**제한**: 선수 레벨 세부 경기 스탯(타자/투수 세부 기록)은 해당 과거 시즌들에 존재하지 않음 (팀/경기 레벨 스코어 및 순위 중심 실측). 나무위키 원본 오기(박스 복사)를 캘린더/이닝 대조로 감지해 DROP_BOXES/SCORE_FIXES 규칙으로 교정함.

## Supabase Migration Cleanup (2026-07-25)

**Status**: Retired integration path removed from the repository.

The runtime and CI pipeline use local SQLite and the OCI PostgreSQL-compatible target;
there are no active references to `SUPABASE_DB_URL`, Supabase workflows, or the removed
`scripts/supabase` helpers. The obsolete Supabase migration chain, inspection/fix
scripts, and their tests were removed together so the repository does not present an
unsupported second schema authority.

This cleanup does not delete or modify any external Supabase project. If a historical
Supabase database must be recovered, use the migration files from the pre-cleanup git
history and treat that recovery as a separate migration project.

---

## Summary

| Category | Status | Coverage |
|----------|--------|----------|
| Game season_id | ✅ Resolved | 100% (0 orphan) |
| Game team codes | ✅ Resolved | 100% (0 legacy) |
| game_metadata stadium_code | ✅ Resolved | 100% (0 NULL) |
| player_season team_code | ⚠️ Source-limited residuals classified | Integrity checks distinguish raw missing rows from unresolved rows; no source-limited row is written back as a guessed team |

---

## player_season team_code Source-Limited Residuals (2026-08-23)

**Status**: Known source-limited rows are accepted by the integrity checker; unresolved regular-season rows remain blocking.

The local SQLite audit on 2026-08-23 found 19 rows with no usable `team_code`:

- 7 rows from the 1982 `OFFICIAL_ARCHIVE` player-level source (3 batting, 4 pitching).
- 12 rows whose only same-season player-game evidence is the All-Star `EA`/`WE` raw team code (6 batting, 6 pitching).

The configured database can contain a different count as source coverage changes. The policy is evidence-based and does not whitelist player IDs.

**Classification policy**:
- A 1982 row with `source = OFFICIAL_ARCHIVE` is source-limited because the archive does not provide a reliable player-to-team mapping for these rows.
- A missing season row is source-limited when its same-season player-game rows contain only `EA`/`WE` and no regular team code. These are All-Star participation records, not canonical regular-season team assignments.
- Rows with no evidence, conflicting evidence, or regular-season evidence that cannot be resolved remain unresolved and fail the integrity check.

**Backfill safety**:
- `scripts/maintenance/backfill_season_team_codes.py` remains conservative and writes only when `--apply` is explicitly provided.
- All-Star-only `EA`/`WE` evidence is reported as `source_limited_all_star` and is never written as a canonical season team code.
- Ambiguous or evidence-less rows remain unchanged.

**Integrity/report behavior**:
- `data_integrity_checker` reports `batting_null` and `pitching_null` as raw missing counts, while `source_limited` and `unresolved` make the decision explicit.
- The `season_stat_team_code` check passes when `unresolved = 0`, not when raw missing count is zero.
- `gap_report` keeps raw missing rows visible, but alerts only when the unresolved rate exceeds `SEASON_TEAM_CODE_GAP_ALERT_RATE` (default 10%).

**Mitigation**: When aggregating player stats by team, filter out NULL team_code rows:
```sql
SELECT team_code, COUNT(*), SUM(games)
FROM player_season_batting
WHERE team_code IS NOT NULL
GROUP BY team_code;
```

**Read-only verification**:
```bash
DATABASE_URL=sqlite:///./data/kbo_dev.db \
  venv/bin/python -m src.cli.data_integrity_checker --date YYYYMMDD --json
DATABASE_URL=sqlite:///./data/kbo_dev.db \
  venv/bin/python -m src.cli.gap_report --dry-run --no-alert
DATABASE_URL=sqlite:///./data/kbo_dev.db \
  venv/bin/python -m scripts.maintenance.backfill_season_team_codes --table all
```

Do not add `--apply` during source classification. A source-specific remediation decision is required before any data mutation.

**Database propagation**: The backfill is dialect-agnostic (roster lookup uses SQLAlchemy `extract` instead of SQLite `strftime`) and runs against the configured `DATABASE_URL`. The local development database already has the approved fix applied.

**OCI verification (2026-07-20)**: The renewed mTLS wallet at
`/Users/mac/keypair/Wallet_EFH9M9C9H109963K 2` restored OCI connectivity. OCI contained
three NULL `player_season_batting.team_code` rows for 2021: 이대은 (2365), 김지용
(60181), and 김건태 (60339). The OCI-aware backfill used `game_batting_stats` when
`player_game_batting` was absent and applied two unambiguous current-team resolutions:
이대은 → `KT`, 김지용 → `DB`. 김건태 remains the sole OCI residual because no team or
career evidence exists. `player_season_pitching` had zero NULL team-code rows.

**OCI quality verification (2026-07-20)**:
- The regression pack now runs against OCI after adapting the shared engine, Oracle
  `FETCH FIRST`, `TO_CHAR`, and the `source`/`data_source` schema alias. Nine of ten
  checks passed for 2021; the remaining `era_range` check found two rows (박관진 73 and
  강경학 1352) with extreme ERA values and no innings basis. No automatic stat repair was
  applied.
- The statistical quality gate runs without schema errors, but team-season totals and
  player-season sums disagree substantially in OCI for 2021. This is a data-scope/source
  reconciliation issue, not a team-code backfill failure, and remains a separate audit
  item.
- The read-only local game-level audit confirms that `player_game_pitching` is not a
  complete 2021 source: it covers 50 games versus 1,440 games in `game_pitching_stats`,
  with no duplicate `(game_id, player_id)` rows. It therefore cannot explain or repair
  the official staging difference of 18 outs and 18 earned runs.
- A read-only `recalc_team_stats --season 2021 --dry-run` confirmed that the OCI
  `team_season_*` rows are partial (roughly 30-65 games per team), while the
  `player_season_*` rollups contain near-full-season totals. OCI also lacks
  `team_standings_daily`, so the dry-run cannot safely derive team W-L-T values. Do not
  apply the team-stat recalculation until the source scope and standings source are fixed.
- A live, no-write probe of the KBO legacy team pages returned complete 2021 batting and
  pitching tables: 10 teams with 144 games each. The crawler previously accepted a
  stale current-season table because the asynchronous season change was not awaited.
  It now requires a successful season selection, complete team coverage, and completed
  season game counts before accepting the page; accepted rows are marked
  `extra_stats.source = kbo_team_page`.
- The official team source is usable. A read-only 2021 staging run now collects 394
  batting rows and 308 pitching rows. Batting global totals reconcile exactly with the
  official team table; pitching innings now reconcile exactly after preserving the raw
  KBO innings notation. Earned runs differ by 18 (`6243` team versus `6261` player)
   because the official team and player sources use different attribution semantics.
   Earned runs, stolen bases, and caught stealing differences are retained as
   `semantics_exempt_diff` and do not block the quality gate or synchronization.
   Individual impossible-stat checks, including `ER > R`, still block synchronization.
- Team-level player splits previously differed because the public player table did not
  have a safe multi-team season key in the existing schema. The player batting and
  pitching crawlers now preserve `(player_id, team_code)` rows when `by_team=True`, and
  the season-stat unique key includes `team_code`. OCI migrations 048, 049, and 050 are
  applied to the PostgreSQL sync target; the legacy unique constraint/index that could
  collapse team splits has been removed there.
- The pitcher collector now waits for the delayed team-filter postback and returns to
  page 1 before selecting the next team. The live 2021 probe verified complete team
  page traversal; the subsequent approved local/OCI application is recorded below.
- A 2021 team-filter batting probe returned 362 split rows versus 394 global rows. The
  crawler now preserves the complete `(player_id, team_code)` rows it receives rather
  than overwriting a player with the last team encountered; source coverage remains
  visible in the staging report. SQLite migration 047 and OCI migrations 048-050 add
  `team_code` to the logical season-stat unique key and remove conflicting legacy keys.
- A read-only 2026 staging probe on 2026-07-25 collected 297 batting rows and 271
  pitching rows with complete 10-team coverage. Official pitching global totals
  reconcile exactly for innings, hits, runs, home runs, walks, and strikeouts; the
  earned-run difference is 17 (`4157` team versus `4174` player) and remains a
  non-blocking source-semantics difference. Team-level pitching still has a 72-out
  HH/KIA split discrepancy, so the staging result is not ready for synchronization.
- Official batting staging is not ready: team totals exceed the collected player rows
  substantially (for example, 31,610 team AB versus 28,434 player AB), and
  `plate_appearances`, stolen bases, and caught stealing are unavailable from the
  current-season team source. The probe wrote only `/tmp/kbo_official_2026_20260725.json`
  and did not modify the database.

### 2026 Team/Player Rollup Source Policy (updated 2026-07-25)

**Status**: Local 2026 quality gates pass after aggregate-key remediation. The current
`team_season_*` rows are derived operational rollups and are marked
`extra_stats.source = player_rollup`; they are not treated as an independent official
KBO source.

The original mismatch came from older `recalc_player_stats` payloads that populated only
`canonical_team_code`. Because the logical UPSERT key includes nullable `team_code`,
repeated runs inserted duplicate `AGGREGATED` rows. The repair now writes both team keys
and removes only stale `AGGREGATED` rows from the target season when `team_code` is NULL
and `canonical_team_code` is populated.

The 2026 remediation removed 650 stale batting rows and 556 stale pitching rows, then
upserted 325 batting and 278 pitching aggregates. No duplicate `AGGREGATED` logical key
remains in the local 2026 regular-season tables. The quality gate and regression pack
both pass after the repair.

**Source policy**:

- `player_rollup` is the current derived operational source for local team-season rows.
- Official KBO team-page results remain staging evidence from
  `stage_official_season_stats`; they must not silently overwrite the derived rows.
- A future official-source promotion requires complete team coverage, explicit handling
  of unavailable fields, and a recorded comparison for earned-run semantics.
- Do not use `--truncate` against the canonical database to remove pre-existing source rows
  during routine season-stat synchronization; routine updates must remain idempotent.

### 2026-07-25 Manual Collection Policy (confirmed 2026-07-25)

**Status**: Manual confirmation and manual execution are required for same-day game
collection. Automatic polling must not start the collection pipeline.

Before collecting, confirm all target games are terminal and have scores in the local
schedule. Then run the target-game pipeline explicitly:

```bash
venv/bin/python -m src.cli.data_integrity_checker --date 20260725 --json
venv/bin/python -m src.cli.collect_games --year 2026 --game-ids "<completed-game-ids>"
venv/bin/python -m src.cli.recalc_player_game_stats --date 20260725 --save
venv/bin/python -m src.cli.recalc_player_stats --season 2026
venv/bin/python -m src.cli.recalc_team_stats --season 2026 --save
venv/bin/python -m src.cli.quality_gate_check --year 2026
venv/bin/python -m src.cli.data_quality_regression_pack --year 2026 --json
venv/bin/python -m src.cli.freshness_gate --days 7 --json
venv/bin/python -m src.cli.quality_gate_check --year 2026
```

The `player_rollup` team-stat policy remains in force during this pipeline. Do not
promote official KBO staging rows or use OCI `--truncate` as part of the daily manual
collection.

---

## Historical Certification Gate Violations (H01 / H07) — 2026-10-20

**Status**: Documented — 45-season audit reveals violations in past seasons; does NOT affect current (2026) production pipeline.

### H01-SCHEDULE-COVERAGE: COMPLETED games with NULL scores (3,700+ violations, 25 seasons)

**Affected seasons**: 2001~2019, 2021~2025  
**Violation**: `game_status = 'COMPLETED'` but `home_score` / `away_score` are NULL  
**Root cause**: Schedule parent rows backfilled (2026-07-19), but boxscore detail never collected for these games.

| Season | Violations | Total Games | Detail Coverage |
|--------|------------|-------------|-----------------|
| 2001   | 334        | 532         | 166 (31%)       |
| 2002   | 399        | 532         | 133 (25%)       |
| 2003   | 399        | 532         | 133 (25%)       |
| ...    | ...        | ...         | ...             |
| 2021   | 31         | 897         | 754 (84%)       |

**Remediation path** (requires explicit decision):
```bash
# 1. Identify missing game IDs per season
python3 -m src.cli.historical_coverage_report --year 2001 --json

# 2. Collect boxscores for missing games (if source available)
python3 -m src.cli.collect_games --year 2001 --game-ids "<missing-ids>"

# 3. Recalculate player/team stats
python3 -m src.cli.recalc_player_stats --season 2001
python3 -m src.cli.recalc_team_stats --season 2001
```

**Current decision**: Past seasons (pre-2026) are archival; no automatic backfill scheduled. Current season (2026) passes H01.

---

### H07-SEASON-TOTALS-RECONCILIATION: Game stat sums ≠ Season totals (4,000+ violations, 12 seasons)

**Affected seasons**: 2011~2016, 2020~2025  
**Violation**: `SUM(game_batting_stats.hits) != player_season_batting.hits` (and HR)  
**Root cause**: Season totals (`recalc_player_stats`) not re-run after boxscore additions/corrections.

| Season | Violations | Checked Players | Detail Coverage |
|--------|------------|-----------------|-----------------|
| 2011   | 380        | 719             | ~80%            |
| 2021   | 380        | 719             | ~84%            |
| 2022   | 278        | ~720            | ~88%            |
| 2025   | 575        | ~720            | ~92%            |

**Remediation path**:
```bash
# Per affected season:
python3 -m src.cli.recalc_player_stats --season 2021
python3 -m src.cli.recalc_team_stats --season 2021
python3 -m src.cli.quality_gate_check --year 2021
```

**Current decision**: 
- 2026 season: PASSES (recalc runs daily in daily_sync)
- Pre-2026: Documented debt; batch recalc can be scheduled if needed

---

## Historical Data Coverage (2001-2009)

**Status**: Schedule coverage backfilled; scores and detail are source-limited (see below)

### 2001~2010 game scores are absent, and no reachable source has them (confirmed 2026-10-30)

2,712 completed games from 2001~2010 have `away_score`/`home_score` NULL. They also
have **no inning rows and no events** — so the score cannot be derived from what is
stored (a game id is all there is). The 126~248 games per season that do carry detail
are a different set; they have scores already.

Sources checked for the missing scores, and why each fails:

| Source | Result |
| --- | --- |
| KBO GameCenter | Has the scores; `robots.txt` is `User-agent: * / Disallow: /` |
| Naver record / schedule / relay | 404 / `games=0` / empty — those seasons were never served |
| 나무위키 team season docs | Season page holds a month-by-month fixture list but **no scores** (measured: `KIA 타이거즈/2005년`, 0 date strings, 2 score patterns) |
| 위키백과 (`2005년 한국 프로 야구`) | 92KB, 4 tables, **9 score-like patterns** — standings and finals, not game results |
| Wayback Machine | 48 game pages total (2003: 3, 2004: 45) |
| LOPES `KBO_light.csv` | Repository covers **2008~2022** only; the HUF `lopes.hufs.ac.kr` host is unreachable |
| 야구나라 | Game pages exist from **2025-05-01** onward |
| 스태티즈 | `Allow: /` and `Disallow: /` both present for `*`; RFC 9309 takes the more restrictive rule, and AI crawlers are named and refused |

**Consequence**: a score for these games requires an outside source — the printed
yearbook (library reading room), a Sports2i licence, or news box scores (BigKinds).
`scripts/maintenance/import_season_boxscores.py` converts such a source into the
archive payload `src.cli.collection.ingest_historical_archive` reads; see
`Docs/runbooks/HISTORICAL_IMPORT.md`. Until then the `game` chunks render these as
**"결과 미상"** (result unknown) rather than inventing a score, and the answer layer
returns "제공된 기록에서 확인할 수 없습니다".

#### The window closed on 2026-08-05 (measured 2026-10-30)

The scores were reachable and were not collected. `www.koreabaseball.com/robots.txt`
as recorded in `Docs/robots/`:

| Snapshot | `User-agent: *` |
| --- | --- |
| 2026-06-26 | `Disallow: /Manager` — the GameCenter pages were **allowed** |
| **2026-08-05 21:48** | **`Disallow: /`** — everything is refused |
| 2026-10-29 | `Disallow: /` (unchanged) |

During the allowed window (2026-06-29 ~ 07-18) the crawler visited those pages and
stored what it was asked for: `game_metadata.source_payload` holds `stadium`,
`attendance`, `start_time`, `end_time`, `game_time`. **It holds no score field** —
the score was never part of what that pass collected. So the data was available for
about seven weeks and the pass that ran then did not ask for it.

Nothing in the repository may collect it now. `compliance.is_allowed` refuses the
whole host, and `KBO_ALLOW_ROBOTS_OVERRIDE` / `KBO_IGNORE_ROBOTS_TXT` are **not** set
in `.env` — turning them on would be a policy decision, not a bug fix.

**Corrected 2026-10-30 — the ledger's 1,737 rows are not 1,737 calls.** An earlier
note in this file said the repository "called the refused host 1,737 times". That
reading was of `source_url`, and it was wrong. Measured:

| Rows | `checkpoint.outcome` | `records_read` | Reality |
| --- | --- | --- | --- |
| 1,048 (10-10 ~ 10-29) | **`source_limited`**, reason `kbo_robots_blocked` | 0 | **Never fetched.** `preview_crawler` checks `compliance.is_allowed` before fetching, records the refusal as a checkpoint and returns without a request — "A policy refusal is not a data outcome and not a failure: the source was never consulted." That wording is in the code because this used to land as `FETCH_HTTP_ERROR` with a retryable dead letter (BUG-015, 77 exhausted letters that could never succeed). |

So the repository does respect the refusal, and `source_url` on a ledger row means
"the URL this run was about", not "a request that was made". Re-confirmed live:
`compliance.is_allowed` returns False for both `GetKboGameList` and the GameCenter
page, and logs the block.

#### The 690 rows: a fixed defect, measured (2026-10-30)

The note that used to sit here called these rows unexplained. They are explained, and
the explanation is **not** "the refusal went undetected".

**They are the pre-fix classification of a block.** `fe612367` (2026-10-10 17:37 KST)
is titled "record a policy refusal as a policy refusal, not a fetch error", and its
diff shows the pre-fix `_fetch_api_json` **already** checked
`compliance.is_allowed(url)` and returned `None` before touching the transport. The
defect was that the refusal left no marker, so the caller read `None` as "no preview
data", `_date_is_confirmed_empty` returned False, and `track_crawl_run` recorded
`FETCH_HTTP_ERROR` with a retryable dead letter.

**No request was made — 689 of 690 runs took under 5 seconds.** Measured on the same
period:

| Group | Runs | p50 | max |
| --- | --- | --- | --- |
| `failed` (the 690) | 690 | **0.01 s** | 23.05 s |
| `source_limited` (post-fix) | 1,048 | 0.04 s | 11.17 s |
| `schedule` (a crawler that really fetches) | 564 | — | avg **32.93 s** |

A blocked call is an in-memory `can_fetch` after the policy is loaded; a real request
against this host costs tens of seconds. 689 runs sit in the 0–5 s bucket.

**One run cannot be resolved from the ledger** (`id=1155`, 23.05 s, 2026-10-09
14:15:10 UTC). Its immediate neighbour took 3.75 s while every other run took
hundredths of a second, which is the shape of a cold start (first `robots.txt` fetch,
10 s timeout, plus pool/DB setup) rather than of a completed request — a completed
request would have produced previews, and the checkpoint says `previews: 0`. The
scheduler's own log would settle it; that log lives on the scheduler host, not here.

**It was three dates, retried.** The 690 runs cover only **20261010, 20261011 and
20261012** — the same three dates every five minutes for two days, all of which hold
games. 115 preview dead letters were produced and are now `ignored`.

**The fix was deployed between 16:50 and 18:37 UTC on 2026-10-10.** Last `failed` row
is 16:50:00 UTC; first `source_limited` row is 18:37:39 UTC. Since then: **1,055
`source_limited` runs, 0 failures, for 20 days** (re-measured 2026-10-30 09:30 KST; the
count grows by roughly one run per 30-minute cycle). The defect is historical, not
reproducible.

**No bypass path exists today, re-verified independently (2026-10-30).** `src/crawlers/`
holds 32 modules that name `koreabaseball.com`; 29 of them call the policy
(`is_allowed` / `is_allowed_sync`), and the three that do not are not crawlers
(`http_client.py` is the transport, `selectors.py` and `run_vocabulary.py` are
constant tables). Checked the other way round, against the ledger: five crawlers
other than `preview` have run with a KBO URL as their target since the fix
(`game_detail` 37 runs, `schedule` 35, `roster_transactions` 23, `player_movement` 20,
`team_history` 1) and **all five consult the policy** before fetching
(`game_detail_crawler.py:588,1376`, `schedule_crawler.py:439,453`,
`roster_transaction_crawler.py:184,591`, `player_movement_crawler.py:104`,
`team_history_crawler.py:110`). A row's `source_url` names the run's target, not a
request that was made -- that is the same reading error the 1,737 figure came from.

The policy fails closed: Python 3.14's `RobotFileParser.can_fetch` returns **False** on
an unparsed file, and `_ensure_loaded` parses `Disallow: /` when the fetch returns a
non-200 or raises.

**What is structural rather than guaranteed**: the check lives in each crawler, not in
`CrawlerHttpClient`. The shared transport validates the URL and redirect targets but
never asks the policy (`grep compliance src/crawlers/http_client.py` returns nothing), so
a new crawler that forgets the guard would fetch. Nothing is violating that today; it is
the reason the per-crawler check has to be part of review rather than assumed from the
transport. **A regression test closes this specific gap**:
`tests/crawlers/test_kbo_host_guard_follows_the_crawlers.py` AST-scans every module under
`src/crawlers/` that names a KBO host and requires a call to the shared compliance object
(`is_allowed`, `is_allowed_sync`, `check_url`, `check_url_sync`) or a written reason in its
`EXEMPT` map, the way `tests/monitoring/test_selector_gate_follows_the_crawlers.py` binds
selectors to code. The four current exceptions are the shared transport, a reason-string
module, the documented schedule fallback, and a selector-constants module; stale exemptions
fail too.

**The scope limit is a separate, deliberate gap**: `compliance.is_allowed` answers only
for `koreabaseball.com`. `_is_same_site` returns False for every other host and the method
then returns `True`, so a club site or a stadium page is treated as allowed because
nothing looked (`src/utils/host_policy.py` records those policies and says so in its own
docstring: "That is an assumption reported as a fact"). Enforcing the recorded policies is
a policy decision with its own consequences, not part of this finding.

**The 1,737 → 1,738 difference was a new run, not a counting change.** Row `id=9794`
(`target 20261030`, 2026-10-29 18:13:15 UTC) was written between two measurements taken
minutes apart. Every row for this URL is after 2026-08-05, so the earlier "1,737 since
08-05" figure was simply a snapshot taken one run earlier.

**Remaining options**: a KBO data permission, or an outside dataset (yearbook OCR,
Sports2i licence, news box scores). A robots change on KBO's side would reopen the
crawler path as-is.

**Result**: The 2026-07-19 schedule backfill increased parent game rows from 1,430 to
4,688 across 2001-2009. Annual counts are now 504-544, with no duplicate game IDs and
no NULL game dates. `ScheduleCrawler` with no series filter traverses exhibition,
regular-season, and postseason series.

**Remaining limitation**: This pass backfilled schedule parent rows only. Historical
boxscore detail, player game stats, and PBP coverage are not complete. A read-only audit
found the following distinct-game coverage in the local SQLite database:

| Season | Parent games | Boxscore detail | `game_events` | Player-game batting | Player-game pitching |
|--------|--------------|-----------------|---------------|---------------------|----------------------|
| 2001 | 544 | 166 | 0 | 164 | 163 |
| 2002-2004 | 532 each | 133 each | 0 | 133 each | 133 each |
| 2005-2007 | 504 each | 126 each | 0 | 126 each | 126 each |
| 2008 | 504 | 231 | 0 | 231 | 231 |
| 2009 | 532 | 246 | 0 | 246 | 246 |

The detail/stat rows therefore cover only a subset of the new parent schedule rows, and
`game_events` has no matching rows for these seasons. Do not run a full historical stat
recalculation until a separate detail/stat/PBP backfill plan is reviewed.

**Source probe (2026-07-19)**: A read-only `GameDetailCrawler` pilot against missing 2001
games was inconclusive. `20010405LTHU0` timed out waiting for boxscore selectors;
`20010412OBHD1` returned a partial payload (2 hitters, 2 pitchers, 4 summaries); and
`20010412OBHD2` returned a payload with empty hitter/pitcher arrays. None of these probes
saved game rows. The Naver relay API returned HTTP 404 and `relay_not_found` for
`20010412OBHD1`. Do not start a batch detail or PBP backfill from these results without
an explicit completeness predicate and an alternate historical source.

**Public-source probe (2026-07-19)**:
- One missing terminal game from each season (2001-2009) was checked with
  `scripts/fetch_kbo_pbp.py --dry-run`.
- KBO and Naver legacy paths were classified as unsupported/timeout for every sample;
  import and manual manifests had no matching entries.
- A direct GameCenter detail attempt for `20010405LTHU0` returned the common shell but
  no boxscore selectors and saved no detail rows.
- No bulk historical crawl should run until an archive payload or import manifest is
  available. The sample probe report is kept outside the repository runtime data tree.

**Coverage measurement and collector status**:
- `src.cli.historical_coverage_report` is the read-only coverage tool for this gap. It
  reports per-year and per-series terminal-game coverage, missing game IDs, and coverage
  percentages for lineups, boxscores, player-game stats, events, and PBP.
- `LegacyGameDetailCrawler` (`src/crawlers/legacy_game_detail_crawler.py`) and
  `historical_boxscore_import` (`src/cli/historical_boxscore_import.py`) are now
  fully implemented. They provide maintained HTML boxscore parsing and manifest-driven
  backfill capabilities (`--dry-run` and `--save` with strict quality gates).
- `scripts/crawl_2009_game_details.py` has been updated to use `LegacyGameDetailCrawler`.

**Future backfill acceptance gate**:
- Boxscore/statistical backfill must contain both away/home hitter rows and both
  away/home pitcher rows. Metadata-only or scoreboard-only recovery is not sufficient
  for statistical aggregation.
- PBP backfill must pass final-score validation and inning-continuity validation. A
  minimum event-count threshold should be calibrated from a known-good payload before
  it is applied to historical games.
- Archive imports must use a manifest with matching season, capture timestamp, and
  SHA-256 checksum. Failed source probes remain dry-run reports and must not write
  partial rows.

---

## Team Code Normalization

**Status**: Completed 2026-06-30

**Mapping**: All legacy codes now canonical:
- OB, DO → DB (두산)
- SK → SSG
- HT → KIA
- WO, NX, KI → KH (키움)
- BE, HE → HH (한화)
- MBC → LG
- SM, CB, TP → HU (현대, historical)

**Reference**: `team_code_map` table (459 entries, complete since 2026-06-28)

### `game` rows carry both era and current codes in 2011~2020 (accepted 2026-10-28)

**Status**: Accepted — deliberately left as it is

**What it is**: inside one `game` row the team columns can disagree on spelling
while naming the same franchise. Measured for 2018:

| Column | Era codes | Current codes |
| --- | --- | --- |
| `away_team` / `home_team` | `SK` 146, `KH` 142 | `SSG` 27, `NX` 24 |
| `winning_team` | `SK` 89, `NX` 83 | 0 |

So `20181112SKOB0` reads `away=SSG, home=DB, winning_team=SK`. 638 decided games
over 2011~2020 (71~89 per season) have a `winning_team` that does not equal the
winner's `away_team`/`home_team` string.

**`season_team_code` does not settle it**: the function rewrites only the
technical tokens (`HT`/`OB`/`SK`/`WO`) and returns any other code untouched, so
`season_team_code("SSG", 2018)` is `SSG`, not `SK`. Neither spelling is
normalised to the other automatically.

**Why it is accepted**: franchise identity is already resolved in
`away_franchise_id` / `home_franchise_id` / `winning_franchise_id`, so anything
that groups by franchise is unaffected. Only paths that group or filter on the
code *string* see the difference. Rewriting either side would touch 4,253 rows
in the 2011~2020 range that standings and the rankings snapshot read, for no
gain in the aggregate paths.

**If you need to compare codes**: resolve through `team_code_map` or the
franchise id rather than comparing strings.

**Related**: `winning_team` was backfilled from the final score for 418 games
that had none (2026-10-28, `data/repair_backups/winning_team_derived_20261028T132911.csv`).
Those rows copy the winner's own `away_team`/`home_team` value, so they stay
consistent with the rest of their row.

---

## game_metadata stadium_code

**Status**: Completed 2026-06-30

**Coverage**: 12,133/12,133 (100%)

**Method**:
- 9,508 rows from the historical database snapshot
- 2,453 rows inferred from team modal stadium mapping
- 8 remaining 2020 HH games manually backfilled

## KBO's own site is closed to generic crawlers (open decision)

**Status: measured, decision pending** — recorded 2026-10-10.

KBO's `robots.txt` answers **`Disallow: /` for `*`** — the entire site. Only
Googlebot, Yeti, Daumoa and Bingbot are named, and those only for `/ws/`. The
change is visible in the compliance layer's own snapshots (`docs/robots/`):
`Disallow: /Manager` until mid-July, a short path list until early August, and
the site-wide rule from **~2026-08-05** onward (964 snapshots and counting).

**Scope.** 26 crawlers consult the compliance policy and 24 of them use
`koreabaseball.com` as their source, so they cannot collect under the current
policy. The three that still deliver use other origins — `game_detail` (Naver
API), `schedule` (Naver first, KBO as fallback), `parking` (stadium and club
sites). Match data is therefore current; anything that exists only on KBO's own
pages has been static since August.

Two crawlers have confirmed it in the ledger:

| Crawler | Reason label | Last data |
| --- | --- | --- |
| `roster_transactions` | `compliance_blocked` | 2026-08-16 |
| `player_movement` | `kbo_robots_blocked` | (same window) |

The rest run weekly or monthly and have not reported since the block began, so
their silence is expected rather than verified — `KboCrawlerSourceNeverConsulted`
(§3.2e of the reliability runbook) is what turns that into a signal.

**Why it went unnoticed.** A policy skip is recorded as `success` — that part is
deliberate, since nothing failed — and `success` also advances
`kbo_crawl_last_success_timestamp`. `KboCrawlerNoRecentSuccess` was therefore
refreshed by the very runs that collected nothing, so eight weeks of no data
looked identical to eight weeks of healthy collection. Fixed on 2026-10-10 by
`KboCrawlerSourceNeverConsulted` and `kbo_crawl_last_source_consulted_timestamp`
(see BUG-014 in `Docs/certification/bug-hunt/BH0_CONTRACTS.md` and
§3.2e of `Docs/runbooks/DATA_RELIABILITY.md`).

**Terms of service — unverified, and the date matters.** A KBO notice dated
2026-09-15 was reported to announce a terms-of-service revision taking effect on
**2026-10-14**, restricting bulk automated collection without prior written
consent or an official API, and placing conditions on redistribution, third-party
integration and secondary processing of collected data. **This paragraph records
a second-hand report, not a verified fact.** The text could not be confirmed from
this repository: `koreabaseball.com` answers `Disallow: /` for generic agents, so
the one route that could confirm it is the route the policy refuses. Confirming
it from here would have meant doing the thing the policy forbids and calling the
result evidence.

Until a person confirms it, treat three questions as open rather than answered:

1. whether this repository's collection is "bulk automated" under the revision;
2. whether serving the collected data through the API or the RAG index is
   redistribution, third-party integration, or secondary processing;
3. what consent or API access would be required, and from whom.

**Two of the three can be answered from the repository (measured 2026-10-16).**
The revision's text is still unverified, so these answer what this codebase
*does*, not what the revision *covers* — a reader should not read the first as
settling the second.

1. **Bulk automated — yes.** `src/scheduler/registry.py` registers 18 jobs on
   cron, and 1,496 runs were recorded on 2026-10-15 alone. Throttling exists
   (`KBO_REQUEST_DELAY_MIN=2.0`) but throttling is a courtesy, not an exemption:
   the volume is machine-driven and unattended by design.
2. **Redistribution through the API / RAG — yes.** `src/api/routers/` exposes
   eleven routers including `games`, `analytics`, `live_stream` and `milestones`,
   and the collected text is additionally embedded into a vector store
   (`rag_chunks`, 583,270 rows measured 2026-10-16). Both read as third-party
   access to collected data rather than internal use.

   *A prior entry in this file cited 228,681 chunks. That figure is the other
   store's (`PGVECTOR_URL`, port 5435); the operational database on 5432 held
   583,270 on the same date. Corrected here rather than silently replaced.*
3. **Consent route — unverified, and only a person can close it.** This is the
   question the repository cannot answer, because answering it means reading the
   revision and that is the route `Disallow: /` refuses.

**2026-10-14 has passed with question 3 open.** The exposure is not hypothetical
— it is undecided, and it now has a date behind it. Recording that is the
minimum: the alternative is a reader finding no entry for the deadline and
concluding it was met.

**The decision that is still open.** The alert now fires, which is the point —
but whether the block is *acceptable* has not been decided:

- **Accept it** — the source is intentionally off-limits. Leave this section as
  the record and expect `KboCrawlerSourceNeverConsulted` to keep firing; the
  alert is the evidence that the choice is still in force. If the decision is
  that this is permanent, say so here explicitly so a reader stops treating it as
  an outage.
- **Do not accept it** — the data is needed, so a permissioned route or a
  different source has to be found before the tables become current again.

Until one of those is recorded, treat the alert as unresolved rather than as
noise.

### The 2026 postseason is missing two pieces, and both sources are closed (2026-11-01)

**Status**: Blocked on sources. The Korean Series schedule is absent and one
playoff game has no data; neither can be fetched today.

`api-gw.sports.naver.com` — the host `ScheduleCrawler` tries first — has answered
nothing since roughly 2026-10-27. Measured 2026-11-01: **HTTP 000** (20 s
timeout, zero bytes received) on three attempts over ten minutes, and a month
sweep failed **31 of 31 days for October and 30 of 30 for November** with
`FETCH_TIMEOUT`. KBO's endpoint is the fallback and it is behind `Disallow: /`
(latest snapshot 2026-10-30). Naver's mobile pages are not an alternative either:
`m.sports.naver.com/robots.txt` is `Disallow: /` with only `/$` and `/index`
allowed. Three paths, all closed.

**What is missing now**

* **`20261031HTSS0`** (KIA @ SS) is `CANCELLED` with zero child rows. This is a
  **defect, not a postponement**: the playoff stands at **2–2** (10-26 KIA 5:1,
  10-27 SS 3:8, 10-29 SS 6:4, 10-30 KIA 2:4), so a fifth game was required, and
  10-31 is it. Its result also decides which team reached the Korean Series.
  Measured 2026-11-02: `game_events` = **0** (no finished relay to recover from),
  `game_date = 2026-10-31`, all score fields NULL, `game.cancelled` not set — so
  no relay-based recovery path (`scripts/maintenance/recover_game_result_from_relay.py`)
  has anything to read either.
* **The Korean Series (2026-11-02 ~ 11-10) has no `game` rows at all.** Only
  `kbo_seasons` knows the window exists. The KS roster it produces is therefore
  unknown: with PO 2–2, either KIA or SSG won 10-31's decisive fifth game.

**The five `CANCELLED` games in the same window are not defects.**
`20261015OBLG0`, `20261021HTLG0`, `20261023LGHT0`, `20261025HTSS0` and
`20261028SSHT0` all have zero child rows and null scores, and the series that
continued past them are consistent with postponements: the wild card finished
10-14, the semi-playoff ran 10-17/18/20 and then stopped, and the playoff began
10-26 after 10-25 was lost. Nothing in the ledger claims they were played.

**How the 10-31 decision was made (audited, not silent)**. The 11-02 03:00 KST
nightly chain found the game still terminal-less. `correction_audit_trail` records
two rows on 2026-11-02 03:27/03:29 KST (`--source 20261031` semantics):

```
id=9101  auto_healer:naver_record_unavailable  SCHEDULED      -> UNRESOLVED_MISSING
id=9102  refresh_game_status                    UNRESOLVED_MISSING -> CANCELLED
```

`refresh_game_status_for_date` then extended that to the four sibling games that
still had no rows (they were `CANCELLED` before). The evidence is "no boxscore,
no PBP, no relay, no metadata: cannot assert the game happened" — the
`has_metadata and not has_any_detail` branch, deliberately not a claim that the
game was cancelled. A **false** `CANCELLED` costs one re-crawl; a **false**
`COMPLETED` would fabricate scores, so fail-closed is correct. The fix needs the
source to speak: a successful `game_detail` run for that date, or a relay that
still terminates, re-derives the row (see §R4 and the 2026-10-26 HTSS0 recovery path).

**Reopening**: the nightly `schedule` job keeps polling and records `success`
with `records_read=0`; the moment `api-gw` answers, the October and November
sweeps fill both gaps without intervention. Every other route is closed by
robots rather than by failure.

### Measured impact by crawler (2026-10-11)

`python -m src.cli.reports.crawler_source_inventory` reports **51 crawlers, 36
declared, 24 blocked by policy**. The age is the table's own latest row, and it
is what separates the two cases that looked identical before:

| Crawler | Policy | Table | Age |
| --- | --- | --- | --- |
| `team_history_crawler` | blocked | `team_history` | **138d** (2026-05-26) |
| `fielding_stats_crawler` | blocked | `player_season_fielding` | **111d** (2026-06-22) |
| `team_pitching_stats_crawler` | blocked | `team_season_pitching` | **78d** (2026-07-25) |
| `daily_roster_crawler` | blocked | `team_daily_roster` | **56d** |
| `player_movement_crawler` | blocked | `player_movements` | **56d** (2026-08-16) |
| `roster_transaction_crawler` | blocked | `roster_transactions` | **56d** (2026-08-16) |
| `futures_schedule_crawler` | blocked | `futures_game_schedules` | **49d** (2026-08-23) |
| `press_release_crawler` | blocked | `kbo_press_releases` | **49d** |
| `team_batting_stats_crawler` | blocked | `team_season_batting` | **42d** (2026-08-30) |
| `parking_crawler` | **unknown** | `parking_lots` / `parking_fee_rules` | **56d / 57d** |
| `seat_crawler` | **unknown** | `stadium_seat_sections` | **57d** |

**The last two rows are not the block.** They never consult the policy, so
robots cannot be the reason their tables stopped — they need their own
investigation. (`parking_fee_kinds`, added 2026-10-04, is still `empty` even
though the crawler has reported `success` four times since.)

**Blocked is not the same as stale.** Nine blocked crawlers still produce
current rows because a second path feeds the same table or the policy does not
gate their host: `pbp_crawler` (`game_play_by_play`, 0d), `schedule_crawler`
(`game`, 0d), `player_pitching_all_series_crawler` (`player_season_pitching`,
0d), `draft_history_crawler` (3d), `milestone_crawler` (4d), `kbo_event_crawler`
(1d), and `player_profile_crawler` / `player_search_crawler` /
`staff_register_crawler` (`player_basic`, 24d). Reading the policy column alone
would have declared all 24 lost; the age column shows which tables actually
stopped.

**The 56-day cluster is the block.** Three tables stopped on 2026-08-16, eleven
days after the site-wide rule appeared on 2026-08-05 — the gap is the weekly and
monthly cadence of the jobs, not a second cause.

**RAG is serving the stale copies.** Two tables feed the vector store and both
are behind:

| Table | Chunks | Table age |
| --- | --- | --- |
| `player_movements` | 7,336 | 56d |
| `team_history` | 395 | 138d |

`crawler_source_inventory` prints these as *AI-visible stale data*, which is the
distinction worth keeping: the retrieval layer answers from rows that stopped
updating, so a query about a recent trade returns the pre-block state.

**Declaration gaps hide four more blocked crawlers.** The header counts 24
blocked but only 20 have rows, because 15 of the 51 crawlers declare nothing and
`preview_crawler` reports `(no table declared)` while writing `game_summary` —
its freshness is invisible here even though its ledger runs are the loudest
signal in the system.

### `KboCrawlerSourceNeverConsulted{preview}` is this block, observed 2026-10-19

**Status: measured, decision pending** — the alert is working; the choice it is
asking for is the one left open above.

`preview_crawler` consults `koreabaseball.com` for pregame previews, so the
site-wide `Disallow: /` is why it has not consulted its source. The compliance
layer records the skip as `kbo_robots_blocked`
(`kbo_crawl_source_limited_total{crawler="preview"}`, 8 occurrences measured
2026-10-19), which is why the run is recorded as `success` and why
`KboCrawlerNoRecentSuccess` stays quiet — the same shape as the rest of the
block, and the reason `KboCrawlerSourceNeverConsulted` exists.

The alert firing since **2026-10-19T01:59:05Z** (`crawler="preview"`) is therefore
not a fault: it is the policy made visible. It will not clear while the source
stays unreachable and no other path feeds `game_summary`.

Two things this entry does not settle:

- whether `preview` is acceptable as-is — the alert is the record that the choice
  is still in force — or whether pregame previews need a permissioned route or a
  different source;
- whether `game_summary` has a non-KBO path. `preview_crawler` declares no table
  and writes `game_summary`, so the inventory above cannot show its age.

Until the decision above is recorded, treat the alert as unresolved rather than
as noise.

#### PBP NULL player_id — 행 타입 구조이지 결함이 아니다 (2026-11-03)

`game_play_by_play`의 `player_id` NULL은 시즌별로 65~100%다(2024는 100%).
2026-11-03에 2026년분(338,998행)을 해부한 결과 **세 종류**로 나뉘며, 그중
**결함은 아니다**:

| 행 타입 | 행수(2026) | `batter_name` | 성격 |
| --- | --- | --- | --- |
| 투구 행 (`event_type='unknown'`) | 255,085 | NULL | 릴레이의 **개별 투구**("1구 파울") — 타자가 행에 명시되지 않는다 |
| 이닝 헤더 (`inning_header`) | 79,327 | NULL | 이닝 시작 행 — 타자가 없다 |
| 타석·주자·비디오 등 | 4,586 | 있음 | resolver 미실행분 — 해결 가능 |

`player_id`는 **타석 행에서 타자**를 뜻한다(성공 행 전부 `batter_name` 일치로
확인). 투구 행과 이닝 헤더는 타자가 없으므로 NULL이 **구조적으로 자연스럽다**.

**주의 — 일괄 fill-forward는 오염이다.** PBP의 `batter_name`은 행 타입마다 다른
것을 담는다: 타석 행은 타자, 주자 행(`steal`/`runner_*`)은 **주자**("2루주자
정준재"), 비디오 판독 행은 **릴레이 줄 전문**("1회초 2번타순 5구 후 19"). 직전
이름 행을 상속하는 fill-forward는 투구 행에 **주자 이름이나 줄 전문**을 넣을 수
있다 — 실제로 시험 백필의 드라이런이 resolver에 "1회초 2번타순 1구 후 18"을
이름으로 넘기는 것을 보여주었다. 시험 백필은 삭제했다.

해결이 필요한 잔여는 두 가지뿐이다: `no_match` 1,781건(동명이인 — 등록부 보강
후)과 `unknown`+이름있음 4,176건(resolver 미실행 — 동일 백필로 해결). 그리고
**`player_id`가 필요한 행은 타석 행뿐**이고 그것은 이미 해결돼 있다 — 투구 행을
채우는 것은 검색에는 불필요하고(텍스트 매칭), 집계에는 의미가 불분명하다.

---

## 1983~2000 팀 시즌 타격 placeholder 오염 (2026-12-29)

**Status**: Known limitation, source-limited. External source required for repair.

### What was wrong

`team_season_batting` holds identical dummy values for HT/OB/LG across multiple
consecutive seasons. `R`, `BB`, `SO` are `NULL` on every row. The placeholder
pattern was measured read-only against PostgreSQL:

| 시즌 | 팀 | 리그 | 경기 | PA | AB | H | HR | AVG | BB | SO | R |
|------|-----|------|------|-----|-----|-----|-----|-----|-----|-----|-----|
| 1983~1984 | HT/OB | REGULAR | varies | 3800 | 3300 | 780/700 | 70/50 | 0.280/0.260 | NULL | NULL | NULL |
| 1986~1988 | HT/OB | REGULAR | varies | 4104 | 3564 | 780/700 | 70/50 | 0.280/0.260 | NULL | NULL | NULL |
| 1989~1990 | HT/OB | REGULAR | varies | 4560 | 3960 | 780/700 | 70/50 | 0.280/0.260 | NULL | NULL | NULL |
| 1991~1998 | HT | REGULAR | 126 | 4788 | 4158 | 780 | 70 | 0.280 | NULL | NULL | NULL |
| 1991~1998 | LG | REGULAR | 126 | 4788 | 4158 | 720 | 55 | 0.265 | NULL | NULL | NULL |
| 1991~1998 | OB | REGULAR | 126 | 4788 | 4158 | 700 | 50 | 0.260 | NULL | NULL | NULL |
| 1999~2000 | HT/OB | REGULAR | 132/133 | 5016/5054 | 4356/4389 | 780/700 | 70/50 | 0.280/0.260 | NULL | NULL | NULL |
| 1999~2000 | LG | REGULAR | 132/133 | 5016/5054 | 4356/4389 | 720 | 55 | 0.265 | NULL | NULL | NULL |

**오염 범위**: 처음엔 1991~1998로 추정됐으나, 1999·2000년도 같은 더미
수치를 보이므로 **1983~2000 전체**로 확정한다.
- HT: 1983~2000 (18년 연속)
- OB: 1983~2000 (18년 연속)
- LG: 1991~2000 (10년 연속)

패턴은 일관된다: `PA = 38 × games`, `AB = 33 × games`, 고정
`H/HR/AVG`(HT `780/70/0.280`, LG `720/55/0.265`, OB `700/50/0.260`),
그리고 `R`·`BB`·`SO`는 전 행 `NULL`이다.

### Root cause

과거 버전의 `scripts/converters/convert_kbo_archive_records.py`는
`ARCHIVE_FIELD_SOURCES`에
`"team_season_batting.*": "synthetic:placeholder_team_values"`를 등록하고
`team_season_batting` 합성 더미 행을 생성해, 아카이브 인제스트 시 더미 값이
주입됐다. 실제 경기 기록은
`game_batting_stats`에도 1991~1998년 전 경기(4,032경기)에 대해 **0건**이며,
`player_season_batting`에는 HT/OB에 해당하는 행이 전무하고 LG도
부분적(연도별 4~29행, 팀 합계와 불일치)만 존재한다.
`team_season_pitching`도 1991~1998년 데이터가 전혀 없다.

### 복원 가능 경로 판정: **[C] 외부 공식 원천 재수집 필수**

- HT/OB: `player_season_batting`에 행이 전혀 없어 선수 시즌 합계로 복원 불가.
- LG: 부분적 데이터만 존재하고 팀 합계와 불일치 → 전체 복원 불가.
- 외부 공식 원천(KBO 연감, 기록실 등)을 확보해 1983~2000 전체를 한 번에 교체하는 것이 효율적.

**자동 재집계 금지**: 외부 공식 원천(KBO 기록실·연감)을 확보하기 전에는
`recalc_team_stats`를 실행하지 않는다. 특히 1991~1998년은
`game_batting_stats`가 0건이고 `team_season_pitching`도 0건이라, 경기 기반
재집계를 돌리면 팀 타격이 0 또는 다른 손상 값으로 덮일 수 있다. 기존 더미
행도 임의로 삭제하지 않고 외부 원천 확보 후 한꺼번에 교체한다.

### 재발 방지

`convert_kbo_archive_records.py`는 기본값으로 `team_season_batting` 합성 더미
행을 생성하지 않는다(`generate_season_dataset(..., allow_synthetic_team_placeholder=False)`).
기본 payload의 `field_sources["team_season_batting.*"]`는
`source_limited:external_source_required`로 남고 행은 비어 있다. 레거시 테스트
픽스처가 필요한 경우에만 `--allow-synthetic-team-placeholder`(함수 인자
`allow_synthetic_team_placeholder=True`)를 명시적으로 넘기며, 그때 field
source가 `synthetic:placeholder_team_values`로 표시된다.
`src/cli/collection/ingest_historical_archive.py`도 synthetic/unverified
payload provenance(manifest가 있어도 payload 내부 provenance 포함)와
placeholder 패턴의 `team_season_batting` 행을 기본 거부하므로, 더미 값이
묵시적으로 적재되지 않는다.

### 관련 문서

- `Docs/runbooks/HISTORICAL_IMPORT.md`: 외부 원천을 아카이브 페이로드로 변환해
  `src.cli.collection.ingest_historical_archive`로 적재하는 절차.
- `scripts/converters/convert_kbo_archive_records.py`: `ARCHIVE_FIELD_SOURCES`와
  `generate_season_dataset`의 기본/opt-in 경계.

---

## 2024·2025 시범경기 H01 NULL 점수 (2026-12-30)

**Status**: Known limitation, source-limited. No automatic backfill scheduled.

### What was wrong

`league_type_code=1`(시범경기) 경기 중 2024년 46경기, 2025년 42경기(합계
88경기)가 `game_status='COMPLETED'`인데 `home_score`/`away_score`가 `NULL`이다.
H01-SCHEDULE-COVERAGE 위반으로 집계된다(예: `20240309HTNC0`, `20250316LGSK0`).

### Root cause

- `src/crawlers/schedule_naver.py`는 Naver 일정 응답에서 날짜·팀·구장·상태만
  매핑하며 점수 필드를 저장하지 않는다.
- 시범경기는 사용 중인 상세/박스스코어 조회 경로에서 기록을 제공하지 않아
  `game_detail` 수집으로도 점수를 채울 수 없다.

### 영향 범위

- RAG 커버리지 감사는 시범경기(`league_type_code=1`)를 인덱싱 대상에서
  제외하므로 이 NULL 점수가 RAG 갭으로 보고되지 않는다.
- Historical certification의 H06은 PASS이고 NULL `player_id`는 0건이다.
- 정규시즌·포스트시즌 경기에는 영향이 없다.

### 결정 및 남은 작업

- 88경기는 점수를 추정하거나 `CANCELLED`로 바꾸지 않고 `COMPLETED` + NULL
  점수 상태로 유지한다. 시범경기 공식 박스스코어 원천이 확보되면 그때
  백필한다.
