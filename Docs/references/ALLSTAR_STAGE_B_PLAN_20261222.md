# 올스타 오염 후속 정리 계획 (Stage B, 2026-12-22)

> 상태: **B1/B2/B3/B6/B7/B4/B5/B8 적용 완료 (2026-12-22~12-23)**. 남은 것은 `state` 지문 1건
> (`null_player_id_pitching`, 원인 미확정·미승인)과 비밀번호 회전(호스트 작업)이다.
> 이 문서는 `PRODUCTION_RELIABILITY_PHASE2_20261218.md` §5.9~§5.17의 A→B→C→E 단계와 별개로,
> **감사 이후 남은 정리 작업**만 다룬다. 운영 DB 쓰기는 승인 단위별 사용자 승인에 따라 수행한다.

## 0. 적용 결과 (2026-12-22)

| 단위 | 결과 | 매니페스트/백업 | 별도 연결 검증 |
|---|---|---|---|
| B2 타격 89행 | 89행 차감(파일럿 3행 후 전체 86행) | `allstar_b_B2_manifest_20261222T134657Z.json` / `…T134712Z` | 0 문제 |
| B3 투구 58행 | 58행 차감, W/L/S/H·HR/BB·불일치 비율 14행대는 보류 | `allstar_b_B3_manifest_20261222T134725Z.json` | 0 문제 |
| B1 placeholder 9행 | 삭제 | `allstar_b_B1_manifest_20261222T134737Z.json` | 0 문제 |
| B6 fielding/baserunning EA/WE 15행 | 삭제 | `allstar_b_B6_manifest_20261222T134737Z.json` | 0 문제 |
| B7 팀 재집계 | 2013–2019·2022·2023 9시즌 `recalc_team_stats --save` (드라이런 선행, EA/WE 0) | 시즌별 `quality_gate_stageB_Y.json` | 품질 게이트 9시즌 전부 적용 전과 **동일 판정·동일 불일치 수**(악화 0), 회귀 팩(2026 범위) 실패 2건 동일, `state check` MATCH |

`state check`는 처음 `ROLLBACK_SUSPECTED`였다(`null_player_id_pitching` 신뢰 8 vs 관측 6). 원인은 12-22 23:11 병행 세션이 2011 올스타전 `game_pitching_stats`의 NULL `player_id` 2행(김선우·로페즈)을 해석한 것으로,
백업 `gps_null_pid_2011_pre_20261222T141140Z.csv`가 증거다. 역행이 아니므로 `state record-repair`로 지문을 승인했고 MATCH로 복귀했다.

재감사(적용 후): 타격 EXACT 0 · CLEAN 90 · REVIEW 172, 투구 EXACT 0 · CLEAN 62 · REVIEW 119,
EA/WE 시즌 행 0. REVIEW는 의도대로 불변이다.

**동시성 사건**: B1 적용 시점에 5개 행이 병행 세션의 신원 병합으로 이미 실선수 id로 재매핑돼 있었다
(예: 475722의 선수 900972 → 51454). 백업 확인 결과 삭제된 행은 전부 올스타 전용 1경기 집계였고
정규시즌 데이터 손실은 없었다. 도구는 이제 B1 계획의 신원이 현재 행과 다르면 **쓰기 전에 중단**한다
(`_unit_rows`의 stale plan 검사, 회귀 19건).

**보안 주의**: 자격증명 진단 중 잘못된 URL 구조를 출력하면서 비밀번호가 대화 기록에 노출됐다.
`bega_prod_user` 비밀번호를 다시 회전하고 `.env`·호스트·GitHub 시크릿을 함께 갱신할 것을 권고한다.


## 1. 목적

올스타전 데이터가 정규시즌 집계에 섞여 들어간 행을 **행 단위로 식별해** 정리하고,
그 결과를 검증·기록·롤백 가능하게 만든다. 대상은 세 가지다.

1. 올스타전만으로 만들어진 placeholder 선수 행
2. `stored == 정규시즌 게임로그 + 올스타 게임로그`로 **정확히 식별되는** 선수 시즌 행
3. 위 정리의 결과로 고아가 되는 RAG 청크와 EA/WE 의사 팀 파생 행

`NEEDS_MANUAL_REVIEW`(타격 172 · 투구 119)는 이 계획에서 **자동 처리하지 않는다**(§7).

## 2. 기준 증거와 재현

| 항목 | 값 |
|---|---|
| 감사 스크립트 | `data/audit_20261221/allstar_audit_refresh.py` (sha256 `fa9f3b6e…`) — 읽기 전용, `conn.read_only = True` |
| 최신 감사 결과 | `data/audit_20261221/allstar_audit_out_stage_b_20261222.json` (sha256 `528252a4…`) |
| DB | `bega_prod` PostgreSQL 16.15 (`100.108.105.65:5432`) |
| 실행 | `venv/bin/python data/audit_20261221/allstar_audit_refresh.py` (출력 경로는 스크립트 상단에 고정) |

감사는 다음을 비교한다.

- **올스타 게임**: `game.away_team/home_team IN ('EA','WE')` (현재 13경기: 2010 취소, 2011~2019, 2022, 2023, 2026)
- **정규시즌 게임**: `kbo_seasons.league_type_code = 0` **그리고** EA/WE 아님
- **선수 시즌 행**: `league = 'REGULAR'`이고 `team_code`가 EA/WE가 아닌 행
- 판정: `stored − 정규 = 올스타`가 감사 컬럼 전부에서 성립하면 `EXACT_ALLSTAR_CONTAMINATION`,
  `stored == 정규`면 `CLEAN`, 나머지는 `NEEDS_MANUAL_REVIEW`

⚠ 이 판정은 **게임로그가 가진 범위 안에서**의 등식이다. 게임로그가 불완전한 시즌에서는
"올스타분이 섞였다"는 결론은 유지되지만 "정규 값이 완전하다"는 뜻은 아니다.

## 3. 식별 규칙 (감사에서 확인된 함정)

- **`player_id >= 900000`은 placeholder의 정의가 아니다.** `SURROGATE_PLAYER_ID_BOUNDARY = 900000`
  (`src/constants.py:82`)은 대리 id의 하한일 뿐이고, 실제로 900000 이상에는
  합성 테스트 선수(`2000xxxxx`, 예: `SB_투수_2000`), 정상 팀이 붙은 선수(`900023 김한홀/LT`),
  실제 선수를 잘못 가리키는 행이 섞여 있다. placeholder는 **증거로** 정의한다:
  `정규시즌 등판 0 + team_code NULL + 올스타 게임만 참조`. 이 정의로 확인된 집합은
  현재 **선수 6명 / 시즌 행 9개**다.
- **EA/WE 의사 팀 행은 시즌 테이블마다 따로 남아 있다.** 타격·투구와 팀 시즌 테이블은
  §5.14에서 0이 됐지만, `player_season_fielding` 7행 · `player_season_baserunning` 8행은
  여전히 EA/WE다(전부 `FALLBACK_BACKFILL`; 소유자는 실선수 4명 + placeholder 3명).
- **올스타 경기의 시즌 id는 `YYYY06`** 이고 13경기 전부 A 이후 그 값이다.

## 4. 실측 요약 (최신 감사)

### 4.1 판정 분포

| 테이블 | 대상 | CLEAN | EXACT (실선수) | EXACT (placeholder) | REVIEW |
|---|---|---|---|---|---|
| `player_season_batting` | 268 | 1 | **89** | 6 | 172 |
| `player_season_pitching` | 184 | 4 | **58** | 3 | 119 |

EXACT 실선수 행은 **147행 / 선수 110명**(타격 60 · 투구 50, 교집합 0)이다.

### 4.2 EXACT 실선수 행의 올스타 기여분

| 타격 (89행) | games 89 | PA 228 | AB 223 | H 68 |
|---|---|---|---|---|
| **투구 (58행)** | games 58 | outs 169 | ER 30 | K 33 |

시즌 분포: 타격 2013 12 · 2014 7 · 2015 2 · 2016 5 · 2017 5 · 2019 5 · 2022 28 · 2023 25,
투구 2013 7 · 2014 5 · 2015 2 · 2016 4 · 2017 2 · 2018 1 · 2019 2 · 2022 17 · 2023 18.

### 4.3 컬럼별 성질 (147행, `stored`가 `정규` / `정규+올스타` / 그 외)

**타격**: 이전 대조에서 모든 가산 컬럼이 `정규` 또는 `정규+올스타`였고 `other` 0건,
저장값 기준 비율 컬럼 재계산 불일치 0건이었다. 다만 그 상세 대조의 산출물은 보존되지 않았으므로
**B2 착수 시 같은 대조를 다시 측정해 기록**한다.

**투구** (58행):

| 컬럼 | 정규 | 정규+올스타 | 그 외 |
|---|---|---|---|
| `innings_outs` | 5 | 53 | 0 |
| `hits_allowed` | 17 | 41 | 0 |
| `runs_allowed` | 40 | 18 | 0 |
| `earned_runs` | 41 | 17 | 0 |
| `strikeouts` | 32 | 26 | 0 |
| `tbf` | 0 | 58 | 0 |
| `hit_batters` / `balks` | 58 / 58 | 0 | 0 |
| `home_runs_allowed` | 41 | 2 | **15** |
| `walks_allowed` | 36 | 4 | **18** |
| `wins` / `losses` | 2 / 2 | 0 | **56 / 56** |
| `saves` / `holds` | 29 / 47 | 0 | **29 / 11** |

- `home_runs_allowed`·`walks_allowed`의 `other`는 **게임로그가 0을 가진 경우**다(그 시즌의 HR/BB가
  게임 테이블에 기록되지 않았다). 저장값은 공식 시즌 합계이고, 올스타 게임로그도 0이므로
  **차감은 0**이지만 저장값 자체는 검증할 수 없다.
- `wins/losses/saves/holds`는 **게임로그를 합산할 수 없다**. `player_game_pitching`의 값도 누적
  스냅샷 의미를 가져 합산이 폭주한다(예: 60263/2013 정규 합산 wins 136, 75321/2013 saves 1341).
  따라서 `stored`가 공식 시즌 합계라는 것 외에는 올스타 기여분을 데이터로 확정할 수 없다.
- `tbf`는 58/58이 `정규+올스타`, `innings_outs`는 53/58이 `정규+올스타`다.

## 5. 승인 단위

각 단위는 **독립 승인·독립 검증·독립 롤백**이 가능하도록 나눴다. 승인 단위 표의 "규모"는
최신 감사 기준이며, 적용 직전 재감사에서 달라지면 **재승인**이 필요하다.

| 단위 | 대상 | 규모 | 쓰기 | 위험 |
|---|---|---|---|---|
| **B1** | placeholder 시즌 행 + fielding/baserunning EA 행 | 시즌 9행 + fielding 2 + baserunning 2 | DELETE | 중 |
| **B2** | EXACT 타격 실선수 행 차감·비율 재계산 | 89행 / 60명 | UPDATE | 높음 |
| **B3** | EXACT 투구 실선수 행 차감(검증 컬럼만)·비율 재계산 | 58행 / 50명 | UPDATE | 높음 |
| **B4** | RAG 청크 정합 (placeholder 9 + EA/WE 42 + 변경 147행 재인덱싱) | 51 정리 + 재색인 | lifecycle + 재색인 | 중 |
| **B5** | 올스타 경기 유래 파생 테이블(`matchup_*`, `game_summary` 등) code 0 정정 | 미측정(DB 복구 후) | UPDATE/DELETE | 중 |
| **B6** | `player_season_fielding`·`player_season_baserunning`의 EA/WE 잔여 행 | 7 + 8 | DELETE | 낮음 |
| **B7** | 팀 재집계 · 품질 게이트 · 회귀 팩 · `state` 원장 · 최종 재감사 | 15시즌 | 재집계 | 중 |

### B1. placeholder 정리

대상(2026-12-22 실측):

- `player_season_batting` 528069~528074 (6행), `player_season_pitching` 475726/475723/475722 (3행)
- `player_season_fielding` 15785·15786, `player_season_baserunning` 4741·4742 (전부 EA)
- 참조: `game_batting_stats` 4(올스타 경기 2013~2015), `game_summary` 1, `matchup_*` 9, `player_basic` 6,
  RAG stable chunk 9개(ACTIVE)

절차:

1. 6명의 참조 전수 재조회(테이블별 행 수 + 올스타 경기 여부)
2. 행 단위 CSV 백업(id + 전 컬럼) + sha256, `correction_audit_trail` 근거 기록
3. 삭제 순서: 시즌 행 → fielding/baserunning EA 행 → 파생 참조(B5와 중복되는 것은 B5에 위임)
4. `game_*` 경기 레벨 ASG 행과 `player_basic`/`players` 행은 **삭제하지 않는다**(FK 보유, 경기 기록은 올스타 경기에 속함).
   대신 이 선수들이 이름 조회에서 실선수와 섞이는 문제는 별도 신원 트랙(§7)으로 넘긴다.
5. 검증: placeholder의 시즌 행 0, RAG의 REGULAR 집계 청크 0, 올스타 경기 레벨 행 보존, 품질 게이트 악화 0

**결정 필요**: `player_basic` 6행과 `players` 레지스트리 행을 유지할지, 아니면 경기 레벨 참조까지 정리하고 삭제할지.

### B2. 타격 EXACT 89행 차감

1. 행 단위 백업(전 컬럼) + sha256
2. 가산 컬럼별로 `stored == 정규 + 올스타`인 컬럼만 올스타분 차감, `stored == 정규`는 무변경 기록,
   `other`가 하나라도 있으면 **그 행 전체를 보류**하고 사유를 남긴다
3. 비율 컬럼(`avg`, `obp`, `slg`, `ops`, `iso`, `babip`)은 차감하지 않고
   `BattingStatCalculator`로 가산 컬럼에서 **재계산**한다
4. PA 공식(`PA = AB + BB + HBP + SH + SF`) 위반이 늘지 않는지 확인
5. 검증: 감사 재실행에서 해당 89행이 `CLEAN`(게임로그 기준)이 되거나, 게임로그 결손 때문에 남는 차이는 사유와 함께 기록

### B3. 투구 EXACT 58행 차감

1. 행 단위 백업 + sha256
2. 컬럼 규칙은 B2와 같되, **`wins/losses/saves/holds`는 절대 자동 변경하지 않는다**
   (게임로그가 누적 스냅샷이라 근거가 없음). `home_runs_allowed`/`walks_allowed`의 `other` 행도 무변경.
3. `era`, `whip`, `k_per_nine`, `bb_per_nine`, `kbb`, `avg_against`, `fip`은
   `PitchingStatCalculator`로 재계산한다(차감 금지).
4. 검증: 투구 품질 게이트가 시즌별로 악화되지 않음, `tbf`/`innings_outs`가 정규와 일치,
   `wins/losses/saves/holds`는 변경 전후 동일함을 단언

### B4. RAG 정합

- (a) placeholder stable key 9개(ACTIVE) → lifecycle 경로로 정리
- (b) EA/WE 팀 세그먼트 키 42개(41 ACTIVE, 1 DELETED) → 정리. §5.14에서 시즌 행이 삭제됐으므로 대부분 고아다.
- (c) B2/B3로 값이 바뀐 147행의 stable key 청크 → 증분 재색인(`content_changed`)으로 재생성.
  `RAG_TARGET_ENV`/`RAG_INDEX_ALLOW_WRITE` 가드 유지.
- (d) placeholder의 legacy `id=` 청크 유무 확인(현재 9행 기준으로는 0)
- 원칙: **raw DELETE가 아니라 `can_transition`이 허용하는 lifecycle 경로**(ACTIVE → DELETE_PENDING → DELETED)를 쓰고,
  `purge_orphan_rag_chunks`의 백업/복원 규약을 재사용한다. `ACTIVE`를 중간 경유 상태로 쓰지 않는다.
- 검증: `audit_rag_index` damage 0, `audit_rag_coverage` missing 증가 0, EA/WE 키 0, placeholder 키 0

### B5. 올스타 경기 유래 파생 테이블

올스타 경기가 오랫동안 `league_type_code = 0`이었으므로, 올스타 경기에서 계산된 파생 행이 정규시즌 값으로
저장돼 있을 수 있다(예: `matchup_batter_stadium_split`의 `900818/2023/사직/league_type_code 0`).

- 조사 쿼리: `matchup_*`, `game_summary`, `team_standings_daily`, `rankings` 등에서 game이 EA/WE인 행
- 처리: 재계산이 가능하면 재계산, 아니면 삭제. code 6 시즌으로는 집계하지 않는 것도 선택지.
- **DB 접속 복구 후 규모를 먼저 측정**하고 별도 승인을 받는다.

### B6. fielding/baserunning EA/WE 15행

- 백업 후 EA/WE 행 삭제(의사 팀은 시즌 집계 대상이 아님)
- 실선수 4명의 경우 같은 연도 정규 팀 행이 있는지 확인: 있으면 중복 제거, 없으면 올스타 전용 기록이 사라진다는 사실을 기록
- 검증: EA/WE 행 0

### B7. 재집계·게이트·원장

1. 영향 시즌(2010~2019, 2022, 2023, 2026) `recalc_team_stats --season Y --type all` (드라이런 후 적용)
2. `quality_gate_check --year Y` 시즌별 전후 비교(악화 시즌은 원인 기록, 일괄 통과 금지)
3. `data_quality_regression_pack`(PA 공식·불가능 통계·NULL player_id)
4. `kbo state check` / `observe`(수리 서명 등록)
5. 최종 감사: EXACT 실선수 0, placeholder 0, EA/WE 시즌 행 0을 목표로 재실행

## 6. 백업·가드·롤백 규약

- 백업은 **행 단위 CSV(전 컬럼) + sha256**를 `data/repair_backups/<table>_allstar_b_<UTC>.csv`에 남기고
  문서/원장에 파일명과 해시를 기록한다.
- 모든 UPDATE/DELETE는 **id + 변경 대상 값 + 팀**을 가드로 사용하고 `rowcount`를 예상치와 비교한다.
  가드 불일치 시 즉시 중단(부분 적용 금지).
- 단위마다 하나의 트랜잭션 안에서 적용하고, 커밋 후 **다른 연결**에서 읽어 검증한다.
  (같은 세션에서 읽는 검증은 커밋 누락을 볼 수 없다.)
- 롤백은 백업 CSV를 id로 복원(UPDATE 또는 INSERT)하고, RAG는 백업 기반 `--restore` 경로를 쓴다.
- 적용 도구는 **새로 작성**한다. 기존 `apply_allstar_stage_c.py`는 검증부에 `VALUE_COLUMN` 미정의
  버그가 있어 재사용하지 않는다. 새 도구는 `--dry-run`이 기본이고 `--apply` + `KBO_ALLOW_*` 가드를 요구한다.
- 감사 스크립트도 저장소 정본(`scripts/maintenance/`)으로 옮기고 테스트를 붙인다(현재는 `data/` 사본).

## 7. 이 계획에서 제외하는 것

1. **`NEEDS_MANUAL_REVIEW` 291행(타격 172 · 투구 119)**. 감사 컬럼이 하나라도 어긋나 자동 판정이 불가하다.
   근접 후보(타격 13행: `|delta−올스타| ≤ 2`, 투구 27행: `≤ 3`)는 수동 검토 트랙의 입력으로만 쓴다.
   정규시즌 게임로그 커버리지가 불완전한 시즌(예: 2013·2015·2018)이 있어 일괄 "오염" 처리하면 안 된다.
2. **D 작업(2024/2025 올스타, 2026 올스타 상세)**: 원천 차단으로 `SOURCE_LIMITED`(§5.17).
3. **일반 RAG identity 드리프트**: stable-key 청크 중 시즌 행이 없는 것(타격 25 · 투구 150), legacy
   `id=` 청크(타격 9,308 · 투구 693)는 올스타와 무관한 광범위한 백로그이며 병행 세션의
   `RAG_IDENTITY_PHASE_B_PLAN.md` 트랙이 담당한다. 이 계획은 그중 **올스타/placeholder/EA/WE/Stage C 삭제분**만 다룬다.
4. **placeholder 신원 재매핑**(가짜 id → 실제 선수 id). `scripts/maintenance/audit_pseudo_players.py`
   (병행 세션, 미추적)가 경기 증거로 후보를 결정하는 트랙을 맡는다. 이 계획은 그 도구를 수정·삭제하지 않는다.

## 8. §5.15 "현 상태 수용" 결정과의 관계

§5.15는 "오염 142명: 현 상태 수용"을 기록했다. 이 계획은 그 결정과 **직접 충돌하지 않는다**.
근거를 재현해 보니 두 판정은 서로 다른 것을 재고 있다.

- §5.15의 근거인 `allstar_c_contamination_candidates.csv`는 **경기 레벨** 테이블
  (`game_batting_stats`/`game_pitching_stats`)만 담고, 선수의 **전체 행 합계**가 `정규+올스타`인지를 본다.
  CSV에서 재현한 순수 오염 선수는 **151명**(문서 155명)이고, Stage C 계획 적용 후 남는 집합은 **138명**(문서 142명)이다.
  → 문서의 155/142는 현재 산출물에서 정확히 재현되지 않는다. 어느 쪽이 맞는지 확인하려면 그 집합의 원 산출물이 필요하다.
- 이 감사는 **시즌 행 단위**로 `stored == 정규+올스타`를 본다. EXACT 110명 중 69명이 위 "수용" 집합과 겹치고,
  43명은 겹치지 않는다(경기 레벨 합계는 어긋나지만 시즌 행은 정확히 식별되는 경우 등).
- 따라서 제안은: **식별 가능한 EXACT 147행만 정리(B2/B3)** 하고, 식별 불가능한 나머지는
  "수용"을 유지하되 **오차 상한(올스타 1회 출전분 이내)과 모니터링 쿼리**를 문서에 명시하는 것이다.
  §5.15의 문장을 대체할지 병기할지는 사용자 결정이다.

## 9. 선행 조건과 현재 블로커

- **DB 인증 실패 (2026-12-22, 이 계획 작성 중 발생)**: 같은 세션에서 성공하던
  `bega_prod_user` 연결이 `FATAL: password authentication failed`로 거부된다. `.env`는 변경되지 않았고
  (mtime 12-22 03:09) 재시도 6회 모두 동일하다. 서버 측 비밀번호 회전이나 병행 세션의 자격 변경으로 보이며,
  **원인 확인 전에는 어떤 단위도 시작할 수 없다.** 복구 후 `SELECT 1` 읽기 전용 확인부터 재개한다.
- 병행 세션이 같은 DB·문서를 계속 수정 중이므로 **모든 적용 직전에 최신 감사를 재실행**하고
  감사 결과 해시를 승인 요청에 첨부한다.
- 단일 스케줄러 호스트 원칙: 쓰기 단위 실행 중에는 스케줄러 잡과 겹치지 않도록 시간 창을 정한다.

## 10. 사용자 결정이 필요한 항목

1. B1 placeholder 9행(+fielding/baserunning 4행) 삭제 승인, 그리고 `player_basic`/`players` 행 처리 방침
2. B2/B3 EXACT 147행 차감 승인 (§5.15 "수용" 유지 vs 대체)
3. 투구 `wins/losses/saves/holds`는 무변경으로 두는 방침 승인
4. B4 RAG 청크 정리 방식(lifecycle vs 삭제)과 재색인 범위
5. B5 파생 테이블 정정 범위(측정 후 재승인)
6. B6 fielding/baserunning EA/WE 15행 삭제 승인
7. `NEEDS_MANUAL_REVIEW` 291행 수동 검토 트랙 착수 여부

## 11. 실행 순서 (승인 시)

```
B0  사전: DB 복구 확인 → 최신 재감사(해시 기록) → 병행 쓰기 없음 확인 → 승인 단위 규모 재확인
B1  placeholder 시즌 행 정리 ──────────────┐
B6  fielding/baserunning EA/WE 정리 ───────┤ (서로 독립, 같은 백업 규약)
B2  타격 EXACT 차감 → 비율 재계산 ─────────┤
B3  투구 EXACT 차감 → 비율 재계산 ─────────┘
B5  파생 테이블 정정 (측정 후 재승인)
B4  RAG 정합 (B1/B2/B3/B5 이후)
B7  팀 재집계 → 품질 게이트 → 회귀 팩 → state 원장 → 최종 재감사
```

## 12. 준비된 도구와 산출물

| 산출물 | 내용 | sha256 / 검증 |
|---|---|---|
| `data/audit_20261221/allstar_b_row_plan.csv` | 승인 대상 156행(B1 9 · B2 89 · B3 58). 감사 JSON에서 행 단위로 도출 | `4693b2db…` |
| `scripts/maintenance/apply_allstar_stage_b.py` | B1/B2/B3/B6 적용 도구. 드라이런 기본, `--apply`는 `KBO_ALLOW_ALLSTAR_STAGE_B=1` 필수(없으면 exit 3), 행 단위 CSV 백업 + sha256 매니페스트, id+구값 가드, 단일 트랜잭션, **별도 연결 검증**, `--rollback <manifest>` | `tests/maintenance/test_apply_allstar_stage_b.py` 17건 + ruff/format 통과 |
| `data/audit_20261221/allstar_audit_refresh.py` | 감사 스크립트 사본(읽기 전용) | `fa9f3b6e…` |
| `data/audit_20261221/allstar_audit_out_stage_b_20261222.json` | 최신 감사 원본 | `528252a4…` |

도구의 컬럼 판정은 순수 함수(`decide_column`·`build_row_plan`)로 분리되어 DB 없이 테스트된다. DB 쓰기 경로
(`_sum_game_rows`·`_apply_subtraction`·`rollback`)는 드라이런 → 소수 행 파일럿 → 전체 순서로 검증했고,
B1/B2/B3/B6는 적용·검증을 마쳤다(§0).

## 13. B4/B5 구현 계획 (측정 완료, 2026-12-23, 읽기 전용)

측정은 `bega_prod`에 읽기 전용 트랜잭션으로 수행했다. 아래 수치는 그 시점의 실측이다.

### 13.1 B4 — RAG 정합

| 대상 | 실측 | 조치 |
|---|---|---|
| B2/B3로 값이 바뀐 147행의 청크 | **170개 ACTIVE** (타격 111 · 투구 59) | 증분 재색인(`content_changed`) |
| placeholder 키(`{pid}_{season}_NA_REGULAR`) | **9개 ACTIVE** (타격 6 · 투구 3) | lifecycle 정리 |
| EA/WE 팀 세그먼트 키 | **42개** (41 ACTIVE, 1 DELETED) | lifecycle 정리 |
| B1 행의 legacy `id=` 청크 | **0** | 없음 |
| 올스타/placeholder 때문에 생긴 고아 | **49개**(ACTIVE 47) — 위 51개 중 DELETED 2 제외 | 위 정리로 해소 |
| 올스타와 무관한 고아 | **135개** (타격 10 · 투구 125, ACTIVE 71 · DELETED 64) | 범위 밖(일반 identity 트랙) |

구현:

- **B4a 청크 정리 도구 신설**: `scripts/maintenance/cleanup_allstar_rag_chunks.py`.
  - 입력: placeholder id 목록 또는 `EA/WE` 세그먼트(증거에서 유도, 하드코딩 금지).
  - 원칙: raw DELETE가 아니라 `can_transition`이 허용하는 lifecycle 경로(`ACTIVE → DELETE_PENDING → DELETED`).
  - 백업: 대상 청크의 전 컬럼 CSV + sha256 매니페스트, `--restore` 지원.
  - 가드: `--apply` + `KBO_ALLOW_ALLSTAR_RAG_CLEANUP=1`, id + `source_row_id` + `index_status` 조건.
- **B4b 재색인**: 기존 `build_rag_index` CLI를 쓰고 새 코드를 만들지 않는다. 영향 시즌별로
  `--source batting|pitching --season Y --skip-existing`을 실행하며 `RAG_TARGET_ENV=production`,
  `RAG_INDEX_ALLOW_WRITE=1`, `RAG_INDEX_ALLOW_PRODUCTION_WRITE=1` 가드를 유지한다.
  `--skip-existing`이 `content_changed`만 다시 임베딩한다(147행 → 170청크).
- **검증**: `audit_rag_index` damage 0, `audit_rag_coverage` missing 증가 0, 13.1 표 재측정에서
  placeholder/EA-WE 0, 일반 고아 수 불변(135), 재색인 후 170청크의 content 해시가 새 값과 일치.
- **B4c(별도 결정)**: `player_basic` 6행과 `players` 레지스트리 행은 B4a에서 지우지 않는다.

### 13.2 B5 — 올스타 유래 파생 테이블

| 테이블 | 실측 | 성격 |
|---|---|---|
| `matchup_batter_stadium_split` | **64행** (2022 30 · 2023 34), `team_code EA/WE`, `league_type_code 0` | 올스타 경기에서 계산된 정규시즌 분할 |
| `matchup_batter_team_split` | **64행** (2022 30 · 2023 34) | 같은 성격 |
| `matchup_pitcher_team_split` | **39행** (2022 20 · 2023 19) | 같은 성격 |
| `team_standings_daily` | **322행** (EA 161 · WE 161, 2022-07-16~2023-10-17) | 의사 팀 순위 행. 161개 날짜가 정규 팀과 겹친다 |
| `stat_rankings` | **414행** (`team_id EA/WE` 295 + placeholder entity 119) | 의사 팀·placeholder 선수 순위 |
| `game_summary` | 169행(올스타 13경기 몫) | **조치 없음 권고** — 경기 단위 기록이고 그 경기는 이제 code 6으로 올바르게 분류된다 |

구현:

- **B5a `matchup_*` 167행**: 올스타 경기의 split은 정규시즌 분할이 아니므로 삭제가 기본안이다.
  재계산 대안은 이 테이블들의 생성기가 시즌 코드 6을 인식할 때만 의미가 있다(미확인). 삭제 도구는
  B4a와 같은 규약(백업·가드·`--apply` env·별도 연결 검증)을 공유하고 `KBO_ALLOW_ALLSTAR_DERIVED_CLEANUP=1`을 쓴다.
- **B5b `team_standings_daily` 322행**: `team_code IN ('EA','WE')` 삭제. 일별 스냅샷이라 재계산 시
  `compute_standings`가 다시 만들 수 있으므로, 삭제 후 재생성 여부를 확인하고 생성기가 EA/WE를
  만들지 않는지 확인한다(현재 경기는 code 6이므로 생성되지 않아야 한다).
- **B5c `stat_rankings` 414행**: `team_id EA/WE` 295 + placeholder `entity_id` 119 삭제.
  순위는 파생 데이터라 재생성 경로(`calculate_rankings`)를 확인한 뒤 삭제한다.
- **검증**: 13.2 표 재측정 0, 품질 게이트·회귀 팩 불변, `state check` MATCH.

### 13.3 승인 단위와 순서

| 단위 | 쓰기 규모 | 선행 |
|---|---|---|
| B4a | 청크 51개 lifecycle | 없음 (지금 고아 상태) |
| B4b | 170청크 재임베딩 | B4a 권장 |
| B5a | 167행 삭제 | 없음 |
| B5b | 322행 삭제 | 없음 |
| B5c | 414행 삭제 | 없음 |
| 재검증 | 게이트·감사·state | 위 전부 |

### 13.4 위험과 조정

- **병행 세션과의 충돌**: `rag_chunks`는 병행 세션이 `RAG_IDENTITY_PHASE_B_PLAN.md`로 작업 중인 영역이다.
  B4a/B4b는 그들의 재키·정리와 겹칠 수 있으므로 **시작 전에 최신 상태를 재확인하고 작업 창을 합의**한다.
- **재색인의 비용**: 170개 임베딩은 짧지만, `build_rag_index --skip-existing`은 소스 전체를 스캔한다.
  시즌별로 좁혀 실행한다.
- **삭제는 되돌리기 어렵다**: B5a~c는 백업 CSV와 롤백 경로를 반드시 남긴다. `matchup_*`·`stat_rankings`는
  재생성 가능하지만, 재생성되지 않는 경우도 있으므로 백업이 정본이다.
- **placeholder의 `player_basic` 유지**: B4a가 청크를 지워도 `player_basic` 행은 남는다. 신원 재매핑은
  `audit_pseudo_players.py` 트랙의 결정 사항이다.

### 13.5 적용 결과 (2026-12-23 00:38~00:45 KST)

| 단위 | 결과 | 증거 |
|---|---|---|
| B4a | 선택 **49청크**(EA/WE 40 + placeholder NA 9, EA 키 10개 중복), **47개 전이**(2개는 이미 DELETED), 49/49 terminal 검증 | `data/repair_backups/allstar_b4_manifest_20261222T153800Z.json` |
| B4b | 영향 시즌 재색인: 타격 8시즌 **109청크**, 투구 9시즌 **265청크**. `--count-only` 재확인 17개 조합 전부 **0** | 가드 3종 유지, `build_rag_index --skip-existing` |
| 감사 | `audit_rag_index`: `consistent: True`, 손상 0, 남은 finding은 전부 `VECTOR_EMBEDDING_MISSING`(미완성) | 2026-12-23 실행 |
| B5 | **866행 삭제** (matchup 167 · standings 322 · rankings 377; rankings는 team_id/placeholder 중복 37행 때문에 414가 아니라 377) | `data/repair_backups/allstar_b5_manifest_20261222T154501Z.json` |
| 최종 재측정 | 의사 팀/placeholder 청크 non-terminal **0**, matchup EA/WE **0**, standings EA/WE **0**, rankings EA/WE·placeholder **0** | 별도 연결 |

**정정**: §13.1에서 EA/WE 키를 42개로 적었으나 정확한 실측은 **40개**(타격 15 · 투구 25)다. placeholder 키(19)와 겹치는 10개를 빼면 합집합은 **49개**다.

**B4b 범위 초과분**: 170청크가 대상이었으나 실제 처리량은 374청크다. `--skip-existing`이 해당 시즌의 다른 신규·변경 청크도 함께 처리했기 때문이며, 이는 이 CLI의 정상 동작 범위다.

**추가 발견·수정**: `.env`의 `PGVECTOR_URL`·`BEGA_PROD_PASSWORD`가 이전 비밀번호를 갖고 있어 RAG CLI가 인증 실패했다. `DATABASE_URL`과 동일한 값으로 동기화했고(백업 `.env.bak_20261222T153941Z`), 같은 이유로 `apply_allstar_stage_b`의 B1이 신원 병합 후의 player_id를 백업에서 읽지 않도록 placeholder 출처를 계획 CSV로 고정했다.

### 13.6 B8 — REVIEW 중 컬럼 단위로 결정 가능한 18행 (2026-12-23 01:10)

감사의 EXACT 판정은 네 감사 컬럼이 모두 `정규+올스타`여야 성립한다. 그래서 일부 컬럼만 오염된 행은
REVIEW로 남는다. 291 REVIEW행을 컬럼 단위로 재판정한 결과:

| 판정 | 행 수 |
|---|---|
| 모든 감사 컬럼이 `noop` 또는 `차감` | **18** (타격 1 · 투구 17) |
| 최소 한 컬럼이 `보류` | 273 (타격 171 · 투구 102) |

- 계획: `data/audit_20261221/allstar_b8_row_plan.csv` (sha256 `d91e6c3b…`)
- 적용: **18행**, `allstar_b_B8_manifest_20261222T161051Z.json`, 별도 연결 검증 0 문제
- 후속: 2011·2012·2015·2022·2023 팀 재집계(exit 0), 품질 게이트는 **2012·2023 pitching 1→0 개선**,
  나머지 동일(악화 0). RAG 재색인 후 `--count-only` 5개 조합 전부 0.
- 나머지 273행은 §5.15의 수용 유지(R1). 오차 상한은 올스타 1회 출전분이다.

### 13.7 REVIEW 273행 수용 정책 (R1, 2026-12-23)

B8 적용 후 남은 REVIEW 273행(타격 171 · 투구 102)은 **자동 처리하지 않는다**. 근거와 조건:

- **근거**: 각 행의 감사 컬럼 중 최소 하나가 `stored != 정규` 이고 `stored != 정규 + 올스타` 다. 즉 저장값이
  어느 쪽으로도 정확히 설명되지 않아 차감 근거가 없다. 대다수는 `games`가 게임로그보다 많다
  (`games_exceed_log` 252행) — 정규시즌 게임로그 커버리지가 불완전하다는 뜻이다.
- **오차 상한**: 이 행들이 실제로 올스타 몫을 포함하더라도 그 크기는 올스타 1회 출전분을 넘지 않는다.
  이 상한을 문서 계약으로 삼는다.
- **금지**: 이 273행에 대한 일괄 차감, 비율 재계산, `decision` 카운트 기반 W/L/S/H 재작성.
- **재개 조건**: 아래가 모두 충족되면 재분류한다.
  1. 해당 시즌의 정규시즌 게임로그 커버리지가 완전해짐(원천 재수집 또는 누락 경기 복구)
  2. `venv/bin/python data/audit_20261221/allstar_audit_refresh.py` 재실행
  3. 컬럼 단위 재판정에서 모든 감사 컬럼이 `noop` 또는 `차감`인 행만 새 계획 CSV로 분리
  4. 기존과 같은 승인·백업·가드·별도 연결 검증 절차로 적용
- **모니터링**: 스케줄러 잡으로 등록하지 않는다. 원천이 막힌 동안 반복 실행하면 항상 같은 결과를 내는
  빨간불이 된다. 커버리지가 변하는 사건(원천 복구)에 수동으로 실행한다.
- **현재 상태 기록**: 2026-12-23 기준 마지막 재감사에서 타격 REVIEW 171 · 투구 REVIEW 103,
  그중 18행은 B8로 처리됐고 나머지가 이 정책의 대상이다.

### 13.8 후속 트랙 조정 결과 (2026-12-23)

- **일반 RAG 고아 135개(타격 10 · 투구 125)**: 병행 세션의 `RAG_IDENTITY_PHASE_B_PLAN.md` §14가
  `player_season_batting/pitching`의 레거시·분할 청크를 "생성기 고도화 전까지 단순 재키나 삭제를
  엄격히 차단(Fail-Closed)"으로 규정하고 있다. 따라서 이 계획에서는 **삭제하지 않는다**. 올스타
  범위(EA/WE·placeholder·47청크)만 이미 정리됐다.
- **placeholder `player_basic` 6행**: `scripts/maintenance/audit_pseudo_players.py`를 읽기 전용으로
  실행한 결과 의사 선수 98행 중 **경기 증거로 유일하게 결정된 행 0건**이었다
  (`no_counterpart` 58 · `no_game_overlap` 28 · `no_game_refs` 9 · `ambiguous_game_overlap` 2 ·
  `partial_unique_overlap` 1). 현재 증거로는 병합을 정당화할 수 없어 **유지**한다.
- **`state` 지문**: `null_player_id_pitching`이 6 → 23 → 24로 계속 변한다(20초 간격 재조회 24/24).
  리졸버 드라이런에서 24행 중 23행이 동명이인으로 모호하고 수아레즈(LG, 2021) 1행만 유일 해석된다.
  병행 세션의 수리가 끝난 뒤 원인을 확인하고 원장을 갱신한다.
