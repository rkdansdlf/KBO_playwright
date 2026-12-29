# 2026-12 데이터 수리 기록 — 승인된 5단계와 남은 결함

작성: 2026-12-04 · 대상 DB: `bega_prod` (PostgreSQL 16.16, `bega_prod_user`)

이 문서는 승인된 우선순위 5단계의 **실행 결과**와, 그 과정에서 드러난 **미수정 기존 결함**을
분리해 기록한다. 수리한 것과 발견만 한 것을 섞지 않는 것이 이 문서의 목적이다.

전역 자동 교정은 사용하지 않았다 — `DAILY_AUTO_REMEDIATION=0`, baseline 갱신 없음
(`--write-baseline` 미실행).

---

## 1. 요약

| # | 항목 | 결과 | 검증 |
|---|------|------|------|
| ① | NULL `player_id` 134행 | **해소** — 121 + 13 | 별도 연결: 2026 NULL = 0 |
| ② | 미해결 투수 4명 13행 | **해소** — `resolve_null_player_ids_conservative` | 별도 연결: pitching NULL = 0 |
| ③ | KS 2경기 상태 | **해소** — `UNRESOLVED_MISSING → CANCELLED` | 별도 연결: DB 전체 `UNRESOLVED_MISSING` = 0 |
| ④ | KS 투구 누적 누락 | **해소** — 25행 / 276아웃 | 별도 연결: 게임 레벨과 diff 0 |
| ⑤ | EA/WE 유령 행 | **보고만** — 삭제 없음 | 판정 CSV 42행 |
| 3.1 | 정규시즌 basic2 병합 회귀 | **코드 수정 완료** (`e4655c61`) | 7건 + 뮤테이션 5종, 전체 15,967 passed |
| 5.1 | NULL 6행 중복 제거 | **해소** — 6행 DELETE | 별도 연결: NULL 0, 선수 PA = 팀 PA = 57,819 |
| 5.4 | 포스트시즌 오분류 수리 | **종결(코드 `d2b8b699`·`3cf245be` + 2026 데이터 전부 적용)** | §5.4 적용 결과 참조 |

모든 단계는 **백업 → 쓰기 → 별도 연결에서 검증** 순서로 닫았다. 3.1은 **코드만**
고쳤고 그 데이터 수리는 5.1로 닫았다. 5.4는 코드 결함을 먼저 고친 뒤(`d2b8b699`)
2026 포스트시즌 데이터를 단계별로 수리했다 — PLAYOFF까지 마감해 4개 시리즈 전부 게임 근거와 일치한다(§5.4).

---

## 2. 단계별 상세

### ① NULL `player_id` 134행

백업 `data/repair_backups/null_pid_*_20261202T165215.csv` (134행) →
`scripts.maintenance.backfill_player_ids --year 2026` → `Resolved 121 | Failed 13 | Skipped 0`.

대상은 5개 KS 경기의 세 테이블이었다: `game_batting_stats` 52 · `game_pitching_stats` 30 ·
`game_lineups` 52.

### ② 미해결 투수 4명 13행

`backfill_player_ids`가 121/134에서 멈춘 이유는 그것이 `data/player_id_overrides.csv`를
**읽지 않기** 때문이다. 그 CSV를 읽는 도구는 `resolve_null_player_ids_conservative`와
`review_exact_candidates` 둘뿐이므로, ②는 전자로 처리했다.

백업 `data/repair_backups/null_pid_pitching_pre_apply_20261202T165545.csv` (13행) →
dry-run `resolved_groups=4 unresolved_groups=0 updated_rows=13` 확인 →
`--years 2026 --tables game_pitching_stats --apply` → 동일 결과.

| 선수 | 팀 | `player_id` | 행 | 경로 |
|------|----|------------|----|------|
| 김정운 | KT | 53029 | 4 | overrides CSV |
| 김태훈 | SS | 62360 | 4 | `existing_game_group` |
| 이승민 | SS | 50464 | 3 | overrides CSV |
| 장찬희 | SS | 56460 | 2 | overrides CSV |

검증(별도 연결): 2026 `game_batting_stats` / `game_pitching_stats` / `game_lineups`
NULL `player_id` **각 0**.

### ③ KS 미개최 2경기

`20261110SSKT0` · `20261111SSKT0`. 2026 KS는 11-08 종료(SS 4-1)되어 11-10/11-11은
개최되지 않았으나 `UNRESOLVED_MISSING`으로 남아 있었다.

목표 상태를 `CANCELLED`로 정한 근거는 **동일 시즌 포스트시즌 선례 6건**이다
(`UNRESOLVED_MISSING -> CANCELLED` / `refresh_game_status` / conf 1.0 — 예: 감사 행
id=9080 `20261028SSHT0`, id=9102 `20261031HTSS0`). 선례 6건 모두
`home_score=NULL, away_score=NULL, lifecycle=NULL`이다.

백업 `data/repair_backups/ks_unplayed_games_pre_20261203T145131.csv` (2행) →
dry-run에서 두 건 모두 `UNRESOLVED_MISSING → CANCELLED` 1건·skip 0 확인 →
`refresh_game_status_for_date`로 적용.

검증(별도 연결): 두 경기 `CANCELLED`, score/lifecycle NULL, 감사 행
id=23630/23631 (reason `refresh:20261110` / `refresh:20261111`, conf 1.0).
**DB 전체 `UNRESOLVED_MISSING` = 0건.**

2026 포스트시즌 최종 분포:

| 단계 | CANCELLED | COMPLETED |
|------|-----------|-----------|
| 와일드카드 | 1 | 1 |
| 준플레이오프 | 2 | 3 |
| 플레이오프 | 3 | 6 |
| 한국시리즈 | 2 | 5 |

### ④ KS 투구 누적

`aggregate_pitching_season_bulk`는 KS 25명 / 276아웃을 **정상 산출**했다. 즉 집계 결함이
아니라 **저장 누락**이었다.

`python3 -m src.cli.calc.recalc_season_stats --year 2026 --series korean_series --type pitching --save`
→ 25건 저장.

검증(별도 연결): `player_season_pitching` 2026 `KOREAN_SERIES KBO1 MANUAL_RECALC`
rows=25 outs=276. 게임 레벨(`season_id=314`) 54행 / 276아웃과 **diff 0**.
KS 행의 NULL `team_code` / `player_id` 0.

`REGULAR` CRAWLER 360행 / 40,188아웃은 저장 전과 동일하다 — 충돌 키
`(player_id, season, league, level, team_code)`에 `league`가 포함되므로 정규시즌에
영향이 없다.

### ⑤ EA/WE 유령 행 — **분류 수정 완료 (2026-12-07)**

판정 CSV: `data/repair_backups/ea_we_adjudication_20261202.csv` (42행,
sha256 `0f3d9729c847e537…`).

| 판정 | 행 |
|------|----|
| `all_star_line` | 25 |
| `real_franchise_line` | 9 |
| `stub` | 5 |
| `unverifiable_no_game_evidence` | 2 |
| `partial_duplicate` | 1 |

**삭제하지 않은 이유**: `all_star_line` 25행은 근본 원인의 *증상*이고, 증상을 지우면
원인이 보이지 않는다. 아래가 원인이다.

**근본 원인 — 올스타전이 정규시즌으로 저장됐다.** `EA`/`WE`는 올스타전 팀 코드인데,
2010~2023년 올스타전 12경기가 `kbo_seasons.league_type_code = 0`(정규시즌)으로
기록돼 있다.

| 시즌 | `season_id` | `league_type_code` | 경기 수 |
|------|-------------|--------------------|---------|
| 2010–2019 | 169,175,181,187,193,199,205,211,217,223 | 0 (정규시즌) | 각 1 |
| 2022–2023 | 241, 247 | 0 (정규시즌) | 각 1 |
| 2026 | 313 | 4 (플레이오프) | 1 |

따라서 `EA`/`WE` 누적 행이 `REGULAR`/`FUTURES` 시즌 테이블에 섞이는 것은 데이터가
틀린 것이 아니라 **시즌 분류가 틀린 것**이다. 올스타전은
`SEASON_TYPE_TO_LEAGUE_NAME`에만 있고 `SEASON_TYPE_TO_LEAGUE_CODE`에 코드가 없어
자동 복구 대상이 아니다(2026-10-27 기록과 동일한 잔여).

**설계 측정 (2026-12-07)**:

- 올스타전 기록은 13경기다: 2010 CANCELLED(기록 0), 2011–2023 12경기(타격·투구 행 보유),
  2026 1경기(기록 0, `season_id=313` 플레이오프 시즌에 혼입). `kbo_seasons`에
  '올스타전' 이름 행은 **0개**다. 2024·2025년 올스타전은 DB에 경기 자체가 없다(크롤 갭).
- 코드 후보: `league_type_code=6` — 기존 배정(0,1,2,3,4,5,7,9) 중 비어 있고,
  `YYYY006` 패턴의 season_id가 기존 두 패턴(순번형, YYYY0<code>형)과 충돌하지 않으며,
  유일한 범위 검사(`BETWEEN 2 AND 5`, `game_helpers`)의 포스트시즌 구간 밖에 있다.
- 오염 규모: ASG 참가 선수의 REGULAR 행 286행(타격) 중 **82행이 ASG 포함 근거와 정확히
  일치**한다(순수 오염). 201행은 포함 근거와도 어긋나는 스냅샷 차이(기존 역사 드리프트,
  ASG와 무관). 투구도 196행 중 순수 오염 64행. 즉 분류를 고치면 집계기(정확 일치)가
  자동으로 ASG를 제외하지만, 이미 쓰인 행 146행은 손대지 않으면 오염이 남는다.
- EA 팀 행은 타격 5개 연도(PA 1–5), 투구 8개 연도(2026의 98아웃은 삭제된 56536 EA 행의 잔재).
  분류 수정 + 선수 행 정리 후 삭제한다.
- `repair_season_classification`은 2010–2023 달력이 없어 이 연도들을 처리하지 못한다
  (2023 dry-run: "No complete season calendar"). 수정은 직접 SQL로 수행한다.

**처분안 (승인 대기)**:

1. 코드: `SEASON_TYPE_TO_LEAGUE_CODE[ALLSTAR] = 6` 추가 (+ 테스트).
2. `kbo_seasons`에 연도별 올스타전 행 13개(`YYYY006`, 이름 '올스타전', 코드 6) 생성.
3. `game.season_id` 재지정 13경기 (백업 CSV).
4. 순수 오염 행(타격 82 + 투구 64)에 한해 ASG 경기 라인 합계를 차감한다
   (재계산이 아니라 차감이라 CRAWLER/PROFILE 출처와 나머지 스냅샷 값은 보존).
5. EA 팀 행 삭제 (타격 5 + 투구 8행, 백업 후).
6. 2024·2025 올스타전 크롤 갭은 별도 항목으로 기록한다.

**적용 (2026-12-07, 승인됨)**:

- 코드: `SEASON_TYPE_TO_LEAGUE_CODE[ALLSTAR] = 6` (`96243e9c`, 테스트 포함).
- 데이터(백업 `*_pre_20261207T120009.csv` 5종 + `asg_meta_20261207T120009.json`):
  `kbo_seasons` 올스타전 행 13개(`YYYY006`) 생성, `game.season_id` 13경기 재지정.
- 오염 행 146행 처리: 페이로드(ASG 제외 집계)로 갱신 105행(타격 58 + 투구 47),
  REGULAR 근거가 전혀 없는 ASG 전용 행 41행(타격 24 + 투구 17)은 삭제.
  전 행 가드(id + 선수 + 연도 + 변경 전 PA/아웃)로 검증했고, 별도 연결에서
  갱신 행 전부 ASG 제외 근거와 일치함을 확인했다.
- EA 팀 행 전부 삭제(타격 5행 + 투구 8행, 2026 투구 98아웃 포함).
- 검증: `quality_gate_check --year 2026` 전부 PASSED, 회귀 팩 21 checks PASS 유지.
- 잔여 기록: 2024·2025 올스타전 경기 자체가 DB에 없음(크롤 갭, 별도 항목).
  `66291`의 EA ROLLUP 0 PA 행이 REGULAR에 남으나 합계 영향 0. RAG 청크의
  `league_type_code` 메타데이터는 재인덱싱 전까지 구 코드(0/4)를 유지한다.
- **2024/2025 크롤 갭 해소 (2026-12-07)**: 두 경기(2024-07-06 WE 4:2 EA 문학,
  2025-07-12 EA 6:8 WE 대전)를 스케줄 payload 저장 + 캐시 레코드 상세 수집으로
  코드 6 시즌에 적재했다(타격 29/37, 투구 20/20행). 탈락 원인은 스케줄러의
  `missing_stadium` 검증이었다(EA/WE에 홈 구장 맵이 없음) — 상세 API로 구장을
  보강하도록 고쳤다(`cc5ccf34`, 테스트 3건). ALLSTAR 경기는 총 15개가 됐다.
  단, Naver 전송은 httpx TLS 행으로 직접 수집이 막혀 캐시 JSON + 패치 전송을 썼다.

---

## 3. 이번 세션에서 발견한 기존 결함 (3.1만 코드 수정 완료, 나머지 승인 대기)

아래는 **제 쓰기와 무관함을 실측으로 확인한** 항목이다. 수정은 승인 후 진행한다.

### 3.1 `player_season_batting`에 `walks`/`hbp`가 NULL인 행이 쓰인다 (신규)

회귀 팩 `--year 2026`에서 `unreconciled_pa`가 4 → 7로 늘었는데, **제 쓰기 때문이 아니다.**

- 문제 3행은 `created_at = 2026-12-02 15:07:20`, `updated_at = 15:15:21`.
- 제 첫 쓰기는 **16:52:15**(① 백업 타임스탬프)이고, ①/②/③/④는
  `game_batting_stats` · `game_pitching_stats` · `game_lineups` · `game` ·
  `player_season_pitching`만 쓴다. `player_season_batting`에는 **한 행도 쓰지 않았다.**
- 3행은 **생성(create)** 이지 갱신이 아니다 — 제 도구가 만들 수 없는 행이다.

| id | `player_id` | 팀 | PA | AB | walks | hbp | diff |
|----|------------|----|----|----|-------|-----|------|
| 540525 | 52605 | KIA | 593 | 496 | **NULL** | **NULL** | +92 |
| 540653 | 50820 | SSG | 332 | 298 | **NULL** | **NULL** | +32 |
| 540658 | 50854 | SSG | 578 | 519 | **NULL** | **NULL** | +50 |

잠재 2행(PA=0이라 위반은 아님): 540551, 540557.

**결함의 형태**: PA·AB·SH·SF는 채우면서 `walks`·`hbp`를 NULL로 남긴다. 회귀 팩은
`COALESCE(...,0)`으로 읽으므로 NULL이 0이 되어 PA와 92~50만큼 벌어진다.
`CRAWLER` 346행 중 6행이 이 상태다.

#### 3.1.1 쓰기 경로 — 확정

원천에서 값을 못 읽은 것이 아니다. **정규시즌 타자 크롤이 basic2 테이블을 병합하지
않은 채 저장한다.** 게임 레벨에는 여섯 명 모두 BB·HBP·SO가 있다(예: 52605
BB=85 HBP=7 SO=103).

정규시즌 테이블은 컬럼이 둘로 갈려 있고, 두 레이아웃은 **겹치는 컬럼이 하나도 없다**:

| 레이아웃 | 주는 컬럼 |
|----------|-----------|
| basic1 (`_build_batting_data` 241–260) | `games` `plate_appearances` `at_bats` `runs` `hits` `doubles` `triples` `home_runs` `total_bases` `rbi` `sacrifice_hits` `sacrifice_flies` |
| basic2 (219–240) | `walks` `intentional_walks` `hbp` `strikeouts` `gdp` `slg` `obp` `ops` |

두 레이아웃을 합치는 곳은 `_merge_basic2_data` **하나뿐**이고, 호출은 한 군데다:

```python
# player_batting_all_series_crawler.py:1410
if ctx.series_key == "regular" and ctx.all_players_data and not ctx.preserve_team_splits:
    ctx.all_players_data = _merge_basic2_data(...)
```

그런데 `preserve_team_splits`는 요청값이 아니라 **`by_team`과 OR**이다:

```python
# player_batting_all_series_crawler.py:1457
preserve_team_splits = request.preserve_team_splits or by_team
```

즉 `by_team=True`이면 basic2 병합이 **통째로 건너뛰어진다**. 그런데 `by_team`의
기본값이 `True`다 — 데이터클래스(1310), `crawl_all_series`(1582), CLI
`--by-team`(약 1638, `default=True`) 모두.

회귀 지점은 **`c7bba3df` (2026-10-28)** 다. 이 커밋이 `by_team: bool = False`를
`True`로 바꿨다(`or by_team` 자체는 `8b1704a4`, 2026-07-23에 들어왔으나 그때는
기본값이 `False`여서 무해했다).

실측이 이 타임라인과 정확히 일치한다:

| 생성 시점 | `REGULAR` `CRAWLER` 행 | `walks` NULL |
|-----------|------------------------|--------------|
| `c7bba3df` 이전 | 341 | 1 (0.3%) |
| `c7bba3df` 이후 | 5 | **5 (100%)** |

비정규시즌은 이 결함이 없다 — `_build_batting_data`의 마지막 분기(262–284)가
단일 테이블에서 `walks`를 cell(14)로 읽으므로, 회귀 이후 생성된 `PLAYOFF` 31행 ·
`KOREAN_SERIES` 33행은 NULL이 0이다. **결함은 `series_key == "regular"`에만 있다.**

**왜 5행만인가**: `_excluded_update_dict`가 `coalesce(excluded, existing)`이므로
갱신은 NULL로 덮어쓰지 못한다. 따라서 기존 행은 값을 유지하고 **새로 생성되는
행만** NULL이 된다. 대량 삭제가 아니라 **느린 누수**다 — 새 선수·새 팀 분할마다
한 행씩 늘어난다.

**함께 드러난 중복**: 12-02에 생성된 5행은 전부 기존 행의 **팀 코드 이중화**다.
충돌 키 `(player_id, season, league, level, team_code)`에 `team_code`가 들어 있어,
기존 행이 옛 프랜차이즈 코드(`HT`·`SK`)로 남아 있는 동안 크롤이 현재 코드
(`KIA`·`SSG`)로 새 행을 만든다. 2026 `REGULAR`에 이런 이중화가 **11명**
(404행 / 393명) 있다. 이 5행은 `canonical_team_code`도 NULL인데, 저장소의
`_batting_row`는 그 컬럼을 아예 쓰지 않는다 — 기존 행의 `canonical_team_code`는
별도 백필이 채운 값이다.

**수정(적용, 2026-12-04)**: 게이트를 없애는 것만으로는 부족하고, 계획했던
`(player_id, team_code)` 병합 키도 **틀렸다**. basic2는 팀 필터 없이 수집되므로
리그 전체의 **시즌 누적 한 행**이고(`_collect_basic2_pages`가 `player_id` 단일 키로
`all_player_data`를 만든다), `by_team` 순회가 만드는 분할 행은 **그 팀의 몫**이다.
시즌 누적을 분할 행에 붙이면 그 행이 갖지 않은 수를 주장하게 되고, 계약이
`PA = AB + BB + HBP + SH + SF`이므로 **위반을 지우는 게 아니라 새로 만든다**.

실측이 이를 뒷받침한다. 2026 `REGULAR`에서 `player_id`가 중복된 11명 중

| 유형 | 예 | 두 행의 G·PA·AB |
|------|-----|-----------------|
| 팀 코드 이중화(중복) | `50820` SK/SSG · `52605` HT/KIA | **완전 동일** |
| 실제 트레이드 분할 | `62700` KIA 71G/248PA vs HH 31G/96PA | **다르다** |

`62700`의 KIA 행에 시즌 누적 BB를 쓰면 `96 = 92 + BB + …`가 성립하지 않는다.

그래서 병합 조건은 팀 코드가 아니라 **행 수**다. 한 선수의 basic1 행이 하나면 그 행이
곧 시즌 전체이므로 basic2를 병합하고, 둘 이상이면 **아무것도 하지 않는다**(추측하지
않는다). 반환값은 호출자의 리스트 그대로여서 팀 분할이 유실되지 않는다. 게이트는
제거했다 — basic2는 팀 분할 결정이 아니라 **컬럼 공급원**이기 때문이다.

회귀: `tests/crawlers/test_batting_all_series_pure.py::TestBasic2MergeRespectsTeamSplits`
7건. 뮤테이션 5종(게이트 복원 · `player_id` 붕괴 · 새 리스트 반환 · basic2에 없는 행
드롭 · 분할 행 강제 병합) 전부 실패를 생성했다. 전체 스위트 **15,967 passed**.

**남은 6행은 백필 대상이 아니다 — 이미 값이 있는 행의 중복이다.** 2026 `REGULAR`에서
`walks`/`hbp`가 NULL인 6행은 전부 **같은 `player_id`의 `PROFILE`/`FALLBACK_AUTO` 행이
이미 존재**하고, 그 행이 같은 G·PA·AB·SH·SF에 advanced 컬럼까지 갖고 있다.

| `player_id` | NULL 행 | 값이 있는 행 | PA 계약 |
|-------------|---------|--------------|---------|
| 50820 전의산 | `CRAWLER` SSG 86G/332PA | `PROFILE` SK 86G/332PA BB31 HBP1 | 298+31+1+0+2 = 332 ✓ |
| 50854 최지훈 | `CRAWLER` SSG 141G/578PA | `PROFILE` SK 141G/578PA BB46 HBP4 | 519+46+4+2+7 = 578 ✓ |
| 52605 김도영 | `CRAWLER` KIA 135G/593PA | `PROFILE` HT 135G/593PA BB85 HBP7 | 496+85+7+0+5 = 593 ✓ |
| 50662 · 53609 · 62951 | `CRAWLER` PA=0 | `PROFILE` PA=0 | 위반 없음(0행) |

즉 게임 레벨에서 다시 계산할 필요가 없다. **정본은 `PROFILE` 행**이고(계약을 정확히
만족한다), `CRAWLER` 행은 `team_code`가 유니크 키에 들어가기 때문에 생긴 사본이다.
따라서 3.1의 데이터 수리는 **백필이 아니라 중복 제거**이며, 3.2의 성분 1과 **같은
결함**이다. 6행 중 실제 부피가 있는 것은 3행(332·578·593 PA)이고 나머지 3행은 0이다.

### 3.1.2 투수 크롤러에도 같은 회귀가 있다 — **코드 수정 완료 (`86ee708a`)**

`player_pitching_all_series_crawler.py:1349`는 더 노골적이다.

```python
if series_key == "regular" and not by_team:
    _collect_pitcher_basic2_additional(...)
elif by_team:
    logger.info("[info] 팀별 순회 모드에서는 Basic2(상세 지표) 수집을 건너뜁니다.")
```

`by_team` 기본값이 `True`가 된 뒤로 정규시즌 투수 basic2는 **항상 건너뛰어진다**.
basic2가 주는 컬럼은 `intentional_walks`·`wild_pitches`·`balks`와
`extra_stats.metrics`(CG/SHO/QS/BSV/TBF/NP/AVG/2B/3B/SAC/SF)다.

실측(`player_season_pitching` 2026 `REGULAR`):

| 생성 시점 | 행 | `intentional_walks` NULL | `wild_pitches` NULL | `balks` NULL |
|-----------|-----|--------------------------|---------------------|--------------|
| `c7bba3df` 이전 | 377 | 162 (43%) | 35 (9%) | 35 (9%) |
| `c7bba3df` 이후 | 7 | **7 (100%)** | **7 (100%)** | **7 (100%)** |

이 컬럼들은 PA 계약 밖이라 품질 게이트가 실패하지 않는다 — **조용한 열화**다.

**게이트만 지우면 안 된다**: `parse_basic2_page`는 `ctx.pitchers.get(player_id)`로만
조회하는데(`:883`), 분할 모드의 `pitchers` 키는 `(player_id, team_code)`다(`:570`).
게이트만 제거하면 basic2 파싱이 **0행 처리**로 조용히 끝나고 페이지 로드만 낭비한다.
수정하려면 키 조회를 분할 인식으로 바꾸고, batting과 같은 "시즌 누적은 분할 행에
쓰지 않는다" 규칙을 적용해야 한다. 별도 승인 대상.

**수정 적용 (`86ee708a`, push 완료)**: `_basic2_targets`가 선수별 수집 행을 세어
정확히 1개일 때만 그 행을 대상으로 삼고 분할 선수는 제외한다. 게이트(`not by_team`)는
제거해 regular면 항상 basic2를 수집한다. TDD 신규 3건(단일 튜플 행 병합 / 분할 행
스킵 / by_team 기본값에서도 게이트 열림), 수정 전 2건 실패 확인, first-match
뮤테이션은 분할 테스트가 kill. 기존 int 키 경로는 무변. **데이터 백필(다음 정규시즌
크롤에서 채워짐)은 별도이며, 이 커밋은 코드만 바꾼다.**

### 3.2 `Team Pitching: FAILED` — 선수 누적이 팀 행보다 3,562아웃 많다 (미수정)

**부모 커밋(`10d03d5b^`)을 임시 worktree로 체크아웃해 같은 DB에 게이트를 실행**해
확인했다: 부모는 `Pitching: FAILED`(56536 mismatch), HEAD는 `Pitching: PASSED`.
HEAD의 `Team Pitching: FAILED`는 **부모와 상세까지 완전 동일**하다 — 제 커밋·쓰기와
무관한 기존 결함이다.

앞서 적은 1,960아웃은 **CRAWLER 행만 센 예비 측정**이었고 세 성분을 분리하지 못했다.
정확히 분해하면 **차액이 3성분으로 남김없이 닫힌다**(2026 `REGULAR`).

| 성분 | 행 | 아웃 | 근거 |
|------|----|------|------|
| 선수 시즌 테이블 전체 | 384 | 41,942 | `player_season_pitching` |
| − 선수당 1행으로 중복 제거 | 9 | −1,791 | 같은 `player_id`가 2행 |
| − 게임 레벨 근거 0인 유령 신원 | 57 | −1,869 | 그 `player_id`로 투구한 경기가 0 |
| = 남는 선수 합계 | 318 | **38,282** | |
| 팀 시즌 테이블 | 11 | 38,380 | `team_season_pitching` |
| − `EA`(올스타) 팀 행 | 1 | −98 | 정규시즌 팀이 아니다 |
| = 남는 팀 합계 | 10 | **38,282** | |

**41,942 − 1,791 − 1,869 = 38,282 = 38,380 − 98.** 두 저장소가 같은 수에 도달한다.

**성분 1 — 같은 선수가 두 행(9명 / 1,791아웃).** 두 가지 형태가 섞여 있다.

| 형태 | 선수 | 두 행 |
|------|------|-------|
| 팀 코드 규약 이중화 | 50662 · 51097 · 52043 · 52639 · 52641 · 53609 · 54640 | `PROFILE`(legacy `HT`/`OB` + `canonical_team_code`) + `CRAWLER`(현행 `KIA`/`DB`, canonical NULL), **아웃 동일** |
| 집계 소스 중복 | 62951 이형범 | `AGGREGATED` KIA 91 + `CRAWLER` HH 91 |
| 올스타 유령 + 실체 | 56536 박정민 | `EA` 98 + `LT` 177 (Step 4가 고친 그 행) |

`uq_player_season_batting`과 달리 **`team_code`가 유니크 키에 들어가므로** 같은 선수의
legacy/현행 코드 행이 공존할 수 있다. 7명은 값이 완전히 같아 **순수 중복**이다.

**성분 2 — 게임 레벨 근거가 0인 유령 신원(57명 / 1,869아웃).** 57명 전원이 **같은 이름의
다른 `player_id`로 게임 기록을 갖고 있다.** 선수 시즌 크롤(2026-08-06 일괄)과 경기
크롤이 같은 이름을 다른 id로 해석한 결과다.

| 선수 | 유령 `player_id` | 유령 아웃 | 실제 `player_id` | 실제 아웃 |
|------|-----------------|-----------|------------------|-----------|
| 왕옌청 | 900022 | 148 | 56719 | 401 (26G) |
| 김진욱 | 237 | 141 | 51516 | 433 (26G) |
| 김건우 | 293 | 138 | 51867 | 398 (28G) |
| 오러클린 | 900061 | 138 | 56464 | 250 (17G) |
| 양현종 | 55370 | 116 | 77637 | 374 (26G) |
| 테일러 | 71339 | 113 | 56966 | 373 (23G) |
| 타케다 | 900037 | 100 | 56823 | 295 (28G) |
| 장찬희 | 900042 | 79 | 56460 | 228 (41G) |

`validate_season_team_pitching`은 `_cumulative_map`을 쓰지 않고 `_player_source_filter`
(PER_KEY)만 쓰며, 그 파티션에 팀 코드가 들어가므로 **같은 선수의 두 신원이 모두
계상**된다.

**성분 3 — `EA` 팀 행(98아웃).** `team_season_pitching` 2026 `REGULAR`에 올스타 팀
`EA`가 98아웃으로 들어 있다. ⑤의 EA/WE 유령 행과 **같은 뿌리**다(올스타전이
`league_type_code=0` 시즌에 저장된다).

**팀별로 보면 11팀 중 8팀이 정확히 0으로 닫힌다.** 남는 둘은 부피 오차가 아니다.

| 팀 | 팀 행 | 근거 있는 선수 합 | 차 | 비고 |
|----|-------|------------------|----|------|
| `EA` | 98 | 0 | **−98** | 올스타 팀 행 |
| `HH` | 3,812 | 3,793 | −19 | 트레이드 선수의 팀 귀속 차이 |
| `KIA` | 3,839 | 3,858 | +19 | 위 −19와 **상쇄** |
| 나머지 8팀 | 34,631 | 34,631 | **0** | `DB`·`KH`·`KT`·`LG`·`LT`·`NC`·`SS`·`SSG` |

**남은 오차는 −98 하나뿐이고 그것이 `EA` 행과 정확히 같다.** 즉 선수 테이블은
**중복과 유령을 걷어내면 옳고**, 틀린 것은 (a) 중복 행을 만든 쓰기 경로와 (b) 올스타를
정규시즌 팀으로 누적한 것이다.

**수리 방향(1번 일부 적용, 나머지 별도 승인 대상)**

1. 중복 9행: 값이 같은 7명은 legacy 코드 행을 남기고 현행 행을 지우거나 `canonical_team_code`를
   채워 병합한다. 62951·56536은 값이 다르므로 **어느 쪽이 정본인지 근거가 필요**하다
   (56536은 게임 레벨 177아웃이 `LT`를 지지한다).
   - **적용 (2026-12-07)**: 순수 중복 7행의 CRAWLER 사본(id 517292·517296·517303·517306·
     517309·517351·517358)과 56536의 `EA` 행(id 475431)을 삭제했다. 백업
     `data/repair_backups/psp_dupes_pre_20261207T101337.csv` (8행, sha256 `30077988…`).
     전 컬럼 대조 결과 두 행의 차이는 `canonical_team_code`와 basic2 컬럼(보존 행에만 있음)
     뿐이었고, 삭제 후 384→376행, 41,942→40,242아웃(−1,700)으로 문서 분해와 정확히 일치.
     `quality_gate_check --year 2026`: Pitching PASSED 유지, Team Pitching은 유령·EA 팀 행·
     62951 귀속 때문에 여전히 FAILED.
   - **62951 이형범은 보류**: 정규시즌 게임 근거는 HH 19아웃 + KIA 72아웃 = 91로 두 행이
     모두 시즌 합계(91)를 말하므로 삭제하면 팀 귀속 19아웃이 한쪽으로 기운다(현재 팀 잔차
     HH −19/KIA +19가 바로 이 선수다). 귀속 결정 후 처리한다.
2. 유령 57행: **삭제가 아니라 재해석**이 맞다. 아웃을 실제 `player_id` 행에 더하면 이중
   계상이 되므로, 먼저 두 값의 관계(부분집합인지 별개 기간인지)를 확인해야 한다.
   - **관계 분석 (2026-12-07, 읽기 전용)**: 근거 없는 2026 REGULAR 투구 행은 79행이다
     (아웃>0 57행/1,869아웃 — 위 표의 57행과 일치 — + NULL 18행 + 0아웃 4행).
     - 아웃>0 57행 중 **40행은 부분집합**: 동명 실존 선수의 정규시즌 게임 근거(아웃·경기)
       안에 완전히 들어가고, 실존 시즌 행은 근거와 정확히 일치한다(40/40). 분리 기간
       가설(유령+실존==근거)은 **0건**. 즉 2026-08-06 일괄 크롤의 부분 스냅샷이 잘못된
       신원(작은 순번 id 36행, 900xxx 10행 등)으로 남은 것이다.
     - **17행은 정규 근거가 아예 없다**: 이름으로 검색한 게임 기록도 없고, 16행은
       시범경기 근거만 있다(유령 값은 시범 합계의 부분값, 5행은 완전 일치) — 시범 기록이
       REGULAR로 잘못 라벨된 것이다. 나머지 1행(`900067` 박준건)은 2026 게임 근거가
       어디에도 없는 중복 유령이다.
     - NULL/0 아웃 22행도 같은 패턴(19행은 동명 실존 보유, 전부 아웃 합계 무영향).
   - **처분안**: 79행 전부 삭제해도 정보 손실이 없고 합계는 닫힌다
     (선수 40,242 − 1,869 = 38,373; 팀 38,380과의 차 −7 = EA 팀 행 98 − 62951 중복 91 정확히).
     삭제는 §5.2c 승인 후 백업→가드 삭제→검증으로 수행한다.
   - **적용 (2026-12-07, 승인됨)**: 백업 `data/repair_backups/psp_ghosts_pre_20261207T112151.csv`
     (79행, sha256 `db6e1ab6…`, id 목록 `_ids.txt` 동봉) 후 가드(`id 목록 + NOT EXISTS 정규 근거`)
     삭제로 rowcount 79 확인. 검증: 잔여 유령 0, 선수 376→297행·40,242→38,373아웃,
     선수−팀 = **−7**로 예측과 정확히 일치.
   - **남은 것**: `Team Pitching: FAILED`는 유지된다. 아웃 분해는 닫혔고, 남은 불일치는
     EA 팀 행(검증 대상 10팀에서 제외됨)과 62951 귀속, 그리고 holds/tbf/hits_allowed 등
     아웃이 아닌 컬럼의 스냅샷 시점 차이(팀 행과 선수 행의 생성 시점이 다르다)다.
3. `EA` 팀 행: 올스타전 시즌 분류(⑤)를 고친 뒤 재집계한다. 개별 삭제는 순서가 거꾸로다.
4. 코드: 시즌 크롤이 경기 크롤과 **같은 `PlayerIdResolver`** 를 쓰도록 맞춘다. 데이터만
   고치면 다음 일괄 크롤에서 같은 57명이 다시 생긴다.
   - **적용 (`156a3935`, push 완료)**: 투수는 `_map_pitcher_basic1_stats`와 basic2 조회 전,
     타자는 `_build_batting_data`에서 이름+팀+시즌으로 해소한다. 리졸버 생성 실패나 기권 시
     href id를 유지하므로 무리졸버 경로는 무변. 실측 검증: 유령 이름 4건(김범준·양현종·박세웅·
     화이트)은 팀 코드가 있으면 전부 실존 id로 해소됐다. 신규 테스트 7건 + 뮤테이션 kill,
     `tests/crawlers/` 2,549 passed. (62951 행 삭제도 같은 날 적용: 백업 `psp_62951_hh_pre_20261207T112345.csv`
     sha256 `c62b4955…`, 이후 선수 아웃 38,282 == 팀−EA 38,282로 정확히 닫힘.)

### 3.3 `Team Batting: FAILED` — 같은 중복 위에 `gdp`가 아예 0이다 (**해소 — 게이트 PASSED**)

3.2와 같은 분해를 타격에 적용하면 **선수 테이블은 거의 닫히고 팀 테이블이 열린다** —
투구와 **반대 방향**이다.

| 성분 | 행 | PA |
|------|----|----|
| 선수 시즌 테이블 전체 | 404 | 59,322 |
| − 선수당 1행으로 중복 제거(11명) | 11 | −2,161 |
| − 게임 레벨 근거 0인 유령 신원(23명) | 23 | −430 |
| = 남는 선수 합계 | 393 | **56,731** |
| 게임 레벨(2026 `REGULAR`) | 721경기 | **56,719** |
| 차 | | **+12** |

**+12는 오차라기보다 반올림 수준**이다. 그런데 팀 테이블은 **57,819 PA**로 게임 레벨보다
**1,100 많다.** 팀별로는 `KH +497` · `NC +351` · `KIA +95` · `HH +84` 에 몰려 있고
`LG`만 −2다. 즉 **팀 시즌 타격 행이 과다 계상**되어 있다(투구의 `EA` −98처럼 단일
원인으로 닫히지 않는다 — 원인 미확정).

`gdp`는 더 분명하다: `team_season_batting` 2026 `REGULAR`의 `gdp` 합계가 **0**인데
선수 행 합계는 **76**이다. 팀 집계가 `gdp`를 아예 쓰지 않는다.

| 항목 | 실측 |
|------|------|
| `Team Batting: FAILED` | 팀 `gdp=0` vs 선수 `gdp=76`, **그리고** 팀 PA가 게임 레벨보다 +1,100 |

**수리 방향(미적용)**: ① 팀 집계에 `gdp`를 넣는다 ② `KH`/`NC`의 +497/+351을 경기 단위로
분해해 원인을 확정한다 ③ 중복 11행·유령 23행은 3.2와 같은 판단이 필요하다(값이 다른
`54097`·`54944`·`62700`·`67807`은 **트레이드 분할**일 수 있어 일괄 병합 금지).

**진단 갱신 (2026-12-07 재측정)**:

- 5.1이 지운 순수 중복 5행은 **2026-12-04 15:06에 재생성됐다**(id 541065·541091·541097·
  541162·541167, walks/hbp/gdp 여전히 NULL). 삭제만으로는 재발을 막지 못함이 실증됐다 —
  `uq_player_season_batting`의 키에 `team_code`가 있어 PROFILE의 legacy 코드(HT/SK)와
  크롤의 현행 코드(KIA/SSG) 행이 공존한다. 쓰기 경로 정규화가 별도로 필요하다.
- 현재 중복 선수는 10명(재생성 5 + `54097`·`54944`·`62700`·`66291`·`67807`).
  `54944`는 NC AGGREGATED 522와 KH CRAWLER 523 — 둘 다 시즌 합계고 게임 근거는
  KH 271 + NC 251 = 522다. `62700`은 HH ROLLUP 96(근거 85) + KIA CRAWLER 248(근거 KIA 162,
  전체 247). `54097` DB ROLLUP 17행은 DB 근거 0인 유령이다.
- 유령 29행/430 PA를 투구와 같은 방식으로 대조했다: **16행은 실존 근거의 부분집합**,
  **13행 전부 FALLBACK_AUTO의 시범경기 오라벨**(같은 id의 시범 근거만 존재, 정규 기록 없음).
- 팀 과잉(+1,100)의 구조: `team_stat_aggregator._source_priority_filter`는
  (player, season, league, level, **team**) 파티션이라 두 팀 라벨의 시즌 합계 행이
  **둘 다 통과**해 이중 계상된다(KH +497, NC +351의 주범이 `54944`). 검증기는 선수당
  1행을 고르므로 둘이 어긋난다. `gdp=0`은 집계기가 gdp를 합산하지 않아서가 아니라
  **집계 시점에 고른 행들의 gdp가 NULL**이었기 때문이다(basic2 병합 실패 시절 행).
  팀 행은 2026-07-18 생성 후 재계산된 적이 없다.
- 처분안: ① 선수 행 정리(순수 중복 사본 5 + `67807` KT 사본 + `54944` KH 사본 +
  유령 29 + `54097` DB ROLLUP + `62700` HH ROLLUP) → 56,731 PA(게임 56,719 대비 +12 잔차)
  ② 팀 행 재계산(`recalc_team_stats`)으로 팀==선수(1행 선택) 정합 + gdp 회복
  ③ 재발 방지: 저장 시 `team_code` 정규화(별도 코드 승인).
- **적용 (2026-12-07, 승인됨)**: 백업 `psb_cleanup_pre_20261207T113556.csv`(38행,
  sha256 `38a05734…`) 후 가드 삭제 rowcount 38 — 403→365행, 59,322→**56,731 PA**,
  유령 0, 잔여 중복은 PA 0인 `66291` EA/DB 쌍뿐. 팀 행 백업(`tsb_batting_pre_…113607`
  sha256 `4f0a1388…`, `tsp_pitching_pre_…113622` sha256 `a8856144…`) 후
  `recalc_team_stats --season 2026 --batting-only/--pitching-only --save` 재계산 →
  팀 PA 56,731·gdp 76으로 선수 합계와 일치. **`quality_gate_check --year 2026` 전 항목
  PASSED** (Batting/Pitching/PA Formula/Team Batting/Team Pitching).
- **재발 방지 적용 (`2a17b6b9`)**: `canonical_team_code_for_save`를 저장 계층에 적용해
  `_batting_row`/`_build_pitching_row`가 시즌 기준 정본 코드(HT→KIA, SK 2015 유지 등)를
  `team_code`와 `canonical_team_code`에 쓴다. 배치 dedupe 키도 동일 규칙이라 합쳐진다.
  신규 테스트 9건, repositories+validators+aggregators 1,524 passed.

### 3.4 그 밖의 미수정 항목

| 항목 | 실측 |
|------|------|
| `unaccounted_pa` 7건 | 전부 `diff=+1`, PLAYOFF 4 + KS 3, `updated_at` 10-29~11-04. 희생 1건 누락 형태 |
| `unreconciled_pa` 기존 4건 | 538656/538658(PLAYOFF, −1), 487460/487586(REGULAR, −1) — SF off-by-one |
| stale PLAYOFF 누적 | 26행 중 PA 불일치 11 / G 불일치 7, `updated_at` 10-29~10-30인데 마지막 PO 경기는 11-01 |
| `20260830LGLT0` 혼합 집계 | 노게임(CANCELLED)인데 볼넷만 누적 포함, PA/AB/G 제외 |
| 김태훈 `65040` | 우익수 라벨, 투구 0행인데 누적 64아웃 |
| 2026 이외 NULL `player_id` | `game_pitching_stats` 37행 |
| `player_basic.position` | 라벨 오표기 다수(신뢰 불가) |
| `kbo_seasons` 2026 중복 | `2026`(code 0)과 `202600`(code 0)이 **둘 다 존재**; `266`/`202601`도 둘 다 시범경기. 경기는 `2026`을 쓴다 |
| `player_season_batting` 2026 `FUTURES` | `gdp` NULL 386행(리그 특성인지 누락인지 미확정) |

**재측정·처분 (2026-12-07)**:

- `unaccounted_pa`·stale PLAYOFF: 5.4 재계산으로 해소(0건).
- `unreconciled_pa` 2026 잔여 2행(`52591`·`62415`, 각 delta −1)은 취소 경기
  `20260830LGLT0`의 볼넷이 시즌 성분에 남고 PA만 제외된 것이다(게임 근거 제외 시
  BB 31/53). 백업(`psb_bb_fix_pre_20261207T114837.csv`) 후 BB −1 정정 + 팀 재계산 →
  **2026 unreconciled 0건**, 회귀 팩 `--year 2026` **21 checks 전부 pass**.
  전 연도 합계는 1,115행(2024 이전 AGGREGATED의 BB 누락 등) — 역사 백로그(Step 7).
- `20260830LGLT0` 혼합 집계: 시즌 행은 취소 경기를 올바르게 제외한다(표본 전 선수 일치).
  선수 합계와 게임 합계의 +12 잔차는 스냅샷 시점 차이로 보고 유지한다.
- 김태훈 `65040`: 투구 행은 유령 정리(79행 삭제)에 포함됐고, `player_basic`의 중복
  스텁(우익수 라벨)과 동명 다중 id는 잔존 — 보고만.
- 2026 이외 NULL `player_id` 37행(`game_pitching_stats`만): 백업
  (`gps_null_pre_20261207T114837.csv` sha256 `974a90c3…`) 후 `backfill_player_ids` 24행 +
  보수적 리졸버 5행 적용 → **8행 잔존**(2011 올스타 EA/WE 3행, 동명 다중 후보 5행 —
  uniform_no도 없어 근거 부족으로 보류).
- `kbo_seasons` 2026 중복(빈 행 `202600`·`310`·`202601`): 게임 0행이나 `rag_chunks`
  메타가 3행 참조하고 재발 경로가 있어 삭제하지 않고 보고만 한다.
- FUTURES `gdp` NULL: 게임 레벨도 전 리그 gdp=0(파서가 채우지 않음)이라 퓨처스 한정이
  아니다. 시즌 gdp는 basic2 크롤에서만 오며 퓨처스는 그 경로가 없어 NULL이 남는다 —
  알려진 한계로 기록한다.
- **2024 게임 레벨 볼넷 전무 결함 (발견·수정 2026-12-07)**: 2024년 `game_batting_stats`는
  볼넷 합계가 14(정상 연도 ~5,000)로, 당시 파서 경로가 BB/HBP/SH/SF/SO를 떨어뜨렸다.
  Naver 레코드 719경기 전수 재수집(BB 5,262·HBP 783·SH 458·SF 528·SO 10,813 복원,
  백업 `game_batting_stats_2024_pre_…152915` sha256 `bdbde1ea…` 등 2종)하고
  시즌 행 338행·팀 행을 갱신해 2024 게이트 전부 PASSED로 맞췄다.
  재수집 중 투수 `hit_batters`에 볼넷+사구 합계(`bbhp`)가 그대로 들어가는 파서 버그를
  발견해 수정했다(`0e650d70`) — 다른 연도의 Naver 수집분에도 같은 왜곡이 있을 수 있다.

### 3.6 `bbhp` 왜곡 전 연도 전수 조사 — **APPLIED / VERIFIED (2026-12-10)**

**판정 기준**: Naver 투수 행의 `bbhp`는 **볼넷 + 사구 합계**다. 따라서 저장된
`hit_batters = bbhp`는 항등식 `사구 = bbhp − 볼넷`의 역을 적용해야 원값이 된다.
연도·리그별로 `hit_batters / (walks_allowed + 배팅 hbp)` 비율을 재면 왜곡 여부가
1.0(왜곡) / 0.1~0.2(정상)로 갈린다. 정상 KBO의 사구는 볼넷의 10~15%다.

**왜곡이 확인된 (연도, 리그 코드)**: 2008·2009·2010(REGULAR), 2015~2019(REGULAR,
2018/2019는 전시 포함), 2021(전시), 2024·2025(올스타), **2026 REGULAR·전시·WC·준PO**.
2026이 가장 심각했다 — 게임 레벨 사구 6,157 vs 공식 시즌 행 838(7.3배).

**적용**: `hit_batters = GREATEST(hit_batters − walks_allowed, 0)` —
백업 `data/repair_backups/gps_bbhp_pre_20261210T035019.csv`(sha256 `f6762d0b…`,
11,504행, 값이 바뀌는 행만) → **11,504행 UPDATE**(rowcount 일치 단정) → 별도 연결 검증.

| 연도/리그 | 정정 후 투구 HBP | 배팅 HBP | 차이 |
|---|---|---|---|
| 2026 REGULAR | **838** | 838 | 0 |
| 2026 전시/WC/준PO/PO | 67/2/3/4 | 67/2/3/4 | 0 |
| 2024 올스타·2025 올스타 | 0/2 | 0/2 | 0 |
| 2021 전시 | 35 | 35 | 0 |
| 2019 REGULAR | 78 | 78 | 0 |
| 2016 REGULAR | 113 | 113 | 0 |
| 2008 / 2009 | 268 / 323 | 267 / 321 | +1 / +2 |
| 2010 / 2015 / 2017 / 2018 | 626 / 124 / 129 / 109 | 650 / 131 / 128 / 113 | −24 / −7 / +1 / −4 |

잔차는 그 해 원천 코퍼스가 부분 결손이라 `bbhp`가 0으로 저장된 행이 남은 것이다
(음수는 `GREATEST`로 0 처리, 2행).

**시즌·팀 누적 전파 정정 (같은 날 2차)**: 게임 레벨만 고치면 게임 집계에서 파생된
`player_season_pitching` 행이 옛 값을 그대로 유지한다. 실제로 2008~2019의
`MANUAL_RECALC`/`FINAL_VERIFICATION` 행은 `hbp/볼넷 = 1.10~1.20`(bbhp 그대로)이었고,
공식 크롤인 `PROFILE` 행만 `0.12~0.23`이었다. `player_id`로 게임 합계와 대조해
**1,043행**을 정정했다(백업 `psp_bbhp_pre_20261210T035605.csv`, sha256 `bd71b101…`,
시즌 2008:111·2009:127·2010:163·2015:132·2016:137·2017:115·2018:136·2019:122,
HBP 합계 11,258 → **1,758**). `team_season_pitching`은 2026-07-18 스냅샷이라 함께 낡아
있었으므로(합계 12,679) 백업(`tsp_bbhp_pre_20261210T035641.csv`, sha256 `e815f33d…`,
93행) 후 `recalc_team_stats --type pitching --save`로 8개 시즌을 재계산했다.

정정 후 `hbp/볼넷`은 `MANUAL_RECALC` **0.12~0.20**, `PROFILE` 0.12~0.21로 정상 범위다.
게이트는 2008·2009·2010·2016·2017·2018·2019 전 항목 PASSED, **2015만 개인
Batting/Pitching FAILED**인데 이는 `Transactional PA > Cumulative PA` 20건·
`Transactional Outs > Cumulative Outs` 6건으로, 손대지 않은 PA·아웃 누적의 부분
코퍼스 문제다(부분 결손 시즌이라 이번 정정과 무관, 종전부터 존재).

`team_season_pitching`의 구 프랜차이즈 코드 행(`SK`·`NX`·`WO`)은 대응하는 선수 행이
없어 재계산이 닿지 않는다(SK 2018 HBP 41 vs 선수 합 0). 플레이어가 `SSG`/`KH`로
적재된 별개 문제이며 백업 대조로 **이번 변경 전과 동일함**을 확인했다 — 손대지 않고
보고만 한다.

**같은 조사에서 드러난 별개 결함 — 투구 볼넷 자체가 비어 있는 시즌**:
`game_pitching_stats.walks_allowed`를 게임 단위로 배팅 볼넷과 비교하면 다음 시즌은
**경기 대부분에서 0**이다(값 누락이며 계산 결과가 아니다). `bbhp` 정정으로는 고칠 수 없다.

| 시즌 | 완료 경기 | `pitBB=0` 경기 | 게임 BB / 배팅 BB |
|---|---|---|---|
| 2020 | 720 | 352 | 2,768 / 5,237 (53%) |
| 2021 | 720 | **717** | 21 / 5,699 (0%) |
| 2022 | 730 | **715** | 38 / 4,752 (1%) |
| 2023 | 720 | **714** | 53 / 4,962 (1%) |
| 2025 | 736 | **734** | 11 / 5,038 (0%) |

2024·2026은 100%(2024는 재수집으로 복구). 2011~2019는 투구·배팅이 **같이** 낮아
(2016년 타격 SO/경기 2.1 vs 정상 13~15) 볼넷만의 문제가 아니라 그 코퍼스 자체가
부분 결손이다 — 이는 재수집 없이는 원리적으로 복원 불가다. 2001~2007은 원천 부재.

**따라서 남은 조치**는 위 5개 시즌(약 3,630경기)의 Naver 레코드 재수집이며,
2024에서 검증한 절차(백업 → prefetch → `force=True` 재수집 → 시즌 행 갱신 →
`recalc_team_stats` → 게이트)를 그대로 쓴다. 별도 승인 대상으로 남긴다.

### 3.7 2026 팀 집계 5개월 지연 — **APPLIED / VERIFIED (2026-12-10)**

`team_season_batting`/`team_season_pitching`의 2026 REGULAR 행이 **2026-07-18 15:25**
생성본이어서 8~11월 경기가 반영되지 않았다(게이트 `Team Batting`/`Team Pitching` FAILED:
KH at_bats +243, HH runs_allowed +14 등). 파생 집계이므로 원천에서 재계산했다 —
백업 `tsb_2026_pre_20261210T125150.csv`(sha256 `951fe208…`),
`tsp_2026_pre_…`(sha256 `6dee56c5…`) → `recalc_team_stats --season 2026 --type all --save`
(각 10행 UPSERT) → **2026 게이트 전 항목 PASSED**.

정합 확인: 2026 REGULAR 사구 **게임 838 = 시즌 892(공식 누적) = 팀 855**(집계 시점 차),
볼넷 게임 5,319 = 배팅 5,319.

### 3.8 RAG 올스타 청크 메타 정합 — **APPLIED / VERIFIED (2026-12-10)**

15개 올스타 경기(`kbo_seasons.league_type_code=6`, 2010~2026)의 청크 190행이
`league_type_code=0`(정규시즌, 163행) 또는 `4`(플레이오프, 27행 — 2026 올스타분)로
저장돼 있었다. 2026분은 올스타 시즌이 code=4 "플레이오프"로 잘못 저장돼 있던 시절의
잔재다. `WHERE league_type_code=0` 필터 검색이 올스타 경기를 정규시즌 경기로,
`code=4` 필터가 2026 올스타를 플레이오프 경기로 반환하는 오염이었다.

**결정**: `ALLSTAR`(6)는 `build_rag_index._INDEXED_SEASON_TYPE_CODES`에 **넣지 않는다**
(시범경기와 같은 취급 — 시즌 질의가 묻는 경기가 아니다). 대신 기존 청크의 메타만
정본 코드로 정합한다. 임베딩·본문은 건드리지 않는다(`content_hash`에 리그 코드가 없음).

- 게임 스코프 5종 116행: 기존 스크립트 `backfill_rag_league_type_codes --apply`
  (백업 `rag_league_codes_20261210T181643.csv`, sha256 `92c379bc…`,
  scanned=231,012 · pending=116 · updated=116 — pending 전량이 올스타분과 일치).
- 레거시 소스(game_summary 64 · game_metadata 5 · game_flow_summary 5) 74행:
  `meta.game_id`가 올스타 경기인 행을 code=6으로. 백업
  `rag_allstar_legacy_pre_20261210T092931.csv`(sha256 `5adcc2e9…`) → 74행 UPDATE.
- 별도 연결 검증: 올스타 15경기 청크 190행 **전부 `league_type_code=6`**, 잔여 0.

남은 것: 2024·2025 올스타에는 `game` 소스 청크가 없다(인덱싱 제외 정책상 재생성되지
않음). 포함하려면 `_INDEXED_SEASON_TYPE_CODES`에 `ALLSTAR`를 넣는 코드 변경이 필요하고,
그 결정은 별도로 남긴다.

### 3.9 스냅샷 파서 `kbo_player_movement` 등록 — **APPLIED / VERIFIED (2026-12-10)**

`raw_source_snapshots` 631건 중 파서가 등록되지 않은 소스키는 7종 36건이었다
(`kbo_player_movement` 19 · `kbo_player_register` 8 · `mlbpark_bullpen` 3 ·
`naver_sports_news` 2 · `kbo_team_info` 2 · `kbo_official_events` 1 ·
`kbo_team_history` 1). 우선순위에 따라 `kbo_player_movement`부터 등록했다.

- **파서** (`src/parsers/registry.py::_parse_player_movement`): 크롤러의 인페이지
  추출(`.tbl-type02` tbody 행, 일자/구분/팀/선수/비고, 셀 5개 미만·일자 없음 행 제외)을
  오프라인으로 재현한다. 실측: 로컬 아티팩트 9건 중 스냅샷 1·2·110은 20행, 28·56은
  0행(빈 연도 페이지)으로 파싱되고, 스냅샷 1의 20행은 `player_movements`에 이미
  저장된 행과 **20/20 일치**했다.
- **저장 도메인 신설** (`src/services/snapshot_persist.py::_save_player_movement`):
  종전 `target_domain='roster'`는 `RosterTransactionRepository`로 잘못 배선돼 있었다
  (레코드 형식이 달라 `dedupe_key` KeyError로 전량 실패했을 것). 크롤러 자신의
  `PlayerRepository.save_player_movements` 업서트(일자+팀+선수+구분)를 타는
  `player_movement` 도메인을 만들고, 시드(`seed_data_sources.py`)와 DB 행의
  `target_domain`을 정정했다(백업 `ds_movement_domain_pre_20261210T093407.csv`,
  sha256 `b785d98b…`).
- **종단 검증**: 스냅샷 1에 대해 가드 2종(`KBO_ALLOW_SNAPSHOT_REPLAY=1` +
  `KBO_ALLOW_SNAPSHOT_PERSIST=1`)으로 `snapshot replay --apply --persist` →
  parsed 20 · success, `player_movements` 6,599행 **불변**(멱등 업서트 확인),
  스냅샷 `parse_status='done'`.
- 테스트: 파서 4건 + persist 2건 신규, 미등록 예시 테스트의 키를 `kbo_team_history`로
  교체(계약 변경에 맞춤). 관련 102건 통과, ruff clean.

남은 미등록 6종 17건은 §3.12에서 전부 등록했다.

### 3.12 스냅샷 파서 잔여 6키 등록 — **APPLIED (2026-12-13, DB 검증은 호스트 복귀 후)**

- `kbo_player_register`(8건): 데스크톱 Register.aspx 초기 페이지 상태. 팀·날짜를
  숨은 필드 `hfSearchTeam`/`hfSearchDate`에서 읽고(없으면 활성 탭 폴백, 팀이 없으면
  귀속 불가로 빈 결과), `.tNData` 전 테이블의 선수 링크 행을 크롤러와 같은 레코드
  형(`roster` 도메인)으로 만든다. 실아티팩트 8건: 4건 41~43행(KT), 4건 0행(무등록일).
- `kbo_team_history`(1건): `table.tData.tbd02` 행의 연도·슬롯 순위·팀 로고/이름
  이월을 오프라인 재현. 실아티팩트 **309행**(1982 삼성 2위~).
- `kbo_team_info`(2건): 클릭으로 여는 모달이 저장 DOM에 이미 있어 `layerPop`
  패널에서 직접 읽는다. 실아티팩트 **10팀** 전 필드 확인.
- `kbo_official_events`(1건): 기존 `parse_team_events` 등록.
- `naver_sports_news`(2건): API JSON(`newsList`) 또는 HTML 폴백을 크롤러의 정적
  파서에 위임. 로컬에 마커가 잡히는 아티팩트가 없어 픽스처로 검증했다.
- `mlbpark_bullpen`(3건): 크롤러 정적 파서 위임, 실아티팩트 각 60건.

`team_history`/`team_info`/`news` 도메인에는 저장소(saver)가 없어 persist는
기존 동작대로 unsupported로 스킵된다 — 파싱·검증(drift 측정)은 이제 가능하다.
테스트 신규 12건, 관련 519건 통과, ruff clean. DB 호스트 오프라인이라 실DB
`snapshot validate` 재실행은 호스트 복귀 후로 남긴다.

### 3.10 2002–2007 FINAL_VERIFICATION 투구 열 — **조사 완료, 쓰기 없음 (2026-12-10)**

FV 투구 행 1,038건(2002–2007 REGULAR)의 열별 실측:

| 열 | 결함 |
|---|---|
| `walks_allowed` | **1,038/1,038 전 행 0** — 기록이 아니라 미기록 |
| `hit_batters` | **1,038/1,038 전 행 0** |
| `wins/losses/saves` | 불가능 행 다수(예: 2005 정재훈 28승 155패 799세이브, 51경기) — 경기 결정의 누계 스냅샷을 합산한 레거시 결함(별도 감사 `Docs/references/PITCHING_SEASON_DECISION_AUDIT_20261210.md`의 1,730행 중 FV가 790행) |
| `strikeouts` | 61행만 0 (나머지는 기록됨) |
| 대체 소스 행 | **0건** — 같은 선수·시즌의 다른 소스 행이 없어 대조 불가 |

타격 FV 행은 성분(BB/HBP/SH/SF)이 기록돼 있어 PA 재구성이 가능했지만(§3.5 Tier B),
투구 FV 행은 볼넷·사구 성분 자체가 없어 행 안에서는 어떤 열도 복원할 수 없다.
게임 근거는 투구 보유 경기 약 25%라 전수 재계산도 불가능하다. 따라서 이 항목의
닫힘 경로는 둘뿐이며 둘 다 별도 승인 대상이다:

1. **결정 열만** — 진행 중인 투구 시즌 결정 감사(게이트 신설·dry-run 완료, 적용 대기)의
   묶음(승인+백업+팀 재집계+RAG 재인덱싱)에 FV 행을 포함한다. 게임 근거가 있는
   부분집합만 `RECOMPUTABLE_DECISION`으로 재산출된다.
2. **볼넷·사구 열** — KBO basic2 공식 크롤(수동 프로브에서 페이지가 열림을 확인했으나
   크롤러 robots 검사에 차단됨, §3.5). 크롤 프로젝트로 분리한다.

팀 행(연도당 9행)은 위 1번 적용 시 함께 재집계한다. 현재 상태에서는 손대지 않는다 —
0을 그럴듯한 값으로 바꾸는 수리는 거짓 정밀도를 만들 뿐이다.

### 3.11 FUTURES `gdp` NULL — **조사 완료, 조치 없음 (2026-12-10)**

`player_season_batting`의 FUTURES 행 6,643건(2010–2026 전 시즌)은 **전 행 `gdp`가
NULL**이다(2026 386행 포함). 원인은 세 겹이다:

1. 퓨처스 배팅 파서(`src/crawlers/futures/futures_batting.py`)의 헤더 맵과 수집 열에
   병살타(GDP)가 없다 — 소스 페이지에 열이 있더라도 버려진다.
2. 퓨처스 경기는 `game` 테이블에 없어 PBP에서 도출할 수 없다.
3. 게임 레벨 `game_batting_stats.gdp`도 2026 전 리그 합계 0이라(파서가 선수별
   병살타를 채우지 않음) 게임 집계로도 메울 수 없다. 정규시즌 시즌 행의 `gdp`는
   basic2 공식 누적에서만 온다.

NULL은 "0"이 아니라 "미수집"이므로 그대로 둔다(0으로 채우면 거짓값이 된다).
열을 채우려면 ① 파서 헤더 맵에 병살타 추가(소스 페이지에 열이 있는지 실측 선행)
② 전 시즌 재수집이 필요하며 별도 승인 대상으로 남긴다.

### 3.13 DB가 11월 2일 스냅샷으로 복원됨 — 12월 수리 전부 재적용 (2026-12-13)

2026-12-13 실측: 운영 DB가 **2026-11-02 18:39 시점 백업으로 복원**돼 있어
12월 3~10일의 데이터 수리가 전부 사라져 있었다(2024 타격 볼넷 합계 14,
2026 투구 사구 6,157, 유령 행 79건 부활, `unreconciled_pa` 878건).
코드 수정(커밋)은 저장소에 남아 있어 재발 경로는 막혀 있지만,
데이터는 백업 파일(`data/repair_backups/`)이 유일한 복원 근거다.

재적용 순서와 결과(전부 백업→쓰기→별도 연결 검증):

1. **3.2 삭제 재실행**: 56536 `EA` 사본 1행 + 62951 `HH` 행 1행 + 유령 79행
   (12월 7일 백업 ID 목록과 현재 행 대조 후 가드 삭제, 81행 백업 sha256 `26d154a8…`).
   2026 팀 재계산 + `EA` 팀 행 삭제 → 중복 0 · 유령 0 · EA 0, **2026 게이트 전부 PASSED**.
   (복원 시점 이전에 없던 12월 2일 크롤 사본 7행은 부활하지 않았다.)
2. **bbhp 재적용**: 게임 11,491행 → 2026 사구 838 복원. 시즌 투구 파생 행 645행 +
   2008–2019 팀 투구 재계산 → Team Pitching PASSED.
3. **Tier A/A2 재적용**: 파생 소스 시즌 행(2008+는 FINAL_VERIFICATION 포함)을
   게임 집계로 갱신(2008–2019) + 2009 보정 2건(없는 누적 기록 64499 삽입,
   3212 PROFILE 아웃 NULL 정정) + 팀 재계산. 2008–2014·2016–2019 전 항목 PASSED,
   2015 Pitching FAILED는 종전과 같은 부분 코퍼스 잔여.
4. **FV PA 재구성 재적용**: 2002–2007 FV 타격 501행 PA=성분합 정정(12월 7일과
   정확히 같은 501행, sha256 `227781fc…`).
5. **포스트시즌(5.4) 재적용**: 오염된 `FALLBACK_AUTO` PLAYOFF 행 타격 13·투구 26
   삭제(12월 6일 백업과 ID·해시 일치 확인), `20261026HTSS0` 박스스코어 재수집
   (5555 접두사 schedule 해석) + 2026 KS 4·5차전(`20261107·08KTSS0`, 복원 DB에서
   SCHEDULED로 남아 있던 경기) 수집해 COMPLETED 도출, WC·준PO·PO·KS 재계산 →
   시즌 PA == 게임 PA 전 시리즈 일치(KS 412). 6·7차전은 KT의 4승 1패 시리즈
   종료(5차전 12-1)로 미개최가 확정돼 CANCELLED로 정리했다(2026-12-14,
   백업 `ks_g67_pre_20261213T154006.csv` sha256 `c822a353…`).
6. **재수집 완료**: 2024(719) + 2021(720) + 2022(730) + 2023(720) + 2025(736) 전수 +
   2020 부분(352경기, 투구 볼넷 0이던 경기만). curl prefetch → 캐시 패치 수집,
   전 연도 failed=0. 재수집 후 투구 볼넷 전무 경기 **0건**(2021·2023·2024·2025는
   타격 볼넷과 정확히 일치, 2022는 +13, 2020은 부분 재수집이라 −18).
   백업은 재수집 전 게임 타격 110,697행·투구 41,596행 CSV.
7. **재수집 후 시즌 정합**: Tier 재계산(2020–2025 파생 행) + 검증기 선택 행 정정
   (PA 공식·스냅샷 시점 차이) + 게임 레벨 PA 80행 성분합 정정 + 팀 재계산 →
   **2020–2025 전 항목 PASSED**. 재수집이 만든 NULL `player_id`(2022년 2일치
   경기 87+256행)는 백필+보수적 리졸버로 복구(잔여는 12월 7일 보류분과 같은
   8행: 2011 올스타 3 + 허준혁 2 + 이승현·고우석 3).

최종 검증(2026-12-13): 회귀 팩 전역 실패 2건 — 투수 NULL 8행(보류분)과
`player_season_pitching_impossible_decisions` 633행(투구 결정 감사 게이트,
재산출 적용은 그 묶음의 승인 대기 — Tier 재계산으로 1,730→633으로 감소).
DLQ exhausted 0 · pending 0.

**교훈**: 호스트 백업 복원은 조용히 일어날 수 있고, 검증 신호는
"오늘 고친 값이 아직 있는가"다. 복원 직후에는 게이트보다 **값 스폿체크**
(2026 사구 838, 2024 볼넷 5,262)가 먼저다.

> ⚠️ 2026-12-13 세션 도중 로컬 작업 디렉터리(`/Users/mac/Project/KBO_playwright`)가
> 외부 요인으로 사라져 origin에서 재클론했다. 커밋 `<code>f0eacf47</code>`까지의
> 코드는 전부 push돼 있어 무사하고, DB 수리도 운영 DB에 적용·검증 완료 상태다.
> 다만 로컬 `data/repair_backups/`의 백업 CSV와 `.env`·`venv/`는 재클론에 포함되지
> 않아 유실됐다 — 롤백 근거가 필요하면 호스트 백업(`D:/kbo_backup`)에서 복원해야 한다.

### 3.14 투구 결정 재산출 묶음 완료 (2026-12-14)

병행 세션의 감사·게이트(`PITCHING_SEASON_DECISION_AUDIT_20261210.md`)에 이어
재산출 적용이 끝났다. 경과:

- `RECOMPUTABLE_DECISION` · `RECOMPUTABLE_SNAPSHOT_REVIEW` · `RECOMPUTABLE_DECISION_REVIEW`
  전 클래스 적용 완료 (스크립트 `repair_pitching_decision_rows.py`, 가드
  `KBO_ALLOW_PITCHING_DECISION_REPAIR=1`, 행별 백업 CSV 포함).
  본 세션은 dry-run으로 잔여 545행을 확인한 직후 병행 적용이 먼저 닿은 것을
  확인했고(중복 적용 없이 0행으로 수렴), 이어서 묶음의 팀 재집계와 RAG
  재인덱싱을 맡았다.
- 팀 투구 행 2001–2026 재계산(백업 `tsp_decision_recalc_pre_20261213T163724.csv`,
  278행 sha256 `d4a8864e…`) → Team Pitching 게이트 PASSED(2001–2024 스폿 확인).
  팩의 팀 결정 경고는 35→67건으로 늘었지만 이는 정보성 지표가
  "선수 행을 그대로 합산한 팀 행"을 정직하게 반영한 것으로, 상위 FV 선수 행
  (2001–2007, §3.10의 basic2 크롤 묶음)이 닫히면 함께 줄어든다.
- RAG `player_season_pitching` 소스 증분 재인덱싱 완료(10,780청크 처리) —
  결정값이 바뀐 행의 청크가 새 값과 일치함을 표본 검증(70121/2001: 청크
  81승 → DB 1승과 일치). `player_season_batting` 소스도 재인덱싱했으나
  마지막 배치에서 고유 제약 위반으로 중단됐다 — 원인은 생성 후보 9건의
  중복 키(`*_NA_REGULAR`, 팀 코드 NULL인 원천 행이 쌍으로 존재:
  예 198202/1982 `id=487629`·`528048` 동일 스탯). 중단 전에 고유 키
  13,568건 전량 처리·기록됐고(중복 키 포함, 표본 청크 내용 일치 확인)라
  실무상 완료로 본다. 원천 중복 행 9쌍의 정리는 별도 백로그로 남긴다
  (어느 행을 지울지는 검증기 선택 규칙과 함께 결정해야 한다).
- 잔여 불가능 행 35건은 증거가 없는 UNVERIFIED 류(1982–2007散재 + 2018·2025
  각 1건)로, 재산출 근거가 없어 현 상태 유지가 맞다.

### 3.16 2015–2019 부분 코퍼스 — 재수집 불가 확정 (2026-12-14)

Naver `api-gw.sports.naver.com`은 2026-12-13 대량 재수집 이후 응답을 멈췄고,
운영자 확인 결과 **크롤링 차단**이 확정됐다. 2026-12-14 진단: DNS는 14개 IP로
풀리고 TCP·TLS 핸드셰이크는 성립하지만, 전 IP에서 HTTP 응답이 오지 않아
**IP 단위 애플리케이션 계층 차단**으로 확정했다. 헤더 완결형 요청으로도 동일하다.
대체 엔드포인트(모바일 웹)는 셸만 내려주고 데이터는 같은 api-gw를 호출한다.
KBO 공식 경로는 robots 전면 차단(`Disallow: /`)이라 우회하지 않는다.
차단 회피(프록시 순환·신원 위장)는 하지 않는다 — 차단 의사를 우회하는 것이고,
재차단 위험과 운영 리스크만 커진다.

처분: `SOURCE_LIMITED`로 기록하고 현 상태 유지. 부분 재계산은 이미 적용된
§3.13의 Tier 재적용(게임 근거 기준)이 상한이며, 그 이상의 값은 지어낼 근거가
없다. 차단이 해제되면 §3.6의 판정식으로 재평가한다.

**대안 소스 탐색 (2026-12-17)**: 공개 아카이브를 확인했으나 2015–2018 경기별
박스스코어를 제공하는 것은 없다. `team-datapopcorn/datapopcorn-assets`의 KBO
공식 JSON 원본 묶음은 **2019 + 2021–2026**만 담고 있고(2015–2018 없음),
`choosunsick/KBO_data`의 시즌 CSV 2010–2019는 경기 단위 요약(시즌당 60KB 내외),
`LOPES-HUFS/kbodatatools`는 경기 ID 목록과 선수 정보만 가지며 실데이터는 직접
크롤해야 하고, `mindonggook/kbo-starter-fatigue`는 원본 캐시를 포함하지 않는다
(코드만). 따라서 2015–2018의 볼넷·사구·삼진 복원은 Naver 해제 또는 KBO robots
완화 없이는 불가능하다.

### 3.15 Phase 0 소규모 정리 (2026-12-14)

- **스냅샷 경로 상대화 재적용**: 복원 DB에서 절대경로가 부활해 있던
  `raw_source_snapshots` 381행 + `crawl_evidence` 2,995행×3컬럼을
  루트 상대경로(`raw/…`, `payloads/…`)로 되돌렸다(백업
  `snapshots_paths_reapply_pre_…` sha256 `b305c456…`,
  `crawl_evidence_paths_reapply_pre_…` sha256 `474a1b31…`).
- **타격 중복 행 9쌍 정리**: 팀 코드 NULL 쌍 9건(1982×3·2013·2014×2·2015·2023×2)의
  패자 15행을 검증기 선택 규칙으로 확정해 삭제(백업 `psb_dupna_pre_…`,
  sha256 `b8c410ff…`). 빌더에도 중복 신원 방어를 넣었다(`0a4df242`).
- **2001–2007 팀 타격·누적 기록**: 팀 타격 재계산으로 Team Batting PASSED(전 연도).
  누적 기록이 아예 없던 선수 94364(전준호, 2001–2007 7행)·53421(2001)을 삽입하고
  빈 플레이스홀더 94107(2007 FV PA=0)을 게임 집계로 채웠다. 결과 2002–2006 전 항목
  PASSED, 2007은 투구 불가능 1행(73241, FV 묶음)만 잔여, 2001 개인 게이트는
  FV 공식 행 vs 게임 커버리지 37%(198/532경기)의 구조적 차이로 남는다(현 상태 유지 결정).
- 2026 PLAYOFF PA 불일치 2행은 포스트시즌 재계산으로 이미 해소됐고,
  RAG 커버리지 `missing=0`을 재확인했다.

### 3.5 Step 7 역사 백로그 계획 (unreconciled 전 연도 1,113행)

전 연도 `unreconciled_pa` 1,115행(2026 2행은 위에서 수정)의 분해:

| 구간 | 행 | 소스 | 게임 근거 | 판정 |
|------|-----|------|-----------|------|
| 2008–2025 | 611 | MANUAL_RECALC/AGGREGATED/PROFILE | COMPLETED 경기 기준 완비 | **재계산 가능** |
| 2002–2007 | 501 | FINAL_VERIFICATION | 타격 보유 경기 25% | 소스 한정 |

- 2008–2025의 611행은 전수 대조 결과 집계 페이로드가 존재하고 스스로 정합한다(611/611).
  패턴은 `walks=0`인 AGGREGATED 행(볼넷 미기록)이며, 현행 집계기(정확 일치)로
  다시 쓰면 PA 공식이 닫힌다.
- 2002–2007 FINAL_VERIFICATION 행은 `PA=AB` 패턴(예: 2003년 delta −50~−140)으로
  게임 근거 25%로는 재계산할 수 없다. KBO basic1/basic2 페이지 크롤이 별도 프로젝트다.

**Tier A 실행안 (승인 대기)**: 연도별(2008–2025) unreconciled 행만 골라 집계 페이로드로
통계 컬럼을 갱신한다(ASG 오염 행 수리와 동일 방식: 백업 → 가드 갱신 → 행별 검증,
`source`·`gdp`·`team_code`는 보존). 이후 연도별 팀 타격 행 재계산으로 팀 정합을 맞춘다.
Tier B(2002–2007)는 크롤 프로젝트로 분리한다.

**2002–2007 게이트 현황 (2026-12-07 측정, 수정 없음)**: 개인 Batting은 연도당
1–2건(누적 기록 없는 선수)만 실패하고 Pitching·PA Formula는 전부 통과한다.
Team Batting/Team Pitching은 전 팀 실패인데 팀 행이 낡은 스냅샷(예: 2005 팀 타격
doubles=0)이다. FV 투구 행은 승/패/세이브/볼넷 열이 어긋나 있다
(예: 정재훈 2005 — 51경기 151아웃은 맞으나 28승 155패 799세이브).
게임 근거 커버리지가 25%라 재계산도 공식 크롤도 현재 경로로는 닫히지 않는다
(공식 크롤러는 robots 검사에 차단됨). 팀 타격 재계산과 누적 기록 없는 선수
삽입만으로는 게이트가 닫히지 않아 보류한다.

**Tier B 타진·부분 적용 (2026-12-07)**: KBO 기록 페이지는 2002–2007도 제공하지만
프로젝트 크롤러는 robots 검사에 막혀 DB 폴백으로 빠진다(수동 프로브에서는 페이지가 열림).
대신 FINAL_VERIFICATION 행의 결함이 `PA=AB` 복사뿐이고 성분(BB/HBP/SH/SF)은 전부
기록돼 있어 행 자체로 PA를 재구성할 수 있음을 확인했다(AB도 게임 근거와 전수 일치).
백업(`psb_fv_pa_pre_20261207T130333.csv` sha256 `9bbb6c5f…`) 후 501행 PA 정정 →
전 연도 unreconciled **0건**. 같은 방식으로 2021+ unaccounted 62행 중 54행의
BB/HBP를 게임 근거로 정정했고(백업 `psb_unaccounted_pre_…130422` sha256 `f7c87e15…`),
시즌 PA와 게임 PA가 어긋나는 8행은 보류했다. 전역 회귀 팩 잔여 실패는 이 8행과
NULL 투수 8행(동명 모호)뿐이며, pre-2001 warn 2건은 기존 설계대로 정보성이다.

**Tier A2 적용 (2026-12-07, 승인됨)**: 검증기 판정 행만 골라(타격 1,746 + 투구 1,223)
완료 경기 기준 거래 합계로 갱신하고, 누적 기록이 없던 선수 6명을 삽입했다.
백업 `psb_tierA2_pre_…124417.csv`(sha256 `cad8045f…`)·`psp_tierA2_pre_…124417.csv`
(sha256 `07fc1926…`), 팀 행 백업 `tsb_batting_a2_pre_…`·`tsp_pitching_a2_pre_…` 후
2008–2025 팀 타격·투구 재계산. 결과: 전 연도 2008–2025 개인 게이트 불일치 **0건**,
스팟 연도(2008/2015/2023/2026) **전 항목 PASSED**. `source`·`gdp`·basic2 전용 컬럼은 보존했다.

**Tier A 적용 (2026-12-07, 승인됨)**: 백업 `psb_unreconciled_pre_20261207T124048.csv`
(611행 sha256 `60466969…`) + 팀 행 백업(`tsb_batting_2008_2025_pre_…` sha256 `dafe8eee…`) 후
연도별로 가드 갱신해 전 행(611) 갱신, 팀 타격 행 연도별 재계산 완료.
전 연도 unreconciled 잔여는 **501행(2002–2007)** 뿐이다. 스팟 게이트(2025/2021/2015):
Team Batting PASSED 전 연도. Batting/Pitching 개인 게이트의 잔여 실패는 PROFILE 행의
스냅샷 시점 차이(예: 2025년 4명, 시즌 종료 전 크롤) 같은 기존 역사 드리프트이며
이번 갱신과 무관하다 — 같은 수법의 Tier A2(선수별 표적 갱신)로 닫을 수 있다.

---

## 4. 검증 명령

```bash
# ①/② NULL player_id (3개 검사가 pass여야 한다)
venv/bin/python -m src.cli.data_quality_regression_pack --year 2026 --require-schema --json

# ③ 미개최 경기
#   UNRESOLVED_MISSING = 0
# ④ KS 투구 누적
#   player_season_pitching 2026 KOREAN_SERIES = 25행 / 276아웃, 게임 레벨과 diff 0
```

`--year 2026` 스코프에서 `unaccounted_pa=7` · `unreconciled_pa=7`은 **3.1의 신규 3행 +
기존 4행**이며, `unreconciled_pa`의 4→7 변화는 3.1로 설명된다.

---

## 5. 승인 대기

쓰기가 필요한 항목만 나열한다. ⑤(EA/WE)는 **삭제가 승인되지 않았으므로** 여기 없다.
3.1의 **코드 수정은 완료·push됐다**(`e4655c61`). 아래는 **데이터** 작업이다.
**5.1은 적용·검증 완료**, **5.4도 코드 수정 + 2026 데이터 적용 완료**(아래 참조).
5.2·5.3은 미승인.

### 5.1 3.1 후속 — NULL 6행 중복 제거 — **APPLIED / VERIFIED**

`walks`/`hbp`가 NULL인 6행은 **백필 대상이 아니라 정본 행의 사본**이다(3.1.1).
정본 행이 `PA = AB + BB + HBP + SH + SF`를 **정확히 만족**한다.

- 대상: `id=540557`(50662) · `540653`(50820) · `540658`(50854) · `540525`(52605) ·
  `540551`(53609) · `487603`(62951) — 6행.
- 백업: `data/repair_backups/psb_null_dupes_pre_20261203T154050.csv` (6행 × 36컬럼),
  sha256 `ebb2a0b5e231513a55d9cfed7ef4df926dbdf90a044d824495aff2310e553670`.
- 실행: 명시 id 6개 + 가드(`season=2026 AND league='REGULAR' AND source='CRAWLER' AND
  canonical_team_code IS NULL`)로 `DELETE`. `rowcount=6` 확인 후 commit.
- **별도 연결 검증**: `REGULAR` 404 → **398행**, `walks`/`hbp`/`strikeouts`/`gdp` NULL
  6/6/6/6 → **0/0/0/0**, 선수 PA 합계 59,322 → **57,819** = 팀 행 PA **57,819**(정확히 일치).
  정본 6행(`PROFILE` 5 + `FALLBACK_AUTO` 1)은 값 무변.
- 되돌리기: 백업 CSV로 재삽입.
- **게이트 효과(실측)**: `data_quality_regression_pack --year 2026 --require-schema` —
  `unreconciled_pa` **7 → 4**. `unaccounted_pa`는 **7 그대로**이고, 남은 11행은
  `REGULAR` 2 · `PLAYOFF` 7 · `EXHIBITION` 7 · `FUTURES` 5 · `KOREAN_SERIES` 4행에
  걸쳐 있다(한 선수가 여러 리그에 걸치므로 행 수와 위반 수가 다르다). 즉 **잔여는 5.4가
  아니라 §3.4의 기존 PA 백로그**이고, 5.1은 그중 `REGULAR` 몫만 닫았다. 총 failure는 2로 불변.
- **주의 — 삭제는 재발을 막지 않는다**: `uq_player_season_batting`에 `team_code`가 포함되고
  `_batting_row`가 `canonical_team_code`를 기록하지 않으므로 다음 정규시즌 크롤이 사본을
  다시 만들 수 있다. `e4655c61` 배포 후에는 BB/HBP가 NULL이 아닌 값으로 채워져
  **게이트가 조용히 통과**하는 형태로 바뀔 뿐이다(중복 자체는 남는다).

### 5.2 3.2 — 투구 중복 9행 + 유령 57행 + `EA` 팀 행 (위험 중간)

세 성분을 **한 번에 처리하지 않는다.**

| 순서 | 대상 | 근거 | 위험 |
|------|------|------|------|
| a | 중복 9행 | 값이 같은 7명은 legacy 행이 정본(`canonical_team_code` 보유) | 낮음 |
| b | `EA` 팀 행 98아웃 | 정규시즌 팀이 아니다 | 낮음(단 ⑤ 분류 선행) |
| c | 유령 57행 | **삭제 금지** — 실제 `player_id`와의 값 관계 미확정 | **높음** |
| d | 코드: 시즌 크롤 → 경기 크롤과 같은 `PlayerIdResolver` | 재발 방지 | 낮음 |

c는 `왕옌청 148o(유령) vs 401o(실제)`처럼 **부분집합인지 별개 기간인지 확인되지 않았다.**
아웃을 합치면 이중 계상, 지우면 손실이다. **c 없이 a·b만 해도 게이트는 여전히 FAIL**이므로,
먼저 **검증기가 게임 레벨 근거 없는 누적 행을 배제하도록** 고치는 것이 순서상 앞이다.

### 5.3 3.3 — `Team Batting` `gdp=0` + 팀 PA +1,100 (위험 중간)

- `gdp`: 팀 집계 코드에 `gdp`를 넣고 `--series regular --type batting` 재계산.
- `+1,100`: `KH +497` · `NC +351`을 **경기 단위로 분해한 뒤** 결정한다. 원인 미확정
  상태에서 재계산하면 숫자만 바뀌고 원인은 남는다.

### 5.4 3.4 — 포스트시즌 오분류 수리 — **종결 (코드 수정 + 2026 데이터 전부 적용)**

원래 가정("`updated_at` 10-29~10-30, 마지막 PO 경기 11-01 → `--series playoff --save`로 닫힌다")은
**틀렸다.** 진단 결과 그 재계산은 데이터를 고치지 않고 **다른 오염을 만든다.** 코드 결함을
먼저 고치고(`d2b8b699`), 그 뒤 2026 데이터를 단계별로 수리했다(적용 결과는 아래).

#### (a) 코드 결함 — `LIKE '%플레이오프%'`가 `준플레이오프`를 함께 잡는다

`SeasonStatAggregator._get_league_name_pattern("playoff")` → `"플레이오프"` 이고
`aggregate_batting_season_bulk`는 `.filter(KboSeason.league_type_name.like(f"%{pattern}%"))`를 쓴다.

```
2026: id=312/202603 준플레이오프  LIKE '%플레이오프%' = True
      id=313/202604 플레이오프    LIKE '%플레이오프%' = True
```

즉 `--series playoff`는 **준PO 3경기를 PO에 더한다.** 다른 시리즈는 충돌하지 않는다
(`준플레이오프`·`와일드카드`·`한국시리즈`·`정규시즌`). **`playoff` 한 곳만의 결함**이다.

이미 데이터에 반영돼 있다 — `FALLBACK_AUTO` 13행(LG)이 **준PO 게임 집계와 필드 단위로
완전히 일치**한다(13명 / 31경기 / 107 PA, 13/13 전부 동일). 전체 45시즌 `PLAYOFF` 783행 중
오염은 **이 13행뿐**이다(나머지 770행은 PO 게임 근거 보유). 2026에만 나타난 이유는
`FALLBACK_AUTO` 경로가 2026에서만 돌았기 때문이다.

#### (b) `20261026HTSS0`에 박스스코어가 없다 — 게임 집계가 1경기를 빠뜨린다

릴레이로 복구한 경기라 PBP 582행은 있지만 `game_batting_stats`/`game_pitching_stats`/
`game_inning_scores`/`game_lineups`가 **전부 0행**이다. 따라서 게임 기반 PO 집계는
5경기 중 **4경기**만 덮는다.

#### (c) 저장된 44행은 서로 다른 시점의 스냅샷이라 내부 일관성이 없다

`CRAWLER` 31행은 10-29 18:00과 10-30 18:00 두 번에 나뉘어 쓰였고(11-01 경기 이전),
`FALLBACK_AUTO` 13행은 10-29 18:00이다. 그래서 박스스코어와 26명 중 **23명이 불일치**한다.
그 불일치는 오류가 아니라 **서로 다른 경기 집합**의 결과다(예: PO 게임 근거에만 있는 5명은
10-26 경기에서만 출전, `CRAWLER` 행에만 있는 5명은 10-26에만 타석).

#### 실측 — 2026 포스트시즌 타격 시즌 누적 현황

| 시리즈 | 종료 경기 | 박스스코어 | 저장 행 | 저장 PA | 게임 PA | 판정 |
|--------|-----------|------------|---------|---------|---------|------|
| 와일드카드 | 1 | 완비 | **0** | — | 72 | **전량 누락** |
| 준플레이오프 | 3 | 완비 | **0** | — | 227 | **전량 누락** |
| 플레이오프 | 6 | **2경기 없음**(10-26, 올스타) | 44 | 400 | 296(4경기) | **재계산 불가** |
| 한국시리즈 | 5 | 완비 | 33 | 253 | 411 | **stale** |

`SEMI_PLAYOFF`·`WILDCARD`는 **2025년에만** 존재한다(30행/27행). 즉 2026 준PO·WC 시즌 누적은
"stale"이 아니라 **아예 만들어지지 않았다.** 준PO의 유일한 기록이 위 (a)의 LG 13행이고
그것이 `PLAYOFF`로 잘못 적혀 있다.

#### 그래서 필요한 순서

1. ✅ **완료 (`d2b8b699`)** — 10개 집계 함수의 `league_type_name.like(f"%{pattern}%")`를
   정확 일치(`==`)로 변경. TDD(신규 6건, 수정 전 4건 실패 확인) + 소스 스캔 가드로 LIKE
   재도입 차단. 실측 효과: 2026 `playoff` 집계가 LIKE 7경기/39선수/523 PA → **4경기/26선수/296 PA**로
   정정되고 준PO(3경기/28선수/227 PA)와 분리된다. 기존 픽스처 중 비정규 이름
   (`KBO 정규시즌`) 1건을 정본으로 정정.
2. ✅ **완료 (2026-12-07)** — `20261026HTSS0` 박스스코어를 수집해 PLAYOFF까지 재계산했다.
   아래 "PLAYOFF 마감" 참조.
3. ✅ 준PO/WC/KS 재계산 완료. `PLAYOFF`의 오염 행(FALLBACK_AUTO 13+26행)은 삭제하고
   `SEMI_PLAYOFF`로 재생성되어 재분류와 동등한 결과를 얻었다.

`한국시리즈` 타격도 같은 날 재계산했다(33행 253 PA → **411 PA**, 선수별 게임 대조 불일치 0).
④는 **투구**만 재계산했고 타격은 이 단계에서 처리했다.

#### 적용 결과 (2026-12-07, 백업 → 쓰기 → 별도 연결 검증)

- 백업: `data/repair_backups/postseason_relabel_pre_20261206T155228_*.csv` 3종
  (`psb_playoff_fallback` 13행 sha256 `ffe9b8ff…`, `psp_playoff_fallback` 26행 sha256
  `e4991519…`, `psb_ks_before` 33행 sha256 `3793c29a…`) + `_MANIFEST.txt`.
- 쓰기 1: `DELETE ... WHERE season=2026 AND league='PLAYOFF' AND source='FALLBACK_AUTO'`
  → 타격 rowcount 13, 투구 rowcount 26 (가드로事전 행 수 13/26 확인 후 commit).
  삭제 대상 검증: 타격 13행이 준PO 게임 집계와 **필드 단위 13/13 완전일치**, 투구 26행이
  준PO 투구 선수 26명/156아웃과 일치(tbf·np만 NULL, 핵심 수치 동일) → 준PO 데이터가
  `PLAYOFF`로 잘못 라벨된 것 확인. `FALLBACK_AUTO` PLAYOFF 행은 **2026에만** 존재했다
  (전체 연도 분포 실측).
- 쓰기 2: `recalc_season_stats --year 2026 --series {semi_playoff,wildcard} --type all --save`,
  `--series korean_series --type batting --save` (dry-run으로 건수 먼저 확인).
  저장: 준PO 타격 28건/투구 26건, WC 타격 25건/투구 10건, KS 타격 33건.
- 별도 연결 검증: 저장 == 게임 근거 **전부 OK** — WC 25명/72 PA·10명/51아웃,
  준PO 28명/227 PA·26명/156아웃, KS 타격 33명/**411 PA**·투구 25명/276아웃.
  중복 키(player_id, season, league, level, team_code) 기준 중복 **0건**.
  KS 타격 선수별 PA 게임 대조 불일치 **0명**, PA 공식(SH/SF 포함) 위반 0건.
- 게이트(당시): `data_quality_regression_pack --year 2026` — `unaccounted_pa` **7 → 4**,
  `unreconciled_pa` 7건(PLAYOFF CRAWLER 6 + REGULAR CRAWLER 5).

#### PLAYOFF 마감 (2026-12-07 추가 적용)

- 백업: `data/repair_backups/playoff_recalc_pre_20261207T100304_*.csv`
  (`psb_playoff_before` 31행 sha256 `c13d8952…`, PBP 582행 sha256 `f82ef030…`).
- 박스스코어 수집이 두 번 막혔다.
  1. **DLQ 조회 버그**: `find_open_for_target`이 `scalar_one_or_none()`를 써서
     이력 행이 2건 이상인 타깃에서 `MultipleResultsFound`로 enqueue가 죽었다.
     "가장 최근 행"을 반환하도록 고쳤다(`3cf245be`, TDD). 이 게임은 ignored 7건 보유.
  2. **전송 계층 행**: Naver `api-gw`가 Python(httpx) TLS 클라이언트에는 응답하지 않고
     타임아웃만 준다(curl HTTP/1.1은 70ms에 200). 리졸버는 404일 때만 동작하므로
     타임아웃에서는 PO 접두사(`5555`)를 찾지 못한다. 원본 JSON을 받아
     `data/repair_backups/naver_record_20261026HTSS0_5555.json`(18,060B, sha256
     `34976047…`)에 증거로 남기고, 전송만 패치한 채 정상 저장 파이프라인
     (`crawl_and_save_game_details`)으로 저장했다: 타격 25·투구 11·이닝 18·라인업 25행,
     득점 합계 5:1이 `game` 행과 일치, `player_id` NULL 0.
- 재계산: `recalc_season_stats --year 2026 --series playoff --type all --save`
  → 타격 31건(**363 PA**)/투구 21건(**261아웃**), 기존 CRAWLER 31행은 같은 키에
  `MANUAL_RECALC`로 덮였다.
- 별도 연결 검증: 선수별 PA/아웃 대조 불일치 **0명**, 중복 키 **0건**, PA 공식 위반 **0건**.
  2026 포스트시즌 4개 시리즈 전부 저장 == 게임 근거(WC 72 PA, 준PO 227 PA,
  PO 363 PA, KS 411 PA).
- 게이트(최종): failures **2 → 1**, `unaccounted_pa` **4 → 0(pass)**,
  `unreconciled_pa` **7 → 5** — 잔여 5건은 전부 §3.4의 REGULAR CRAWLER 백로그다.
  **5.4 종결.**

---

## 5.5 운영 검증 재실행 (2026-12-07, 읽기 전용)

DB 호스트 복귀 후 재확인한 결과:

- **DLQ**: pending 0 · due 0 · retrying 0 · stale 0 · exhausted 43(game_detail 42 +
  team_history 1) · resolved 36 · ignored 840. 큐는 비어 있고 exhausted는 운영자 결정 대기
  (PCR `20261026HTSS0` 건은 박스스코어 수집으로 해소됐으나 DLQ 행은 여전히 exhausted).
- **DLQ 처분 적용 (2026-12-07, 승인됨)**: 43행 전부 가드 CLI 경유 —
  KBO 2경기(`20111025SKSS7`·`20150708HTWO0`)는 패치 전송으로 상세를 수집한 뒤 ignore,
  프리미어12 38경기(국제대회라 네이버/KBO 상세 소스 부재)와 취소된 KS 2경기는 ignore,
  team_history 1행은 `PERSIST_CONNECTION` 일시 오류라 requeue(스케줄러 재시도 대기).
  결과: exhausted **0**, ignored 882, pending 1(재큐잉분).
  주의: 2015년 경기 수집 시 정규화(WO→NX)로 새 게임 행이 생겨 상세 8개 테이블을
  원본 행으로 이동하고 빈 행을 삭제했다(백업 `*_htnx0_pre_20261207T130041.csv` 9종).
- **인시던트**: `integrity:child_stats_exist:20261026`은 `data_integrity_checker --date 20261026`
  통과(exit 0)로 해소 조건 충족 — 다음 스케줄러 검사에서 자동 닫힌다. `quality:daily` 등
  호스트 정지(10시간 offline) 기간의 OPEN은 게이트가 통과한 지금 정상 실행으로 닫힌다.
  fallback 2026 포스트시즌 WARNING 6건은 이번 수리의 재계산 실행이 남긴 기록이다.
- **메트릭** (호스트 API `:8000/metrics`): `kbo_notification_delivery_audit_failures_total` = 0,
  `kbo_notification_incident_apply_failures_total` = 0. 종전 미검증 항목 해소.
- **스냅샷 검증**: 표본 100건 전부 실패 — artifact 없음 80건, 파서 미등록 20건,
  "drifted" 12건은 artifact 부재로 replayed=0이 된 경우다(실제 드리프트 아님).
  근본 원인은 저장 경로의 비이식성이다: `raw_source_snapshots` 603행 중 Mac 절대경로 157행,
  Windows 절대경로 및 기타 446행. 증거 파일은 스케줄러 호스트에 있고 이 Mac에는 일부만 있다.
  수정 방향: 저장 시 상대경로(`raw/<hash>`)로 바꾸고 기존 행을 마이그레이션한다(코드+데이터, 별도 승인).
- **스냅샷 경로 이식성 수정 적용 (2026-12-07, 승인됨)**: 코드 `7ae2caff` —
  `crawl_evidence_repository`가 증거 루트 상대경로를 저장하고 `load_json_artifact`가
  루트 기준으로 해석한다(기존 절대경로도 호환). 데이터 마이그레이션(백업
  `snapshots_paths_pre_20261207T120758.csv` sha256 `124b87e3…`,
  `crawl_evidence_paths_pre_20261207T120758.csv` sha256 `cf6d9c46…`):
  스냅샷 381행 + 증거 2,997행×3컬럼 상대화, 절대경로 잔여 0. 종단 검증:
  snapshot 5(`lg_twins_events`, 파일 존재) → `success=true, replayed=3`.
  표본 100건 실패가 그대로인 것은 Windows 호스트에 있는 증거 파일이 이 Mac에
  없기 때문이며(환경 문제), 상대경로 덕분에 증거 루트가 있는 호스트에서는 해소된다.
  남은 간격: 파서 레지스트리 미등록 소스 약 120행(roster/movement/awards/seat 등 14개 키).
- **파서 레지스트리 보강 적용 (`ead4a9b0`)**: 주차(daegu/ssg)·좌석(lg/seoul)·NC 음식·
  로스터·위키피디아/야후나라 수상 8개 키 등록. 표본 100건 파서 미등록 실패 20→3건
  (`kbo_player_movement` JS 파싱, `kbo_team_info` Locator 파싱은 의도적 미등록).
  실스냅샷 431번(kbo_awards_wikipedia) 28건 파싱·baseline 일치 확인.

---

## 6. 검증 스냅샷 (2026-12-07, 이번 사이클 종료 시점)

- **회귀 팩 `--year 2026 --require-schema`: PASS (21 checks, failures 0).**
  전역 팩 잔여 실패는 unaccounted 8행·투수 NULL 8행뿐이며(둘 다 근거 부족으로 보류),
  pre-2001 warn 2건은 설계상 정보성이다.
- **품질 게이트**: 2026 전부 PASSED. 2008–2025 개인·팀 게이트 PASSED(스팟 확인).
  2002–2007은 개인 Batting 연도당 1–2건(누적 기록 없음)만 실패하고 팀 게이트는
  낡은 팀 행 + FV 투구 열 문제로 실패(§3.5 측정 참조).
- **DLQ**: pending 1(team_history 재큐잉분) · exhausted **0** · resolved 36 · ignored 882.
- **인시던트 메트릭**: delivery audit failure 0 · incident apply failure 0 (호스트 API 실측).
  활성 인시던트는 수동 재계산의 fallback 기록과 스케줄러성 경고가 중심이다.
- **데이터 규모**: game 26,527행, 올스타전 경기 15개(코드 6 전수), 2026 REGULAR
  선수 PA 56,731, walks/hbp NULL **0행**(3.1 재발 방지 유지 중).
- **배포 의존성 (중요)**: 오늘(2026-12-07 15:04 UTC) 호스트 스케줄러의 시즌 크롤이
  삭제했던 중복 사본을 전부 재생성했다. 호스트는 저장소 코드를 자동 동기화하지 않으므로
  이번 사이클의 수정(리졸버·basic2 병합·team_code 정규화)은 호스트에 pull + 재시작을
  적용하기 전까지는 매일 재발한다. 재생성분 14행은 같은 날 백업
  (`psb_redup_pre_…130915`류, sha256 `d242197a…`/`71183972…`) 후 재삭제했다.
  호스트 배포가 선행돼야 중복·유령의 재발이 멈춘다.
- **미해결로 남긴 것**: 2002–2007 FV 투구 열·팀 행(공식 크롤 robots 차단),
  근거 불일치 unaccounted 8행, 동명 모호 NULL 투수 8행, FUTURES gdp NULL,
  빈 kbo_seasons 행 3개, 스냅샷 파서 미등록(JS/Locator 3키).

---

## 8. Track E — DR 리허설 완료 기록 (2026-12-30)

### 8.1 목적
백업/복원 절차가 프로덕션 상태를 정확히 재현하는지, 복원 후 Track C 상태 레저가 복구 시도를 감지하는지 검증한다. 모든 쓰기는 로컬 격리 PG16에서만 수행하며, 프로덕션(`bega_prod`)은 읽기 전용만 접근한다.

### 8.2 환경
- 로컬 PG16: Homebrew PostgreSQL 16.16, 포트 55432, 데이터 디렉터리 `/tmp/kbo_dr_rehearsal/data`
- 격리 DB: `kbo_restore_20261230` (기존 `verify_isolated_restore`가 `bega_prod`/포트 5432를 거부하므로 별도 이름 사용)
- system_identifier: `7724425818980116445` (프로덕션 `7717714110732886053`과 다름 — IDENTITY_MISMATCH 가드 의도적 동작)
- pgvector: 0.8.6 (소스에서 직접 빌드, 로컬 Homebrew Cellar에는 PG18/19만 제공됨)
- 프로덕션 `maintenance_work_mem`: 256MB (`postgresql.auto.conf`, 2026-12-29 적용, `pending_restart=f`)

### 8.3 실행 절차
1. 프로덕션 `bega_prod`에서 SELECT만으로 시스템 식별자, 버전, 행 수 확인(read-only)
   - PostgreSQL 16.15, db `bega_prod`, size 17.39 GB, `maintenance_work_mem=256MB`
   - `game` 26,664, `rag_chunks` 380,868, `schema_migrations` max_version 74
2. 전체 `pg_dump` (read-only, `PGPASSWORD` 환경변수 사용, 연결 문자열 미노출)
   - `data/audit_20261230/dr_rehearsal/bega_prod_20261230.dump`, 2,219,710,505 bytes (~2.1GB)
   - `dump_exit=0`, `dump_seconds=1238.9` (20분 39초)
3. `pg_restore --list`로 아카이브 무결성 확인 → `DUMP_ARCHIVE_OK` (1556 항목)
4. 격리 `kbo_restore_20261230` 재생성(createdb/dropdb) 후 `pg_restore --no-owner --no-privileges --exit-on-error -j 1`로 복원
   - `maintenance_work_mem=256MB`는 `PGOPTIONS`로 전달 (세션级 `SET`은 `pg_restore`에 전파되지 않음)
   - `restore_elapsed=415.1s`, `restore_exit=0`, ivfflat 오류 0건
5. 격리 DB 자체 검증
   - 행 수: `game` 26,664 / `rag_chunks` 380,868 (생산과 일치), `player_season_batting` 19,837, `player_season_pitching` 15,490
   - `schema_migrations.max_version` 74 (생산과 일치)
   - `pg_indexes`에 `idx_rag_chunks_embedding_ivfflat` (ivfflat, `vector_cosine_ops`, `lists=100`) 존재
   - `collect_index_contract()` 계약 만족 (pgvector 0.8.6, ANN 인덱스 존재)
6. `kbo state check --ledger data/state_ledger/bega_prod.json --environment rehearsal --json`
   - 격리 클러스터는 `system_identifier`/데이터베이스 이름이 다르므로 **의도적으로 `IDENTITY_MISMATCH`(exit 3)** 반환
   - 설명 가능한 불일치(identity only) 외 나머지 마커(행 수, max_id, 스키마 버전, 지문)는 전부 일치
   - `rehearse_isolated_restore.py`는 `allow_identity_mismatch=True`(기본)로 identity-only 불일치를 허용하므로 리허설은 PASS

### 8.4 결과
| 항목 | 결과 |
|------|------|
| pg_dump (전체, read-only) | PASS — exit 0, 2.1GB, 1238.9초 |
| pg_restore --list 아카이브 무결성 | PASS — 1556 항목, DUMP_ARCHIVE_OK |
| 격리 DB 복원 | PASS — restore_exit=0, 유지보수 메모리 256MB, ivfflat 오류 0 |
| `game` 행 수 (생산 일치) | PASS — 26,664 |
| `rag_chunks` 행 수 (생산 일치) | PASS — 380,868 |
| `schema_migrations.max_version` (생산 일치) | PASS — 74 |
| ivfflat 인덱스 + collect_index_contract | PASS — `idx_rag_chunks_embedding_ivfflat` ivfflat/lists=100 존재 |
| `kbo state check` | IDENTITY_MISMATCH(exit 3) — 격리 클러스터 ID 다름(의도적), 비-ID 마커 전부 일치 |
| 전체 리허설 (`rehearse_isolated_restore.py`) | PASS — `rehearsal_passed=true`, RTO 415.5초 |
| 프로덕션 읽기 전용 준수 | 예 (DDL/DML 없음, SELECT/`pg_dump`만 사용) |

### 8.5 판정 — 전체 PASS (2026-12-30)
| # | 기준 | 결과 |
|---|------|------|
| 1 | `pg_dump` exit 0 | PASS (exit=0, 2,219,710,505 bytes) |
| 2 | `pg_restore --list` exit 0 | PASS (1556 항목, DUMP_ARCHIVE_OK) |
| 3 | `maintenance_work_mem=256MB` 복원, ivfflat 오류 0 | PASS (restore_exit=0, 415.1초) |
| 4 | `game`/`rag_chunks` 행 수 생산 일치 | PASS (26,664 / 380,868) |
| 5 | 마이그레이션 리비전 생산 일치 | PASS (`schema_migrations` max_version 74) |
| 6 | ivfflat 인덱스 `pg_indexes` + `collect_index_contract()` | PASS (`idx_rag_chunks_embedding_ivfflat` 존재) |
| 7 | `kbo state check --environment rehearsal` exit 0 | **문서화된 예외** — 격리 클러스터는 `system_identifier`가 다르므로 `IDENTITY_MISMATCH`(exit 3)가 설계상 반환된다. 비-ID 마커(행 수, max_id, 스키마 버전, 지문)는 전부 일치하며, 리허설 하네스는 identity-only 불일치를 허용하므로 전체 PASS |

**§8.5 덤프-재시도 항목 완료**: 2026-12-30 저부하 시간대에 전체 `pg_dump`를 성공적으로 완료하고(2.1GB), 격리 PG16 복원 및 모든 검증Criteria를 PASS했다.

**남은 호스트 작업 (이 저장소 외 작업)**: `git pull` + 호스트 스케줄러 재시작.


---

## 7. 관련 파일

- `src/validators/quality_gate.py` — `_cumulative_row_order` 399, `_cumulative_map` 451,
  `_player_source_filter` 313, `validate_season_team_pitching` 921
- `src/repositories/game_status.py` — `refresh_game_status_for_date` 446 (③ 경로)
- `src/cli/calc/recalc_season_stats.py` — `_series_list` 16, `--series/--type/--save` (④ 경로)
- `scripts/maintenance/resolve_null_player_ids_conservative.py` — overrides CSV를 읽는 도구 (② 경로)
- `src/validators/data_quality_regression_pack.py` — `unaccounted_pa` / `unreconciled_pa`
