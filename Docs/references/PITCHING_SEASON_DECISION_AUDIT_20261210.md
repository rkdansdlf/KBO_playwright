# 투구 시즌 승/패/세 불가능 행 감사 (Track A, 2026-12-10)

> **현황 (2026-12-17 갱신)**
> - 재산출 적용은 2026-12-14에 끝났다(`DATA_REPAIR_2026_12.md` §3.14): `RECOMPUTABLE_*` 전 클래스를 적용하고(행별 백업), 팀 투구 2001–2026을 재집계했으며, `player_season_pitching` RAG 증분 재인덱싱까지 수행했다.
> - 잔여 불가능 행은 35건으로 줄었고 전부 증거 없는 `UNVERIFIED` 류(1982–2007 산재 + 2018·2025 각 1건)다. 재산출 근거가 없어 현 상태 유지가 맞고, 외부 아카이브/프로필 재크롤이 별도 과제다.
> - 아래 "남은 것"의 첫 항목(외부 총계 대조)은 적용 기록에 명시적으로 남아 있지 않으므로 미확인으로 본다.

## 결론

- `player_season_pitching`에 **물리적으로 불가능한 행 1,730행**이 있다: 등판 1회에 결정(W/L/S/H)은 최대 하나, 선발은 최대 하나인데 결정 합이 등판 수를 초과하거나 선발이 등판을 초과한다. `wins>30 OR losses>30`인 행은 1,440행(533명, 2001–2025)이며, 그중 22행은 합계는 등판 이하라 게이트의 형식적 불변식은 통과하지만 비현실적이라 감사 대상에는 포함했다.
- 운영 쓰기는 **0건**이다. 이 문서는 발견·게이트·dry-run 리포트까지만 다룬다. 재산출 적용(apply)은 별도 승인 대상이다.

## 발생 경로 (실측으로 확정)

1. 박스스코어의 투수 `승/패/세/홀드`는 그 경기의 결정이 아니라 **크롤 시점의 시즌 누계 스냅샷**이다. 예: pid 52060(2024 KT)의 경기별 W가 4→5→6→7→8→9→10으로, S가 6→…→25로 단조 증가한다. 파서는 이를 `game_pitching_stats.wins/losses/saves/holds`에 그대로 저장한다 (`src/parsers/game_detail_parser.py`).
2. 레거시 집계가 그 컬럼들을 **경기 결정인 양 합산**해 시즌 행에 썼다. 저장값이 게임 컬럼 합의 정확히 일치함을 확인했다(52060/2024: 저장 W377/L127/S761 = 게임 컬럼 합 377/127/761). 현행 `SeasonStatAggregator`는 `decision` 컬럼을 세므로 결함을 재생산하지 않는다(2001/2005/2009/2024 재산출 실측 impossible=0).
3. 게이트가 통과시켰다: `validate_season_pitching`은 이닝아웃만 비교했고, `sum(GamePitchingStat.wins)`는 계산만 하고 쓰지 않았다. 회귀 팩에도 해당 불변식이 없었다.

소스별 위반 행: `MANUAL_RECALC` 825 · `FINAL_VERIFICATION` 790 · `AGGREGATED` 89 · `LEGACY_CRAWLER` 14 · `PROFILE` 10 · `CRAWLER` 2 (불변식 기준 1,730행; 감사 대상 1,752행 = 불변식 ∪ 승/패>30).

## 파급

- 팀 집계: `team_season_pitching` 118행이 같은 불변식을 위반한다(2024 전 팀 saves가 540–1,189 수준). 팀 승수는 대체로 정상이라 컬럼별 손상이 다르다.
- RAG: 해당 시즌 행을 담은 활성 청크 1,904건이 검색에 서비스 중이다 (2026-12-10 실측 쿼리 기준).
- `player_season_batting`은 불가능 행이 0건이다. 결함은 투구 결정 컬럼에만 있다.

## 게이트 (구현 완료)

- 회귀 팩 `player_season_pitching_impossible_decisions` (fail): `W+L+S+H > games` OR `games_started > games` OR 음수. `_BASELINE_CHECK_IDS`에 포함해 기존 백로그는 베이스라인에 기록되고 신규 행만 새 피해로 보고된다.
- 회귀 팩 `team_season_pitching_impossible_decisions` (warn): 팀 행은 선수 행의 파생이라 차단하지 않고 알린다. `player_id` 키가 없어 베이스라인 기록 대상이 아니다.
- `quality_gate.validate_season_pitching`: 선택된 누적 행에 같은 불변식을 적용하고, 트랜잭셔널 승수를 스냅샷 컬럼 합산에서 `decision` 카운트로 교체했다.
- 운영 실측: 회귀 팩 전체 이력에서 새 체크 fail **1,730**, 팀 warn **118**; 품질 게이트 2024 시즌 pitching fail, 불가능 결정 mismatch **88**건.

## 재산출 dry-run (`scripts/maintenance/audit_pitching_season_decisions.py`, 읽기 전용)

분류 기준: 시즌 `decision` 커버리지 ≥10%이면 결정 컬럼을 정본으로 삼는다(건강 시즌은 30–42%; 2010은 0.5%, 2024는 0%라 컬럼 미기록으로 판정). 커버리지가 없으면 스냅샷 최대값(단조성 + 타당성 검사를 통과한 경우)만 제안한다.

| 분류 | 행 | 의미 |
|---|---:|---|
| `RECOMPUTABLE_DECISION` | 144 | 결정 카운트와 스냅샷 최대값 일치 |
| `RECOMPUTABLE_DECISION_REVIEW` | 1,371 | 결정 카운트는 도출 가능하나 스냅샷과 불일치하거나 행이 중복 |
| `RECOMPUTABLE_SNAPSHOT_REVIEW` | 163 | 결정 컬럼 없음(2024 90 · 2010 73), 스냅샷 최대값 제안 |
| `UNVERIFIED` | 74 | 게임 행 없음(2010 38 포함) 또는 스냅샷 비단조 — 외부 소스 필요 |

제안값은 전부 `등판 행 수를 초과하지 않음`을 검증했다. 리포트: `data/repair_backups/pitching_decision_audit_20261210.csv` (gitignored).

## 남은 것

- `RECOMPUTABLE_DECISION_REVIEW` 1,371행은 적용 전에 시즌별 외부 총계(공식 기록·팀 승수·프로필 크롤)와의 대조가 필요하다. 특히 2015처럼 결정 컬럼 자체가 선수별로 부분 기록된 시즌이 섞여 있다.
- `UNVERIFIED` 74행은 파생으로 복구할 수 없다. 공식 아카이브/프로필 재크롤이 별도 과제다.
- 재산출 적용은 백업 CSV + 시즌 배치 + 팀 재집계 + RAG 재인덱싱 묶음으로, 별도 승인 후에만 실행한다. 적용 후에는 팀 승수·품질 게이트·RAG 커버리지 게이트로 검증한다.
