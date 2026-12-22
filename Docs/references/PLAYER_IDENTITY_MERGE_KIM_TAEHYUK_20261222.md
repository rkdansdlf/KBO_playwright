# 김태혁 신원 병합 실행 기록 (900504 → 76430) — 2026-12-22

## 결론

pseudo ID `900504`(김태혁, 생년 없음, RETIRED)를 modern ID `76430`(김태혁, 생년 1988-01-02, ACTIVE)로 병합했습니다. `900504`를 참조하던 도메인 행 1,468건은 재연결되거나 충돌 병합됐고, 병합 후 `900504` 참조는 0건입니다. RAG에서는 `900504` ACTIVE 청크 23건을 lifecycle 폐기하고, `76430`의 변경 청크 16건을 재인덱싱했습니다.

## 근거 (동시 출전 실측)

| 항목 | 값 |
|---|---|
| `game_pitching_stats` 겹친 경기 | **70** |
| 같은 `team_side` | **70/70** |
| 핵심 스탯·등판순번·결정 동일 | **59/70** (나머지는 주로 이닝 불일치 = 부분 기록) |
| 시즌 행 겹침 | **16개** |
| 생년월일 | `76430` 1988-01-02 / `900504` NULL |

두 사람이 같은 경기에서 같은 팀·같은 등판순번으로 70경기를 겹칠 수 없으므로 동일 인물의 이중 등록입니다. `PLAYER_IDENTITY_CONTRACT.md` §1에 따라 pseudo ID는 정본이 될 수 없어 방향은 `900504 → 76430`입니다.

## 도구 보강 (병합 전)

- `merge_player_identity.TABLE_SPECS`에 RESTRICT FK로 막히던 6개 테이블 추가: `game_events`(투수 435), `matchup_batter_*` 3종, `player_season_baserunning`, `player_season_fielding` (커밋 `5ea43d7a`).
- 부분 경기 합산이 더 큰 공식 프로필을 이기지 못하게 하고(2011 12→173, 2016 36→198, 2017 15→173, 2019 12→157), 세이브/홀드에 단일 시즌 상한을 적용(2025 세이브 64 차단)했습니다(커밋 `ce804d9d`).
- SQLite 회귀: `tests/maintenance` **99 passed**.

## 실행

```
KBO_ALLOW_PLAYER_MERGE=1 ./venv/bin/python -m scripts.maintenance.merge_player_identity \
    --legacy-id 900504 --modern-id 76430 --apply
```

포지션·팀 변경은 없었습니다(양쪽 모두 `LT`·투수). 컬럼 보존 **264개**.

## 백업 / 롤백 근거

- 병합 전 900504 참조 원본 1,470행: `data/repair_backups/player_900504_premerge_references_20261221T181110Z.json`
- 병합 트랜잭션 매니페스트: `data/repair_backups/player_identity_merge_20261221T181119Z_{basics,legacy_rows,modern_updates}.csv`
- RAG 청크 113건 백업(임베딩 제외): `data/repair_backups/player_900504_merge_rag_cleanup_20261221T181346Z.{json,csv}`

## 검증 (병합 후 실측)

| 항목 | 값 |
|---|---|
| `player_basic` 900504 | **0행** |
| `player_basic` 76430 | 1행, `team=LT`, `position=투수` |
| 도메인 테이블 900504 참조 | **0** (`game_events.pitcher_id` 435→0 포함) |
| `players` 레지스트리 | 31811 삭제 · 3500 유지(`birth 1988-01-02`) |
| `player_identities` 4909 | 유지(`player_id=3500`, `김태혁` primary) |
| `player_season_pitching` 76430 | 29행 |
| 2011 / 2016 / 2017 / 2019 | IP **173/198/173/157**, ER 43/38/26/21 |
| 2025 세이브 | **0** (legacy 64 차단) |
| RAG 900504 | ACTIVE **0** |
| RAG 76430 | 서빙 ACTIVE 83 (1536차원·양수 norm) |

## 남은 것

1. ~~2009 승패 `3-3` 불가능~~ → **2026-12-22 해결**. 실제 결함은 승패가 아니라 시즌 행이었습니다: 경기 기록은 35G·146아웃·29실점·27자책·35K인데 시즌 행은 4G·14아웃·1자책이었습니다. `decision`이 35행 전부 NULL이라 3-3과 2홀드는 스냅샷으로 보존하고 카운팅만 보정했습니다(백업: `data/repair_backups/player_season_pitching_76430_2009_id467099_20261222T160239Z.json`). SS 팀 행도 선수 합계(3,828아웃·900실점·833자책·1,174K)로 동기화했고, 2009 시즌 청크를 재인덱싱했습니다(백업: `data/repair_backups/player_76430_2009_rag_reindex_20261222T070330Z.json`).
2. FUTURES 시즌 행 8건은 RAG 청크가 없습니다. **2026-12-22 결정: 현행 제외 유지.** 실측상 KBO2 시즌 행은 투구 4,804행/1,329명·타격 6,310행/1,544명이고, 생성기는 두 소스 모두 `level == "KBO1"`로 명시 제외합니다(`build_rag_index.py:1093,1347`). 검색·라우팅 골든에 FUTURES 선수 청크 라벨은 없고(규정 문서 참조만 존재), KBO1 검색 순위를 희석할 수 있기 때문입니다. 퓨처스 검색이 필요해지면 KBO1과 섞지 말고 별도 `level` 필터/문서 유형으로 도입해야 합니다.
3. `walks_allowed`·`home_runs_allowed` 원천 확보는 `PITCHING_DECISION_SNAPSHOT_REPAIR_20261222.md`에 이어집니다.
4. 골든셋에 `900504` 참조는 없어 교체 대상이 없습니다.
