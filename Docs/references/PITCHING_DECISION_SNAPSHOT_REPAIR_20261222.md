# 900504(김태혁) 투구 결정 스냅샷 수리 기록 — 2026-12-22

## 결론

`game_pitching_stats`의 `wins/losses/saves/holds`가 경기별 값이 아니라 **시즌 누계 스냅샷이 매 경기 반복**된 상태였습니다(2020 예: 한 경기에 9승, 시즌 합계 117승). `decision` 컬럼은 경기별로 유효해, 422경기 중 407행의 네 컬럼을 `decision` 기반으로 정규화했고 `player_season_pitching` 6행의 승/패를 결정 카운트로 다시 계산했습니다.

## 대상

- `player_basic 900504`: 김태혁, LT, 투수, retired. `players.id=31811`도 RETIRED.
- **pseudo ID**(≥900000)이며 같은 이름의 정본 신원이 없습니다. 계약상 pseudo ID는 정본이 될 수 없지만 실제 KBO ID를 복원할 원천이 아직 없습니다.
- 경기 행 422건(2009~2020), 시즌 행 15건(2009~2025).

## 결함 실측

| 컬럼 | 상태 |
|---|---|
| `wins/losses/saves/holds` | 시즌 누계 스냅샷 반복. 2020 최대값 3승·5세이브인데 합계는 117승·108세이브 |
| `decision` | 유효(W/L/S/H/NULL) |
| `walks_allowed`·`home_runs_allowed` | 422행 전부 0 — 원천 누락 |

## 조치

- 경기 행: `decision`이 있으면 해당 컬럼 1, 나머지 0. `decision`이 NULL이면 네 컬럼을 **NULL**(0으로 단정하지 않음).
- 시즌 행(승/패만): 2013 패 2, 2016 7-6, 2017 승 1, 2018 패 4, 2019 패 6, 2020 패 4. 세이브/홀드는 크롤 값 유지.
- 백업: `data/repair_backups/pitching_decisions_900504_20261222T022214Z.json`
- RAG 재인덱싱: 변경된 6개 시즌 청크(`2013·2016·2017·2018·2019·2020`) → `ACTIVE`·1536차원·양수 norm·`content_tsv` 존재.
  백업: `data/repair_backups/player_900504_decision_rag_reindex_20261221T172302Z.json`

## 남은 것

1. `walks_allowed`·`home_runs_allowed`의 원천 확보.
2. pseudo ID는 2026-12-22에 `76430`으로 병합 완료했습니다(`PLAYER_IDENTITY_MERGE_KIM_TAEHYUK_20261222.md`).
3. 시즌 세이브/홀드 등 나머지 스냅샷 컬럼과 2021~2025 시즌 행은 이번 범위 밖입니다(경기 행 없음).
