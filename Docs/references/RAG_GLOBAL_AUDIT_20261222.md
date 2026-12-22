# 전역 RAG 감사 · 30건 골든 집계 (2026-12-22)

## 실행 환경

`bega_prod`(PostgreSQL 16.15, Tailscale). 읽기 전용. 호스트 지연이 크게 변동하는 시간대라 지연 값은 참고치입니다.

## 1. 전역 `audit_rag_index`

| 항목 | 값 |
|---|---|
| `consistent` | **true** |
| `fully_consistent` | false |
| `damage` | **0** |
| `incomplete` | **140** |
| `primary_count` / `vector_count` | **380,781 / 380,781** |
| `deleted` | 15,243 |

- 140건은 전부 `VECTOR_EMBEDDING_MISSING`이며 `game_inning_scores`·`game_lineups`에 몰려 있습니다. 손상(두 저장소 불일치)이 아니라 미완성입니다.
- 계약상 게이트는 `consistent`이고, `fully_consistent`는 미완성까지 0일 때만 참입니다. `--require-complete`로 실행하면 140건 때문에 exit 1이 됩니다.
- 이전 기록(380,477)보다 304건 늘었습니다. 2020·2009·76430 보정과 900504→76430 병합 재인덱싱이 반영된 결과입니다.

## 2. 검색 골든 30건 집계 (라벨 정정 반영 후)

`evaluate_rag_retrieval --dataset Docs/references/rag_golden_queries.json --top-k 5`

| 변형 | Recall@5 | MRR | hit_rate | Precision@5 | 커버리지 결손 | p50 / p95 |
|---|---|---|---|---|---|---|
| BM25 | 0.9462 | 0.7844 | 0.9667 | 0.2200 | 0 | 199ms / 1,104ms |
| ANN(vector) | **0.9795** | **0.9611** | **1.0000** | 0.2267 | 0 | 610ms / 5,590ms |

- 두 변형 모두 참조 42건이 전부 인덱스에 존재합니다(`clean: true`).
- `prod_pitch_006`·`prod_profile_030`은 77637 라벨로 정정된 상태입니다. 정정 전 집계와 직접 비교하면 라벨이 다르므로, 비교는 `PLAYER_IDENTITY_MERGE_YANG_HYEONJONG_20261218.md`의 2건 격리 평가(원본 0.0 → 정정 1.0)를 기준으로 합니다.
- ANN p95 5.6초·max 16.5초는 호스트 지연 때문이며 검색 품질 지표와 별개입니다.

## 3. 미완성 140건 분류 (2026-12-22)

`incomplete 140` = findings 119(`VECTOR_EMBEDDING_MISSING`) + stale 21. findings의 원천 존재 여부를 정확 키로 확인했습니다.

| 소스 | findings | 원천 존재 | 원천 없음 |
|---|---|---|---|
| `game_inning_scores` | 110 | **5** (`20210508HHLG0`·`NCKT0`·`OBHT0`·`WOSK0`, `20230726LGKT0`) | 105 |
| `game_lineups` | 9 | **1** (`20210523LTOB0_away`, 소스 10행) | 8 |

- **113건은 원천 행 자체가 없어 재생성할 수 없습니다.** 크롤로 원천을 채워야 합니다.
- 원천이 있는 **6건**은 백필 후보지만, 나머지 113건 때문에 `fully_consistent`는 여전히 false가 됩니다.
- **결정**: 6건 백필은 보류합니다. 단일 청크 생성기를 시즌 단위 반복기에서 분리하는 비용에 비해 게이트 판정이 바뀌지 않고, 6건만 처리하면 "일부는 최신, 대부분은 미완성"이라는 더 설명하기 어려운 상태가 됩니다. 원천 크롤이 선행 조건입니다.

## 4. 판정

- 저장소 정합성: **정상**(damage 0, 두 저장소 동일).
- 미완성 140건: 113건 원천 부재로 수용, 6건은 백필 후보(보류), stale 21건은 재색인 대기.
- 골든 집계는 라벨 정정 후 기준선으로 기록합니다.
