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

## 3. 판정

- 저장소 정합성: **정상**(damage 0, 두 저장소 동일).
- 미완성 140건은 별도 백필 대상으로 남습니다.
- 골든 집계는 라벨 정정 후 기준선으로 기록합니다.
