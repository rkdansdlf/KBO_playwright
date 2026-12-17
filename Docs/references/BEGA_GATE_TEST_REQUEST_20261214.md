# bega_AI 임베딩 게이트 테스트 요청 (2026-12-14)

> **현황 (2026-12-17 갱신)**: KBO_playwright 기록상 요청된 테스트는 아직 미반영이다.
> `D10_STAMP_UNIFICATION_DESIGN_20261210.md` §6 체크리스트의 해당 두 항목이 미체크다.
> 이 저장소는 bega_AI가 아니므로 실제 반영 여부는 그쪽에서 확인해야 한다.

KBO_playwright 세션에서 작성했으나 소유 저장소가 bega_AI라 요청으로 넘깁니다.
근거: `D10_STAMP_UNIFICATION_DESIGN_20261210.md` §6, `GATE_ACTIVATION_PLAN_20261214.md`.

## 배경

- 게이트(`RAG_GENERATION_GATE_ENABLED`)는 `rag_chunks`의 스탬프 컬럼
  `(embedding_model, embedding_dim, embedding_version)`으로 검색 대상을 거릅니다.
- 스탬프 백필은 완료됐습니다(잔여 `fillable=0`, 충돌 0).
- 게이트 활성화 자체는 운영 결정이므로 이 요청 범위가 아닙니다. **테스트만** 요청합니다.

## 요청 1 — 동일 차원·다른 모델 벡터 거부 (PG)

`tests/test_rag_lifecycle_pg.py`(기존 `pgvector-integration` CI 잡이 실행하는 파일)에 추가:

1. 같은 `1536` 차원·같은 정규화 벡터를 가진 청크 2개를 넣고 각각
   `embedding_model='perplexity/pplx-embed-v1-4b'`와 `'other/model'`로 스탬프.
2. 첫 모델 시그니처로 세대를 등록·ACTIVE화(`activate_generation(..., force=True)`:
   불일치 행 때문에 커버리지가 임계치 미만일 수 있음).
3. 게이트 ON 검색: 일치 모델 청크만 반환.
4. 게이트 OFF 검색: 두 청크 모두 반환.
5. `reset_active_cache()`로 전후 캐시를 비울 것.

핵심: 차원만 같은 것은 같은 세대가 아니다.

## 요청 2 — 게이트 ON recall 동등성 (PG)

1. 컬럼 스탬프만 있고 `meta.embedding_fingerprint`는 없는 청크 8개를 넣고,
   서로 다른 단위 벡터를 부여(질의 = 각 청크의 벡터).
2. 전부 ACTIVE 세대의 시그니처로 스탬프하고 세대를 ACTIVE화.
3. 각 질의마다 게이트 ON/OFF 결과를 비교:
   - 반환 id 순서가 **완전히 같아야** 함(누락·재정렬 없음).
   - `app/eval/retrieval_metrics.recall_at_k`로 계산한 recall@3 평균이 같아야 함.
4. 평균 recall > 0(픽스처가 실제로 무언가를 검색하는지)도 단언.

핵심: 행이 컬럼 스탬프만 가질 때 게이트가 이들을 탈락시키지 않는다.

## 요청 3 (선택, 빠른 단위 테스트)

`tests/test_embedding_generations.py`:

- 같은 차원·다른 모델의 `Generation.signature`가 다름을 단언.
- `generation_filter_sql`의 파라미터가 모델별로 다름을 단언.

## 수용 기준

- `pgvector-integration` 잡에서 요청 1·2가 **skip이 아니라 실행**되어 통과.
- `TEST_PGVECTOR_URL`만 사용하고 운영 DB를 참조하지 않음.
- 세대 레지스트리는 테스트 시작 시 정리하고 캐시를 리셋해 다른 테스트에 누출하지 않음.

## KBO 측 상태 (참고)

백필 멱등성 PG 테스트는 이 저장소에서 완료했습니다:
`tests/scripts/test_backfill_rag_embedding_stamps_pg.py` (임시 PostgreSQL 16에서 3 passed).
