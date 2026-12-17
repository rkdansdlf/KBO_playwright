# ANN Search Contract Recovery — 2026-12-07 실측

> **현황 (2026-12-17 갱신)**: §6의 정정대로 dense 질의 형태는 2026-12-14 plain `vector`로
> 돌아갔고, 12-17 실측에서 `rag_chunks`의 dense 인덱스는 `idx_rag_chunks_embedding_ivfflat`
> 하나뿐이다(halfvec HNSW 없음). 남은 것은 L3 verdict(`undetermined` —
> `rag_query_events` 4건)와 iterative index scan 평가(NOT VERIFIED)다.

운영 PostgreSQL은 읽기 전용(`BEGIN TRANSACTION READ ONLY` + statement_timeout)으로만
조회했고, 운영 DDL·인덱스 삭제·쓰기는 수행하지 않았다. L3 verdict는 실사용
근거가 확보될 때까지 `undetermined`로 유지한다(본 측정은 테스트 트래픽이며
L3로 집계하지 않는다).

> 본문은 2026-12-07 시점의 실측 기록이며, 아래 두 가지는 **이미 사실이 아니다.**
> 정본 dense 형태는 plain `vector` ivfflat으로 돌아갔고(2026-12-14), halfvec
> HNSW는 2026-12-13 DB 복원으로 카탈로그에서 사라졌다. 정정은 **§6**에 있다.
> 본문은 그때 무엇을 관측했는지의 기록으로만 읽어야 한다.

## 1. 현재 카탈로그 (실측)

| 항목 | 값 |
|---|---|
| PostgreSQL / pgvector | 16.16 (Debian) / **0.8.7** |
| `rag_chunks` 행 | 380,790 (audit: healthy 365,474 + deleted 15,316, `fully_consistent=true`) |
| `idx_rag_chunks_embedding_ivfflat` (`vector_cosine_ops`) | **부재** |
| `idx_rag_chunks_embedding_halfvec_hnsw` | 존재·유효 — `USING hnsw (((embedding)::halfvec(1536)) halfvec_cosine_ops) WITH (m=16, ef_construction=64) WHERE embedding IS NOT NULL` |
| 마이그레이션 이력 | `068_rag_chunks_embedding_index.sql` applied (2026-11-01). 단 `CREATE INDEX IF NOT EXISTS`라 **이력이 인덱스 존재를 증명하지 않는다** |
| 공식 감사 (`audit_rag_index --json`) | **exit 0**, `missing_search_indexes=[]`, `damage=0`, `incomplete=0` |

검색 계약은 이미 halfvec 형태로 정렬돼 있다: 저장소 쿼리는 양쪽을
`halfvec(1536)`로 캐스트하고(`vector_search_repository._halfvec_distance_expr`),
감사 계약의 dense 요구조건도 `halfvec_cosine_ops`다(`rag_search_index_contract`).
11-28 앵커의 IVFFlat(`lists=100`, 2,958MB)는 그 뒤 사라졌고, halfvec HNSW는
저장소 이력 없이 운영에 들어온 것으로 기록돼 있다(베이스라인 §1·§13:
"저장소 밖 작업으로 교체된 것으로 보이나 이력 없음").

**소실 원인: NOT VERIFIED.** 마이그레이션·문서에서 DROP 기록은 찾지 못했다.
확인된 것은 ① 068의 `IF NOT EXISTS` + applied 이력 때문에 러너가 재생성하지
않는다는 것, ② 감사 계약이 더 이상 IVFFlat를 요구하지 않는다는 것뿐이다.
원인을 단정하지 않는다.

## 2. 검토 결론: IVFFlat 재구축은 채택하지 않는다

과제 지시는 `vector_cosine_ops` 복구를 단기 기본안으로 **검토**하라고 했고,
검토 결과는 기각이다:

- 12-07 D-1 해소 때 이미 선택지 (b) 재구축 vs (a) halfvec 정렬이 비교됐고
  (a)가 골든 게이트를 통과해 채택됐다(`RAG_PRODUCTION_BASELINE_20261207.md` §11).
- IVFFlat는 필터를 스캔 **후에** 적용해 필터 없는 질의 27초·`team_id` 필터
  2,046ms를 냈다(2026-10-30 실측, `RAG_LATENCY_BUDGET.md` §3). planner가
  어느 인덱스를 고를지는 인덱스가 둘 다 있을 때 예측할 수 없다.
- 재구축은 운영 DDL(2.9–5GB, WSL 메모리 제약 절차 필요, 별도 승인)인데
  현재 계약은 감사 exit 0이고 골든 지표도 유지된다(§4). 이득의 증거가 없다.

halfvec HNSW 인덱스는 삭제하지 않았고, 앞으로도 계약의 정본으로 유지한다.
IVFFlat 재구축이 필요해지는 조건은 "halfvec 경로의 품질·지연이 골든 게이트를
깨는 경우"뿐이며, 그 판정은 본 문서가 아니라 재측정이 내린다.

## 3. 세 팔 비교 실험 (읽기 전용, `scripts/investigations/ann_compare_20261207.py`)

청크 자신의 임베딩을 질의 벡터로 쓰고 자기 자신은 제외했다. exact는
동일 스칼라 필터 유니버스 안에서의 FP32 정확 스캔이다.

| 표본 (source) | exact (filtered) | halfvec HNSW `ef_search=200` | halfvec 후보50 + FP32 rerank | exact 대비 recall@5/@10 (halfvec / rerank) |
|---|---|---|---|---|
| game | 3.72s | 2.02s (median 2) | 0.18s | 1.0 / 1.0 · 1.0 / 1.0 |
| game_play_by_play | 30.14s | 4.84s | 0.82s | 1.0 / 1.0 · 1.0 / 1.0 |
| player_season_batting | 6.81s | 5.10s | 0.24s | 1.0 / 1.0 · 1.0 / 1.0 |
| (필터 없음, game 표본) | **43.44s** | 4.17s | — | recall@10 1.0 |

실행 계획(첫 표본, halfvec+`source_table` 필터): `Index Scan using
idx_rag_chunks_embedding_halfvec_hnsw`, `Buffers: shared hit=2051`,
Execution Time 3.544ms(warm). estimated cost가 아니라 **실행 시간**이다.

**해석의 한계를 명시한다:**

- 자기 벡터 질의는 자기 이웃(같은 경기 청크 등 근접 중복)을 찾기 쉬워
  recall 1.0은 일반 질의의 품질을 증명하지 못한다. 품질 게이트는 §4의
  골든셋이다.
- 팔 실행 순서(exact → halfvec → rerank) 때문에 뒤 팔이 페이지 캐시
  워밍 혜택을 받는다 — rerank가 halfvec보다 빨라 보이는 것은 이 효과이며
  A/B 우열로 읽으면 안 된다. 반면 exact(필터 없음) 43.4s vs halfvec
  4.17s의 차이는 캐시로 설명되지 않는 규모다.
- rerank는 이 표본들에서 halfvec 결과와 동일했고 exact와도 같았다.
  **FP32 reranking을 채택할 근거는 이 실험에 없다.** 별도 실험군으로
  남기되 운영 경로에 넣지 않는다.

잔존 위험(베이스라인 §11과 동일): 강한 필터의 dense 단독 질의는 플래너가
HNSW 대신 Bitmap Heap Scan을 골라 cold에서 수 초가 걸릴 수 있다.
pgvector 0.8.7 iterative index scan은 **NOT VERIFIED** 후속 평가 대상이다.

## 4. 골든셋 30건 재측정 (2026-12-07, configured 임베딩)

`evaluate_rag_retrieval --dataset rag_golden_queries.json --top-k 5 --embedding-mode configured`

| 변형 | Recall@5 | MRR | Hit | p50 | p95 | max |
|---|---|---|---|---|---|---|
| Dense (`vector`) | **0.9795** | 0.9000 | 1.000 | 642ms | 4,064ms | 4,611ms |
| Hybrid | **0.9795** | 0.9056 | 1.000 | 340ms | 1,543ms | 3,410ms |

베이스라인 §12(D-2 후 Dense 0.9795/0.9000, Hybrid 0.9795/0.9056)와 정확히
일치한다. 검색 경로 코드는 그 사이 바뀌지 않았고 본 작업도 건드리지 않았다.
Dense p95 꼬리(수 초)는 위 잔존 위험과 같은 cold-cache 경로다.

## 5. 판정

- **ANN 계약: 충족됨** — 감사 exit 0, 골든 품질 유지, halfvec HNSW가 정본.
- **IVFFlat: 부재가 결함이 아님** — 계약에서 빠진 것이 아니라 교체된 것이고,
  재구축은 근거 없음. 소실 경위만 NOT VERIFIED로 남는다.
- **운영 반영: 없음** — 본 작업은 DDL·인덱스 변경을 하지 않았다. 롤백할
  운영 변경이 없다(스크립트와 문서는 코드 커밋으로만 롤백한다).
- **L3: `undetermined` 유지.** 실사용 트래픽 측정(`rag_query_events`)이
  쌓이기 전에는 어떤 판정도 내리지 않는다.

## 6. 정정 (2026-12-14) — 정본 dense 형태는 plain `vector` ivfflat이다

본문이 "정본"이라고 기록한 halfvec HNSW 인덱스는 **2026-12-13 운영 DB가
2026-11-02 18:39 스냅샷으로 복원되면서 사라졌다**(`DATA_REPAIR_2026_12.md` §3.13).
복원본이 들고 있던 것은 11-28에 만든 `idx_rag_chunks_embedding_ivfflat`
(`vector_cosine_ops`, lists=100, 2,959MB, valid)이고, 코드는 halfvec 캐스트를
그대로 유지하고 있었으므로 D-1과 **같은 불일치가 반대 방향으로** 재발했다.

복원 후 카탈로그 실측: halfvec 형태 질의는 `Parallel Seq Scan`, plain vector
형태 질의는 `Index Scan using idx_rag_chunks_embedding_ivfflat`.

| | 12-07 이전 | 12-07 ~ 12-13 | 12-14 이후 |
|---|---|---|---|
| 코드 질의 형태 | plain `vector` | halfvec 캐스트 | **plain `vector`** |
| 카탈로그 dense 인덱스 | halfvec HNSW | halfvec HNSW | **vector ivfflat** |
| 일치 여부 | 불일치(seq scan) | 일치 | 일치 |
| 감사 판정 | exit 1 | exit 0 | exit 0 |

전환 세 번 모두 **코드가 조용히 틀렸고 신호는 계약 감사뿐**이었다. 그래서
형태를 두 곳에 적지 않고 `src/constants.py`의 한 선언에서 유도한다:

- `RAG_DENSE_VECTOR_TYPE = "vector"` — 질의가 캐스트하는 타입
- `RAG_DENSE_DISTANCE_OPERATOR = "<=>"` — 정렬하는 거리식
- `RAG_DENSE_INDEX_OPERATOR_CLASS` — 위 둘에서 유도한 `vector_cosine_ops`

`VectorSearchRepository._dense_distance_expr`와
`rag_search_index_contract.REQUIRED_SEARCH_INDEXES`가 같은 선언을 읽으므로,
형태를 바꾸려면 선언을 바꿔야 하고 그러면 계약 감사가 곧바로 함께 움직인다.

`migrations/pgvector/007_embedding_halfvec_index.sql`은 **은퇴 형태의 기록**으로
남긴다(SQL은 유지, 헤더만 정정). 적용은 불필요하며 현재 코퍼스에서 질의가 쓸 수
없는 1.5GB 인덱스를 만든다. CI rag-acceptance는 `006`을 적용한다.

`ANN_PROBES = 5`는 ivfflat(lists=100) 기준값이라 다시 **operative**이고,
`ANN_EF_SEARCH = 200`은 HNSW 인덱스가 없으므로 현재 작동하지 않는다(둘 다
질의마다 설정하며, 다음 인덱스 실험이 pgvector 기본값을 조용히 물려받지 않게
남긴다).

> 본 절은 §2의 "halfvec HNSW 인덱스는 앞으로도 계약의 정본으로 유지한다"와
> §5의 "halfvec HNSW가 정본"을 **대체한다.** 그 두 문장은 12-13 복원 이전의
> 상태를 서술했고, 복원 이후 성립하지 않는다.

### 6.1 확인 (2026-12-14) — 운영 EXPLAIN 재측정 + 로컬 재현

12-14 이 머신에서 운영 DB 접속이 성립하게 되어 `bega_prod`(380,339행)에서 다시
쟀다(`ivfflat.probes = 5`, `EXPLAIN`만 — 실행 없음):

| 질의 형태 | 운영 계획 |
|---|---|
| `embedding <=> CAST($text AS vector(1536))` (`_dense_distance_expr`) | **Index Scan using idx_rag_chunks_embedding_ivfflat** |
| `CAST(embedding AS halfvec(1536)) <=> CAST($text AS halfvec(1536))` (12-07 형태) | Gather Merge → Sort → **Parallel Seq Scan** |

같은 시점 `audit_rag_index --require-nonempty --json`은
`missing_search_indexes: []` · `damage: 0` · `consistent: true` ·
`incomplete: 5,708`(기존 미임베딩 백로그) · 양 저장소 각 380,339행이다.

형태 규칙 자체는 격리된 `pgvector/pgvector:pg16` 컨테이너에서도 재현된다
(`scripts/investigations/dense_shape_check_20261214.sql`): 8,000행,
`ivfflat (embedding vector_cosine_ops) WITH (lists=100)`, probes=5.

| 질의 형태 | 계획 |
|---|---|
| `embedding <=> $vec` (plain) | **Index Scan using idx_rag_chunks_embedding_ivfflat** |
| `CAST(embedding AS halfvec(1536)) <=> CAST($vec AS halfvec(1536))` | Sort + Seq Scan |
| `embedding <=> CAST($text AS vector(1536))` (저장소가 만드는 형태) | **Index Scan using idx_rag_chunks_embedding_ivfflat** |
| `embedding <-> $vec` (L2) | Sort + Seq Scan |

네 번째 행(L2 연산자)이 operator class 유도(`RAG_DENSE_OPCLASS_BY_OPERATOR`)의
근거다: 거리식만 바꾸고 인덱스를 그대로 두면 조용히 seq scan이 된다. 로컬 재현의
한계는 그대로다 — 행 수·병렬도·캐시 상태가 운영과 다르며, 운영 판정은 위의
운영 EXPLAIN이 담당한다.
