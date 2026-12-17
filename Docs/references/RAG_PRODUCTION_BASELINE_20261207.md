# BEGA RAG — Production Baseline & Retrieval Correctness Audit (2026-12-07)

> **현황 (2026-12-17 갱신)**: D-1(dense 형태)은 12-14에 해소됐고, 12-17 실측에서
> `rag_chunks`는 ACTIVE 365,563 · DELETED 15,182 · REINDEX_REQUIRED 21이며 dense 인덱스는
> `idx_rag_chunks_embedding_ivfflat` 하나다. §0 표의 8번(L3 트래픽)은 여전히 BLOCKED다 —
> `rag_query_events` 누적이 4건뿐이다(최소 표본 100). holdout은 아직 없다.

- 감사 범위: 읽기 전용 운영 인벤토리(A), 골든셋 30건 성능 베이스라인(B, 부하 제한 프로토콜), 실사용 원장(C), 정확성 감사(D), Structured 확장 타당성(E), holdout 설계(F)
- 코드 기준: `1a01b64c`, 측정일 2026-12-07
- 제약 준수: 운영 DB 읽기 전용 트랜잭션(`SET TRANSACTION READ ONLY` + statement_timeout)만 사용. 인덱스/ANN/RRF/데이터 무변경. 임베딩 캐시 쓰기는 평가 스크립트에서 패치해 차단. `rag_ask` 전체 경로는 원장 오염·LLM 비용 이유로 실행하지 않음(→ NOT VERIFIED)
- 비교 기준: 2026-11-28 앵커(`AGENTS.md` Anchored Summary, `Docs/references/RAG_NECESSITY.md`)

## 0. 판정 요약

| # | 주장 | 판정 | 핵심 근거 |
|---|---|---|---|
| 1 | 운영 dense 검색이 벡터 인덱스를 사용한다 | **FAILED** | 유일한 벡터 인덱스는 halfvec HNSW인데 저장소 쿼리는 `vector` 코사인 → 플래너가 seq scan 선택, cold 54.1s. 공식 감사 `missing_search_indexes=[dense vector index]`, exit 1 |
| 2 | ivfflat `lists=100` 인덱스가 운영에 존재한다 | **FAILED** | 11-28 앵커에는 있었으나 현재 카탈로그에 없음. 레포에 halfvec 참조 0건 — 저장소 밖 작업으로 교체된 것으로 보이나 이력 없음 |
| 3 | 손상 0건 | **VERIFIED** | 공식 감사: orphan/hash/version mismatch 0, `damage=0` |
| 4 | 미완성 임베딩 5,708건 | **FAILED (해소됨)** | 현재 검색 가능 상태의 `embedding_missing=0`, `incomplete=0`. 남은 NULL 임베딩 1,850건은 전부 DELETED |
| 5 | Vector Recall@5 0.9462 | **PARTIAL** | exact-path 부분집합(22건) 0.972, seq-path 대표 3건 hybrid 1.0 재현. 단, 전체 30건 재측정은 운영 seq scan 부하로 제한해 미실행 |
| 6 | 골든셋 라우팅 정확도 100% | **PARTIAL** | 라우팅 골든셋 100건 기준 기존 측정 유지. 그러나 검색 골든 30건 무필터 경로에서는 선수 동명이인·투구 질의가 DOCUMENT로 떨어짐 (아래 D4) |
| 7 | Structured SQL 우선이 실제로 동작한다 | **PARTIAL** | 골든 30건 기준 구조화 단독 hit 15/30. 템플릿 커버리지 24/30 ≠ 실제 라우팅 커버리지 |
| 8 | 실사용 트래픽으로 SQL 우회율을 판단할 수 있다 | **BLOCKED** | `rag_query_events` 총 1건(11-28 검증 질의). 9일간 누적 없음 |
| 9 | RRF `k=2`, dense 가중 2.0 | **VERIFIED (코드) / NOT VERIFIED (품질 영향)** | `hybrid_retriever.py:26-28,345-349`. ablation 미실행 |
| 10 | 단일 임베딩 모델이 운영 중이다 | **VERIFIED** | 스탬프된 핑거프린트는 `perplexity/pplx-embed-v1-4b:1536:rag-v1` 단일. 단 ACTIVE·임베딩 보유 중 미스탬프 83,195건 |

## 1. 실제 운영 환경 (Task A)

| 항목 | 2026-11-28 앵커 | 2026-12-07 실측 | 판정 |
|---|---|---|---|
| PostgreSQL | 16.x | **16.16** | — |
| pgvector | (미명시) | **0.8.7** | halfvec/iterative scan 가용 버전 |
| `rag_chunks` 행 수 | 380,359 | **380,790** (+431) | 야간 증분 정상 |
| 상태 분포 | ACTIVE 중심 + incomplete 5,708 | **ACTIVE 365,474 / DELETED 15,316** (INDEXED/STALE 없음) | — |
| 임베딩 보유 | — | 378,940 | — |
| 검색 가능 미완성 | 5,708 (incomplete) | **0** (incomplete=0, stale=0) | 해소 |
| 공식 감사 | exit 0, `missing_search_indexes []` | **exit 1, `consistent=false`, missing=[dense vector index]** | **악화 (P0)** |
| dense 인덱스 | ivfflat lists=100, 2,958MB, probes=5 기준 | **halfvec HNSW** `(((embedding)::halfvec(1536)) halfvec_cosine_ops) WITH (m=16, ef_construction=64) WHERE embedding IS NOT NULL`, 1,476.8MB, valid | **교체됨, 쿼리 형태와 불일치** |
| 세션 ANN 기본값 | — | `ivfflat.probes=1`, `hnsw.ef_search=40` (저장소가 질의마다 5/200으로 설정) | 기본값 자체는 저장소 책임 |
| BM25 표현식 인덱스 | (11월 부재 사고 후 존재) | `idx_rag_chunks_search_tsvector` + `content_tsv` GIN, `meta game_date` B-tree, 소스 신원 unique — 전부 valid | VERIFIED |
| `index_version` | rag-v1 | rag-v1 단일 (380,790) | VERIFIED |
| 핑거프린트 | 스탬프 부분집합 | 스탬프 285,012 (모델 단일), 미스탬프 95,778. ACTIVE·임베딩보유 미스탬프 83,195 중 구 저장소 이관분(game_summary 등) 79,609, 현행 빌드 소스 약 3,586 | PARTIAL |
| 마지막 인덱싱 | 11-28 KS 재인덱싱 | `max(indexed_at)=2026-12-06 22:16` | 야간 잡 정상 (추정 아님, 실측) |

> **P0의 정확한 메커니즘**: 저장소 쿼리는 `embedding <=> $vector` (`vector` cosine)인데 인덱스는 `(embedding::halfvec(1536)) halfvec_cosine_ops` 식(expression) 인덱스입니다. 캐스트 없는 질의는 이 식과 매칭되지 않아 플래너가 인덱스를 쓸 수 없습니다. 반대로 캐스트 질의는 인덱스 스캔을 탐 (아래 §3). 또한 레포 어디에도 `halfvec`가 없고 빌드 스크립트(`scripts/maintenance/build_hnsw_index_guarded.py`)는 `vector_cosine_ops` ivfflat/hnsw만 만들므로, 교체는 코드/스크립트 이력 없이 수행됐습니다.

## 2. 검색 정확도 (Task B, 골든 30건)

측정 프로토콜 제한: 운영 부하 방지를 위해 BM25·Structured는 전수 30건, Dense/Hybrid는 exact-path 부분집합 22건 + seq-path 대표 3건(`prod_bat_001`, `prod_game_025`, `prod_pbp_028`)만 실측. 변형별 실행 순서 고정(BM25→Structured→Dense→Hybrid)으로 cold/warm 편향이 존재합니다.

| 변형 | n | Recall@5 | Precision@5 | MRR | Hit | p50 | p95 |
|---|---|---|---|---|---|---|---|
| BM25-only | 30 | 0.9462 | 0.220 | 0.791 | 0.967 | 252ms | 2,501ms |
| Structured 단독 | 30 | — (hit 기준 0.50) | — | 0.269 | 0.500 | 34ms | 441ms |
| Dense (exact-path) | 22 | 0.972 | 0.236 | 0.864 | 1.000 | 551ms | 4,274ms |
| Hybrid (exact-path) | 22 | 0.972 | 0.236 | 0.871 | 1.000 | 221ms | 534ms |
| Hybrid (seq-path 표본) | 3 | 1.000 | 0.200 | 1.000 | — | 207ms | max 7,148ms |

해석 시 주의:

- BM25 0.9462는 필터(source_table/document_type)가 주어진 평가 조건이며, 무필터 실사용 경로의 수치가 아닙니다. 유일한 완전 실패는 `prod_rank_013`(한화 순위, 팀 필터 미전달 시 타 팀 순위 1위). `prod_bat_001`은 정답이 5위, 1위는 EXHIBITION 청크(리그 구분 없음).
- Structured 단독 hit 15/30은 "템플릿 존재 24/30"과 다릅니다. 무필터 실경로(`rag_ask`)에서는 동명이인·투구 질의가 DOCUMENT로 떨어져 hybrid가 구제합니다(§4 D4). 구조화 분기 자체의 정확도는 hit한 15건에서 정답을 냈고, `prod_move_029`는 선수 프로필을 반환한 오분기 1건입니다.
- Highlight 질의(관련 13건)는 모든 변형에서 Recall@5 0.385로 동률입니다. top-5 절단 때문입니다.
- `rag_ask` 전체 경로(라우터→구조화→hybrid→LLM)는 **NOT VERIFIED**: LLM 답변 품질·생성 시간은 이번 감사에서 실행하지 않았습니다(원장 기록 오염 및 API 비용). 검색 품질과 답변 충실도는 별개로 평가해야 합니다.

## 3. 검색 성능 (Task B 지연)

| 질의 형태 | 실행계획 | 시간 |
|---|---|---|
| Dense 무필터 (저장소 형태) | Parallel Seq Scan + top-N sort (`EXPLAIN ANALYZE`) | **54,128ms cold** |
| Dense `source_table='game_play_by_play'` | Seq Scan (158,857행 거리 계산) | **28,392ms cold** |
| Dense exact-ids (`awards` 574행 IN 좁히기) | 소스 인덱스 선별 후 거리 계산 | 265ms |
| halfvec 캐스트 질의 (진단용, 저장소 형태 아님) | `idx_rag_chunks_embedding_halfvec_hnsw` Index Scan | 5,346ms cold (인덱스 첫 페이지 적재 포함) |

- Hybrid leg 분해(`prod_bat_001`): embedding 274ms / BM25 234ms / **vector 7,000ms** / fusion 0.05ms. warm 상태에서도 seq scan이 지배합니다. 필터가 강한 질의일수록 거리 계산 행이 줄지만 힙 전체 읽기는 피할 수 없습니다.
- `prod_game_025`, `prod_pbp_028` hybrid에서는 dense 후보가 **0건**이었습니다(§4 D1). latency가 아니라 품질 침묵 실패입니다.
- 임베딩 호출: 캐시 히트 구간에서 36~274ms(트레이스). 캐시 미스 시 API 호출 구간은 이번 측정에서 분리하지 못했습니다 → **PARTIAL**.
- 동시성·커넥션 대기·p99: **NOT VERIFIED** (동시성 1 고정, n=30). p95도 표본이 얇아 참고값입니다.
- BM25 첫 질의들(p95의 대부분)은 cold tsvector 페이지 적재로 보입니다. warm 후 54~260ms.

## 4. 실사용 질의 분석 (Task C)

| 항목 | 실측 |
|---|---|
| `rag_query_events` 총 이벤트 | **1건** |
| 수집 구간 | 2026-11-28 15:01:36 단일 타임스탬프 (배포 검증 질의로 확인됨) |
| route/outcome | STRUCTURED / `structured_fallback`, fallback_used=true |
| measurement_version | NULL (스탬프 이전 행) |
| 11-28 이후 누적 | **없음** (9일) |

`decide_verdict`의 최소 표본(100건)에 한참 못 미치므로 SQL 우회율·route 분포·fallback 비율은 **BLOCKED**입니다. `rag_ask` 라우터에 `record_query_request` 배선은 코드로 확인했습니다(`src/api/routers/rag.py:281-286`). 즉 수집 장치 자체는 동작하나, 실제 호출이 거의 없다는 뜻입니다(익스포저·인증·클라이언트 부재 여부 포함 별도 확인 필요). 추가 수집 조건: ① `rag_ask`를 실제 클라이언트에 연결 ② 최소 100건(스키마상 라우트/oracle 버전 스탬프) 누적 ③ 검증 질의 1건은 기준선 오염으로 제외 표기. **이 공백을 검색기 교체 근거로 쓰지 않습니다.**

## 5. 발견된 결함 (Task D)

심각도: P0=운영 결과 오염/무응답 위험, P1=특정 질의 유형 오답·침묵 실패, P2=품질·비용 저하, P3=잠재 부채.

| ID | 심각도 | 결함 | 증거 (코드 경로 · 실측) | 재현 |
|---|---|---|---|---|
| D-1 | **P0** | dense 인덱스↔쿼리 형태 불일치로 ANN이 seq scan이 됨 | §1 halfvec 식 인덱스 vs `vector_search_repository.py:352` `cosine_distance`(`<=>` on vector). `missing_search_indexes` 감사 실패. 레포에 halfvec 이력 없음 | `EXPLAIN ANALYZE` 54.1s/28.4s (§3). 수정은 별도 승인 작업: (a) 쿼리를 halfvec 캐스트로 정렬+recall 재측정, 또는 (b) `vector_cosine_ops` 인덱스 재구축. 본 감사에서는 무변경 |
| D-2 | **P1** | `game_date`/`team_id` 컬럼 필터가 게임계열 소스에서 dense 후보 0건 침묵 반환 | 실측: PBP 청크 158,857건 `game_date` 컬럼 NULL 전부(meta 보유), `game` 청크 25,314건 중 날짜 컬럼 31건·team_id 0건, highlights 날짜 84/3,520. 필터는 `_scalar_filter_conditions`(`vector_search_repository.py:91-115`)와 본 쿼리 모두 컬럼 기준, BM25 쪽(`rag_search_engine.py:333-334`)은 `meta->>'game_date'` 사용 → 두 레그의 필터 의미 불일치. Hybrid 트레이스 `prod_game_025`/`prod_pbp_028` vector_candidates=0 | 운영 SQL 카운트 + hybrid 트레이스(§2). 회귀: `test_scalar_filter_matches_meta_game_date_rows` (xfail) |
| D-3 | **P1** | 투구 통계 질의가 RULE로 오분류돼 선수 추출이 꺼짐 | `_stat_type`에 `평균자책점` 없음 + `RULE_TERMS`의 `투구` (`query_router.py:79-114,184-204`). 무필터 실측: "2026년 양현종 투구 성적과 평균자책점은?" → RULE_QUERY, player_name=None | `test_pitching_stat_question_is_not_a_rule_query` (xfail) |
| D-4 | P2 | 시즌 단독 증거로 동명이인을 좁히지 않음 | `kbo_entity_resolver.py:60,74`: 팀 필터는 season 없을 때만, 시즌 좁히기는 season AND team일 때만. 실측: 김도영 3명 중 2026 시즌 행 보유는 52605 1명뿐인데도 ambiguous→DOCUMENT. 양현종도 3명 동일 | `test_season_only_evidence_disambiguates_same_name_player` (xfail) |
| D-5 | P2 | "경기 일정"이 구조화 결과 테이블로 승격됨 | `infer_structured_source`의 날짜 분기가 일정/결과 구분 없음 (`query_router.py:61-69`). `rag_ask`는 구조화 결과가 비면 hybrid로 fallback하므로 현재 영향은 제한적이나, 같은 날짜 완료 경기가 있으면 일정 질의에 결과를 답할 수 있음 | `test_game_schedule_question_stays_document` (xfail) / 결과 질의 가드 통과 |
| D-6 | P2 | Dense 단독 결과의 stale 검증 없음 | 병합 시 해시 비교는 양 레그 동시 존재 시에만 (`hybrid_retriever.py:143-148`). 단일 행 내 content↔embedding drift는 감사(두 저장소 대조)도 잡지 못함. 운영 발생 여부는 **NOT VERIFIED** (감사 hash mismatch 0은 저장 해시 간 대조) | `test_dense_only_stale_hit_is_not_merged` (xfail) / 양쪽 레그 가드는 통과 |
| D-7 | P2 | BM25 후보 선택·IDF가 후보 국소 | PG 후보는 키워드별 무순서 `LIMIT` (`rag_search_engine.py:250-291`), IDF/평균길이는 후보 집합 기준(`:114-120`). 정량 영향은 이번 골든에서 분리하지 못함 → **PARTIAL** | 코드 확인. 관련도 순서 없는 절단은 힙 순서 의존 |
| D-8 | P3 | 제목 부스트 누적 곱셈 | 키워드마다 `score *= 1.2` (`rag_search_engine.py:145-146`): 키워드 2개면 최대 1.44배 | `test_bm25_title_boost_applied_once` (xfail) |
| D-9 | P3 | 후보 0건 필터가 ANN 경로로 흘러감 | `_filtered_ids`: count==0 → None (`vector_search_repository.py:130`) 후 본 쿼리 실행 | `test_zero_candidate_filter_short_circuits` (xfail) / 상한 포함 경계 가드 통과 |
| D-10 | P3 | 런타임 핑거프린트 강제 없음 + 미스탬프 잔존 | 검색에 모델/핑거프린트 일치를 강제하는 경로 없음. 현행 ACTIVE 미스탬프의 현행 빌드 소스 약 3,586건 + 이관분 79,609건(검색 대상이나 핑거프린트 없음). 모델 교체 시 혼합 공간 위험은 잠재적 | Task A 분포 실측. 발생 현재 없음(스탬프분 단일 모델): **PARTIAL** |
| D-11 | P3 | RRF 파라미터 미검증 | `k=2`, dense 가중 2.0. 산수상 dense 단독 1위(0.667) > 양쪽 3위(0.600). 품질 영향 ablation 없음 | **NOT VERIFIED** (본 감사 범위에서 랭킹 캡처 ablation 미실행) |

D1(20k 경계)에 대한 정정: 20,000 초과는 "임의 잘림"이 아니라 `_filtered_ids`가 None을 반환해 필터付き ANN 쿼리로 전환됩니다. 격리 PG에서의 20,001/100k 실행계획은 Docker 부재로 **NOT VERIFIED**이며, 경계 로직 자체는 단위 테스트로 고정했습니다.

## 6. StructuredRetriever 확장 타당성 (Task E)

| 소스 | 스키마/커버리지 실측 | SQL-only 적합 질의 | DOCUMENT/MIXED 유지 | 판단 |
|---|---|---|---|---|
| `player_movements` | 6,585행, 2009~2026-12-03, 선수 연결 98%, 팀 연결 100%. 날짜·유형(section)·`canonical_team_id`·`player_basic_id` 인덱스 존재. 청크 13,812 | 이적/FA/웨이버 여부, 날짜·선수·구단·유형 조회, 기간 내 이동 목록 | 서술형 이적 사유(`remarks` 자유문) → MIXED | **1순위 조건부 GO**: 선수명+날짜 질의 정확도 높음. 단 `player_name`에 포지션 표기 포함, `player_basic_id` 미연결 139행 처리 필요 |
| `game_play_by_play` | 4,629,209행/12,328경기, 2008~2026. `player_id` 연결 25.7%만, 나머지는 타자/투수 이름 텍스트. `(game_id, inning)` 인덱스 존재 | 날짜+타자 타석 결과, 이닝·이벤트타입 필터, 경기 내 집계 | 흐름 설명("어떻게 역전했나") → MIXED. 동명이인 타석은 이름 텍스트 매칭 한계 | **2순위 조건부 GO**: 특정 이벤트 조회는 SQL, 서술은 혼합. 이름 기반 조회는 D4 리졸버 개선이 선행 |
| `game_highlights` | 3,520행/361경기뿐(전체 PBP 경기의 2.9%), 타입·WPA·tags 보유 | 경기·타입·태그별 목록/선별 | "빅플레이는?" 같은 의미 질의 → DOCUMENT/MIXED가 본질 | **3순위 보류**: 커버리지 자체가 희소해 투자 효율 낮음 |

공통: 세 소스 모두 트래픽 유형 분포는 Task C 공백으로 **미확인**이므로, 착수는 소스별 질의 템플릿 5~10종의 라우팅 회귀 테스트와 함께해야 합니다.

## 7. 테스트 결과

| 실행 | 결과 |
|---|---|
| 신규 감사 회귀 `tests/services/test_rag_correctness_audit_20261207.py` | **3 passed, 7 xfailed(strict)** — 통과 3건은 이미 올바른 경계/가드, xfail 7건은 위 D-2/D-3/D-4/D-5/D-6/D-8/D-9 고정 |
| 기존 라우터·구조화·인덱스계약·임베딩 `pytest -q -n 2` | **47 passed** |
| 공식 감사 CLI `audit_rag_index --json` | exit 1 (`consistent=false`, missing=[dense vector index]; damage/incomplete 0) |
| Task B 골든 평가 | §2 표. BM25/Structured 전수, Dense/Hybrid 부분집합(사유는 §2 프로토콜) |
| 전체 스위트 | 미실행 (감사 범위 외, 코드 무변경이므로 회귀 위험은 신규 테스트 파일로 한정) |

## 8. 미검증 항목 및 제약

- 격리 PostgreSQL 실행계획(20,001/100k 경계): **BLOCKED** — 이 Mac에 Docker 없음. 로직 경계는 단위 테스트, PG 계획은 후속 격리 환경에서.
- `rag_ask` 전체 경로·LLM 답변 품질·생성 시간: **NOT VERIFIED** — 실행 시 원장에 이벤트가 쓰여 기준선이 오염되고 API 비용이 발생합니다. 별도 승인 하에 표본 실행 필요.
- 동시 부하·커넥션 대기·p99: **NOT VERIFIED** (동시성 1, n=30).
- RRF ablation: **NOT VERIFIED** (랭킹 목록 캡처 후 오프라인 융합 재계산으로 수행 가능).
- Dense/Hybrid 전체 30건 품질: **PARTIAL** — seq scan 재실행 부하를 피하기 위해 부분집합+`EXPLAIN`으로 대체. D-1 해소 후 전체 재측정 필수.
- halfvec 인덱스의 생성 주체/시점: **NOT VERIFIED** — 레포·문서에 이력 없음. 운영 변경 이력 확인 필요(누가 왜 ivfflat를 교체했는지).
- BM25 cold/warm·변형 순서 편향: §2 timings는 변형 간 직접 비교에 편향 존재.

## 9. Go / No-Go 및 다음 Phase

| 결정 | 판정 | 근거 |
|---|---|---|
| PostgreSQL 단일 정본 유지 | **GO** | 손상 0, 신원/해시 계약 유지 확인 |
| 검색 엔진 교체(Qdrant/Milvus/ES 등) | **NO-GO** | 병목은 엔진이 아니라 인덱스↔쿼리 형태 불일치(D-1)와 필터 컬럼(D-2)로 특정됨 |
| 현행 dense 경로 유지 | **NO-GO** | D-1 해소 전 dense는 seq scan 또는 0건 침묵 실패 |
| Hybrid 전체 (BM25 구제 포함) | **조건부 GO** | exact-path와 BM25 leg는 실측으로 동작. 단 dense 기여도는 소스별 상이 |
| Structured 확장 | **조건부 GO** (movements→PBP→highlights) | §6. 착수 전 D-4(리졸버) 개선 권장 |
| RRF 파라미터 변경 | **NO-GO** | ablation 없이 변경 금지 |
| 운영 준비 완료 선언 | **NO-GO** | 트래픽 1건, 답변 품질 미검증, holdout 없음 |

### 다음 개발 작업 (단일 최우선)

**D-1 해소 — dense 인덱스와 저장소 쿼리 형태 정렬 (별도 승인 변경작업).** 근거: 유일한 P0이며, 지연(seq scan)과 감사 실패(exit 1)의 직접 원인이고, 뒤이은 전체 품질 재측정의 전제입니다. 선택지는 (a) 저장소 질의를 halfvec 캐스트 형태로 바꾸는 코드 변경(halfvec 양자화 recall·ef_search 재측정 동반) 또는 (b) `vector_cosine_ops` 인덱스를 재구축하는 운영 변경(WSL 메모리 제약 하의 구축 절차 준수)이며, 어느 쪽이든 변경 전후 Recall@5·p95 비교를 게이트로 합니다. 그 다음 순서: D-2 필터 컬럼 정합(game_date를 meta에서 읽거나 빌더가 컬럼을 채우기) → D-3/D-4 라우팅 → holdout 동결 → 트래픽 수집 재개.

## 10. 실행 명령 및 환경

```bash
# 인벤토리 (읽기 전용 트랜잭션, statement_timeout 적용)
./venv/bin/python /private/var/folders/8w/tldgpcz57b7cv9jgmhg3w9lc0000gn/T/opencode/rag_audit_inventory.py
./venv/bin/python /private/var/folders/8w/tldgpcz57b7cv9jgmhg3w9lc0000gn/T/opencode/rag_audit_indexes.py
./venv/bin/python /private/var/folders/8w/tldgpcz57b7cv9jgmhg3w9lc0000gn/T/opencode/rag_audit_explain2.py

# 공식 감사 (exit 1 = dense 인덱스 누락)
./venv/bin/python -m src.cli.rag.audit_rag_index --json

# 골든 평가 (BM25 전수 CLI)
./venv/bin/python -m src.cli.rag.evaluate_rag_retrieval \
  --dataset Docs/references/rag_golden_queries.json --variant bm25

# 감사 회귀 테스트
./venv/bin/python -m pytest tests/services/test_rag_correctness_audit_20261207.py -q
./venv/bin/python -m pytest tests/services/test_query_router_structured.py \
  tests/services/test_structured_retriever_sources.py \
  tests/services/test_rag_search_index_contract.py \
  tests/services/test_embedding_service.py -q -n 2
```

측정 환경: 로컬 Mac → Tailscale 경유 운영 PostgreSQL 16.16/pgvector 0.8.7, 동시성 1, 임베딩 캐시 읽기 전용 패치. Task B/Dense/Hybrid 상세 수치는 §2·§3, 원본 JSON은 감사 세션의 임시 산출물에 보존했습니다.

## 11. 후속 조치 — D-1 해소 (2026-12-07 실행)

선택: **(a) 쿼리 형태를 halfvec 캐스트로 정렬** (운영 DDL 없음, 코드만 변경). (b) 인덱스 재구축은 운영 변경 + WSL 메모리 위험이 있어, halfvec 양자화 품질이 게이트를 통과하는 실측을 전제로 (a)를 택했습니다.

변경 파일:

- `src/repositories/vector_search_repository.py` — `_halfvec_distance_expr()` 신설. 양쪽을 `halfvec(1536)`로 캐스트한 코사인 거리 텍스트 절(`CAST(embedding AS halfvec) <=> CAST(CAST(:qv_text AS vector) AS halfvec)`)로 ORDER BY. 질의 벡터는 텍스트 바인드로 전달(서버 캐스트)하는데, 이는 SQLAlchemy `cast(..., HALFVEC)`의 바인드 프로세서 체이닝이 문자열을 거부하는 것을 실측으로 확인했기 때문입니다. 스코어는 로더에서 `1 - distance`로 계산.
- `src/services/rag_search_index_contract.py` — dense 요구조건을 현재 쿼리 형태(halfvec 식 인덱스)에 결합. `vector_cosine_ops` 인덱스는 이제 충족으로 세지 않습니다(양쪽 수용이 D-1의 사각지대를 만들었으므로).

게이트 결과 (변경 후, 골든 30건 전수 Dense/Hybrid, 임베딩 캐시 쓰기 패치):

| 변형 | Recall@5 | MRR | Hit | p50 | p95 | max |
|---|---|---|---|---|---|---|
| Dense (변경 전 exact 부분집합 22) | 0.972 | 0.864 | 1.000 | 551ms | 4,274ms | 6,589ms |
| **Dense (변경 후 전수 30)** | **0.9462** | **0.8667** | **0.9667** | 707ms | 7,712ms | 8,528ms |
| Hybrid (변경 전 exact 22 + seq 3) | 0.972 / 1.000 | 0.871 / 1.000 | 1.000 | 221ms | 534ms / seq max 7,148ms | — |
| **Hybrid (변경 후 전수 30)** | **0.9795** | **0.9056** | **1.000** | 428ms | 1,343ms | 1,346ms |

해석:

- Dense 전수 0.9462의 적자는 highlight 부분 회수(0.385)와 D-2로 인한 PBP 0건 두 건뿐입니다. halfvec 양자화/HNSW 근사로 인한 품질 하락은 관찰되지 않았습니다.
- 공식 감사 `audit_rag_index` 재실행: **exit 1 → exit 0**, `missing_search_indexes=[]`, `consistent=true`.
- 남은 꼬리: 소스 필터가 강한 Dense 단독 질의는 플래너가 HNSW 스캔 대신 Bitmap Heap Scan + 정렬을 선택해 cold 힙 읽기 때문에 수 초가 걸릴 수 있습니다(`EXPLAIN` 실측: batting 소스 7.3s cold → season 필터 시 74ms warm). 정확도는 exact에 가깝지만 cold 캐시 지연은 잔존 위험입니다. pgvector 0.8.7의 iterative index scan은 후속 평가 대상(NOT VERIFIED).
- D-2(`game_date` 컬럼), D-3/D-4(라우팅)는 본 조치 범위 외이며 다음 순서 그대로입니다.

롤백: 본 변경은 코드만으로 되돌릴 수 있습니다(인덱스 무변경). 되돌리면 seq scan 상태로 복귀하므로 롤백 시 감사 exit 1이 재발합니다.

## 12. 후속 조치 — D-2 해소 (2026-12-07 실행)

진단 확정 (운영 실측): 게임계열 청크의 날짜는 `meta->>'game_date'`에 100% 있으나 컬럼 보유율은 PBP 0/158,857, game 31/25,314, highlights 84/3,520, lineups 1,653/28,846이었습니다. 빌더는 현재 컬럼도 채우지만(구 빌드분 미소급), dense 필터가 컬럼만 봐서 date 질의에서 후보 0건이 침묵 반환됐습니다. `game` 청크는 팀을 meta의 `home_team`/`away_team`으로만 보유합니다.

변경 (`src/repositories/vector_search_repository.py`만, 데이터 쓰기 없음):

- `_game_date_condition()`: `game_date` 컬럼 **또는** `meta->>'game_date'` (meta 날짜 인덱스 존재) 일치로 판정. 스칼라 좁히기(`_scalar_filter_conditions`)와 본 쿼리 필터 양쪽에 적용.
- `_team_condition()`: `team_id` 컬럼 **또는** meta `home_team`/`away_team` 일치. `game` 청크의 양 팀 모두 매칭.

게이트 결과 (골든 30건 전수, §11 측정 스크립트 재실행):

| 변형 | Recall@5 | MRR | Hit | empty | p95 |
|---|---|---|---|---|---|
| Dense (§11 후) | 0.9462 | 0.8667 | 0.9667 | 1 | 7,712ms |
| **Dense (D-2 후)** | **0.9795** | **0.9000** | **1.000** | **0** | 5,411ms |
| Hybrid (§11 후) | 0.9795 | 0.9056 | 1.000 | 0 | 1,343ms |
| **Hybrid (D-2 후)** | **0.9795** | **0.9056** | **1.000** | **0** | **987ms** |

- Hybrid 트레이스에서 dense 후보가 복원됐습니다: `prod_pbp_028` 0→9건, `prod_game_025` 0→5건, `prod_game_026` 0→5건, `prod_highlight_027` 15건.
- 남은 Dense 꼬리(p95 5.4s)는 §11의 cold Bitmap Heap Scan 문제이며 D-2와 무관합니다.
- 회귀 테스트: meta 날짜 테스트의 xfail 해제(통과로 전환) + 팀 조건 테스트 신규 추가. 감사 테스트 파일 전체 **5 passed, 6 xfailed** (잔여 xfail은 D-3/D-4/D-5/D-6/D-8/D-9).

롤백: 코드만 되돌리면 됩니다. 데이터 백필(컬럼 채우기)은 인덱스 효율을 위한 별도 선택 사항이며 본 조치에 포함하지 않았습니다.

## 13. 후속 조치 — D-3/D-4 해소 (2026-12-07 실행)

변경:

- **D-3** (`src/services/query_router.py`): 통계 사전에 `평균자책점 → era`와 `타격 성적`/`투구 성적` 구(phrase)를 추가. 그동안 "2026년 양현종 투구 성적과 평균자책점은?"은 `투구`가 RULE_TERMS에 있어 RULE_QUERY로 분류되고 선수 추출까지 꺼졌습니다. 이제 STAT_QUERY + era로 분류됩니다. (`투구` 자체는 RULE_TERMS에 잔존 — "투구 시간 제한 규정" 같은 규정 질의는 기존대로 RULE이며 라우팅 골든으로 회귀 확인)
- **D-4** (`src/services/kbo_entity_resolver.py`): 시즌 단독 증거로 동명이인을 좁히도록 변경. 기존에는 season AND team일 때만 시즌 행으로 좁혔습니다. 시즌 행을 가진 후보가 여럿이면 여전히 ambiguous로 남깁니다(추측하지 않음).

게이트 (변경 전 → 후):

| 검증 | 결과 |
|---|---|
| 라우팅 골든 100건 (`evaluate_rag_routing`) | intent/route/entity accuracy **1.0 → 1.0**, false positive 0 (무회귀) |
| 무필터 실경로 프로브 "김도영의 2026시즌 타격 성적을 알려줘" | DOCUMENT(ambiguous) → **STAT_QUERY + STRUCTURED, player_id=52605** |
| 무필터 프로브 "2026년 양현종 투구 성적과 평균자책점은?" | RULE_QUERY → **STAT_QUERY, STRUCTURED** (단, 선수 동명이인 3명 중 2026 행 보유가 여럿이라 ambiguous 유지 — hybrid fallback이 정상 경로) |
| 감사 회귀 테스트 | D-3/D-4 xfail 2건 해제 → 통과. 파일 전체 **7 passed, 4 xfailed** (잔여: D-9 0건 폴스루, D-6 dense 단독 stale, D-5 일정 승격, D-8 제목 부스트) |
| 관련 스위트 | router/structured/hybrid/rag-service 합산 **44 passed, 4 xfailed**, ruff clean (C901은 시즌 좁히기를 헬퍼로 분리해 해소) |

잔존 (의도적): 시즌 정보가 없는 동명이인 프로필 질의("양현종 선수의 프로필은?")는 여전히 ambiguous → DOCUMENT(hybrid가 답함). 이는 추측을 거부하는 현 설계의 귀결이며, 필요 시 "현역 우선" 같은 별도 정책 결정이 필요합니다.

## 14. 후속 조치 — D-5/D-9/D-8 해소와 D-4 상호작용 회귀 수정 (2026-12-07 실행)

변경:

- **D-5** (`query_router.infer_structured_source`): 날짜만으로 structured game에 승격하던 것을, 질의에 `일정`이 있으면 승격하지 않도록 변경. 라우팅 골든 100건 무회귀(intent/route/entity 1.0 유지).
- **D-9** (`vector_search_repository._filtered_ids`): 후보 0건을 None(ANN 폴스루) 대신 `[]`로 반환해 빈 IN 절로 즉시 종료. 20,000건 상한 포함 경계는 기존대로.
- **D-8** (`rag_search_engine.RagSearchEngine.search`): 제목 부스트를 키워드당 누적(1.2ⁿ)에서 문서당 1회로 변경. BM25 골든 지표는 동일(Recall@5 0.9462, MRR 0.7911 재현).

**D-4 상호작용 회귀의 발견과 수정**: 위 변경들을 평가하는 과정에서 Hybrid Recall@5가 0.9795→0.9128로 떨어진 것을 발견했습니다. 원인은 D-4의 시즌 좁히기가 해소된 선수 ID를 Hybrid의 엄격한 `player_id` 필터로 전달하면서, 선수 링크가 NULL인 PBP 청크(2015-10-19 전건 NULL)가 양 레그에서 탈락해 `prod_pbp_028`이 빈 결과가 된 것입니다. 수정: `HybridRetriever._merge_retrieval_filters`가 game/game_highlights/game_play_by_play 소스에 대해 병합 **후**에도 `player_id`를 제거하도록 변경(기존 팀/시즌 제거는 병합 전이라 명시 필터에 재추가되는 문제가 있었으나, 이번 범위에서는 player_id만 후단 제거로 한정).

수정 후 게이트 (골든 30건 전수):

| 변형 | Recall@5 | MRR | Hit | empty | p95 |
|---|---|---|---|---|---|
| Hybrid (D-2 후, §12) | 0.9795 | 0.9056 | 1.000 | 0 | 987ms |
| Hybrid (본 조치 중간, 회귀) | 0.9128 | 0.8556 | 0.9333 | 1 | 884ms |
| **Hybrid (본 조치 후)** | **0.9462** | **0.8889** | **0.9667** | **0** | **871ms** |

잔여 miss 2건 중 1건(`prod_highlight_027`, top-5 절단)은 기존 그대로이고, 다른 1건(`prod_pitch_007`)은 **데이터 드리프트**입니다: 원본 테이블에서 박세웅의 2026 투구 행은 LT 포수 64021 아래에만 존재하고, 투수 1784(골든 정답 청크 보유)에는 시즌 행이 없습니다. 김현수도 2733(LT 투수 오기재)/76290(KT 좌익수, 2015 타격 행 보유) 같은 복제·오염이 실측됐습니다. 즉 리졸버는 현행 원본 기준으로는 맞게 동작하며, 골든 라벨(1784 청크)이 현행 원본과 어긋난 상태입니다. 골든셋 라벨은 본 조치에서 수정하지 않았고(라벨 변경은 별도 검토), 선수 레지스트리 중복·오염은 데이터 정비 과제로 분리합니다.

테스트: 감사 파일 **8 passed, 1 xfailed** (잔여 xfail은 D-6 dense 단독 stale 1건). 관련 스위트 합산 72 passed. ruff clean (D-5의 return 증가는 조건 결합으로 해소).

## 15. 후속 조치 — D-6 해소 (2026-12-07 실행)

사전 측정: ACTIVE·임베딩 보유 청크 979건 표본에서 저장 해시 누락 0건, 재계산 해시 불일치 **0건**. 즉 재계산 대조를 강제해도 대량 오탐 탈락이 없습니다.

변경 (`src/services/hybrid_retriever.py`의 `_merge_dense_results`): 모든 dense 히트에 대해 `chunk_content_hash(title, content)`를 재계산해 서빙 해시와 대조하고, 불일치 시 stale로 보고 버립니다(경고 로그). 단일 저장소에서는 sparse/dense가 같은 행을 읽어 기존 상호 해시 비교가 공허해졌으므로, 이 재계산이 실질적인 stale 방어선이 됩니다. 해시가 없는 행(미측정)은 검증 불가로 보고 유지합니다(운영 표본에서 0건).

게이트 (골든 30건 전수 Hybrid 재측정): Recall@5 **0.9462**, MRR **0.8889** — §14와 동일(오탐 탈락 없음), empty 0. p95는 실행 간 편차(871ms→1,761ms, warm p95 1,033ms)로 cold 캐시 영향을 받습니다.

테스트: dense 단독 stale xfail 해제→통과, fresh 히트 유지 가드 신규 추가. 감사 파일 **10 passed, 0 xfailed** — 감사에서 고정한 결함 7건(D-2/D-3/D-4/D-5/D-6/D-8/D-9) 전부 해소 상태가 됐습니다.

잔존: 질의↔문서 임베딩 핑거프린트 런타임 일치 강제는 본 조치에 포함하지 않았습니다(D-10, 모델 교체 시점의 잠재 위험으로 유지). 선수 레지스트리 중복·오염(§14의 박세웅/김현수 사례)은 데이터 정비 과제로 남습니다.

## 16. 정정 (2026-12-14) — D-1 해소의 형태 선택은 철회됐다

§11의 D-1 해소는 저장소 쿼리를 halfvec 캐스트로 정렬하는 선택 (a)였고, 그것은
그 시점 카탈로그의 유일한 dense 인덱스가 halfvec HNSW였기 때문입니다. 그 인덱스는
**2026-12-13 운영 DB가 2026-11-02 18:39 스냅샷으로 복원되면서 사라졌고**, 복원본은
11-28의 `idx_rag_chunks_embedding_ivfflat`(`vector_cosine_ops`, lists=100, valid)을
들고 있었습니다. 코드는 halfvec 캐스트를 유지해 **같은 불일치가 반대 방향으로**
재발했고(실측: halfvec 형태 `Parallel Seq Scan`, plain vector 형태 `Index Scan`),
2026-12-14에 쿼리를 plain `vector` 형태로 되돌렸습니다.

따라서 §11의 "`vector_cosine_ops` 인덱스는 이제 충족으로 세지 않습니다"와 그
변경 파일 목록은 **현행 계약이 아닙니다.** 현행은 `src/constants.py`의 단일 선언
(`RAG_DENSE_VECTOR_TYPE`/`RAG_DENSE_DISTANCE_OPERATOR` → 유도된
operator class)을 질의식과 감사 계약이 함께 읽는 구조이고, `006`이 operative
마이그레이션, `007`은 은퇴 형태의 기록입니다. 상세와 전환 표는
`ANN_CONTRACT_RECOVERY_20261207.md` §6에 있습니다.

§11의 **측정값 자체는 그 시점 기록으로 유효**합니다(halfvec HNSW에서 Recall@5
0.9462 / MRR 0.8667). 다만 현재 카탈로그 기준 품질은 재측정 대상이며, 이 문서의
수치를 현행 성능으로 인용해서는 안 됩니다.
