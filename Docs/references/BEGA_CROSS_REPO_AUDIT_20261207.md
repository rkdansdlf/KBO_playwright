# BEGA Cross-Repository RAG Integrity & Player Registry Audit (2026-12-07)

> **현황 (2026-12-17 갱신)**
> - §10의 "조건부 GO" 4건 중 (1) 릴리스→main 병합은 12-13~14에 완료돼 fast-forward 대기다(`RELEASE_TO_MAIN_MERGE_REVIEW_20261208.md` §8), (3) 스탬프 통일 설계는 문서화되고 백필도 끝났다(`D10_STAMP_UNIFICATION_DESIGN_20261210.md`).
> - (2) 격리 PG 리허설과 (4) holdout 동결은 미완료다. holdout 파일은 저장소에 없다(12-17 확인).
> - 선수 병합은 박세웅 LT `1784`→`64021`만 실행됐고(12-14), 일괄 1,309 페어는 NO-GO 유지다.

범위: KBO_playwright(`release/phase1-5-production-readiness`)와 bega_AI(`main`)의
최신 로컬·원격 커밋, D-6/D-10 실제 반영 상태, 선수 레지스트리 전수 실측,
크로스 레포 계약 대조. 운영 PostgreSQL은 읽기 전용(`BEGIN TRANSACTION READ ONLY` +
statement_timeout)으로만 조회했고 운영 데이터는 변경하지 않았습니다.
자동 push/merge/deploy/reset은 수행하지 않았습니다.

관련 선행 문서(보존, 본 보고서로 대체하지 않음):
`RAG_PRODUCTION_BASELINE_20261207.md`(§5 결함표, §15 D-6 해소),
`PLAYER_REGISTRY_AUDIT_20261207.md`, `PLAYER_IDENTITY_CONTRACT.md`,
`RAG_HOLDOUT_DESIGN_20261207.md`.

## 1. Repository Reconciliation (Task A)

실행 명령(양쪽 공통): `git status --short`, `git branch --show-current`,
`git remote -v`, `git rev-parse HEAD`, `git log -15 --oneline`, `git fetch origin`,
`git rev-parse origin/main`, `git log --left-right --oneline HEAD...origin/main`,
`git diff --stat origin/main...HEAD`.

### 1.1 KBO_playwright

| 항목 | 값 |
|---|---|
| 로컬 HEAD | `eb6a1ea99f6277d81f72ea19f6177d705bc27f69` (`release/phase1-5-production-readiness`, "DLQ exhausted 43행 처분 기록") |
| origin/main | `a1a18db9226bedc632114787807b128179eeedb9` |
| merge-base | `f6f91a80356b5144ac59a182d3c23682c9d2c3a7` |
| ahead/behind (HEAD...origin/main) | **39 ahead / 16 behind** — 분기 상태 |
| 원격 feature branch | `origin/release/phase1-5-production-readiness` = `eb6a1ea9` (HEAD와 동일) |
| 작업 트리 | 운영자 미커밋 변경 존재(`COMPOSE_IMAGE_LOCK.md` 수정, staging compose/runbook/verify 파일·`tests/verification/` 신규) — 본 감사에서 건드리지 않음 |

상태 판정: HEAD 커밋들은 feature branch에 **PUSHED** 됐고 로컬에도 **COMMITTED** 돼 있으나
**origin/main에는 MERGED 되지 않았습니다**. 따라서 공개 main을 보고 D-6 등을
"미반영"으로 판단하면 틀립니다(§3 참조). 운영 이미지 digest는 자체 빌드 이미지라
`COMPOSE_IMAGE_LOCK.md`에 핀 없음 — 이 Mac에서 실행 중인 스케줄러/API 프로세스도 없어
**DEPLOYED(어떤 SHA가 떠 있는지)는 NOT_VERIFIED**입니다. 운영 DB의
`rag_chunks.max(indexed_at)=2026-12-06 22:16`로 야간 잡이 어제 돌았음은 확인되나
그것이 어느 SHA인지까지는 증명하지 못합니다(PRODUCTION_VERIFIED는 데이터 신선도로 한정).

### 1.2 bega_AI (`/Users/mac/Project/KBO_platform/bega_AI`)

| 항목 | 값 |
|---|---|
| 로컬 HEAD | `4a466cdb291f98013f842bb6d605708086793d2d` (`main`, "fix(smoke): 스트림 재시도 예외…") |
| origin/main | `e2f4964f006f7941227c3334a9490b13458b875f` ("fix(phase6): harden RAG lifecycle allowlist and KBO game_status contracts (#41)") |
| 뒤처짐 | **origin/main이 2커밋 앞** (`e2f4964`, `c591949` OpenAPI 동기화) |
| 작업 트리 | clean |

즉 이 Mac의 bega_AI 로컬은 공개 main보다 뒤처져 있습니다. `app/core/game_status.py`는
로컬에 없고 origin/main에만 있습니다. 본 감사에서는 체크아웃/리셋을 하지 않고
`git show origin/main:<path>`로 원격본을 확인했습니다. bega_AI 테스트는 이 세션에서
**실행하지 않았습니다**(stale base에서 돌려 성공으로 보고하지 않음). 배포 SHA는
이 환경에서 확인할 수 없어 **NOT_VERIFIED**입니다.

### 1.3 감사 결함 D-1~D-11의 반영 상태

기준: KBO HEAD(릴리스 브랜치) vs origin/main 코드 대조 + `RAG_PRODUCTION_BASELINE_20261207.md` §5/§15.

| ID | 내용 | HEAD(릴리스) | origin/main | 판정 |
|---|---|---|---|---|
| D-1 | dense 인덱스↔쿼리 형태(halfvec) | `vector_search_repository.py` halfvec 12건 (`4ff4ed47`) | halfvec 0건 | COMMITTED+PUSHED(feature), **main 미반영** |
| D-2 | 게임계열 필터(meta game_date) | 수정됨(회귀 통과) | 미반영 | 상동 |
| D-3 | 투구 질의 RULE 오분류 | 수정됨 | 미반영 | 상동 |
| D-4 | 동명이인 시즌 증거 좁히기 | 수정됨 | 미반영 | 상동 |
| D-5 | 경기 일정 STRUCTURED 승격 | 수정됨 | 미반영 | 상동 |
| D-6 | dense 단독 stale 재해시 | **구현됨** (`4ff4ed47`, §3) | **없음** | 상동 |
| D-7 | BM25 후보/IDF 국소성 | PARTIAL(미해소, §5 D-7) | — | 잔존 |
| D-8 | 제목 부스트 누적 | 수정됨 | 미반영 | 상동 |
| D-9 | 0건 후보 ANN 폴스루 | 수정됨 | 미반영 | 상동 |
| D-10 | 런타임 핑거프린트 강제 | 미구현(§5) | bega_AI 게이트 존재하나 스탬프 불일치로 활성화 불가 | **잔존(양쪽)** |
| D-11 | RRF 파라미터 ablation | 미실행 | — | NOT_VERIFIED |

"gated" 상태 구분 요약: D-2/D-3/D-4/D-5/D-6/D-8/D-9는 "해소"가 코드 기준으로는
**릴리스 브랜치 한정**이며, main 병합과 운영 배포는 별개 승인 사안입니다.

## 2. Existing Implementation Inventory (Task B) — 재사용 목록

신규 개발 전에 실제 존재를 확인한 것들입니다. 중복 구현 대상에서 제외합니다.

KBO_playwright(HEAD 실존 확인): `src/services/hybrid_retriever.py`,
`structured_retriever.py`, `embedding_service.py`(기본 모델
`perplexity/pplx-embed-v1-4b`, `EMBEDDING_TARGET_DIMENSION=1536`),
`rag_incremental_selection.py`, `rag_search_index_contract.py`,
`rag_query_log.py`(+`rag_query_events`), `rag_index_identity.py`
(`chunk_content_hash`), `rag_index_lifecycle.py`, `player_id_resolver.py`,
감사 회귀 `tests/services/test_rag_correctness_audit_20261207.py`.

bega_AI(origin/main 실존 확인): `app/core/retrieval.py`,
`retrieval_policy.py`, `embedding_generations.py`, `request_scope.py`,
`rag_readiness.py`, `game_status.py`, `app/tools/database_query.py`,
migrations `007`(generations)·`009`(chunk embeddings)·`010`(index_status),
PostgreSQL+pgvector integration CI(`e2f4964`에서 `.github/workflows/ci.yml` 추가),
`tests/test_rag_lifecycle_pg.py`, `tests/test_game_status_contract.py`.

## 3. D-6 Verification (Task E)

결론: **D-6 재해시는 실제로 존재합니다. 단 KBO 릴리스 브랜치(`4ff4ed47`)에만 있고
공개 main에는 없습니다.** 조회 시점 차이가 아니라 브랜치 차이입니다.

- KBO HEAD `hybrid_retriever.py::_merge_dense_results`: 모든 dense 히트에 대해
  `chunk_content_hash(title, content)`를 재계산해 저장 해시와 대조하고 불일치 시
  경고 로그와 함께 버립니다. origin/main본에는 이 블록이 없습니다.
- bega_AI generations 경로(`retrieval.py::_physical_sql_parts`, origin/main):
  `e.content_hash IS NOT DISTINCT FROM r.content_hash` 조인으로
  "임베딩 시점 해시 vs 현재 저장 해시"를 대조합니다. 즉 **저장 해시 간 대조는 이미
  있습니다**(중복 구현 금지 구간).
- bega_AI inline 경로: 재해시 없음. `similarity_search`는 세대 게이트
  (`generation_filter_sql`)를 켜도 컬럼 스탬프만 봅니다. **inline 방어는 KBO 쪽보다 약합니다.**

사례별 판정:

| 사례 | KBO HEAD | bega_AI generations | bega_AI inline |
|---|---|---|---|
| dense 단독 stale hit | 제거(재해시) | 조인 탈락 | **잔존** |
| sparse/dense 저장 해시 불일치 | 제거(기존 상호 대조 유지) | 해당 없음(단일 저장소 조인) | **잔존** |
| 현재 콘텐츠 vs 저장 해시 불일치 | 제거(재해시) | **미탐지**(양쪽 다 저장 해시) | **미탐지** |
| 해시 누락 | 통과 유지(`if served_hash and …` — 검증 불가로 취급) | `IS NOT DISTINCT`로 NULL끼리는 통과 | 통과 |
| 콘텐츠·해시 최신, 임베딩만 구형 | 미탐지(핑거프린트 별도, D-10) | 탐지 가능(세대 조인+차원) | 게이트 시에만(§5 제약) |

운영 표본(§15, 979건)에서 불일치 0건이었다는 기록은 선행 문서의 측정이며,
본 세션에서는 재측정하지 않았습니다.

## 4. Player Registry Integrity Audit (Task C) — 독립 재현

방법: 운영 DB 읽기 전용 SELECT (스크립트 2종, 본 보고서 §9 명령 참조).
이름만으로 병합하지 않았고 운영 데이터는 변경하지 않았습니다.

실측 합계가 선행 감사와 일치함을 독립 확인했습니다:
`player_basic` 8,066행(legacy <10000: 1,714 / modern 50000–899999: 5,403 /
pseudo ≥900000: 919 / 중간 30), `status='NOT_FOUND'` 1,615행,
`birth_date` 보유 2행, 중복 이름 클러스터 1,837개·4,870행·최대 125개.

### 4.1 박세웅 (64021 / 1784)

전수 7행: 1784(LT·투수·retired), 64021(LT·**포수**·active),
2153(SS·투수), 65844(SS·투수), 62926(NC·포수), 76446(팀 없음·NOT_FOUND 스텁),
900820(pseudo·투수).

- 1784: 투구 시즌 11행 2015–2025 LT.
- 64021: 투구 시즌 15행 2014–2026 KT/LT (+타격 1행 2015 LT). 기본 행 포지션 "포수"는
  투수 기록과 모순 — 오기재로 판정합니다.
- **충돌 11쌍 실측**: 2015–2025 각 연도 (LT, KBO1) 행이 두 ID에 모두 존재합니다.
  64021에만 있는 행은 2014 KT KBO2, 2018 LT KBO2, 2026 LT KBO1 입니다.
- 판정: **동일 인물 이중 등록 확정**(시즌·팀·레벨이 겹치는 완전 중복 구간 +
  64021의 불가·1군 투구 연속성). 병합 도구는 충돌 페어 전체를 건너뜁니다(§6).
  62926(NC 포수·타격 2012–2017)은 별개 인물로 취급합니다.

### 4.2 김현수 (2733 / 76290)

전수 6행: 2733(LT→KIA·투수), 76290(KT·좌익수·status=NOT_FOUND),
72442(DB·2010 타격 1행), 56541(스텁), 56664(KIA·투수), 69516(KIA·투수).

- 76290: 타격 시즌 37행 2006–2026 DB/LG/KT. 실존 김현수의 경력과 일치 — **타자 정본**.
  단 기본 행 `status`가 NOT_FOUND로 잘못 남아 있고 팀 표기(KT)는 최신 소속일 뿐입니다.
- 2733: 투구 6행 2019–2025 LT/KIA. **76290과의 관계에서는 별개 인물(정상)** 입니다.
- **신규 발견**: 69516은 투구 13행 2019–2026 LT/KIA(+타격 1행)로 2733과 시즌 구간이
  겹칩니다. 56664는 2026 KIA 투구 1행의 단편입니다. 즉 김현수 **투수 클러스터 안에**
  2733/69516 이중 등록 의심 페어가 있습니다(외부 ID 증거 전에는 판정 보류, REVIEW_ONLY).
  선행 감사는 타자/투수 분리만 논했고 이 투수 내 페어를 지목하지 않았습니다.
- 72442(2010 DB 타격 1행): 76290의 2010 시즌 분할인지 판정 불가 — REVIEW_ONLY 유지.

### 4.3 Root Cause와 재발 방지 (기존 구현 확인)

| RC | 원인 | 상태 |
|---|---|---|
| RC-A | 2026-01-01 대량 적재(6,205행) + 2026-08-06 legacy 적재로 동일 인물이 legacy/modern 양쪽 등록 | 기원 확인(데이터) |
| RC-B | 리졸버 surrogate(≥900000) 자동 등록 — 이름당 다발 생성 | `player_id_resolver.py:1008-1029`에 공식 행 존재 시 거부 가드 확인(F3) |
| RC-C | 병합 도구: 이름-only clean 판정 + 충돌 행 삭제 + 무가드 `--apply` | `merge_duplicate_players.py:119` `KBO_ALLOW_PLAYER_MERGE=1` 필수 + 충돌 페어 전체 스킵 확인(F1/F2) |
| RC-D | 시즌 통계 증거 단계의 자기강화(잘못 연결된 행이 다음 연결을 오염) | 잔존 위험(선행 문서 §7과 동일, 본 감사 범위 외) |
| RC-E | 기본 행 메타 오염(NOT_FOUND 1,615, 64021 포지션, 76290 상태) | 데이터 정비 과제 |

F1–F3 가드는 HEAD에 이미 구현돼 있어 본 세션에서 추가 수정하지 않았습니다.
수정한 코드는 없습니다(운영 읽기 전용 + 중복 개발 금지). 재현/회귀는
`test_player_identity_remediation.py`(4건: 가드 거부, 충돌 스킵+멱등, 백업 롤백,
surrogate 가드)와 `test_audit_player_duplicates.py`(3건)로 §8에서 실행 확인했습니다.

## 5. Cross-Repository Contract Matrix (Task D) 및 D-10 잔여 범위 (Task F)

운영 컬럼 실측: `rag_chunks.embedding_model/dim/version` 컬럼과
`meta->>'embedding_fingerprint'`가 **서로 거의 겹치지 않습니다**
(ACTIVE 365,474행 기준 교차표):

| meta 핑거프린트 | 컬럼 스탬프 | 행수 |
|---|---|---|
| 있음 | 없음 | 281,428 |
| 없음 | 있음 | 82,921 |
| 있음 | 있음 | 851 |
| 없음 | 없음 | 274 |

스탬프 값 자체는 양쪽 모두 단일 모델(`perplexity/pplx-embed-v1-4b`, 1536)이며
버전 표기만 다릅니다(메타 `:rag-v1` vs 컬럼 `embedding_version=2`).
`rag_embedding_generations`와 `rag_chunk_embeddings` 테이블은 운영 DB에 **없습니다**
( `information_schema` 조회 0행) — generations 모드는 이 DB에서는 동작할 수 없습니다.
bega_AI가 이 DB를 보는지(운영 연결 대상)는 이 환경에서 검증하지 못했습니다(NOT_VERIFIED).

| 계약 | 판정 | 근거 |
|---|---|---|
| source_table/source_row_id | MATCHED | 동일 컬럼·자연키를 양쪽이 읽음(KBO 빌더, bega 필터 allowlist) |
| 선수 ID namespace | **CONFLICT** | 단일 namespace 전제와 달리 legacy/modern/pseudo 혼재(§4). 양쪽 모두 오염된 ID를 그대로 소비 |
| content_hash 정규화 | PARTIAL | KBO `chunk_content_hash`=sha256(공백 정규화 title+content). bega는 재계산 없이 저장 해시 동등성만 대조 |
| 임베딩 모델/차원 | MATCHED | 양쪽 기본값 `perplexity/pplx-embed-v1-4b` / 1536 |
| 임베딩 핑거프린트 | **CONFLICT** | meta(282,279 스탬프) vs 컬럼(83,772 스탬프) 거의 서로소(위 교차표) |
| index_version | PARTIAL | KBO 전 행 `rag-v1`. bega PG 경로는 필터 없음, Oracle 경로는 게이트 시 `rag_oracle_active_index_version` |
| lifecycle allowlist | MATCHED | 양쪽 `ACTIVE/INDEXED`, NULL→ACTIVE (KBO `rag_index_identity`, bega `retrieval_policy.RETRIEVABLE_INDEX_STATUSES`) |
| temporal visibility | PARTIAL | bega는 valid_from/to·expires·tombstone 메타 강제(`active_chunk_visibility_clauses`). KBO 리트리버의 동등 강제는 본 감사에서 전수 확인 못 함 |
| game_status | MATCHED (origin/main) | bega `game_status.py`의 canonical 목록이 KBO `src/utils/game_status.py`와 일치. 로컬 bega_AI에는 파일 없음 |
| 메타데이터 필드 | PARTIAL | `meta`/`metadata` 이중 컬럼, bega는 COALESCE 병합. 단일 진실원천 아님 |
| 삭제/tombstone | PARTIAL | KBO는 lifecycle 전이, bega는 `is_active`/`index_status`/tombstone 플래그를 읽으나 전이 계약 공유는 미확인 |
| 임베딩 시점 콘텐츠 신원 | PARTIAL | generations 쓰기는 CAS 대조(`write_embeddings`), inline은 덮어쓰기. KBO는 읽기 시 재해시(릴리스 한정) |
| 캐시 무효화 | NOT_VERIFIED | bega `ingest_cache_invalidation_enabled` 플래그는 있으나 크로스 레포 무효화 계약 미확인 |

D-10 실제 잔여 범위(기존 blue/green 중복 구현 없이):

1. **스탬프 정합이 선행 과제**: bega 게이트(`generation_filter_sql`)는 컬럼을 필터하므로
   지금 켜면 ACTIVE 365,474행 중 컬럼 스탬프 83,772행만 남아 281,428행을 탈락시킵니다.
   게이트 기본값은 False라 현재 피해는 없습니다. 활성화 전에 두 표현 중 하나로 통일 +
   백필이 필요합니다.
2. 운영 DB에 generations 레지스트리(007/009)가 없습니다. 물리 세대 모드를 쓰려면
   마이그레이션 적용이 선행돼야 합니다(미적용 상태에서 모드 전환 시 fail-closed).
3. 질의 임베딩 모델 일치: `similarity_search`는 호출자가 만든 벡터를 받아
   세대 모델과 직접 대조하지 않습니다. 같은 차원의 다른 모델은 스탬프가 있을 때만
   게이트가 막습니다. 미스탬프 행(양쪽 없음 274행 + 게이트 OFF 전체)은 무방비입니다.
4. 요청 중 세대 변경: `_pinned_for_request` + `request_scope`로 요청 내 고정 완료(기존).
   인스턴스 간 캐시 TTL(기본 5s, 0=항상 조회, 최대 300s)은 기존 계약대로입니다.
5. 롤백: generations 모드만 진짜 롤백(물리 공존). inline은 기존 행 생존 범위 내 롤백.

설계할 회귀 테스트(미구현, 다음 Phase): ① 게이트 ON에서 meta-only 행이 탈락하는
현상 고정 테스트 ② 스탬프 통일 후 게이트 ON/ OFF recall 동등성 ③
동일 차원·다른 모델 질의 벡터 거부 ④ 세대 전환 중 요청 고정(`_pinned_for_request`)
⑤ generations CAS stale skip ⑥ TTL 0에서 매 조회 최신 세대 반영.

## 6. Data Repair Dry-run (Task G)

manifest 실존 확인: `data/repair_backups/player_registry_manifest_20261207.csv`
1,837행 = MERGE_CANDIDATE 1,309 / REVIEW_ONLY 528, legacy RAG 청크 합계 2,009.
박세웅·김현수는 모두 REVIEW_ONLY로 자동 병합에서 제외돼 있습니다.
본 세션에서 manifest를 재생성하거나 운영 DB를 수정하지 않았습니다.

Dry-run 검증 근거: `test_player_identity_remediation.py` 4건 통과(§8) —
충돌 페어 무변경, clean 페어 재연결+멱등성, 백업 CSV 역연결·기본 행 복원이
SQLite 픽스처에서 확인됩니다. **격리 PostgreSQL dry-run→apply→rollback 리허설은
BLOCKED** 입니다(이 Mac에 Docker 없음: `docker: command not found`).
통과로 표기하지 않습니다. manifest의 한계: 경기 단위 테이블 FK 열거는
페어 단위 계획(`_plan_pair` 카운트)으로만 있고 행별 목록은 백업 CSV가 적용 시점에
기록하도록 돼 있습니다. 운영 적용 전 페어별 증거 검토가 여전히 필요합니다
(생년월일 보유가 2행뿐이라 MERGE_CANDIDATE는 "증거 충돌 없음"이지 증명이 아닙니다).

## 7. Golden & Production Evaluation (Task H)

- 골든셋 원본 보존: `Docs/references/rag_golden_queries.json` 30건,
  sha256 접두 `5f6688d53d426444`, 본 세션에서 수정하지 않았습니다.
- 선수 오염 영향 라벨은 선행 감사 §6 분류를 독립 실측으로 뒷받침합니다:
  양현종 3632에는 2026 투구 행이 없고 77637에 2007–2026(2026 포함) 행이 있어
  "투구 양현종 SOURCE_DATA_ERROR" 판정이 유지됩니다. 박세웅(1784) 2026 행 부재도
  §4.1 실측과 일치합니다.
- 크롤러 평가(Hybrid Recall@5 0.9462/MRR 0.8889, §15)와 bega_AI 서비스 평가는
  별개입니다. 본 세션에서는 운영 부하 프로토콜(§8 선행 문서) 때문에 골든 평가를
  **재실행하지 않았습니다** — D-6 전후 p95 통제 비교는 미검증으로 남깁니다.
  선행 §15의 "전후 Recall 동일, p95는 cold 편차 큼"은 그 측정 당시 기록입니다.
- `rag_query_events` 1건 독립 확인: 2026-11-28 15:01:36 단일 행
  (route=STRUCTURED, outcome=structured_fallback, measurement_version=NULL).
  판정은 **기록 실패가 아니라 실제 호출 부재**입니다. 근거: 타임스탬프가 배포 검증
  질의 시각과 일치하고 스탬프 이전 행이며, 9일간 누적 0건입니다. 단 bega_AI의
  `record_retrieval_event`는 별도 경로이므로 이 원장 1건으로 bega_AI 트래픽까지
  판단할 수 없습니다.
- Holdout: 설계 문서(`RAG_HOLDOUT_DESIGN_20261207.md`)는 초안(draft) 상태이며
  동결 해시가 없습니다. 동결 전 평가 사용 금지 상태를 유지합니다.
  실사용/테스트 이벤트 분리는 스탬프(`measurement_version`) 유무로만 부분 가능합니다.

## 8. 회귀 테스트 결과 (실행한 것만 보고)

이 Mac(`./venv/bin/python`, 2026-12-07 실행):

| 명령 | 결과 |
|---|---|
| `pytest tests/services/test_rag_correctness_audit_20261207.py -q` | **13 passed** |
| `pytest tests/maintenance/test_player_identity_remediation.py -q` | **4 passed** |
| `pytest tests/maintenance/test_audit_player_duplicates.py -q` | **3 passed** |
| `pytest tests/test_hybrid_retriever.py tests/rag/test_retrievers.py tests/services/test_rag_search_index_contract.py tests/services/test_rag_query_log.py -q` | **43 passed** |
| `ruff check` (hybrid_retriever, player_id_resolver, merge/audit 스크립트) | All checks passed |

실행하지 않은 것: 전체 스위트, bega_AI 테스트(로컬이 origin/main보다 뒤처짐),
골든 평가 재실행, 격리 PG 리허설(Docker 부재 BLOCKED), 운영 부하/p95 측정.

## 9. 실행 명령 (재현용)

```bash
# 저장소 대조 (양쪽)
git fetch origin && git log --left-right --oneline HEAD...origin/main
git diff --stat origin/main...HEAD

# 운영 DB 읽기 전용 감사 (SELECT only)
./venv/bin/python <readonly-audit-script>   # BEGIN TRANSACTION READ ONLY + statement_timeout

# 회귀
./venv/bin/python -m pytest tests/services/test_rag_correctness_audit_20261207.py -q
./venv/bin/python -m pytest tests/maintenance/test_player_identity_remediation.py \
  tests/maintenance/test_audit_player_duplicates.py -q
```

## 10. Go / No-Go (Deliverable 12)

| 항목 | 판정 |
|---|---|
| D-6 (KBO 릴리스 브랜치 코드+테스트) | **GO** — 단 main 병합·운영 배포는 운영자 승인 사안이며 배포 SHA는 NOT_VERIFIED |
| bega_AI inline 재해시 | **NO-GO (이번 Phase)** — 로컬 베이스가 stale. `e2f4964` 반영 후 별도 작업 |
| D-10 게이트/generations 활성화 | **NO-GO** — 스탬프 정합 + 007/009 적용 결정이 선행 |
| 선수 일괄 병합(1,309 페어) | **NO-GO** — §6 근거 유지 |
| 이름난 클러스터 개별 정비 | **조건부** — 박세웅 LT는 충돌 11쌍 값 비교 후, 김현수 투수는 2733/69516 증거 확보 후 |
| 다음 Phase 착수 | **조건부 GO**: (1) 릴리스→main 병합 심사 (2) 격리 PG 리허설 (3) 스탬프 통일 설계 (4) holdout 동결 |

미검증 명시: 배포 SHA(양쪽), bega_AI 운영 연결 DB와 `RAG_EMBEDDING_STORE` 실값,
골든 p95 통제 비교, KBO temporal visibility 전수, 캐시 무효화 계약, 전체 테스트 스위트.
