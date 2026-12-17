# D-10 Stamp Unification Design & Implementation (2026-12-10)

> **현황 (2026-12-17 갱신)**: §5-2 백필은 완료됐다(12-14, `fillable=0`, 충돌 0). 남은 것은
> 1(bega 인제스트 해시 수렴 정책), 3(게이트 활성화), 4(배포)다. 12-17 실측에서
> ACTIVE 365,563 중 모델/차원 스탬프가 없는 행은 398건이다. 007 DDL은 적용됐고
> (`GATE_ACTIVATION_PLAN_20261214.md` §6) 플래그는 아직 꺼져 있다.

범위: 크로스 레포 임베딩 스탬프·content_hash 계약 통일. 근거:
`BEGA_CROSS_REPO_AUDIT_20261207.md` §5, 본 세션 운영 DB 읽기 전용 실측,
KBO_playwright `d061d026` / bega_AI `1ae1436` 코드 대조.

## 1. 실측 증거 (2026-12-10, 운영 DB 읽기 전용)

스탬프 교차표 (ACTIVE 365,474행): meta 핑거프린트만 281,428 / 컬럼만 82,921 /
양쪽 851 / 없음 274. 컬럼 스탬프 행의 소스 분포는 `game_summary` 68,827 중심의
이관 청크가 지배적입니다.

해시 클래스 표본 (클래스당 200행, 판별 표본 별도 401행):

| 클래스 | KBO 알고리즘 일치 | bega 알고리즘 일치 |
|---|---|---|
| meta_only / col_only / both / neither | 각 200/200 | 각 0/200 |
| col_only + 영문 대문자 포함 | 200/200 | 0/200 (casefold 판별) |
| col_only + 출처 행 포함 | 1/1 | 0/1 |

결론: **이 DB의 모든 저장 해시는 KBO canonical 알고리즘뿐입니다.**
bega_AI의 `rag_storage.content_hash`(내용만·casefold·출처 행 제거)는 이 테이블에
한 번도 쓰인 적이 없습니다 — bega 인제스트가 이 DB를 쓰게 되는 순간부터
충돌이 발생하는 **잠재적** CONFLICT입니다. 쓰기 경로 실측:
KBO 빌더는 meta 핑거프린트만 스탬프하고, bega 인제스트는 컬럼만 스탬프합니다
— 두 작성자가 서로 다른 스탬프 체계를 쓰는 것이 근본 원인입니다.

## 2. 확정된 정본 결정

1. **Canonical hash = KBO `chunk_content_hash`** (title+content 공백 정규화).
   운영 전수 표본과 일치하고 다수 작성자(크롤러) 쪽이기 때문입니다.
2. **Canonical stamp = 컬럼 삼중항** `(embedding_model, embedding_dim, embedding_version=2)`.
   bega 게이트(`generation_filter_sql`)가 이미 이 컬럼을 필터하고, 컬럼은 인덱스·비교가
   가능하며, generations 시그니처와 정확히 대응하기 때문입니다.
   meta 핑거프린트는 KBO 증분 선택 로직과의 하위호환을 위해 당분간 병행 스탬프합니다.
3. **Reader는 양쪽 알고리즘/스탬프를 수용**합니다 (전이 기간 방어).
   어느 한쪽으로만 일치해도 유지하고, 둘 다 불일치일 때만 stale로 버립니다.

## 3. 본 세션 구현 완료 (커밋 전, 운영 무변경)

KBO_playwright (작업 트리):

| 변경 | 파일 |
|---|---|
| AI식 해시 + 듀얼 판정 헬퍼 (`ai_service_content_hash`, `stored_content_hash_matches`) | `src/services/rag_index_identity.py` |
| D-6 재해시가 듀얼 판정 사용 | `src/services/hybrid_retriever.py` |
| 스탬프 파생 헬퍼 `embedding_stamp_fields` + `CANONICAL_EMBEDDING_VERSION=2` | `rag_index_identity.py` |
| 스탬프 컬럼은 ORM 모델에 매핑하지 않음 (아래 참조) | — |
| 전파 계층이 meta에서 스탬프 행을 파생해 PG 전용 Core UPDATE로 기록 | `src/services/rag_index_propagation.py` (`_stamp_update_rows`, `_apply_stamp_columns`) |
| 단일 저장소 리포지토리 upsert도 동일하게 PG 게이트 UPDATE | `src/repositories/rag_chunk_repository.py` |
| 회귀 테스트 5건 추가 | `tests/services/test_rag_correctness_audit_20261207.py` |

설계 요점: 작성자는 기존대로 meta만 스탬프하고, **전파 계층이 meta에서 컬럼을 파생**합니다.
작성자 2곳(build, backfill)을 건드리지 않아 변경 표면이 전파+리포지토리로 한정됩니다.
핑거프린트 없는 페이로드는 스탬프 행을 만들지 않아 "미측정"과 "구형"을 구분합니다.

중요한 제약: 스탬프 컬럼은 ORM 모델에 매핑하지 않습니다. 최초 구현에서 모델 필드로
추가하자 전체 스위트 4건이 실패했고, 원인은 Oracle 체인에 해당 컬럼이 없어
`select(RagChunk)`가 존재하지 않는 컬럼을 고르게 되는 것이었습니다
(테스트 substring 단언 4건 + 실제 Oracle 경로 파손). 그래서 스탬프는
PostgreSQL에서만 실행되는 Core UPDATE(`WHERE source_table/source_row_id`)로 기록하고,
SQLite/Oracle에서는 no-op입니다. 전체 스위트 재실행 결과 16,143 passed / 0 failed로 확인했습니다.

bega_AI (작업 트리, `1ae1436` 위):

| 변경 | 파일 |
|---|---|
| canonical 해시 미러 + `_drop_stale_hash_rows` (inline 경로 stale 방어, D-6) | `app/core/retrieval.py` |
| 단위 테스트 4건 | `tests/test_retrieval_content_hash.py` |

generations 경로는 기존 조인 대조(`e.content_hash IS NOT DISTINCT FROM r.content_hash`)를
유지합니다. Oracle 경로는 범위 외입니다.

## 4. 검증 결과 (실행한 것만)

| 실행 | 결과 |
|---|---|
| KBO `test_rag_correctness_audit_20261207` + propagation + chunk_repository | 30 passed |
| KBO lifecycle/reactivation/eval/corpus/contract/build_rag_index | 164 passed |
| KBO hybrid retriever 관련 (이전 실행분 포함 합산 아님, 본 변경 후 재실행) | correctness 파일 내 dense 테스트 통과 |
| KBO ruff check + format (변경 파일) | clean |
| bega_AI 신규 `test_retrieval_content_hash` (격리 venv /tmp/bega-test-venv) | **4 passed** |
| bega_AI 기존 retrieval/lifecycle/game_status/policy/fallback | **69 passed** |
| bega_AI 전체 스위트 | 미실행 (의존성 부분 설치 환경) |
| KBO 전체 스위트 (`-m "not integration and not slow and not oci" -n 2`) | **16,143 passed, 9 skipped, 0 failed** (모델 필드 방식의 Oracle 회귀 4건을 PG 게이트 UPDATE로 교체 후 재실행) |
| 선수 병합 격리 PG 리허설 (`postgresql-binaries` 18.6, 포트 55432) | **PASS** — dry-run 무변경 / 무가드 `--apply` exit 3 거부 / 가드 적용 시 clean 페어 병합 + 충돌 페어 통째 스킵 / 재실행 멱등 / 백업 CSV 2종 생성. 운영(16.16)과 버전 차이 유의 |
| bega_AI `test_rag_lifecycle_pg` 격리 PG | **BLOCKED** — 이 PG 바이너리에 pgvector 확장이 없음 (CI 서비스 몫) |

## 5. 남은 범위 (승인·결정 필요)

1. **bega 인제스트 작성 해시 수렴**: `rag_storage.content_hash`를 canonical로 바꾸거나,
   인제스트가 공유 DB에 쓰지 않는다는 정책을 명문화. 전자는 dedup 의미론 변경이라 별도 설계.
2. **기존 행 백필**: 완료 — `scripts/maintenance/backfill_rag_embedding_stamps.py`
   (기본 dry-run, `--apply`는 `KBO_ALLOW_RAG_STAMP_BACKFILL=1` 가드 + 백업 CSV 선행 기록,
   충돌 행은 덮어쓰지 않음, 멱등). 2026-12-14 운영 적용 완료: 최초 fillable 281,017건에서
   시작해 최종 실행 202,419건을 포함해 전량 해소. 사후 dry-run: candidates=365,021,
   **fillable=0**, matching=281,725, conflicts=0, unparseable=0,
   fingerprint 없는 스탬프 전용 행 83,296. 백업 CSV 3건(`rag_stamps_20261214*.csv`) 보존.
3. **게이트 활성화**: generations 레지스트리(007/009) 적용 여부와
   `RAG_GENERATION_GATE_ENABLED`는 운영 결정입니다. 백필 전 활성화 시 meta-only 행이 탈락합니다.
4. **배포**: 양쪽 변경 모두 로컬 작업 트리 상태입니다. 병합·푸시·배포는 운영자 승인 후
   릴리스→main 병합 심사(`RELEASE_TO_MAIN_MERGE_REVIEW_20261208.md`) 절차를 따릅니다.

## 6. 회귀 테스트 설계 (추가로 필요한 것)

- [x] KBO 듀얼 해시 수용/기각, 스탬프 파생, 전파 행, 리포지토리 upsert (본 세션 구현)
- [x] bega `_drop_stale_hash_rows` 단위 (본 세션 구현)
- [ ] bega 게이트 ON + 컬럼 스탬프 행만 존재하는 격리 PG에서 recall 동등성
- [ ] 동일 차원·다른 모델 질의 벡터 거부 (게이트 시그니처)
- [ ] 세대 전환 중 요청 고정 (`_pinned_for_request`) — 기존 테스트 존재 여부 확인 필요
- [ ] 백필 스크립트 멱등성 (격리 PG, §5-2 전제)
