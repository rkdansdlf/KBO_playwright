# Oracle RAG 경로 제거 계획 (2026-12-23)

## 목표

`src/`에서 Oracle을 대상으로 하는 **RAG 실행 분기**를 제거한다. 운영 저장소는 PostgreSQL(pgvector)이고, Oracle 표면에서 남길 것은 마이그레이션 체인과 읽기 전용 연결 프로브뿐이다.

**유지**: `migrations/oracle/`, `src/cli/sync/apply_oracle_migrations.py`, `src/db/engine.py`의 Oracle 엔진 생성, `.github/workflows/oci_connection_probe.yml`, `src/db/types.py`의 DDL 호환 타입(마이그레이션 적용이 쓴다).
**제거**: Oracle 저장소를 대상으로 하는 RAG 인덱싱·검색·전파 경로.

## 0. 선행 조건

| 항목 | 내용 | 상태 |
|---|---|---|
| 기준선 | 현재 RAG 검색 품질을 수치로 고정. 기록값은 `Docs/references/rag_configured_evaluation.json` | 확인 필요 |
| 테스트 인벤토리 | Oracle 언급 테스트를 ① Oracle 전용 계약 ② 공용 동작으로 분류 | 예정 |
| 도달성 조사 | 현재 설정(OCI_DB_URL 없음)에서 `_session_is_oracle`가 True가 되는 경로가 있는지 | 예정 |

## 1. 단계

각 단계는 독립 커밋이며, 단계마다 타깃 테스트 → 전체 비통합 → 통합 → ruff/format → scoped mypy로 검증한다.

| # | 범위 | 규모 | 검증 |
|---|---|---|---|
| 1 | Oracle 전용 도구 제거: `src/cli/rag/build_oracle_sparse_index.py`, `src/cli/rag/migrate_vectors_to_pgvector.py` | 소 | 해당 테스트 + 전체 스위트 |
| 2 | `src/rag/retrievers/oracle_dense.py` + `src/repositories/oracle_vector_search_repository.py` 제거, `hybrid_retriever`/`rag_service` 분기 정리 | 중 | retriever 테스트, 골든셋 |
| 3 | `src/services/rag_search_engine.py`의 Oracle 후보 경로(`_oracle_candidates`) 제거 | 중 | RAG 서비스 테스트 |
| 4 | `src/cli/rag/*` 나머지(`propagate_rag_index`, `reconcile_rag_stores`, `audit_rag_index`)의 Oracle 분기 | 중 | 각 CLI 테스트 |
| 5 | `src/cli/rag/build_rag_index.py`: 대상 URL 해석·쓰기 가드·sparse 저장 분기. 서브 단계 5a 가드/메시지, 5b 대상 해석, 5c 세션·스키마 확인, 5d 저장 경로 | 대 | 단계마다 `test_build_rag_index*` |
| 6 | 모델·dialect 호환 검토: `src/models/rag_chunk.py`의 Oracle 거부, `src/db/types.py`. 마이그레이션 체인이 실제로 쓰는지 확인 후 결정 | 소 | `apply_oracle_migrations --check`(프로브) |

## 2. 검증 규칙

- RAG에 닿는 단계(2~5)는 0번의 기준선과 비교한다. 기준선이 없으면 "회귀 없음"을 주장하지 않는다.
- Oracle 전용 테스트를 지울 때는 그 테스트가 고정하던 계약을 커밋 메시지에 적어, 삭제가 계약 상실인지 중복 제거인지 구분한다.

## 3. 위험과 완화

| 위험 | 완화 |
|---|---|
| 검색 회귀를 테스트가 못 잡음 | 골든셋 기준선 비교, 단계별 커밋 |
| Oracle 거부 로직을 지워 pgvector 컬럼에 잘못 쓰는 경로가 생김 | 6단계는 마이그레이션 체인 실측 후에만 |
| 병행 세션과 파일 충돌 | 단계별 소규모 커밋, 자기 파일만 `git add` |
| 삭제한 도구를 외부 스크립트가 호출 | 호출 참조 0 확인 후 삭제 |
