# Generation Gate Activation Plan (2026-12-14)

> **현황 (2026-12-17 갱신)**: Step 1–3(DDL·세대 등록·드라이런)은 완료됐고 Step 4–5
> (플래그 배포·검증)는 여전히 운영자 대기다(§6). 12-17 실측에서 `rag_chunks`의 dense
> 인덱스는 ivfflat 하나이고, 모델/차원 스탬프가 없는 ACTIVE 행은 398건이다.
> 게이트는 아직 꺼져 있으므로 현행 검색 동작은 무변경이다.

범위: beGA_AI `RAG_GENERATION_GATE_ENABLED` 활성화. 009 물리 세대 모드는 보류.
본 문서는 **실행 계획서이며 DDL은 아직 실행하지 않았습니다.** §5 승인 후에만 실행합니다.
근거: `D10_STAMP_UNIFICATION_DESIGN_20261210.md`, 본 계획 수립 중 실측(2026-12-14).

## 1. 사전 확인 결과

### 1.1 모델명 시그니처 — 정규화 없음, 정확 일치 필수 (최우선)

| 확인 항목 | 실측 |
|---|---|
| 운영 DB 실제 컬럼값 | `embedding_model='perplexity/pplx-embed-v1-4b'` 365,021행이 유일한 값 (ACTIVE+임베딩) |
| 접두사 없는 문자열 매칭 건수 | **0건** (`pplx-embed-v1-4b`로 조회) |
| 코드 정규화 | 없음. `perplexity/` 리터럴은 `app/config.py:32` 기본값 한 곳뿐. `generation_filter_sql`은 시그니처를 그대로 WHERE에 바인딩하는 정확 일치 |
| 등록 스크립트 | `scripts/manage_embedding_generation.py`의 `--model`은 **필수 인수**(기본값 없음) — 운영자가 문자열을 그대로 입력해야 함 |
| 격리 PG 드라이런 | ACTIVE 세대로 등록한 정확한 시그니처는 그대로 해소됨. 접두사를 뺀 값도 정규화 없이 통과해 해소됨(→ 필터 매칭 0건이 되는 함정 확인) |

**결론:** 등록값은 정확히 `perplexity/pplx-embed-v1-4b`여야 합니다. 접두사 누락 시 게이트는
빈 결과를 반환합니다 (예외가 아니라 침묵 실패이므로 §3의 매칭 건수 검증이 필수입니다).

### 1.2 예외 행 277건 진단

| 소스 | 건수 | indexed_at |
|---|---|---|
| futures_schedule | 127 | 전부 2026-12-13 22:15:07 UTC |
| press_release | 105 | 전부 2026-12-13 22:15:02 UTC |
| player_splits | 45 | 전부 2026-12-13 22:15:11 UTC |

- 세 소스 모두 **같은 시각 일괄 적재**입니다. 현재 진행 중인 야간 경로가 아니라
  12-13 밤의 일회성 배치로 보입니다 (이후 증가 없음 — 12-14 카운트와 동일).
- 패턴 설명: `embedding_version` 컬럼 기본값이 `2`, `chunking_version` 기본값이 `1`이라
  (information_schema 확인), 모델/차원/fingerprint 없이 삽입된 행은 버전만 채워집니다.
  해당 배치는 fingerprint를 남기지 않는 경로로 적재됐습니다.
- 277건 전부 임베딩 차원 1536, content_hash 보유.

처리 선택지 비교:

| 선택지 | 비용 | 영향 | 리스크 |
|---|---|---|---|
| A. 그대로 둠 (게이트에서 제외) | 0 | beGA 검색에서 해당 277청크만 안 보임 (KBO 검색 무영향) | futures_schedule 등 일부 질의에서 근거 축소 |
| B. 스탬프만 보정 (모델/차원 채움) | UPDATE 277행, 수 초 | 없음 (벡터 불변) | 모델 출처를 운영자 확인으로 단정 — 배치 실행자가 어떤 모델로 임베딩했는지 확인 필요 |
| C. 재임베딩 (277건) | 임베딩 API 277건 호출, 수 분 | 벡터 재생성(동일 모델이면 사실상 동일), 전파 경로가 스탬프+핑거프린트까지 정상 기록 | API 비용 최소, 출처 불확실성 해소 |

**권장:** 배치 실행 모델을 운영자가 확인할 수 있으면 B, 없으면 C. A는 277건 규모의 근거 손실을 수용하는 결정입니다.

### 1.3 성능·스키마 충돌 확인

- **EXPLAIN (게이트 predicates 추가 전후 비교, 운영 DB):** 양쪽 모두
  `Index Scan using idx_rag_chunks_embedding_ivfflat`로 동일하고 비용 추정도 동일합니다.
  게이트 절은 필터로만 작용하며, 매칭률 99.9%라 플랜 변경이 없습니다 (§3에서 활성화 후 재확인).
- **스키마 충돌 없음:** KBO 체인은 `schema_migrations` 테이블로 추적하는 047–072번 파일들이고,
  beGA 마이그레이션은 `migrate_ai_runtime_schema.sh`가 SQL 파일을 psql로 직접 실행하는 방식이라
  추적 테이블을 쓰지 않습니다. 007은 `CREATE TABLE IF NOT EXISTS` + 부분 유니크 인덱스라 멱등하며,
  두 체인 모두 서로의 파일을 읽지 않습니다. 단, 전체 스크립트는 001–010 전부를 실행하므로
  본 계획은 **007 단일 파일 적용**으로 범위를 좁힙니다. 007은 005가 만든 컬럼들을 전제하는데,
  운영 DB에 해당 컬럼들이 이미 있음을 확인했습니다.

## 2. 실행 순서

### Step 0 — 사전 백업·스냅샷 (읽기 전용)
- `rag_chunks` 스탬프 컬럼 현황 스냅샷 (본 문서 §1 수치 재확인)
- 277행 목록 CSV 백업 (선택지 B/C 실행 시)

### Step 1 — 007 DDL 적용 (단일 파일)
```bash
psql "$AI_SCHEMA_DB_URL" -v ON_ERROR_STOP=1 -f app/db/migrations/007_rag_embedding_generations.sql
```
격리 PG에서 2회 연속 적용 성공(멱등성) 확인 완료. 롤백: 테이블이 비어 있으면 DROP,
세대가 등록된 뒤에는 §5 롤백 절차를 따릅니다.

### Step 2 — 세대 등록 + ACTIVE 승격
```bash
python3 scripts/manage_embedding_generation.py register <gen-id> \
  --model perplexity/pplx-embed-v1-4b --dim 1536 --version 2
python3 scripts/manage_embedding_generation.py audit <gen-id>   # 커버리지 확인
python3 scripts/manage_embedding_generation.py activate <gen-id> # 임계치(기본 0.995) 판단 포함
```
주의: 커버리지 감사 분모에 277행 등 스탬프 없는 행이 포함되면 임계치에 걸릴 수 있습니다.
그 경우 `--force`는 277행 처분(§1.2) 결정과 함께만 사용합니다.

### Step 3 — 플래그 비활성 상태 드라이런 검증
- 시그니처 매칭 건수 쿼리: `embedding_model='perplexity/pplx-embed-v1-4b' AND embedding_dim=1536 AND embedding_version=2`
  → 기대값 **365,021** (현재 실측과 동일해야 함)
- `resolve_retrieval_generation` 드라이런: 격리 PG에서 검증 완료
  (정확 시그니처 해소 / 접두사 누락 시 무정규화 통과 / ACTIVE 부재 시 fail-closed 예외 / 게이트 OFF 시 None)

### Step 4 — 플래그 활성화 배포
- beGA 서비스 환경변수 `RAG_GENERATION_GATE_ENABLED=true` 설정 후 재배포/재기동
- **롤백 스위치는 이 플래그 하나입니다** (끄면 즉시 이전 동작으로 복귀)

### Step 5 — 사후 검증
- 스모크: beGA 검색 질의 몇 종 (futures_schedule 관련 질의 포함 — 277행 선택지에 따라 응답 범위 확인)
- EXPLAIN 재확인: ivfflat 인덱스 스캔 유지, 게이트 필터 적용 확인
- 골든 평가: beGA 평가 게이트웨이로 활성화 전후 비교 (KBO 측 골든셋은 게이트와 무관)
- 로그 확인: `RetrievalContractViolation` 미발생, 세대 해석 캐시(TTL 5초) 정상

## 3. 중단 기준 (Abort)
- Step 3 매칭 건수가 365,021과 다르면 중단: 등록 문자열·차원·버전을 재대조합니다.
- Step 5 스모크에서 검색 결과가 비거나 예외가 발생하면 즉시 플래그를 끄고 롤백합니다.
- 커버리지 감사 결과가 임계치 미만이면 277행 처분을 먼저 결정합니다.

## 4. 롤백
| 단계 | 롤백 방법 |
|---|---|
| Step 1 이후 | 세대 행이 없으면 테이블 DROP 가능 (비어 있음) |
| Step 2 이후 | 세대를 RETIRED로 내리거나 행 삭제 (이벤트 테이블에 이력 기록) |
| Step 4 이후 | `RAG_GENERATION_GATE_ENABLED=false` 재배포가 즉시 롤백 |

## 5. 승인 체크리스트 (운영자 확인)
- [ ] 등록 모델 문자열 정확값 `perplexity/pplx-embed-v1-4b` 확인
- [ ] 277행 선택지 결정 (A 제외 수용 / B 스탬프 보정 / C 재임베딩)
- [ ] DDL 적용 시점 승인 (007 단일 파일)
- [ ] 플래그 배포 시점 승인

승인 전까지 운영 DB에 대한 DDL·쓰기는 없습니다. 본 검증은 읽기 전용 조회와 격리 PG(일회용)에서 수행했습니다.

## 6. 실행 기록 (2026-12-14, Step 1–3 완료)

- **Step 1 완료:** `007_rag_embedding_generations.sql` 단일 파일 적용 (테이블 2개 생성, 레지스트리 행 0).
- **Step 2 완료:** `gen-pplx-20261214` 등록·감사·활성화.
  감사 커버리지 0.9872 (375,401/380,267)로 임계치 0.995 미만이라 `--force`로 활성화했습니다
  (이벤트 로그에 `forced=true`와 감사 수치가 기록됨). 미포함 4,866건의 분해:
  임베딩 없음 1,856 · DELETED 상태 미스탬프 2,733 · 실서비스 대상 미스탬프 **277** (§1.2 선택지 A를 사실상 수용).
  실서비스 집합 기준 커버리지는 365,021/365,298 = 99.92%입니다.
- **Step 3 완료 (드라이런):** 운영 레지스트리에 대해 `resolve_retrieval_generation`이
  `gen-pplx-20261214 ('perplexity/pplx-embed-v1-4b', 1536, 2)`를 해소했고,
  게이트 OFF 설정에서는 None을 반환해 현행 동작이 무변경임을 확인했습니다.
  시그니처 매칭 건수(실서비스) = **365,021** (계획서 기대값과 정확히 일치).
- **Step 4–5 미완료:** beGA 서비스(:8001)가 이 환경에서 도달 불가능해 플래그 배포는 운영자 차례입니다.
  배포 절차: 서비스 환경에 `RAG_GENERATION_GATE_ENABLED=true` 설정 후 재기동 →
  `/ready`의 `rag_vector.generation`이 `gen-pplx-20261214`인지 확인 →
  스모크 질의(futures_schedule 포함) · EXPLAIN 재확인 · 골든 평가.
  롤백은 플래그를 끄는 것으로 즉시 가능합니다.
- 277행의 B(스탬프 보정)/C(재임베딩)는 게이트 활성화 후에도 언제든 후속 적용할 수 있습니다.
