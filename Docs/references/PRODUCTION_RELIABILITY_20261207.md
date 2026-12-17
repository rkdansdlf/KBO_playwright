# Production Reliability — 완료 보고 (2026-12-07)

> **현황 (2026-12-17 갱신)**: D-1(dense 형태)은 12-14 해소됐고 스탬프 통일 백필도 완료됐다.
> §7의 4(reconciliation 활성화 NO-GO)는 유지되며, 운영 SHA 확정과 OBSERVE 7일 실측은
> 여전히 미완료다. §10의 1~2는 그대로 남아 있다.

구현 완료와 운영 반영을 분리해 표기한다. 본 작업으로 **운영에 배포된 것은
없다**: 운영 DDL·인덱스 변경·호스트 파일 덮어쓰기·컨테이너/스케줄러 재시작을
수행하지 않았다. 코드 커밋은 로컬 브랜치에 쌓았고 push 결과는 세션 보고에
기록한다.

## 1. 시작·종료 상태

| 항목 | 시작 | 종료 |
|---|---|---|
| HEAD | `b30935ac` | `0e07b829` (+ 최종 보고 커밋) |
| 브랜치 | `release/phase1-5-production-readiness` (origin 동기화) | 동일 브랜치 |
| 워킹 트리 | modified 2 + untracked 6 (병행 세션 Phase7 스테이징 + reconciliation 하드닝 진행 중) | 본 작업 파일 전부 커밋됨. 병행 세션 파일(AGENTS.md, COMPOSE_IMAGE_LOCK.md, reconciliation.py, metrics.py, test_reconciliation.py, Phase7 staging 일체)은 **수정·커밋하지 않고 그대로 보존** |

## 2. 재현된 결함과 원인

| # | 결함 | 상태 | 원인 (확인됨) |
|---|---|---|---|
| D-1 | 배포 리비전 추적 불가 — 커밋 3건(`10d03d5b`·`d2b8b699`·`e4655c61`)은 저장소 반영 확인이나 운영 실행본은 미확인 | 확인됨 (repo) / 미확인 (운영) | 이미지에 리비전 스탬프 없음, `docker_build`는 main 전용이라 릴리스 브랜치 빌드 경로 없음, compose 로컬 빌드에 인자 없음 |
| D-2 | `backup_db_weekly`가 `MAINTENANCE_LOCK`을 전체 백업 시간 점유 (96분 46초 사례) | 확인됨 | `run_backup` 전체(스냅샷+quick_check+gzip+회전)가 락 안에서 실행. 게다가 실패 시 부분 파일이 최종명 후보로 남고 quick_check 실패 파일이 orphan으로 잔존함 |
| D-3 | 락 모니터가 장시간 점유·저빈도 잡 연속 스킵을 탐지 못함 | 확인됨 | 점유 시간을 재는 수단 부재(대기 히스토그램은 성공 획득만). 임계값 5/구간은 틱 간격 ≥3분인 잡에 구조적으로 도달 불가 |
| D-4 | IVFFlat 인덱스 부재 | 확인됨(부재) / 원인 미확인 | 11-28 재생성분 소실. 068 마이그레이션은 `IF NOT EXISTS`+applied 이력이라 재생성하지 않음. 당시 계약은 halfvec로 교체됨(§4) — **[12-14 정정]** 12-13 DB 복원으로 halfvec 인덱스가 사라지고 IVFFlat이 돌아와, 질의 형태도 plain `vector`로 되돌렸다(`ANN_CONTRACT_RECOVERY_20261207.md` §6) |
| D-5 | 12-06 실행 누락 18건 | **보류** | 운영 DB 대조(인시던트 12-06 생성 0건, crawl runs 9건=인접일 수준)에서 corroboration 없음. 호스트 `job_registry.json` 대조 필요 |

## 3·4. 수정 파일·커밋 및 변경 전후 측정

| 커밋 | 내용 | 측정 |
|---|---|---|
| `1d29ba62` | (Phase 1) `src/utils/build_info.py`, Dockerfile×2 스탬프, compose 인자, CI build-args, `/status` build 필드, 스케줄러 기동 로그, `Docs/runbooks/DEPLOYMENT_PROVENANCE.md` | 로컬 Docker 부재로 이미지 빌드 검증은 보류. 계약 테스트 7건 통과 |
| `5d8c7aa5` | (Phase 2) `scripts/maintenance/backup_db.py` 2단계 분리+원자적 승격, `BACKUP_LOCK`, 잡 락 분리(순차 구간 — 중첩 시 SQLite writer 락 자기스킵 결함 회피) | 1.3GB 사본 실측: VACUUM 1.90s / quick_check 1.08s / gzip 10.59s. 락 점유 13.56s → 1.90s (**-86%**). 실패 시 승격 없음·기존 백업 보존·복원(압축 해제 후 행 일치) 테스트 통과 |
| `7f0343e5` | (Phase 3) 락 홀더 레지스트리+점유시간 히스토그램(`locks.py` 정의 — metrics.py는 병행 세션 소유라 회피), 모니터에 연속 스킵(3구간)·장시간 점유(1800s) 규칙 추가 | 96m46s(5806s) 홀더 fixture와 1스킵×3구간 fixture 모두 탐지. 임계 근거: 야간 체인 슬롯 간격 10–30분(30분 초과 점유는 최소 2슬롯 충돌), 모니터 15분×3=45분 |
| `2cedaae0` | (Phase 4) `Docs/references/ANN_CONTRACT_RECOVERY_20261207.md` + 비교 스크립트 | pgvector 0.8.7, halfvec HNSW 유효·m=16, IVFFlat 부재, 감사 exit 0 실측. 골든 30건 재측정: Dense Recall@5 0.9795/MRR 0.9000 (p95 4,064ms), Hybrid 0.9795/0.9056 (p95 1,543ms). 세 팔 비교는 자기벡터 편향+캐시 순서효과를 명시해 결론을 제한함 — **IVFFlat 재구축 기각**(근거 §4 문서), halfvec 정본 유지, rerank 무채택 |
| `d5e9b9bd` | (Phase 5) Dec06 픽스처+검증 보고서 | planner: 무증거 12건 전부 UNKNOWN, finalize만 RETRY_ELIGIBLE, 예산소진 시 EXHAUSTED, OBSERVE runner 호출 0, 주간·DLQ 잡 후보 제외 확인. 활성화 NO-GO 유지 |
| `0e07b829` | investigations 스크립트 정리 | — |

## 5. 테스트 결과

- 신규/관련 타깃: build_info 7 + backup 12 + lock observability 7 + 기존
  lock contention/smoke/certification/registry/nightly/db-fail-fast/
  reconciliation(병행 WIP 포함 44) 전부 통과.
- 전체 스위트(`-m "not integration and not slow and not oci" -n 2`):
  **16,118 passed, 9 skipped, 8 failed**.
- 8건 실패는 본 변경과 무관한 기존 실패로 분류한다 (근거: `b30935ac..HEAD`
  변경 파일 목록과 실패 원인 파일이 겹치지 않음):
  - `test_audit_rag_index` 3건 + `test_vector_search_index_preservation` 2건:
    12-07 D-1/D-2 커밋(`4ff4ed47`)이 계약·쿼리를 바꿀 때 픽스처/구 semantics
    테스트를 갱신하지 않음. 소유 세션의 후속 수정 필요.
  - `test_crawler_alert_rules_contract` 1건: Dec07 metrics(reconciliation·
    lock_wait)가 orphan으로 남아 있음 — 소유 세션의 exemption/룰 결정 필요.
  - `test_audit_remediation` 2건: 통계 감사 영역, 본 작업 무관.
- `ruff check src/ tests/ scripts/` = All checks passed. investigations는
  pyproject exclude 대상이며 직접 지정 검사에서는 C901 1건만 남음(게이트 아님).

## 6. 운영 반영 여부

- **미반영(보류)** — 코드와 문서만 커밋했다. 운영 반영에는 Phase 1 계약대로
  `KBO_GIT_SHA`를 명시한 이미지 빌드/재배포와 야간 체인 밖 스케줄러 재시작이
  필요하며, 이는 별도 승인 후 운영 절차로 수행한다.
- 운영 데이터 변경: 없음. DB 접근은 전부 읽기 전용 감사·평가였다
  (골든 평가의 임베딩 API 호출은 읽기성 조회이며 L3로 집계하지 않았다).

## 7. 미해결·차단 요인

1. 운영 실행본 SHA **미확인** — 호스트에서 `docker inspect`·BUILD_INFO·
   기동 로그 대조 필요(로컬 Docker 부재, 스케줄러는 Windows 호스트).
2. IVFFlat 소실 원인 **미확인** — 계약상 결함은 아니나 이력은 없다.
3. Dec06 18건 목록 **보류** — 호스트 job_registry/로그 대조 필요.
4. reconciliation 활성화 **NO-GO** — 격리 PG 게이트 BLOCKED + shadow 실측 없음.
5. Dense p95 꼬리(strong filter cold bitmap) — pgvector 0.8.7 iterative
   scan은 미검증 후속 과제.
6. 기존 테스트 실패 8건 — 위 §5 소유별 후속 필요.

## 8. 별도 승인이 필요한 작업

- 운영 이미지 빌드·배포 및 스케줄러/API 재시작 (야간 체인 밖, `KBO_GIT_SHA` 명시).
- IVFFlat 재구축(필요성 재입증 시에만; 본 보고서는 기각 권고) 등 운영 DDL.
- reconciliation OBSERVE 실측 운영(최소 7일) 및 이후 LIMITED 활성화 결정.
- 호스트 측 provenance 검증 4종 실행.

## 9. 롤백 방법

- Phase 1: 스탬프 관련 커밋 리버트(런타임 동작 무변경; 레이블·파일만 제거됨).
- Phase 2: 잡을 이전 구조로 되돌리는 커밋 리버트. 백업 파일 형식은 기존과
  동일(`.db`/`.db.gz`)이라 구 코드가 새 백업을 읽는 데 문제 없음.
- Phase 3: 모니터 규칙·히스토그램 제거 리버트. 인시던트는 namespace별
  reconcile로 정리되며 롤백 시 다음 모니터 실행이 구 규칙으로 복귀.
- Phase 4·5: 운영 변경 없음. 문서/스크립트만 되돌리면 됨.

## 10. 다음 권장 작업

1. 호스트에서 provenance 검증 4종 실행 → 운영 SHA 확정 (§7-1).
2. OBSERVE 7일 실측 후 reconciliation 재논의; 그 전에는 LIMITED 금지 유지.
3. D-1/D-2 소유 세션에 rag 픽스처 테스트 5건 갱신 요청 (본 보고서 §5).
4. iterative index scan 소규모 평가 (읽기 전용 실험으로 가능).
5. 배포 시점에 `KBO_GIT_SHA` 명시 습관화 — `unknown` 스탬프는 검증 실패로 취급.
