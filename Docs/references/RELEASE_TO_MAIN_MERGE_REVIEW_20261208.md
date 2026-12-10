# Release → main Merge Review (2026-12-08)

범위: KBO_playwright `release/phase1-5-production-readiness`(`eb6a1ea9`, 39 ahead) →
`origin/main`(`a1a18db9`, 16 ahead) 병합 사전 심사. **실제 병합은 수행하지 않았습니다.**
근거: `git merge-tree --write-tree HEAD origin/main`, merge-base `f6f91a80` 기준 양쪽 diff.

## 1. 전체 그림

| 구분 | 파일 수 |
|---|---|
| HEAD만 변경 (merge-base 대비) | 113 |
| main만 변경 | 75 |
| **양쪽 모두 변경 (겹침)** | **9** |

겹치는 9개 중 실제 내용 충돌은 **2개**뿐이고, 나머지 7개는 자동 병합됩니다.

## 2. 실제 충돌 2건 — 둘 다 동일 수정의 중복 구현

| 파일 | HEAD | main | 해소법 |
|---|---|---|---|
| `src/repositories/crawl_dead_letter_repository.py` | `3cf245be` | `3231a4a2` | 동일 함수(`find_open_for_target`)에 대한 독립 수정. 둘 다 `updated_at desc, id desc` + first 반환. HEAD본 유지 + main 주석의 실측 사례(preview 타깃 44행)만 병기 |
| `tests/repositories/test_crawl_dead_letter_repository.py` | 회귀 55행 추가 | 회귀 추가 | 양쪽 테스트 **합집합(union)** 유지, 중복 케이스만 제거 |

두 수정은 의미가 동일합니다(`scalars().first()` vs `execute().scalars().first()`).
병합 시 어느 한쪽을 고르면 됩니다 — 기능 손실 없음.

## 3. 자동 병합되지만 의미 검토가 필요한 7개

자동 병합 ≠ 의미 정합. 병합 후 반드시 봐야 할 파일:

| 파일 | HEAD 변경 | main 변경 | 검토 포인트 |
|---|---|---|---|
| `src/crawlers/schedule_crawler.py` | 시즌 분류(올스타전 등) | 소스 제한/컴플라이언스 | 크롤 경로가 두 변경을 모두 타는지, 시즌 분류 테스트 + 스케줄러 회귀 동시 통과 확인 |
| `src/db/engine.py` | 엔진 셋업 보강 | 프로브 핸들 정리 | `test_engine_probe` + `test_engine_setup` 양쪽 통과 |
| `src/scheduler/jobs/daily.py` | reconciliation 배선, RAG 가드 | lock-skip 처리 | 잡 등록 순서 계약(`test_nightly_schedule_order`류) 재확인 |
| `src/scheduler/jobs/maintenance.py` | Phase 3 조정자 | lock-skip | 동상 |
| `docker-compose.prod.yml` | 이미지 락 | 호스트 안정성 설정 | digest 핀 유지 여부 |
| `tests/crawlers/test_game_detail_crawler_phase9.py` | — | — | 픽스처/단언 충돌 없는지 실행 확인 |
| `tests/monitoring/test_crawler_alert_rules_contract.py` | 메트릭 추가 | source-limited 메트릭 | 계약 테스트가 양쪽 규칙을 모두 아는지 |

## 4. main 전용 변경 75파일 (병합 시 그대로 유입됨)

주요 묶음: source-limited/compliance 인프라(`source_limited.py`, `compliance.py`,
크롤러 6종), `log_masking`(httpx URL 마스킹), readonly role/SQL 스크립트,
blocked_sources·missing_data 문서, ranking repository 보강.
이 변경들은 HEAD에 대응물이 없어 충돌 없이 들어오지만, **HEAD의 감사 회귀
(`test_rag_correctness_audit_20261207`)와 Spieler 리졸버 변경이 이 인프라와
상호작용하지 않는지**는 병합 후 테스트로 확인해야 합니다.

## 5. 권장 병합 절차

1. 스크래치 워크트리에서 `git merge origin/main` (운영 트리 직접 병합 금지)
2. DLQ 충돌 2건 해소 (§2 지침: HEAD 코드 + 테스트 union)
3. 좁은 회귀부터 실행: DLQ 리포지토리 테스트 → `test_rag_correctness_audit_20261207`
   → hybrid/structured → 스케줄러 등록 계약 → `test_github_workflows`
4. 통과하면 전체 스위트(`-m "not integration and not slow and not oci" -n 2`)
5. 결과 커밋은 운영자 승인 후. 자동 push 금지(본 심사 범위 외)

## 6. bega_AI 동기화 기록 (동일 일자)

`KBO_platform/bega_AI` 로컬 main을 `git merge --ff-only origin/main`으로
`e2f4964`까지 전진시켰습니다(작업 트리 clean 확인 후). 테스트 실행은 이 환경에
`pydantic_settings`가 없어 **NOT RUN**입니다(의존성 설치는 KBO venv 오염 방지를 위해 하지 않음).
