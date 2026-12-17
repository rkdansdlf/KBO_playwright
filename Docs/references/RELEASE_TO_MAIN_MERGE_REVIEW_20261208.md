# Release → main Merge Review (2026-12-08)

> **현황 (2026-12-17 갱신)**: §8의 fast-forward는 이후 반영됐다. 병합 커밋 `536058e3`과
> release HEAD `125d4c56`이 현재 `main`에 포함돼 있다(12-17 확인). 이 문서의 병합 심사는
> 종료됐고, 남은 것은 없다.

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

## 7. 2026-12-10 재계산 (HEAD `17e5bca0` → `origin/main` `2b9b2d19`)

위 §1~§5는 12-08 스냅샷입니다. 이후 main에 Phase 7 staging 묶음(#94~#100)이
들어오고 release도 전진해, 같은 merge-base(`f6f91a80`) 기준으로 다시 계산했습니다.
**release 브랜치 자체는 병합하지 않았습니다.** 아래 충돌 해소는 격리 스크래치
워크트리에서만 적용했고, 병합 커밋은 만들지 않았습니다.

| 기준 | 값 |
|---|---|
| `origin/main..HEAD` 커밋 | **63** |
| `HEAD..origin/main` 커밋 | **22** |
| release만 변경한 파일 | **135** |
| main만 변경한 파일 | **94** |
| 양쪽 모두 변경한 파일 | **16** |
| 실제 충돌 | **5** (나머지 겹침 11개는 자동 병합) |

### 7.1 충돌 5건과 해소안

| 파일 | 유형 | 해소안 |
|---|---|---|
| `docker-compose.staging.yml` | 추가/추가 | **main본 채택** — HEAD는 `postgres:16`, main은 `pgvector/pgvector:pg16`이며 staging DB에 vector 확장이 필요하다. 차이는 이미지 한 줄뿐이다 |
| `scripts/verification/phase7_staging_verify.py` | 추가/추가 | **main본 채택** — main이 `DATABASE_URL` env override, split restore용 admin DSN 라우팅, main restore DB의 `CREATE EXTENSION vector`, 구체 예외 타입, 실패 시 stderr 상세를 모두 포함한다. HEAD는 그 부분집합이다 |
| `tests/verification/test_phase7_staging_kit.py` | 추가/추가 | **main본 채택** — HEAD 대비 삭제 없이 70행 추가(pgvector 이미지·split restore·migration env 계약)만 있다 |
| `src/repositories/crawl_dead_letter_repository.py` | 내용 | **main본 채택** — §2의 기존 권고(HEAD 본문 + main 주석 병기)와 달리, 지금은 `execute(stmt).scalars().first()`와 실측 주석(preview 타깃 44행)을 가진 main본이 기능상 동등하면서 증거가 더 완전하다 |
| `tests/repositories/test_crawl_dead_letter_repository.py` | 내용 | **main본 + HEAD 테스트 1건 union** — main의 결정적 날짜 테스트를 쓰고 HEAD에만 있던 `test_no_letters_returns_none`을 보존한다 |

자동 병합되는 겹침 11개는 `AGENTS.md`, `docker-compose.prod.yml`,
`docker/staging.env.example`, `Docs/references/COMPOSE_IMAGE_LOCK.md`,
`Docs/runbooks/PHASE7_STAGING_EXECUTION.md`, `src/crawlers/schedule_crawler.py`,
`src/db/engine.py`, `src/scheduler/jobs/daily.py`,
`src/scheduler/jobs/maintenance.py`,
`tests/crawlers/test_game_detail_crawler_phase9.py`,
`tests/monitoring/test_crawler_alert_rules_contract.py`입니다.

### 7.2 스크래치 병합 검증

스크래치 워크트리에서 `git merge --no-commit --no-ff origin/main`을 수행하고
위 해소안을 적용한 뒤 좁은 회귀를 돌렸습니다:

- DLQ 리포지토리, Phase 7 staging kit, docker compose 계약
- RAG correctness/계약/propagation/audit index
- 엔진 프로브, 야간 스케줄 순서, lock-skip 재시도 금지
- crawler alert 규칙 계약, GitHub workflows 계약

결과는 **215 passed, 1 skipped**입니다. 해소한 5개 파일은 main본과 동일하고
(단, DLQ 테스트만 `test_no_letters_returns_none` 1건 추가), 충돌 마커는 없습니다.
전체 스위트 결과는 §7.3에 기록합니다.

### 7.3 전체 스위트

스크래치 병합 트리에서 `-m "not integration and not slow and not oci" -n 2`를
실행한 결과는 **16,282 passed, 15 skipped, 0 failed**입니다(120.02초).

release 브랜치에 대한 실제 병합 커밋은 운영자 승인 후 이 해소안으로 수행합니다.
본 스크래치 병합은 검증 전용이며 커밋하지 않았고, release 브랜치에는 푸시하지 않습니다.

## 8. 2026-12-13~14 실제 병합 완료 (fast-forward 대기)

§7의 해소안은 그대로 release에 실제 병합됐습니다.

| 항목 | 값 |
|---|---|
| 병합 커밋 | `536058e3 chore(merge): origin/main(2b9b2d19)을 release에 병합한다` |
| 부모 | `53cafc61` (release) + `2b9b2d19` (main) |
| 충돌 해소 | §7.1과 동일 — staging/Phase7/DLQ는 main본, DLQ 테스트는 union 1건 보존 |
| 병합 시 검증 | 좁은 회귀 207 passed·1 skipped, 전체 스위트 16,300 passed·15 skipped·0 failed |
| 현재 HEAD (2026-12-14) | `125d4c56` |
| 현재 관계 | `origin/main`이 HEAD의 **조상** — main 전용 커밋 **0**, release 전용 **83** |

즉 main으로의 병합은 더 이상 충돌 해소가 아니라 **fast-forward**입니다.
`git merge origin/main`도, 충돌 표도 필요 없습니다. 남은 절차는 운영자 승인 후
release HEAD를 main에 반영하는 것뿐입니다.

주의: §7의 스크래치 검증 수치(63/22 커밋, 충돌 5건)는 병합 **이전** 스냅샷이며,
지금의 분기 상태와 다릅니다. 현재 상태를 말할 때는 이 절의 수치를 씁니다.
