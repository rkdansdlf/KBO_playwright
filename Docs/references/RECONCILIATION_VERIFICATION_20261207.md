# Reconciliation Integration Verification — 2026-12-07

> **현황 (2026-12-17 갱신)**: 활성화 판정은 `NO-GO` 유지다. 이후 CI PG16에서 advisory-lock
> 프리미티브는 검증됐지만(run 48063013555), shadow 실측은 없고 OBSERVE도 활성화되지 않았다.

범위: 기존 Phase 3 조정자(`src/scheduler/reconciliation.py`)의 검증만 수행했다.
신규 프레임워크는 만들지 않았고, 자동 복구 모드는 활성화하지 않았다.
본 검증 시점(2026-12-07 22:2x KST) 해당 모듈과 그 테스트는 병행 세션이
SCH-03.1 하드닝을 작업 중인 **미커밋 워킹 트리** 상태였으며, 그 파일들은
본 작업에서 수정하거나 커밋하지 않았다. 병행 세션이 커밋하면 본 검증의
수치(특히 픽스처)는 재확인 대상이다.

## 1. 정책 분리 (주간·DLQ는 planner 후보가 아니다)

코드상 planner가 다루는 정책은 `MANDATORY_POLICIES` 6개(RECONCILE)뿐이다.
54잡 매트릭스(`SCHEDULER_RELIABILITY_PHASE3.md` §B: RECONCILE 6 ·
NEXT_INTERVAL 38 · EXISTING_RECOVERY 2 · MANUAL_ONLY 2 · NEVER_REPLAY 6)는
문서 분류이며, 나머지 잡은 **planner에 들어오지 않음으로써** 분리된다:

- 주간/보존성 잡(`backup_db_weekly` 등 NEVER_REPLAY): 다음 예정 실행이
  supersede하므로 catch-up 대상이 아니다.
- DLQ 반복 잡(`crawl_dead_letter_retry` */10, `crawl_dead_letter_recovery`
  */30): EXISTING_RECOVERY — 슬롯 복구가 아니라 **다음 틱의 replay worker
  자체**가 복구다. coalesce 정책과 무관하게 planner가 건드리지 않는다.

픽스처 시나리오 C에서 후보 job_id는 6개 mandatory뿐이었고
`backup_db_weekly`·DLQ 잡은 후보에 없었다.

## 2. Dec 06 픽스처 재현 (`scripts/investigations/reconciliation_dec06_fixture.py`)

기준 시점 2026-12-07 07:05 KST(OBSERVE 틱), 대상 신원 12개
(슬롯일 12-06·12-07 × mandatory 6).

| 시나리오 | 결과 |
|---|---|
| A. 레지스트리 스냅샷 없음 | 12개 전부 `UNKNOWN` — 증거 없으면 복구하지 않는다 |
| B. 스냅샷 있음, 오늘 finalize 실패·p1p2 항목 없음 | `RETRY_ELIGIBLE` 1 (오늘 00:00 finalize, business 12-06) · `COMPLETED` 1 (p0) · `BLOCKED` 1 (p1p2, 의존성 미완) · `MANUAL_REQUIRED` 3 (윈도우 만료) · `UNKNOWN` 6 (증거 키 없는 standings/integrity/rag ×2일) |
| B2. B + 오늘 finalize 시도 예산 소진(2/2) | 해당 신원 `RETRY_EXHAUSTED`로 전환, 나머지 동일 |
| D. OBSERVE / DISABLED | OBSERVE: 결정 12건, runner 호출 **0건**. DISABLED: 결정 0건 |

business_date=2026-12-06 신원 6개에 대한 shadow 판정(시나리오 B 기준):

- **복구 대상**: `crawl_daily_games`(12-07 00:00 슬롯) 1건 — 단 LIMITED에서만
  실행되며 현재 게이트는 NO-GO(§4).
- **제외 대상**: standings·integrity·rag 3건(증거 없음 → UNKNOWN, 절대 자동
  복구하지 않음), p0·p1p2의 12-06 아침 슬롯 2건(24h 윈도우 만료 →
  MANUAL_REQUIRED). 전날 성공이 오늘 신원을 완료로 만들지 않는다.

**12월 6일 "18건 실행 누락"의 정확한 재현은 보류(NOT VERIFIED).** 근거:
운영 DB에서 읽기 전용으로 대조한 결과, KST 12-06에 생성된 인시던트는 0건이고
`crawl_execution_runs` 건수는 9건으로 인접일(9–12건)과 이상이 없다. 18건의
목록은 이 환경에서 접근할 수 없는 호스트의 `job_registry.json`/스케줄러
로그에 있을 것으로 보인다. 위 픽스처는 planner 동작을 Dec 06 형태 입력으로
재현한 것이며, 18건 목록과 동일하다는 주장은 하지 않는다.

## 3. executor 안전성 (기존 스위트 검증 재실행)

검증 시점 워킹 트리 기준 `tests/scheduler/test_reconciliation.py` **44 passed**.
커버되는 계약: claim 락을 러너 실행 내내 유지(동시 executor 예산 이중소비
차단), `same_day_only` 정책의 전날 신원 거부, 실행 직전 재검증(완료·의존성·
마감·예산), 시도 원장 원자적 저장·malformed fail-closed·30일 prune,
mode/max_per_tick fail-closed, OBSERVE 절대 미실행, LIMITED 정확히 1회 실행.
본 작업은 이 스위트를 재실행해 통과를 확인했을 뿐 코드를 바꾸지 않았다.

## 4. 활성화 판정: NO-GO 유지

- 격리 PostgreSQL 검증(H)이 여전히 BLOCKED(로컬 Docker 부재, 운영 PG 락
  테스트 금지) — `SCHEDULER_PHASE3_PG_INTEGRATION_REPORT.md` 기준 그대로.
- shadow 실측이 없다. 권장: 호스트에서 `RECONCILIATION_MODE=observe`로
  최소 7일(주간 잡 포함 한 사이클) 운영하며 OBSERVE 로그의 결정과 호스트
  `job_registry.json` 스냅샷을 대조한 뒤 재논의한다. 본 픽스처는 합성
  입력이므로 실측으로 세지 않는다.
- OBSERVE 중에도 UNKNOWN 게이지가 분리돼 있어 증거 없는 잡이 복구 대상에
  섞이지 않는 것을 확인할 것(§2 시나리오 A).
