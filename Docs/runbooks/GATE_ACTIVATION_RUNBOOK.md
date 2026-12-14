# Generation Gate Activation Runbook (2026-12-14)

범위: 운영 beGA_AI에 `RAG_GENERATION_GATE_ENABLED=true`를 켜는 절차.
사전 완료 항목은 `Docs/references/GATE_ACTIVATION_PLAN_20261214.md` §6에 기록돼 있습니다.

## 왜 호스트 콘솔이 필요한가

이 Mac에서 운영 호스트(`100.108.105.65`)의 SSH(22)·RDP(3389)·WinRM(5985/5986)은
전부 닫혀 있고 Tailscale SSH 설정도 없습니다. 원격 실행 경로는 없습니다.
아래 절차는 호스트에 직접 로그인한 운영자가 한 번 실행하는 용도입니다.

## 사전 상태 (이미 완료됨, 다시 하지 말 것)

- [x] 마이그레이션 007 적용 (`rag_embedding_generations` + 이벤트 테이블 생성)
- [x] 세대 `gen-pplx-20261214` 등록·감사(커버리지 0.9872)·강제 활성화(ACTIVE, 이벤트 1건)
- [x] 스탬프 백필 완료 (fillable 0, 실서비스 매칭 365,021건)

## 절차

### 1. 배포 전 확인 (호스트에서)
```powershell
# DB 접속이 운영 PostgreSQL(bega_prod)을 가리키는지 확인
# bega_AI 서비스의 환경변수에 RAG_GENERATION_GATE_ENABLED가 이미 true로 들어있지 않은지 확인
```

### 2. 플래그 켜기
서비스 실행 환경(호스트 `.env` 또는 systemd/compose 설정)에 추가:

```
RAG_GENERATION_GATE_ENABLED=true
```

- `RAG_EMBEDDING_STORE`는 건드리지 않습니다 (기본값 `inline` 유지, 009 보류).
- 서비스 재기동: Docker 기준 `docker compose restart` 또는 컨테이너 재생성.
  재기동 자체가 롤백 지점입니다 — 플래그를 빼면 즉시 이전 동작으로 돌아갑니다.

### 3. 활성화 확인
```bash
curl -s http://localhost:8001/ready
```
- `rag_vector.generation`이 `gen-pplx-20261214`로 보여야 합니다.
  보이지 않거나 `RAG_CORPUS_EMPTY`류 오류면 즉시 중단하고 플래그를 끕니다.
- `/health`의 `git_sha`로 현재 빌드가 새 코드인지도 겸해 확인합니다 (unknown이면 배포 스탬프 미적용).

### 4. 스모크 + 성능 회귀
- 검색 질의 3~5종 (futures_schedule 관련 질의 1종 포함 — 277행 제외 범위 확인용)
- EXPLAIN 재확인: `idx_rag_chunks_embedding_ivfflat` 인덱스 스캔 유지 확인 (§1.3 기록과 대조)
- 로그에서 `RetrievalContractViolation` 미발생 확인

### 5. 골든 평가 (선택)
beGA 평가 게이트웨이로 활성화 전후 지표 비교. 인라인 스토어라 결과 집합이
바뀌는 경우는 277행이 포함된 질의뿐이어야 합니다.

## 롤백

| 상황 | 조치 |
|---|---|
| 검색 전체 실패·예외 폭증 | `RAG_GENERATION_GATE_ENABLED=false`로 되돌리고 재기동 |
| 특정 소스 근거 축소만 문제 | 플래그는 유지하고 277행 보정(B) 또는 재임베딩(C)을 후속 적용 |
| 세대 자체가 잘못됨 | `manage_embedding_generation.py rollback` (이전 ACTIVE가 없으면 세대 행을 READY로 내리고 새 세대 등록) |

## 주의

- 플래그를 켜기 전에 레지스트리에 ACTIVE 세대가 반드시 있어야 합니다.
  없으면 게이트가 fail-closed로 모든 검색을 예외 처리합니다. 현재 ACTIVE 세대(`gen-pplx-20261214`)는 존재합니다.
- 다른 인스턴스가 있으면 전파 최대 5초(`RAG_GENERATION_CACHE_TTL_S` 기본값) 지연이 있습니다.
- 277행(B 스탬프 보정 / C 재임베딩)은 활성화와 독립적으로 나중에 적용할 수 있습니다.
