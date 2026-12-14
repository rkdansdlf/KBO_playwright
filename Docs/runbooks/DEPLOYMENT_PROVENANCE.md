# Deployment Provenance — 어떤 리비전이 떠 있는가

2026-12-07 감사에서 확인된 문제: 저장소 리비전(main/릴리스 브랜치)과 운영
실행본의 관계를 추적할 수 없었다. 이미지는 자체 빌드라 digest 핀이 없고,
컨테이너에는 `.git`이 없으며, 스케줄러 기동 로그에도 버전이 없었다.
이 문서는 빌드 시점에 리비전을 이미지에 새기는 계약과 검증·롤백 절차를 정한다.

## 계약

리비전은 **빌드 시점**에 확정한다. 런타임에 git을 묻지 않는다.

| 출처 | 값 | 비고 |
|---|---|---|
| `--build-arg GIT_SHA=<sha>` | 이미지에 스탬프 | CI는 `github.sha`, 로컬 compose는 `KBO_GIT_SHA` |
| OCI 레이블 `org.opencontainers.image.revision` | `$GIT_SHA` | `docker inspect`로 확인 |
| `/app/BUILD_INFO.json` | `{"git_sha": ...}` | 컨테이너 안에서 확인 |
| `src.utils.build_info.get_build_info()` | env → BUILD_INFO.json → git → `unknown` | 추측하지 않고 `unknown`을 보고 |

두 빌드 경로 모두 같은 계약을 쓴다:

- CI (`.github/workflows/docker_build.yml`): `build-args: GIT_SHA=${{ github.sha }}`
  + metadata-action 레이블. 단, 이 워크플로는 **main 푸시 전용**이다 —
  릴리스 브랜치 커밋은 main에 병합되기 전까지 GHCR 이미지에 들어가지 않는다.
- 로컬 빌드 (`docker-compose.prod.yml`): `KBO_GIT_SHA` 환경변수를 양 서비스
  빌드 인자로 전달한다. 배포하는 사람이 리비전을 명시하지 않으면 `unknown`으로
  찍히므로, 배포 명령에 `KBO_GIT_SHA=$(git rev-parse HEAD)`를 포함할 것.

## 검증 (배포 후 1회, 읽기 전용)

```bash
# 이미지 레이블
docker inspect --format '{{ index .Config.Labels "org.opencontainers.image.revision" }}' <image>

# 컨테이너 안의 스탬프
docker exec kbo_scheduler cat /app/BUILD_INFO.json
docker exec kbo_api_server cat /app/BUILD_INFO.json

# 스케줄러 기동 로그 (기동 시 1줄) — 실행 형태에 따라 정본이 다르다
docker logs kbo_scheduler 2>&1 | grep "Build provenance"   # Docker 호스트: stdout이 정본
grep "Build provenance" logs/scheduler*.log                # 작업 스케줄러 호스트

# API 상태 응답의 build 필드 (REST_API_KEY 설정 시 인증 필요)
curl -s localhost:8000/status | python3 -c "import sys,json; print(json.load(sys.stdin)['build'])"
```

네 값이 어긋나면(예: 레이블은 새 sha, 스탬프는 `unknown`) 배포가 반쪽짜리다.
**판정의 핵심은 배포 시각과 프로세스 기동 시각의 순서**다: 코드 교체만으로는
스케줄러에 반영되지 않는다(APScheduler는 기동 시 잡을 읽는다). 프로세스가
배포보다 먼저 떴으면 옛 코드를 들고 있는 것이다.

## 배포·롤백

- 배포 대상: `git rev-parse HEAD`의 전체 SHA를 `KBO_GIT_SHA`로 명시하고,
  빌드 후 위 4개 검증이 모두 같은 SHA를 가리키는지 확인한 뒤에야 완료로 본다.
- 스케줄러 재시작은 **야간 체인(00:00–02:40 KST) 밖**에서만 한다.
- 롤백: 이전 이미지 digest로 재배포한다. 호스트 파일을 직접 덮어쓰지 않는다.
  이미지 없이 호스트 체크아웃으로 직접 돌리는 배포(작업 스케줄러)는
  `KBO_GIT_SHA` env로 리비전을 명시하고 기동 로그 줄로 확인한다. Docker
  호스트는 `KBO_GIT_SHA=<이전 SHA>`로 compose를 다시 빌드·재생성한다.
- `unknown`이 찍힌 이미지는 "출처 미상"으로 취급한다 — 검증 실패이며,
  리비전을 아는 상태로 다시 빌드해야 한다.

## 2026-12-07 감사 판정 (이 계약 도입 전 기준선)

- 커밋 `10d03d5b`·`d2b8b699`·`e4655c61`: 셋 다 `release/phase1-5-production-readiness`
  (로컬+origin)에 포함됨을 `merge-base --is-ancestor`로 확인. origin/main에는
  병합되지 않았다(브랜치 분기 상태).
- 운영 컨테이너/프로세스가 실제로 어떤 SHA를 들고 있는지는 이 Mac에서
  **미확인(NOT VERIFIED)** — 로컬에 Docker가 없고 스케줄러는 Windows 호스트에서
  돈다. 호스트에서 `docker inspect`와 위 검증 4종을 실행하는 것이 후속 조치다.

## 운영자 배포 체크리스트 (호스트 실행, 야간 체인 외 시간)

2026-12-08 승인 기준 절차. **2026-12-13 개정**: 실행 형태를 먼저 확정한다.
실측 호스트는 Windows 작업 스케줄러가 아니라 **Docker**(`kbo_scheduler`)이며,
스케줄러 로그의 정본도 파일이 아니라 컨테이너 stdout이다. 아래 절차는
Docker 호스트와 작업 스케줄러 호스트를 나누어 적는다. `docker ps`에
`kbo_scheduler`가 있으면 Docker 절차를, 없으면 작업 스케줄러 절차를 쓴다.
스크립트 `scripts/deployment/deploy_host.ps1`은 **작업 스케줄러 전용**
자동화이므로 Docker 호스트에서는 사용하지 않는다.

기준 SHA는 이 문서에 고정하지 않는다. 아래 1)에서 `git fetch`/`git pull`
직후 기록한 `$sha`가 그 배포의 기준이다. 낡은 문서 속 SHA와 비교해
"불일치"라고 판정하지 않는다.

**00:00–02:40 KST 야간 체인 중에는 재시작하지 않는다.** 이 Mac에서는
호스트에 SSH가 없고(포트 22 닫힘), SMB 원격 쓰기는 자격증명 경로가 없어
호스트 실행은 운영자 콘솔에서만 가능하다.

```powershell
# 0) 실행 형태와 작업 트리 상태를 먼저 확인한다.
docker ps --filter name=kbo_scheduler
git status --short
# git status에 출력이 있으면 pull/체크아웃 전에 정리하거나 담당자와 판단한다.
# 더러운 트리 위에서 pull하면 배포 대상과 무관한 변경이 섞이거나 pull이 실패한다.
# 진행 중인 잡 확인: Docker 호스트는 docker logs kbo_scheduler --tail 30,
# 작업 스케줄러 호스트는 Get-Content "<프로젝트 경로>\logs\scheduler.log" -Tail 30.

# 1) 코드 갱신 + 배포 SHA 확정 (기준 SHA는 여기서 동적으로 기록한다)
git fetch origin
git pull origin release/phase1-5-production-readiness
$sha = (git rev-parse HEAD).Trim()
"deploy sha=$sha"
git rev-parse origin/release/phase1-5-production-readiness
# 위 두 SHA가 같아야 pull이 끝난 상태다. 다르면 배포로 보지 않는다.

# 2A) Docker 호스트 — compose로 빌드·재생성한다.
# .env와 User 환경변수에 KBO_GIT_SHA=$sha, RECONCILIATION_MODE=observe 를 넣은 뒤:
$env:KBO_GIT_SHA = $sha
docker compose -f docker-compose.prod.yml up -d --build scheduler
# API도 같은 리비전으로 배포할 때만 api-server를 함께 빌드한다.
# docker compose -f docker-compose.prod.yml up -d --build api-server

# 2B) 작업 스케줄러 호스트만 — 자동화 스크립트 사용.
# .\scripts\deployment\deploy_host.ps1 -TaskName "<작업 이름>"
# (pull, KBO_GIT_SHA/RECONCILIATION_MODE 기록, 작업 재시작, provenance 확인까지 수행)

# 3A) Docker 호스트 검증 — 컨테이너 stdout이 정본이다.
docker ps --filter name=kbo_scheduler
docker top kbo_scheduler
docker exec kbo_scheduler cat /app/BUILD_INFO.json
docker logs kbo_scheduler --since <배포 시각> | Select-String "Build provenance"

# 3B) 작업 스케줄러 호스트 검증 — 파일 로그가 정본이다.
Get-Content "<프로젝트 경로>\logs\scheduler.log" -Tail 50 | Select-String "Build provenance"
```

검증:

- 마지막 provenance 줄의 `git_sha`가 1)에서 기록한 `$sha`와 같은지, `source=env`인지.
- Docker 호스트에서 `logs\scheduler.log`는 잔재일 수 있다. 파일이 오래됐다고
  배포 실패로 판정하지 말고, `docker logs kbo_scheduler`를 정본으로 본다.
- OBSERVE 결정 로그는 07:05 piggyback 틱에 남는다 — 다음 아침에
  `reconciliation[observe]` 줄과 결정 분포를 확인한다(실행은 일어나지 않는다).
  Docker 호스트에서는 `docker logs kbo_scheduler --since <시각> | Select-String 'reconciliation\[observe\]'`
  로 확인한다. 07:05 틱 전에는 "설정 확인됨"까지만 판정한다.
- API도 같은 리비전으로 재배포하는 경우: 재기동 후 `/status` 응답의
  `build.git_sha`가 동일 SHA인지 (REST_API_KEY 인증 필요), `/metrics`의
  `process_start_time_seconds`가 갱신됐는지. API는 스케줄러와 별개 프로세스이므로
  API SHA가 달라도 스케줄러 배포 실패의 증거는 아니다.

롤백: Docker 호스트는 `KBO_GIT_SHA=<이전 SHA>`로 compose를 다시 빌드·재생성하고
위 검증으로 같은 SHA가 떠 있는지 확인한다. 작업 스케줄러 호스트는
`git checkout <이전 SHA>` 후 위 2B)~3B)을 재실행한다. OBSERVE만 끄려면
`RECONCILIATION_MODE`를 제거하고 재시작하면 되며(코드 롤백 불요), observe는
아무것도 실행하지 않으므로 로그로만 판정한다.

## 2026-12-13 호스트 실측 (Docker)

- 호스트 HEAD와 원격 `release/phase1-5-production-readiness` HEAD가 일치했고,
  `.env`·User 환경변수의 `KBO_GIT_SHA`도 그 SHA, `RECONCILIATION_MODE=observe`였다.
- `kbo_scheduler` 컨테이너에서 `python -m scripts.scheduler`가 정확히 1개였고,
  `docker logs kbo_scheduler`의 마지막 provenance가 같은 SHA에 `source=env`였다.
  현재 원격 HEAD 기준으로는 배포 확정이다.
- 호스트의 `logs\scheduler.log`는 2026-12-07 이후 갱신되지 않은 잔재였다.
  Docker 호스트에서는 이 파일을 판정 근거로 쓰지 않는다.
- OBSERVE 실동작은 배포 이후 첫 07:05 틱에 `reconciliation[observe]` 줄이
  남아야 확정된다. 그 전에는 설정 확인까지만 판정한다.
- 호스트 작업 트리의 dirty/staged 항목은 배포 확정과 별개로, 다음 pull이나
  체크아웃 전에 정리해야 한다.
- 2026-12-14 재확인: 호스트 스케줄러는 돌고 있다(`crawl_execution_runs` 최신
  런 12-13 21:45 KST, `origin` 기록됨). 다만 선수 시즌 크롤은 지난 7일간
  실행 기록이 0건이라 중복 행 재생성 여부는 다음 시즌 크롤 때 판정한다 —
  코드 수정(리졸버 통일·basic2 병합)은 `8761cea2`에 포함돼 있어 배포만
  하면 그때부터 재발이 멈춘다. 다음 배포 시 기준 SHA는 이 문서가 아니라
  pull 직후 기록한 값으로 판정한다(위 계약 그대로).
