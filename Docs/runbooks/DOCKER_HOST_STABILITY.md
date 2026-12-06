# Docker 호스트 반복 다운 — 원인 분석 및 해결 계획 (2026-11-25)

> 조사 대상: `돈통`(`100.108.105.65`)에서 도커로 실행하는 `scheduler` / `api-server` /
> `kbo_postgres` / `browserless` / 모니터링 스택.
> 이 문서는 **분석·계획서**다. 조사 중 컨테이너 기동·중지·DB 쓰기는 하지 않았다.

## 0. 한 줄 결론

컨테이너 프로세스가 먼저 죽은 것이 아니라 **호스트의 WSL2/Docker 엔진이 응답을 멈추고,
사람이 전원을 내려 재부팅하면서 compose 프로젝트(컨테이너 자체)가 사라졌다.**
`restart: always`는 컨테이너 프로세스용이지 엔진·호스트 정지용이 아니다.
6GB 물리 메모리 + `.wslconfig` 부재 + 부팅 후 compose 자동 기동 없음 + 외부 워치독 미설정이
겹쳐서 "서버가 계속 뻗는다"로 보인다.

## 1. 관측 타임라인 (KST)

| 시각 | 증거 | 의미 |
| --- | --- | --- |
| 11-07 ~ 11-15 | Docker Desktop·WSL2·Chrome 원격 데스크톱 등 **사용자 영역 프로세스 전부 정지**, 커널/네이티브 서비스만 응답. 원격 채널 전부 폐쇄([`WINDOWS_DB_HOST_RECOVERY.md`](WINDOWS_DB_HOST_RECOVERY.md) §17) | 호스트 레벨 정지. 현장 재부팅만 수단 |
| 11-19 01:18 · 20:27, 11-24 08:18 | Event 1074 = 정상 재시작(업데이트/사용자) | 재부팅 자체는 빈번 |
| 11-20 00:23:56 | `logs/crawl_failures.log`: `exception \| OSError: [Errno 12] Cannot allocate memory` | 메모리 고갈 직접 신호 |
| 11-22 22:57:03 | **Kernel-Power 41**, BugCheckCode 0 (블루스크린 아님) → 23:01 수동 재시작(1074) | 비정상 전원 차단 1차 |
| 11-24 23:12 ~ 11-25 00:27 | Docker monitor 로그: `dialing 192.168.65.7:2376: context deadline exceeded` **1,086건**. 00:24~00:26 컨테이너 stop 5회도 each 20초 타임아웃, `POST /compose/bulk/:action` 63초 | **엔진(WSL2 VM)이 먼저 응답 정지**. GUI로 stop/restart도 안 됨 |
| 11-25 00:56:41 | Event 6008 = 비정상 종료 | |
| 11-25 00:57:09 | Kernel-Power 41의 PowerButtonTimestamp = `2026-11-25 00:57:09 KST` | 전원 버튼/전원 차단으로 강제 종료 |
| 11-25 00:57:32 | 부팅. Docker Desktop 00:58 기동 | |
| 11-25 01:08 (조사 시점) | `docker ps -a` = **컨테이너 0개**. 볼륨 3개 생존(`kbo_playwright_postgres-data` 포함), 이미지 6개. `data/last_runs/job_registry.json`은 11-24까지 정상 | DB 데이터는 살았고, 프로세스만 전부 사라짐 |

## 2. 원인 계층 (트리거 → 전파 → 증폭)

### L1. 트리거 (유력): 6GB 호스트 + WSL2 메모리 무제한

- 물리 메모리 **6,237MB**, 페이지파일 8.7GB(피크 사용 956MB — 스왑은 포화 아님).
- `%USERPROFILE%\.wslconfig` **없음** → WSL2/Docker Desktop 기본 상한을 그대로 사용(보통 물리의 50~80%).
- 같은 VM 안에 `kbo_postgres` + `browserless`(MaxConcurrentSessions=10) + Prometheus + Grafana +
  scheduler의 Playwright 크롤러 + RAG 임베딩 작업이 동시에 상주.
- 부팅 직후(컨테이너 0)에도 free physical ≈ 885MB, `vmmemWSL` ≈ 325MB.
- 같은 방향의 기존 기록: 11-20 `Errno 12`, 11-07~15 전 사용자 영역 프로세스 정지,
  [`OPERATIONAL_RUNBOOK.md`](OPERATIONAL_RUNBOOK.md) §7의 "대용량 I/O 중 `/ms-playwright` chown 8분 +
  healthcheck 10초 타임아웃 → unhealthy".
- **정직한 한계**: WSL2 OOM을 직접 증명하는 `vmmemWSL` 스파이크 로그는 남아 있지 않다.
  메모리는 **유력 가설**이고, 엔진 정지의 최초 트리거는 다음 정지 때 캡처해야 확정된다.

### L2. 전파: 엔진 정지 → 운영자의 강제 종료

Docker API 프록시가 게스트 엔진(`192.168.65.7:2376`)에 20초씩 타임아웃을 반복했다.
컨테이너 stop 요청조차 20초 타임아웃, compose bulk 작업은 63초가 걸렸다.
즉 **restart 정책이 발동할 엔진 자체가 죽어 있었다.** 복구를 위해 전원을 내렸고,
그 과정에서 Kernel-Power 41(비정상 종료)이 남았다. 11/22도 같은 모양(BugCheckCode 0).

### L3. 증폭: 재부팅 후 아무것도 자동으로 안 떠 있음

- Docker Desktop `AutoStart` 설정은 **false**(시작 프로그램에는 Docker Desktop 등록됨 — 설정과 실제 시작 경로가 다름).
- 부팅 시 `docker compose up`을 수행하는 작업 스케줄러/시작 작업은 **없음**.
- `restart: always`는 엔진이 살아나면 예전 컨테이너를 되살리지만, 이번에는 컨테이너가
  **삭제된 상태**(00:24~01:04 사이 stop/compose bulk 시도가 반복됨)라 되살릴 대상이 없다.
- 따라서 호스트는 정상 부팅했는데 API `:8000`, 스케줄러, DB 컨테이너가 전부 없다.
  이 머신에서 `100.108.105.65:8000` 접속이 실패한 것도 같은 이유다.

### L4. 탐지 실패: 감시자가 피감시자와 같은 스택

- Prometheus / Alertmanager / Grafana가 **같은 compose 스택**에 있다. 호스트가 멈추면 감시자도 같이 죽는다.
- 호스트 밖 워치독(`db_availability_watchdog.yml`)은 시크릿 3종
  (`LIVE_DB_READONLY_URL`, `TS_OAUTH_CLIENT_ID`, `TS_OAUTH_SECRET`) 미등록으로 시크릿 게이트에서 실패 중이고,
  하트비트(`KBO_HEARTBEAT_URL`)도 설정 여부를 확인해야 한다(`.env` 값은 읽지 않음).
- 결과: 11-07~15 8일 정지 동안 **아무 경보도 나가지 않았다**(§17.11).

### L5. 설정 드리프트: 복구 명령이 틀릴 수 있음

- `docker-compose.prod.yml` / `dev.yml`의 주석과 환경변수 요구사항은 여전히 **Oracle ADB / Wallet**을 말하지만,
  실제 운영 저장소는 PostgreSQL(돈통의 `kbo_postgres` 컨테이너)이다.
- `docker-compose.local.yml`은 컨테이너 DNS `kbo_postgres`를 쓰는데, postgres는 `profiles: [local-db]`라
  `--profile local-db` 없이 `up -d api-server`만 하면 DB 없이 뜨고 **password/DNS 오류로 crash-loop**한다.
  이는 11-05에 이미 한 번 겪은 패턴(포트 프록시가 엉뚱한 컨테이너를 가리킴)과 같은 부류다.

## 3. 해결 계획

### Phase 0 — 복구 (운영자 실행, 이 문서에서는 실행하지 않음)

1. 호스트가 살아 있고 Docker 엔진이 응답하는지: `docker version`, `docker ps -a`.
2. **볼륨을 지우지 말 것.** `kbo_playwright_postgres-data`에 운영 데이터가 있다. `docker system prune` 금지.
3. 스택 기동(정확한 파일 조합·프로파일):
   ```powershell
   docker compose -f docker-compose.dev.yml -f docker-compose.local.yml --profile local-db up -d
   ```
4. 확인:
   ```powershell
   docker compose -f docker-compose.dev.yml -f docker-compose.local.yml ps
   curl http://127.0.0.1:8000/status
   python3 scripts/diagnose_scheduler_locks.py   # exit 0
   ```
5. 스케줄러가 돌기 시작하면 `data/last_runs/job_registry.json`의 날짜가 당일로 갱신되는지 확인.
   밀린 날짜를 한꺼번에 백필하지 말 것(§17.7-5).

### Phase 1 — 리소스 상한 (최우선 재발 방지)

- `%USERPROFILE%\.wslconfig` 신규 작성(6GB 호스트 기준, 예시):
  ```ini
  [wsl2]
  memory=3GB
  processors=2
  swap=1GB
  ```
  WSL2가 물리 메모리의 절반 이상을 먹지 못하게 하는 것이 핵심. 적용后 `wsl --shutdown` → Docker Desktop 재시작.
- `browserless` 동시 세션 10 → **2~3**, `CONNECTION_TIMEOUT=300000` → **120000**.
  다중 Chromium 세션이 메모리 폭증의 주범.
- `Grass`, `btweb` 자동 시작 검토(사용자 승인 필요) — 호스트 여유 메모리 확보.
- 검증: 부팅 직후 `Get-Process vmmemWSL` working set < 3GB, `FreePhysicalMemory` > 1GB 유지,
  `docker stats`로 스택 전체 메모리 추적.

### Phase 2 — 부팅 후 자동 복구 (restart: always의 공백 메우기)

- Windows 작업 스케줄러에 **"At log on" + 2분 지연** 작업 등록:
  ```powershell
  docker compose -f docker-compose.dev.yml -f docker-compose.local.yml --profile local-db up -d
  ```
  성공/실패를 `data/last_runs/compose_boot.json`에 기록하고 실패 시 알림.
- Docker Desktop `Auto start on login`을 켜고, 시작 프로그램 중복 등록 정리.
- 검증: 강제 재부팅 후 5분 내 `docker ps`에 5개 컨테이너 Up + `/status` 200.
  **이 게이트가 통과해야 "재발 방지"라고 말할 수 있다.**

### Phase 3 — 외부 탐지 복구

- `db_availability_watchdog.yml` 시크릿 3종 등록 → 워치독 재활성화.
- `KBO_HEARTBEAT_URL` 설정(healthchecks.io, Period 10m / Grace 15m). URL은 비밀값이므로
  채팅·로그에 붙이지 않는다(요청 전 `register_secret`로 마스킹됨 — §17.11).
- 중기: Prometheus/Alertmanager를 다른 호스트 또는 호스트 네트워크로 분리해
  "감시자와 피감시자 같은 스택" 문제 제거.
- 검증: 의도적으로 `docker compose stop scheduler` 후 25분 내 외부 경보 도착 여부 확인(유예 시간 포함).

### Phase 4 — 설정 정합성

- `docker-compose.prod.yml` / `dev.yml`의 Oracle·Wallet 주석과 필수 환경변수 설명을
  현행 PostgreSQL 계약으로 갱신(AGENTS.md의 Database Contract 기준).
- `docker-compose.local.yml` 문서의 시작 명령에 `--profile local-db` 추가.
- 실제 기동 명령을 한 곳으로 모아 운영 런북에 연결(복구 시 사람이 파일 조합을 고르지 않게).

### Phase 5 — 재발 시 진단 키트

다음 정지 때 아래를 남겨 L1 가정을 확정/기각한다:
- `Get-Process vmmemWSL | Select WorkingSet64,StartTime` (시계열)
- `Get-CimInstance Win32_OperatingSystem | Select FreePhysicalMemory`
- `Get-WinEvent System 41/6008/1001` + Kernel-Power 41의 PowerButtonTimestamp
- Docker monitor 로그의 `context deadline exceeded` 건수/구간
- `logs/crawl_failures.log`의 `Cannot allocate memory` 재발 여부

## 4. 지금 하지 말 것

- Docker API 타임아웃을 "크롤러 실패"로 오진하지 말 것. **엔진이 먼저 죽었다.**
- `28P01`을 "비밀번호가 틀렸다"로 단정하지 말 것(§18.5: 역할 부재·포트 오매핑도 같은 코드).
- `docker system prune` / 볼륨 삭제 — DB 데이터 볼륨은 생존해 있다.
- 로그/채팅에 `.env` 값이나 heartbeat URL을 붙이지 말 것.
- 미커밋 작업 트리(다른 세션 수정분 다수)를 건드리지 말 것. 이 문서는 신규 파일만 추가했다.

## 5. 미확정 사항

- WSL2 메모리 폭증이 최초 트리거라는 **직접 증거는 없다**(간접 신호 3종 + 런북 기록). Phase 5 키트로 확정.
- 11-25 00:57:09 전원 버튼이 사람의 개입인지 원격 전원 관리인지 미확정.
- 11-22 정지(Kernel-Power 41, BugCheck 0)의 최초 트리거는 로그 회전으로 소실되어 미확정.
- 하트비트 URL 설정 여부는 `.env`를 읽지 않아 확인하지 않았다(운영자가 마스킹된 키존재만 확인).

## 6. 실행 기록 (2026-11-25)

| Phase | 상태 | 결과 |
| --- | --- | --- |
| 0 복구 | **완료** | `--profile local-db`로 7개 컨테이너 기동. 이미지 재빌드(322s) 포함. `/status` HTTP 200(games 26,525). 처음 4분간 `unhealthy`였는데 entrypoint의 `/ms-playwright` chown + Python import가 10초 헬스 타임아웃을 넘긴 것(런북 §7과 동일). 이후 전 컨테이너 `healthy`. |
| 1 리소스 상한 | **부분 완료** | `%USERPROFILE%\.wslconfig`에 `memory=3GB · processors=2 · swap=1GB` 기록. 적용은 `wsl --shutdown`이 필요한데, 방금 복구한 엔진을 다시 죽이고 8분 chown을 반복할 위험이 커서 **다음 재부팅 시 반영**으로 미뤘다(부팅 복구 스크립트가 함께 들어가 있어 재부팅 후 자동 기동). 즉시 완화로 `docker-compose.local.yml`의 browserless 동시 세션 10→3·타임아웃 300s→120s 적용 후 컨테이너 재생성: 가용 메모리 344MB→561MB, `vmmemWSL` 1,666MB→1,474MB. 여전히 타이트하므로 운영자 판단으로 `Grass`/`btweb` 자동 시작을 끄는 것을 권고한다. |
| 2 부팅 자동 복구 | **완료(대체 경로)** | 작업 스케줄러 등록은 관리자 권한 부재로 거부. 대신 시작 프로그램 `KBO-DockerStack-AutoStart.cmd` + `scripts/maintenance/start_docker_stack.ps1`(2분 지연, 멱등, `compose_boot.json` 마커)로 구현. 파서 오류 0. |
| 3 외부 탐지 | **블록(운영자 조치 필요)** | GitHub 시크릿 3종은 이 호스트에서 설정 불가. `.env` 키 존재 scanning 결과 `KBO_HEARTBEAT_URL` **부재** 확인(값은 읽지 않음). 체크리스트: 시크릿 3종 등록 → 워치독 재활성화 → heartbeat URL 등록 → 의도적 stop 후 25분 내 경보 확인. |
| 4 설정 정합 | **부분 완료** | `docker-compose.local.yml`: 시작 명령에 `--profile local-db` 명시, scheduler/api 헬스체크 timeout 10s→30s·start_period 30s→180s(실제 운영 override에만 적용). `docker-compose.prod.yml`: 레거시 Oracle 구성임을 경고하는 헤더 추가. `dev.yml`은 다른 세션이 수정 중이라 건드리지 않음. `docker compose config --quiet` exit 0. |
| 5 진단 키트 | **완료** | `scripts/maintenance/capture_docker_host_diagnostics.ps1` 추가(읽기 전용, 비밀값 없음): 메모리·Kernel-Power 41/6008/1001·Docker monitor 타임아웃·`Cannot allocate memory`·락 파일을 `data/diagnostics/`에 스냅샷. 파서 오류 0. |

### 실행 중 새로 발견한 것

- `[PLAYWRIGHT-PATCH] Failed to apply playwright patches: No module named 'playwright._impl._connection'` —
  `src/__init__.py:164`가 Playwright 1.65.2에서 제거된 내부 모듈을 import한다.
  import 자체는 warning으로 잡혀 서비스 기동에는 영향이 없지만, 디버그 dispatch 패치가
  적용되지 않는다. 별도 이슈로 후속 처리 필요.
- `scripts/diagnose_scheduler_locks.py`가 호스트에서 보면 `live_refresh.lock`/`maintenance.lock`을
  "PID 1(dead)"로 보고 exit 1을 낸다. 컨테이너가 PID 1로 락을 소유한 정상 형태이며,
  컨테이너 내부의 own-PID guard가 재획득한다. **호스트 진단기의 exit 1을 서비스 다운으로 오독하지 말 것.**
- `data/last_runs/job_registry.json`은 11-24 날짜 유지. 스케줄러가 방금 올라왔으므로 당일 잡 실행 후 갱신되는지
  다음 날 아침에 확인한다(밀린 날짜 일괄 백필 금지).

## 7. E:\Server 이전 (2026-11-27)

- **새 경로**: repo `E:\Server\KBO_playwright`, Docker Desktop WSL 디스크
  `E:\Server\WSL\DockerDesktopWSL`(`settings-store.json`의 `CustomWslDistroDir`).
  기존 `D:\server-data\KBO_playwright`는 롤백용으로 그대로 유지했다.
- **경로 갱신 4곳**: 시작 프로그램 `KBO-DockerStack-AutoStart.cmd`,
  `scripts/maintenance/{start_docker_stack,check_postgres_health,capture_docker_host_diagnostics}.ps1`.
  compose 파일은 `./data`·`./logs` 상대경로라 수정 불필요.
- **복제 검증**: robocopy `/E` 후 상위 디렉터리 전수 파일 수 일치, `git fsck --full` 무결함,
  미커밋 작업 트리 보존(신규 수정 1건은 `check_postgres_health.ps1` 경로 변경분).
- **DB 복원 완료**: Docker 엔진이 비어 있어(`docker system df` 전부 0)
  `D:\kbo_backup\bega_prod_20261107.dump`를 새 `kbo_playwright_postgres-data` 볼륨에 복원.
  `bega_prod_user`를 임시 superuser로 만들고 `--no-owner --no-privileges`로 복원한 뒤
  `NOSUPERUSER`로 되돌림. 실측: game 26,525 · player_basic 8,066 · rag_chunks 380,339 ·
  DB 10 GB.
- **두 번째 시도에서 성공한 이유**: 첫 복원은 380K 벡터의 `idx_rag_chunks_embedding_hnsw`/
  `ivfflat` 생성이 WSL 3GB 한도를 넘어 중단됐다. `pg_restore -l` 목록에서 그 두 줄만 제외한
  `D:\kbo_backup\toc_filtered.list`로 `--use-list` 복원했다. **두 벡터 인덱스는 아직 없다** —
  RAG 하이브리드 검색의 정확도는 그대로지만 대량 스캔이 느려지므로 여유 있을 때 재생성할 것.
  복원 중 `autovacuum=off`·`synchronous_commit=off`로 WAL 경합을 줄이고 완료 후 `RESET`.
- **디스크 주의**: `E:`는 외부 USB 디스크(ST2000DM008)로 순차 쓰기 약 10 MB/s(`D:`는 14 MB/s).
  `initdb`가 `D` 상태로 수 분 멈추거나 `apt-get` 이미지 빌드가 30분 넘는 것은 고장이 아니라
  느린 I/O다. 컨테이너를 지우지 말고 기다릴 것. 화면의 `unhealthy`는 init 진행 중일 수 있다.


