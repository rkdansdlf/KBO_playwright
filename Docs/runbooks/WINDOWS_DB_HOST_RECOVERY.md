# Windows DB 호스트 복구 런북 (돈통 · 구 ch806-08)

> 이 문서는 **Windows 서버 앞(또는 사내망 PC)에서** 실행할 절차다.
> 원격(Mac 등 다른 tailnet 기기)에서는 이 서버로 들어갈 원격 채널(SSH·RDP·WinRM)이 모두 닫혀 있어 대신 실행할 수 없다(2026-10 관측).
>
> **크롤러 스케줄러도 이 Windows 서버에서 돈다**(2026-10-18 운영자 확인). PostgreSQL만 Windows에 있고 스케줄러는 Mac(launchd)에서 돈다는 이전 설명은 더 이상 맞지 않다.
> 스케줄러 실행·재시작·로그 위치·작업 스케줄러 등록은 [`WINDOWS_SCHEDULER.md`](WINDOWS_SCHEDULER.md)를 본다.
> DB 복구 후 스케줄러 확인 절차는 §7에 있다. §9 이후는 Mac에서 관측·작업하던 시기의 기록이라 "Mac" 표현을 그대로 둔다.
>
> ⚠️ **주소 정본은 §18.1 이다.** 2026-11-20 에 호스트가 `ch806-08`(`100.81.73.13`)에서
> `돈통`(`100.108.105.65`)으로 옮겨졌다. §2~§17 본문에 남은 옛 주소는 **당시 기록**이며,
> 그 명령을 그대로 복사해 실행하면 죽은 호스트를 본다.

## 1. 대상과 현재 증상

| 항목 | 값 |
|---|---|
| 호스트 | `ch806-08` (Windows) → 2026-11-20부터 **`돈통`** (§18.1) |
| 네트워크 주소 | Tailscale `100.81.73.13` → **`100.108.105.65`** (§18.1) |
| 역할 | KBO_playwright 운영 PostgreSQL (`DATABASE_URL=postgresql://<user>@100.108.105.65:5432`) — BEGA 백엔드와 공유 |
| 역할 (스케줄러) | 크롤러 스케줄러 `scripts/scheduler.py` — Windows 작업 스케줄러로 상주 ([`WINDOWS_SCHEDULER.md`](WINDOWS_SCHEDULER.md)) |
| 서버 앞 접근 | RDP(3389)·SSH(22)·WinRM(5985/5986) **무응답** → 사내망 PC의 RDP 또는 물리 접근 필요 |

**2026-10-05 Mac 관측 기준**

| 포트 | 상태 |
|---|---|
| 5432 (PostgreSQL) | **무응답 (SYN timeout, RST 아님)** |
| 3389 (RDP) / 22 (SSH) / 5985·5986 (WinRM) | 무응답 |
| 445 (SMB) / 135 (RPC) | **OPEN** |
| Tailscale ping | **정상 (29ms)** |

> **2026-11-09 재측정에서 445·139·3389 는 닫혔다.** 위 표는 10-05 시점의 기록이다.
> 현재 상태와 전 채널 실측은 **§17.3** 을 본다.

해석: 네트워크 계층(Tailscale)은 정상이고, **Windows 쪽 방화벽 DROP 또는 PostgreSQL 서비스 미기동**이다.
`RST`가 아니라 timeout이라는 점은 "서비스가 죽어서 거부"보다 **방화벽이 먼저 버리는 경우**와 일치한다
(둘 다 가능하므로 §3에서 서비스와 방화벽을 함께 확인한다).

## 2. 빠른 복구 카드 (관리자 PowerShell, 위에서부터)

```powershell
# 1) 서비스 상태
Get-Service *postgres* | Format-Table Name, Status, StartType -AutoSize

# 2) 내려가 있으면 시작 + 자동 시작 고정
Get-Service *postgres* | Start-Service
Get-Service *postgres* | Set-Service -StartupType Automatic

# 3) 5432 LISTEN 확인 (0.0.0.0/[::] 이면 바인딩 정상)
Get-NetTCPConnection -LocalPort 5432 -State Listen -ErrorAction SilentlyContinue |
    Select-Object LocalAddress, LocalPort, OwningProcess

# 4) Tailscale 인터페이스가 Public으로 분류됐으면 Private로 (사설 규칙이 다시 적용됨)
Get-NetConnectionProfile |
    Where-Object { $_.InterfaceAlias -like "*Tailscale*" } |
    Set-NetConnectionProfile -NetworkCategory Private

# 5) 그래도 원격에서 안 되면: Tailscale 대역만 허용하는 인바운드 규칙 추가
New-NetFirewallRule -DisplayName "PostgreSQL 5432 (Tailscale only)" `
    -Direction Inbound -Protocol TCP -LocalPort 5432 -Action Allow `
    -RemoteAddress 100.64.0.0/10
```

> 스케줄러는 같은 서버에서 붙으므로, 원격 허용이 필요한 것은 이 DB를 쓰는 다른 tailnet 기기뿐이다(BEGA 백엔드 등).
> 더 좁게 열려면 그 기기들의 IP만 `-RemoteAddress`에 넣는다. 이것이 최소 권한이다.
> (이전에는 스케줄러가 돌던 Mac `100.103.157.51` 한 대만 열었다. 지금은 그 Mac이 DB에 붙을 일이 없다면 넣지 않는다.)
> 스케줄러의 `DATABASE_URL`이 이 서버의 Tailscale 주소(`100.81.73.13`)를 쓴다면, 규칙을 좁힌 뒤 스케줄러 연결도 함께 확인한다(§7).

## 3. 진단 상세 (결과별 분기)

### 3-1. 서비스

```powershell
Get-Service *postgres* | Format-Table Name, Status, StartType, DisplayName -AutoSize
```

- `Running` → §3-2로
- `Stopped` → `Start-Service`; 실패하면 로그/디스크 확인
  ```powershell
  Get-ChildItem "C:\Program Files\PostgreSQL" -Recurse -Filter "postgresql*.log" -ErrorAction SilentlyContinue |
      Sort-Object LastWriteTime -Descending | Select-Object -First 3 FullName, LastWriteTime
  Get-Content "<위 경로>" -Tail 50
  Get-PSDrive C | Select-Object Used, Free
  ```
- 서비스 이름은 버전마다 다르다(`postgresql-x64-16` 등). 와일드카드 결과의 `Name`을 그대로 사용한다.

### 3-2. 바인딩·로컬 도달성

```powershell
netstat -ano | findstr :5432
Test-NetConnection -ComputerName 127.0.0.1 -Port 5432
Test-NetConnection -ComputerName 100.81.73.13 -Port 5432
```

| 결과 | 진단 |
|---|---|
| 출력 없음 | LISTEN 안 함 → §3-1(서비스) 또는 `listen_addresses` 문제(§3-5) |
| `0.0.0.0`/`[::]` LISTEN + 로컬 실패 | 서비스 기동 직후가 아니면 로그 확인 |
| `127.0.0.1`만 LISTEN | Tailscale IP에 바인딩 안 됨 → §3-5 |
| 로컬(127.0.0.1)은 성공, Tailscale IP 실패 | **방화벽이 원격만 차단** → §3-3 |

### 3-3. 방화벽 프로필

```powershell
Get-NetConnectionProfile | Format-Table InterfaceAlias, InterfaceDescription, NetworkCategory -AutoSize
Get-NetFirewallProfile      | Format-Table Name, Enabled, DefaultInboundAction -AutoSize
```

- **Tailscale 어댑터가 `Public`이면 그것이 원인**이다. Windows 방화벽은 프로필별로 규칙을 적용하므로,
  사설/도메인 전용 규칙이 Public 프로필에는 적용되지 않는다 → §2-4로 재분류.

### 3-4. 5432 인바운드 규칙

```powershell
Get-NetFirewallPortFilter | Where-Object LocalPort -eq 5432 |
    ForEach-Object { Get-NetFirewallRule -AssociatedNetFirewallPortFilter $_ } |
    Select-Object DisplayName, Enabled, Profile, Action, Direction | Format-Table -AutoSize
```

- 규칙이 없거나 `Profile`이 제한적이면 §2-5로 추가.

### 3-5. `listen_addresses` / `pg_hba.conf` (127.0.0.1만 LISTEN일 때)

```powershell
Get-ChildItem "C:\Program Files\PostgreSQL" -Recurse -Filter postgresql.conf -ErrorAction SilentlyContinue |
    Select-Object FullName
Select-String -Path "<postgresql.conf 경로>" -Pattern "^#?\s*listen_addresses"
```

```powershell
$conf = "<postgresql.conf 경로>"
Copy-Item $conf "$conf.bak-20261005"
(Get-Content $conf) -replace "^#?\s*listen_addresses\s*=.*", "listen_addresses = '*'" | Set-Content $conf

# 같은 data 디렉터리의 pg_hba.conf 끝에 Tailscale 대역 추가
Add-Content "<pg_hba.conf 경로>" "`nhost    all    all    100.64.0.0/10    scram-sha-256"

Get-Service *postgres* | Restart-Service
```

### 3-6. 이력·이벤트·구성 (원인 기록용)

```powershell
Get-HotFix | Sort-Object InstalledOn -Descending | Select-Object -First 5 HotFixID, InstalledOn
Get-EventLog -LogName Application -Source *postgre* -Newest 20
tailscale status
tailscale ip -4
tailscale version
```

## 4. 검증 (서버에서)

```powershell
Get-NetTCPConnection -LocalPort 5432 -State Listen | Select-Object LocalAddress, LocalPort
Test-NetConnection -ComputerName 100.81.73.13 -Port 5432   # TcpTestSucceeded : True 가 목표
```

## 5. 재발 방지

```powershell
# 자동 시작 확인
Get-Service *postgres* | Set-Service -StartupType Automatic
Get-Service *postgres*, Tailscale | Format-Table Name, Status, StartType

# 서비스 복구 옵션: 60초 후 자동 재시작 (서비스명은 실측값으로)
sc.exe qfailure "postgresql-x64-16"
sc.exe failure  "postgresql-x64-16" reset=86400 actions=restart/60000/restart/60000
```

체크리스트:
- [ ] 서비스 `Automatic` + 복구 옵션 등록
- [ ] 방화벽 규칙은 **Tailscale 대역(또는 이 DB를 쓰는 기기 IP)으로 제한** — 전체 공개 금지
- [ ] Windows Update 직후에는 `Get-NetConnectionProfile`로 Tailscale 프로필 재확인
- [ ] Tailscale 자동 시작 확인 (`Get-Service Tailscale`)
- [ ] 스케줄러 작업이 부팅 후 자동으로 뜨는지 확인 ([`WINDOWS_SCHEDULER.md`](WINDOWS_SCHEDULER.md) §4·§6)

## 6. 하지 말 것

- `-Profile Any -RemoteAddress Any`로 5432를 인터넷에 공개하지 않는다 (Tailscale 대역/필요한 기기 IP로 제한).
- 서비스 계정·비밀번호를 임의로 바꾸지 않는다 (BEGA 백엔드와 공유 중).
- PostgreSQL 재시작은 현재 연결을 끊는다. 같은 서버의 스케줄러 연결도 끊기므로, 가능하면 진행 중인 DB 잡이 없을 때 한다(`logs\scheduler.log` 끝을 먼저 본다).
- Mac의 launchd 스케줄러를 다시 켜지 않는다. Windows 스케줄러와 함께 돌면 같은 DB에 스케줄러 두 개가 쓴다.

## 7. 복구 후 (Windows 서버에서 실행)

```powershell
cd "<프로젝트 경로>"

# 1) 도달성 (스케줄러의 DATABASE_URL이 가리키는 주소로)
Test-NetConnection -ComputerName 100.81.73.13 -Port 5432

# 2) 마이그레이션 체인 확인 (read-only)
$env:PGCONNECT_TIMEOUT = "5"
& "<파이썬 경로>" -m src.cli.apply_postgres_migrations --check

# 3) 통과하면 Phase G 재개(G1 → G4~G7): DLQ 통계/스냅샷 검증/원장 census
```

- `<프로젝트 경로>`, `<파이썬 경로>`는 [`WINDOWS_SCHEDULER.md`](WINDOWS_SCHEDULER.md) 첫 표의 값이다.
- **스케줄러는 DB가 끊겨도 내려가지 않는다.** DB 잡마다 fail-fast 게이트가 먼저 DB를 확인하고, 안 되면 `Job ... skipped: database unreachable`를 남기고 건너뛴다. DB가 돌아오면 다음 실행부터 다시 돈다. 그래서 DB 복구만으로는 보통 재시작이 필요 없다.
- DB 복구 후 [`WINDOWS_SCHEDULER.md`](WINDOWS_SCHEDULER.md) §6으로 스케줄러를 확인한다.
  - 작업이 `Running`이고 프로세스가 하나인지
  - `logs\scheduler.log`에서 `skipped: database unreachable`가 멈추고 잡이 정상 완료되는지
- 서버 재부팅으로 스케줄러가 안 떠 있으면 `Start-ScheduledTask -TaskName "<작업 이름>"`으로 시작한다. 재시작 절차는 `WINDOWS_SCHEDULER.md` §5를 따른다.

### 7-1. 이전 방식: Mac launchd 스케줄러 재개 (사용하지 않음)

스케줄러가 Mac에서 돌던 시기의 절차다. **지금은 실행하지 않는다.** 실행하면 Windows 스케줄러와 동시에 돌게 된다. 기록용으로만 남긴다.

- 당시 스케줄러는 Mac에서 꺼 두었다(`~/Library/LaunchAgents/com.kbo-playwright.scheduler.plist.disabled`). DB 복구를 확인한 뒤 `bash scripts/restore_scheduler_launchd.sh --dry-run`으로 확인하고 `bash scripts/restore_scheduler_launchd.sh`로 재개했다.
- 그 스크립트는 repo 템플릿(`scripts/launchd/`)과 `scripts/install_scheduler_launchd.sh`를 재사용했다. `state = running`, `scheduler.py` 프로세스, `Registered job: crawl_daily_games` 로그를 확인한 뒤에만 `.disabled` 복사본을 정리했다.
- `com.kbo.daily_ingest`·`com.kbo.monthly_embed_upgrade`는 다른 프로젝트(KBO_platform/bega_AI) 소유라서 손대지 않았다.

## 8. 서버 접근자가 기록해 줄 것

- §2·§3 명령의 출력 원문(특히 `Get-Service`, `Get-NetConnectionProfile`, 5432 규칙 조회)
- 최근 Windows Update 5건과 Tailscale 버전
- 변경한 설정(파일 백업 경로 포함)
- 재발 시각과 그때의 방화벽 프로필

## 9. 복구 결정 기록 (2026-10-12 ~ 10-13)

Windows `kbo_postgres`(bega_prod) 장애 복구에서 내린 결정과 근거. 각 결정은 복구 과정에서 실제로 확인한 사실을 바탕으로 한다.

### 9.1 원본 보존 (가장 먼저 한 일)

- 손상된 볼륨 `kbo_playwright_postgres-data`를 호스트 사본 `D:\kbo_backup\volume_copy_20261013`로 보존했다.
- 검증: `global/pg_control` md5 `3fcacd03…`, 3,351개 파일, `pg_wal` 63개가 원본과 일치.
- 이 사본은 장애 직전 상태이므로 원인 분석과 롤백에 사용한다. 분석이 끝나기 전에는 삭제하지 않는다.

### 9.2 복구 방식: pg_resetwal (사본 볼륨에서만)

- 원인: `pg_control`이 `4/7AFE2D60` 체크포인트를 가리켰으나, 그 WAL 세그먼트가 없어 기동이 PANIC으로 실패했다.
- 읽을 수 있는 WAL은 `5/B6000000` ~ `5/B6F5E4B0`이었다. 이 구간에 체크포인트 `5/B6F0BF48`이 있었지만, 공식 도구로는 `pg_control`을 그 위치로 되돌릴 수 없었다.
- 선택: `pg_resetwal -f -x 40000`을 복구 사본 볼륨(`kbo_pg_recover`)에만 실행했다. 원본 볼륨에는 쓰지 않았다.
- `-x 40000`이 필요한 이유: `pg_control`의 NextXID가 `36811`로 남으면 WAL 마지막 XID `38752`보다 작아서, 재임베딩 행이 보이지 않는다(행 수 0처럼 보임). 실제 데이터 파일 손실은 아니었다.
- 교훈: `pg_resetwal`은 `-x`를 반드시 WAL 최대 XID보다 크게 지정하고, 기동 후 `txid_current()`와 행의 `xmin`을 대조한다.

### 9.3 손실 범위 (확인된 것과 미확인인 것)

- 확인됨: 버려진 WAL 구간은 `5/B6F5E4B0` 이후이며, 2026-10-12 19:00~19:05 UTC의 커밋 약 100건 규모다.
- 확인됨: WAL 분석으로 장애 손실에 의한 `game` 행 삭제는 0건이다.
- 미확인: 위 커밋 100건이 어떤 테이블의 어떤 행인지. 애플리케이션 로그로 확인이 필요하다.

### 9.4 백업

- 복구 직후 운영 DB를 `pg_dump -Fc`로 백업했다: `D:\kbo_backup\bega_prod_after_recovery_20261013.dump`, 약 1.65 GiB.
- sha256: `4398455c7e5763f917ff8b3c38672e4b459a895484efbc568b20e3e54d18c11e`
- 검증: `pg_restore -l` 정상, 목록 1,394개 항목.

### 9.5 `rag_chunk_terms` 미복원

- 결정: 옛 term 테이블을 복원하지 않는다(선택지 A).
- 근거: 옛 term 테이블의 chunk id 222,987개 중 약 78%(174,552개)가 재임베딩 `rag_chunks`(583,265행)에 없다. 존재하는 행만 남기면 4,287,429행 중 814,605행(약 19%)만 남는다.
- 사용처: 이 테이블은 Oracle 경로의 희소 검색에서만 쓰인다. PostgreSQL 경로는 `content_tsv` 전문 검색을 쓴다. 현재 운영은 `RAG_BACKEND=oracle`이라 서비스 영향은 없다.
- 후속: PostgreSQL 경로를 운영에 올릴 때 현재 corpus에서 재생성해야 한다.
- 참고: 결정 보조로 외부 판단 모델(OpenRouter 경유)에 요약을 보냈고 선택지 A(확률 0.76)가 나왔다. 최종 판단은 운영 책임자가 했다.

### 9.6 데이터 차이 (`game`)

- 덤프에 있고 운영에 없는 행: 7개(`game_id`: 19950620LTOB0, 19950621LTOB0, 19950620LGTP0, 19950620HTSL0, 19950621HTSL0, 19950620SSHH0, 19950621SSHH0). 모두 시즌 199500, 상태 `CANCELLED`. 10-10, 10-11, 10-12 덤프 세 개 모두 504행에 포함돼 있었고, 운영은 497행이다. 삭제 시점은 10-12 덤프 이후 복구 구간 안으로 보인다. 자식 행(라인업, 이닝, 타격)은 덤프에서도 0건이었다.
- 행위자: 미확인. 원장에 healer, cleanup, 1995 관련 실행 기록은 0건이고, `correction_audit_trail`도 0건이다. 장애 중 블라인드 구간이나 복구 중 직접 SQL 실행이 가능성으로 남아 있지만 근거는 없다.
- 운영에만 있는 행: 2개(`597889`, `597890`, 예정 경기). 덤프 이후 추가된 행이다.
- 덤프 대비 순감소: 27,393 → 27,388 (-7 + 2 = -5). 다른 행 삭제는 확인되지 않았다.
- 같은 구간의 전체 상태 변화: `CANCELLED` 9,547 → 6,933 (-2,614), `UNRESOLVED_MISSING` 241 → 2,848 (+2,607). 운영 값은 2026-10-13 조회로 확인했다. 기준 값은 장애 구간 이전 스냅샷이다(재조사 보고 기준). 변경 원인은 미확인이다. 앞서 추정했던 `auto_healer`는 실행 기록이 없어서 철회한다.

### 9.7 인덱스, 콜레이션, 검증

- HNSW 인덱스: 보류. PostgreSQL 경로를 활성화할 때 생성한다.
- 콜레이션: `template1`의 기록 버전을 2.41에서 2.36으로 갱신했다(2026-10-13). 운영 DB(`bega_prod` 등)는 기록과 실측이 모두 2.36이므로 REINDEX는 하지 않았다.
- 검증(2026-10-13): btree 인덱스 347개 `bt_index_check`(heapallindexed) 통과, 기본 테이블 96개 `verify_heapam` 손상 행 0건.
- 공개 API(`api.begabaseball.xyz`): 2026-10-13 조회 기준 `/api/stadiums`, `/api/leaderboard`, `/api/home/bootstrap`, `/api/games/past` 모두 200이다. 같은 날 다른 경로로 확인한 보고에서 401이 있었으나 URL이 달라 이 항목의 재현 대상에서 제외했다.

### 9.8 정리

- 제거함: `pg_scratch` 컨테이너와 `kbo_pg_scratch` 볼륨(검증용 복원 DB), `kbo_postgres_plain16_bak` 컨테이너.
- 제거 이유(후자): 중지된 상태였지만 운영 볼륨 `kbo_playwright_postgres-data`를 마운트하고 있어, 기동되면 같은 데이터에 두 번째 PostgreSQL이 붙을 수 있었다.
- 보류: `kbo_pg_recover` 볼륨은 롤백용으로 안정화 확인 뒤 제거한다.
- 보존: `D:\kbo_backup`의 모든 덤프, `volume_copy_20261013`.

### 9.9 재조사 결론 (2026-10-14)

`game` 상태 변경과 7행 삭제는 코드와 운영 DB를 대조해 원인을 좁혔다. **상태 변경의 작성자는 여전히 호출 로그로 확정되지 않았고**, 아래는 원인이 될 수 있는 경로와 그것이 왜 반복되면 안 되는지에 대한 기록이다.

#### 상태 변경은 "실패한 수집이 결과를 덮어쓴" 것이었다

`updated_at`으로 실행 시각을 복원했다(운영 DB 타임존 `Etc/UTC` 확인, KST 오독 배제). 두 번의 스윕이 날짜순으로 진행된 것이 드러난다.

| 실행 시각 (UTC) | 처리 범위 | 행 수 | 결과 상태 |
|---|---|---|---|
| 2026-09-23 07:52~07:54 | 1982-03-27 → 1982-10-14 | 241 | `CANCELLED` |
| 2026-09-23 08:17~08:26 | 1995-06-24 → 2000-10-13 | 2,848 | `UNRESOLVED_MISSING` |
| 2026-10-12 18:12 → 19:02 | 1982-03-27 → 1995-06-23 | — | `CANCELLED` |

현재 상태는 `game_date` 1995-06-23/24을 경계로 나뉜다. 10-12 실행은 19:02:40(1995-06-23)에서 멈췄고, 그 다음 날짜를 처리하기 전에 장애가 났다.

원인은 `_apply_detail_failure_fallback`(`src/cli/pipelines/run_daily_update.py`)의 보호 집합이 `CANCELLED`/`POSTPONED`뿐이었다는 점이다. 08-26 `apply_season_to_db`가 1983~2000을 `COMPLETED`로 적어놨고, detail 수집 실패 시 과거 날짜는 `UNRESOLVED_MISSING`으로 떨어지는데 `COMPLETED`는 보호 대상이 아니었다. **경기를 취소한 것이 아니라, 이미 끝난 경기에서 "몸체가 없다"는 사실만으로 결과를 버렸다.** `COMPLETED`와 `DRAW`를 보호 집합에 넣었다.

수렴하지 않았던 이유도 여기에 있다. `_find_detail_gaps`는 `COMPLETED`/`DRAW` 중 batting·pitching이 없는 날짜를 백필 대상으로 잡는다. 1983~2000은 본문이 한 건도 없어(측정: 이닝·라인업·타구·투구 전부 0행) 전부 대상이 되었고, 각 실행이 상태를 덮어써 다음 스캔에서 빠졌다. **데이터를 못 모아서 회수가 아니라 상태를 지워서 "진행"한 형태**다.

#### 7행 삭제: 고아 정리가 아니다

`game_metadata` 7행이 **전부 살아 있었다.** 부모를 `ON DELETE CASCADE`로 지웠다면 자식은 따라 사라진다. 따라서 삭제는 `game`만 겨냥했다.

`game`을 삭제하는 코드는 저장소에 두 곳뿐이다 — `scripts/historical/apply_season_to_db.py`(연도 전체 삭제 후 재삽입)와 `src/cli/sync/sync_sqlite_to_postgres.py`(테이블 전체 truncate). `src/maintenance/orchestrator.py`의 orphan 정리는 자식행만 지우고 `game`을 건드리지 않는다. 어느 것도 이틀치 7행을 지우지 않고, 해당 구간 실행 기록도 없다.

두 날짜 전체(1995-06-20 4경기, 06-21 3경기)가 통째로 사라졌고, answer set 504경기와 19개 시즌 전수 대조에서 **1995년 7건만이 유일한 불일치**였다. `scripts/maintenance/restore_deleted_game_rows`로 복원했다(`CANCELLED`, 10-12 덤프 기록값). 재실행 시 `missing=0`으로 멱등하다.

#### 남는 불확실성

- **"2,848행은 원래 `CANCELLED`였다"는 전제가 아직 서 있지 않다.** `data/archive/status_1983_2000_backup_20261012_202403.json`(10-12 20:24 KST)은 1983~2000 전부를 `CANCELLED`로 기록하지만, 운영 DB의 같은 행들은 `updated_at`이 09-23이고 값이 `UNRESOLVED_MISSING`다. 둘이 동시에 참일 수 없다. 덤프를 별도 DB로 복원해 대조해야 기준값이 정해진다.
- 09-23 08:17~08:26 구간의 주체는 확정되지 않았다. 초당 약 5행의 속도는 날짜별 CLI 호출이 아니라 단일 프로세스가 행을 순회한 형태인데, 해당 경로가 아직 특정되지 않았다.
- 장애 근본 원인: `pg_control`이 최신 체크포인트를 따라가지 않은 이유, Docker Desktop과 디스크 상태.

### 9.10 재발 방지 (2026-10-14)

- `src/config/historical_backfill_policy.py` + `Docs/config/historical_backfill_dates.yaml`: 과거 시즌의 상태 쓰기는 커밋된 승인 목록에 없으면 거부된다. 목록 밖 날짜가 필요하면 설정 파일을 고쳐 커밋하는 것이 승인 행위이며, 플래그로 우회할 수 없다.
- 거부해도 실행은 죽지 않는다. 전이는 계산·보고만 하고 쓰지 않는다 — 과거 날짜에서 review/story 배치가 함께 실패하지 않도록.
- `refresh_game_status_for_date`는 실제로 쓴 전이마다 `correction_audit_trail`에 1행을 남기며, 근거 5플래그와 경과일수, 호출자 이름을 함께 기록한다. 매니페스트에는 상태 전이 집계가 들어간다(전 2,848건 스윕은 매니페스트가 정상 실행처럼 보였다).
- `_find_detail_gaps`/`_find_pbp_gaps`는 `SOURCE_LIMITED_SEASON_FLOOR`(2001) 이전을 제외한다.

### 9.11 DB 접속 불가 재발 (2026-10-14 16:2x UTC 관측)

`game` 7행 복원을 마친 뒤 다음 작업(D7 RAG 정체성 백필 드라이런)을 시도하다 연결이 서지 않았다.

| 확인 항목 | 결과 |
|---|---|
| TCP 5432 | **연결 성공** |
| ICMP `ping 100.81.73.13` | 2/2 응답, 평균 11.5ms |
| psycopg2 연결 | **`server closed the connection unexpectedly`** (3회 연속 재현) |
| 서버 서비스 상태 | **관측 불가** — §1대로 Mac에서 RDP·SSH·WinRM이 모두 닫혀 있다 |

TCP가 열려 있으면서도 시작 핸드셰이크 직후 서버가 연결을 끊는 것은 §1 표의 증상과 같은 계열이다. 네트워크가 아니라 **PostgreSQL 서비스 상태** 문제로 보고 §2의 빠른 복구 카드를 따른다.

이 장애가 막은 것:

- D7 `backfill_rag_index_identity` 드라이런(58만 행 대상) — **읽기 전용이므로 손실 없음**
- 1982 병합 적용(`merge_1982_duplicate_games --apply`) — 드라이런은 이미 확인됨(241쌍, 필드 641개 이동, 불일치 0)
- §9.9의 덤프 재조회와 D3·D6 — 원래부터 운영자 조치 대기 상태였다

### 9.12 남은 작업과 그 대기 사유 (2026-10-15 KST 기준)

DB가 복구되면 순서대로 진행한다. **아무 것도 자동 복구하지 않는다.**

| # | 작업 | 대기 사유 | 선행 조건 |
|---|---|---|---|
| 1 | D3 — 2,848행 격리 표시 | 기준값 미확정 | 10-12 덤프를 별도 DB로 복원해 `1983-2000` 상태 대조(§9.9의 모순 해소) |
| 2 | D6 — `stat_rankings` 재생성 | 차분 시즌 미확정 | 덤프 기준 `SELECT season, COUNT(*) ... GROUP BY 1` 확보 후 **차분 시즌만** 재생성 |
| 3 | D7 — `index_version`/`indexed_at` 백필 | 호스트 환경변수 미확인 | Windows의 `RAG_INDEX_VERSION` 확인 (없으면 `rag-v1`, `indexed_at=2026-10-12`) |
| 4 | D4 — 1982 병합 적용 | 게임 ID 규칙 미확정 | `apply_season_to_db.py:31-38`의 MBC→MB 축약이 중복 원인이라는 주석이 미검증 — ID 생성 규칙을 먼저 확정 |
| 5 | 상태 변경의 행위자 규명 | 로그 부재 | `game` 7행 삭제 주체, 09-23 08:17~08:26 실행 주체 |

각 항목의 명령과 가드는 저장소에 준비되어 있다.

```bash
# 3. RAG 정체성 백필 (읽기 전용 드라이런 먼저)
venv/bin/python -m src.cli.backfill.backfill_rag_index_identity \
  --skip-vector --json --index-version rag-v1 --indexed-at 2026-10-12
KBO_ALLOW_HISTORICAL_RESTORE=1 venv/bin/python -m scripts.maintenance.restore_deleted_game_rows --year 1995 --apply

# 4. 1982 병합 (검증 후 삭제, 스냅샷 자동 기록)
KBO_ALLOW_1982_DEDUP=1 venv/bin/python -m scripts.maintenance.merge_1982_duplicate_games --apply
```


Mac 로컬 스케줄러는 `com.kbo-playwright.scheduler.plist.disabled` 등 3개 모두 비활성이므로, 이 Mac에서 죽은 DB를 향해 재시도하는 프로세스는 없다.
(2026-10-15 당시 기록이다. 지금 스케줄러는 Windows 서버에서 돈다 — [`WINDOWS_SCHEDULER.md`](WINDOWS_SCHEDULER.md).)


- "4,996행 감소": 저장소, 실행 로그, 데이터 파일(2026-10-01 이후 텍스트)에서 근거를 찾지 못했다. 측정 쿼리와 기준 시점이 제시되지 않아 재현하지 못했다. 덤프 대비 실측은 `game` 순감소 5행(27,393 → 27,388), `CANCELLED` 2,614행 감소다. 이 항목은 출처 없음으로 종결한다.
- 백엔드 쓰기 여부: VM 컨테이너 `ubuntu-backend-1`은 장애 구간에도 실행 중이었다(2026-10-09 11:30 UTC 시작 이후 재시작 없음). 컨테이너 로그는 2026-10-12 23:33 UTC 이후만 보존되어 장애 구간(19:00~19:06 UTC)의 쓰기 요청은 확인할 수 없다. 장애로 버려진 쓰기는 크롤러 소유의 야구 데이터(`game`, `stat_rankings` 등)이고, CLAUDE.md의 데이터 소유권 정의상 백엔드는 야구 데이터를 읽기만 한다. 따라서 백엔드 쓰기는 해당 없다고 판단한다. 이 판단은 정책 근거에 의존하며 로그로 입증되지는 않았다. 로컬 `kbo_api_server`는 DB 오류 없이 `/health` 200이다.

---

## 10. 1982 중복 재발 구조 (2026-10-16 규명)

### 10.1 결론: 두 가지 game_id 규약이 동시에 살아 있었다

1982 시즌 241경기가 **두 개의 `game_id` 로 각각 존재**했다. 날짜·홈팀·원정팀·점수·승자가 모두 같고 `game_id` 만 달랐다.

| 형태 | 예시 | 규약 | 근거 파일 |
| --- | --- | --- | --- |
| 정본 | `19820327MBSS0` | **홈 먼저** (`game_id[8:12] == home+away`, 241/241 일치) | `data/archives/{year}_answer_set_final.json` |
| 파생 | `19820327SSMB0` | **원정 먼저** | `scripts/historical/apply_season_to_db.py::build_standard_game_id` |

`build_standard_game_id(date, home_team, away_team)` 는 `{date}{away}{home}{dh}` 다. answer set 이 저장하는 `game_id` 필드는 홈-먼저라, **ID를 다시 계산하는 도구는 정상 행을 "누락"으로 판단하고 반대 방향의 행을 새로 만든다.** 로컬 SQLite(`data/kbo_dev.db`)는 파생 형태만 241행 갖고 있어 두 규약이 갈라져 있다는 사실 자체를 눈으로 볼 수 있다.

D4 병합(`scripts/maintenance/merge_1982_duplicate_games.py`)은 정본 쪽을 primary 로 남기고 파생 241행을 지웠다.

### 10.2 지워진 241행이 되살아온 경위

병합 직후 1982는 241행이었으나 약 7시간 뒤 다시 482행이 되었다. **병합이 되돌린 것이 아니다** — 근거는 다음과 같다.

- `merge_season()` 은 `flush -> verify -> delete -> commit` 단일 트랜잭션(`:313~:326`)이다. 롤백이었다면 `primary` 의 병합값도 함께 사라져야 하는데 `winning_score` 240/241과 `updated_at=2026-10-15 23:56:22`(병합 시각)가 남아 있다.
- `pg_stat_user_tables` 누적치(`stats_reset = NULL`): `game` 은 `ins=241 / upd=5,629 / del=241 / live=27,907`. 삽입 241건과 삭제 241건이 **정확히 1회씩**이고, upd 5,629 = 병합 UPDATE 241 + 상태 정정 UPDATE 5,388.
- 되살아난 241행은 `xmin = 47316` 단일 트랜잭션이며 그 트랜잭션은 **`game` 테이블에만** 241행을 썼다. 다중 테이블 동기화가 아니다.
- 삽입 행은 `created_at=2026-08-26 13:09:38`(과거값), `updated_at=2026-09-23 07:52:46.007817`(마이크로초까지 보존), `is_primary=FALSE`, `game_status=CANCELLED` 를 그대로 갖고 있었다. 덤프나 백업에서 복원된 값이며, ORM 기본값(now())으로는 나올 수 없다.

`pg_stat` 기준으로 이 구간 이후 재삽입은 없다(스케줄러 트랜잭션은 `notification_deliveries` 로 별도 확인). **반복 작업이 아니라 1회성 삽입**이며, 실행 주체는 이 시점부터 미확정이다. 서버 로그는 호스트에 있어 이 Mac에서 확인할 수 없다(§5).

`track_commit_timestamp` 가 꺼져 있어 `xmin` 으로는 커밋 시각을 직접 얻을 수 없고 상대 순서만 판정된다. 다음 occurrence 에 대비해 켜둘 것을 권고한다.

### 10.3 회수와 재발 방지

1. **회수**: `is_primary IS FALSE` 인 241행을 삭제했다. 자식 참조는 21개 테이블 중 `correction_audit_trail` 241행(소프트 참조)뿐이고 본문·메타데이터는 0행이었다. 되돌림은 `data/archive/1982_dup_retire_rollback_20261016_203051.sql`(22컬럼 전체 INSERT)로 검증했다 — 실행하면 27,666 -> 27,907, `is_primary=FALSE` 241행으로 정확히 복원됨을 트랜잭션 롤백으로 실증했다.
2. **게이트**: `game_duplicate_identifiers` 추가. 키는 `(game_date, home_team, away_team, game_id 마지막 문자)` 다. 마지막 문자를 넣는 이유는 실제 더블헤더가 1,000개나 있기 때문이다 — 같은 날짜·홈·원정을 공유하는 1,000개 그룹은 전부 정당한 더블헤더(`20100518LTHT0` / `20100518LTHT1`)라 날짜와 팀만 키로 쓰면 1,000건이 오탐이 된다. 단위는 **쌍**이라 개수가 기준선과 비교 가능하다.
3. **미해결 잔여분**: 게이트가 22그룹을 보고한다 — 2010년 16쌍(같은 일정이 `season_id` 169과 170으로 갈라져 점수·본문 모두 없음), 2014년 6쌍(2014 한국시리즈가 본문 있는 `NXSS0` 과 본문 없는 `WO*` 로 중복). **2014년 6쌍은 §11 의 상태 정정 대상에 포함되어 `UNRESOLVED_MISSING` 으로 바뀌었으나, 본문이 형제 ID 에 있으므로 정상 분류가 아니라 삭제 대상이다.**

## 11. `CANCELLED` + 점수 행의 분류 (2026-10-16)

`CANCELLED` 이면서 양쪽 점수를 갖는 행은 "경기가 열리지 않았다"는 뜻이 될 수 없다. 점수가 있다는 것은 결과가 있다는 뜻이다. 이 행들은 전부 **본문이 없다**는 공통점이 있었다.

| 대상 | 행수 | 처리 |
| --- | --- | --- |
| pre-2001 | 5,388 | `UNRESOLVED_MISSING`. 되돌림 `data/archive/pre2001_cancelled_rollback_20261016_161453.sql` |
| 2001+ | 50 | `UNRESOLVED_MISSING`. 되돌림 `data/archive/modern_cancelled_rollback_20261016_202937.sql` |

2001+ 50건의 정체: 2011·2012·2026 올스타전, 2011·2014·2018 한국시리즈, 2024 WBC(12개국). `xmin` 이 2166~2168이고 `updated_at` 이 2026-08-15 18:02이므로 **09-23/10-12 스윕이 덮은 것이 아니라 2026-08-15 대량 적재 때부터 `CANCELLED` 로 들어온 행**이다. 48건에 대해 "스윕이 덮었다"는 이전 판단은 철회한다.

**게이트 결과**: `game_cancelled_with_scores` 50 -> 0. 게이트가 조용해진 것은 정보를 잃은 것이 아니라 분류가 일관된 때문이다 — 정보성 게이트 `game_result_without_body` 가 8,288을 계속 보고한다.

### 11.1 상태 분리의 근거

`game_status` 는 "경기 결과"와 "본문 존재"를 겸용하고 있었다. 분리했다.

- **`game_cancelled_with_scores` (fail)** — 소스 제한이 아니라 우리 쪽 오류다. 어느 세대든 점수를 가진 행은 결과이므로 취소될 수 없다. 연대 조건을 넣지 않는 이유: 이 검사가 존재하게 만든 실패(7,995행)는 전부 2001년 이전에 발생했고, 연대로 한정하면 같은 스윕이 재발해도 조용히 통과한다. `is_primary` 로 한정하는 것은 은퇴한 중복 행을 보고하지 않기 위함이며, 그 행도 실제 점수를 갖는다.
- **`game_result_without_body` (warn)** — 나무위키가 1982~2000 결과를만 제공하고, 2011~2026 의 특수 경기 50건은 박스스코어 자체를 수집한 적이 없다. 소스 제한이라 실패가 아니다. 네 테이블(`player_game_batting`/`game_lineups`/`game_inning_scores`/`game_batting_stats`) 중 하나라도 있으면 본문이 있는 것으로 본다 — 라인업만 있는 경기를 "본문 없음"으로 보고하면 없는 공백이 보고된다. **연대 조건을 넣지 않는다**: 그랬다면 50건은 `UNRESOLVED_MISSING` 로 바뀐 순간 보고에서 빠지고, 게이트는 그것이 지켜야 할 행을 잃는다.

## 12. 2026-10-16 작업 중 발견한 별개 문제

### 12.1 두 규칙이 서로 모순된다 — 2026-10-17 해결 (정책 우선)

`src/repositories/game_status.py` 에 두 개입이 동시에 있고 순서가 문제였다.

| 규칙 | 위치 | 내용 |
| --- | --- | --- |
| 하드 바닥 | `game_status.py` pre-2001 가드 | `dt.year < 2001` 이면 **무조건 거부** |
| 정책 승인 | `historical_backfill_policy.py::status_write_allowed` | `approved_dates` 에 있으면 **허용** |

하드 바닥이 정책 검사보다 먼저 실행되므로 `approved_dates={"19950624"}` 로 1995년 날짜를 승인해도 정책까지 도달하지 못했다. `Docs/config/historical_backfill_dates.yaml` 의 승인 기반 쓰기 정책과 정면으로 부딪혔다.

**결정(소유자, 2026-10-17): 정책 우선.** 근거 셋.

- 정책 모듈이 더 최신이다(10-16 21:50, `9d446ba6` 21:47 이후). `9d446ba6` 는 하드 바닥을 확정한 커밋이 아니라 #36 테스트를 그 바닥에 맞춘 커밋이다.
- 두 규칙의 목적은 같고(자동 스윕이 역사를 되쓰지 못하게) 정책이 더 정밀하다. 하드 바닥은 승인 경로를 죽였을 뿐 아니라 거부 시 `transitions` 를 보고하지 않아 "거부해도 무엇을 하려 했는지 보고한다"는 계약도 깼다.
- `update_game_status` 의 `allow_historical` 옵트인(단일 운영자 지정 행)은 그대로 남는다. 역할이 나뉜다 — 날짜 스캔은 정책 파일 승인, 단일 쓰기는 인자 옵트인.

**변경 내용**: `refresh_game_status_for_date` 의 pre-2001 하드 바닥을 제거하고 정책을 유일한 게이트로 두었다. 기본 정책은 오래된 시즌을 거부하므로 기본 동작은 변하지 않는다(승인 없는 날짜는 여전히 `skipped=True`). 커밋된 `tests/repositories/test_game_status_historical_guard.py` 를 정책 계약에 맞게 갱신하고 승인 경로 테스트를 추가했다(거부 1 + 승인 1 + 2001+ 1).

### 12.2 Oracle 벡터 테스트 10건 — 2026-10-17 정정: 모순이 아니었다

작성 시점의 서술: `AGENTS.md` 가 Oracle 다이얼렉트를 `OracleEmbeddingColumnUnsupportedError`
로 거부한다고 명시하는데 `tests/sync/test_oracle_writer_vector.py` 10건은 Oracle 네이티브
VECTOR 바인딩이 동작한다고 가정하므로 어긋난다.

**정정**: 두 계약은 서로 다른 대상을 가리키며 모순이 아니다.

- `OracleEmbeddingColumnUnsupportedError`(`_OracleEmbeddingGuard`)는 **canonical 이름**
  `rag_chunks.embedding` 을 Oracle 다이얼렉트로 매핑할 때만 거부한다. 그 이름이 Oracle 에서는
  **레거시 JSON `EMBEDDING`** 컬럼을 가리키므로, 매핑하면 조용히 다른 컬럼을 읽고 쓴다.
- 그래서 같은 파일에 `OracleVectorType`(`VECTOR(FLOAT32, DENSE)` + `array.array("f")` 바인딩)이
  따로 있다. **명시적으로 네이티브 VECTOR 를 쓰는** 경로이고,
  `oracle_vector_search_repository` 의 쿼리 바인딩이 이것을 쓴다(`tests/repositories/
  test_oracle_vector_search_repository.py`·`tests/db/test_oracle_dialect_contract.py` 가 고정).
- `src/sync/oracle_writer.py` 의 raw 바인딩(`DB_TYPE_VECTOR` 로 `setinputsizes`)도 같은
  성격이다. SQLAlchemy 모델을 거치지 않으므로 guard 를 지나지 않는다.

`tests/sync/test_oracle_writer_vector.py` 는 **지금 저장소에 없다.** 그 자리에 남은 것은
`src/sync/oracle_writer.py` 의 미커밋 VECTOR 바인딩 경로이고 **테스트가 없었다**. 2026-10-17 에
`tests/sync/test_oracle_writer_vector_binds.py`(28건)를 추가해 값 정규화(placeholder → SQL
NULL, 문자열·시퀀스 → float 리스트, 파싱 불가 → 원본 유지), 바인드 이름 계산, 바인드 타입
선언, 청크 실패 시 롤백 부재를 고정했다. 같은 변경에 PLR0911 이 1건 있었다(함수 하나가
return 9개) — 문자열 파싱을 `_parse_vector_string` 으로 분리해 해소했고 동작은 그대로다.

**롤백 테스트를 뮤테이션으로 검증했다**: `execute_batch` 의 청크 실패 경로에
`self.conn.rollback()` 을 다시 넣으면 그 테스트 하나가 실패하고(나머지 27건 통과), 제거하면
28건 전부 통과한다. 이 롤백이 남아 있으면 청크 하나의 실패가 앞선 청크의 **커밋되지 않은**
행을 버리는데, 호출자는 부분 실패로만 보고받아 조용한 손실이 된다.

### 12.3 작업 트리에 병합 충돌이 남아 있었다

`src/repositories/game_status.py` 에 `<<<<<<<` / `>>>>>>>` 3곳과 `UU`(unmerged) 인덱스 상태가 있었고, 진행 중인 병합도 스태시도 아니었다(`.git/MERGE_HEAD`·`git stash list` 모두 없음). **10개 테스트가 import 실패로 죽어 있었다.**

해결 근거:

- import 충돌은 **양쪽 다 필요하다** — 본문이 `AUTO_HEAL_HISTORY_FLOOR_YEAR`(126·359행)와 `HistoricalBackfillPolicy`(195행)·`load_historical_backfill_policy`(406행)를 모두 쓴다.
- 코드 충돌 2곳은 **stashed 쪽이 유일하게 성립**한다 — 공통 꼬리가 `allowed`·`skip_reason`·`write`·`transitions`를 쓰는데 이 변수들을 정의하는 쪽이 stashed 뿐이다. `_EvaluationContext`·`_collect_transitions`·`_record_transition_audits` 정의도 존재한다.
- pre-2001 거부 경로가 **4개 키만** 반환하고 있었다(`_empty_status_result` 의 12개 키와 불일치). `skip_reason` 인자를 추가해 세 거부 경로의 형태를 통일했다.

## 13. 히어로즈 경기 중복 1,161쌍 (2026-10-17 규명·정리 완료)

### 13.1 게이트가 22쌍만 보고한 이유

`game_duplicate_identifiers` 는 팀 **컬럼**(`home_team`/`away_team`)으로 그룹핑했다. 같은 경기인데 컬럼 표기가 다르면 서로 다른 그룹이 된다.

```
20100310DBNX0   home=KH(키움)   ← 게이트가 못 봄
20100310OBNX0   home=NX(넥센)   ← KH ≠ NX 라서 다른 그룹
```

`NX`(넥센 2010~2018)·`WO`(우리 2008~2009)·`KH`(키움 2019~)는 **모두 프랜차이즈 11** 이다. 정본 매핑(`src/utils/team_history.py`)으로 코드를 프랜차이즈로 접으면 실제 중복은 **1,161쌍**이었다 — 게이트가 보던 22쌍의 53분의 1.

| 연도 | 중복 쌍 |
| --- | --- |
| 2010 | 32 |
| 2011~2018 | 141 · 140 · 137 · 145 · 140 · 143 · 139 · 144 |

다른 세대(1982~2009, 2019~2026)는 0.

### 13.2 저장된 `franchise_id` 컬럼을 쓰지 않은 이유

`home_franchise_id`/`away_franchise_id` 는 이 검사 기준으로 쓸 수 없다. **NULL 165행**(1982년 81 · 2024년 38 · 2010년 21 …)이고, 오배정도 있다 — `20100310KIAHH0` 의 `away_franchise_id=11` 은 히어로즈 프랜차이즈인데 그 행의 `away_team` 은 `KIA` 다. 로더가 실제로 적은 값은 **코드**이므로 정규화 대상도 코드다.

### 13.3 생존 행 규칙

세 무리가 형태가 달라도 규칙은 하나다: **본문 행이 가장 많은 쪽을 남기고**, 같으면 점수를 가진 쪽, 그마저 같으면 먼저 적재된 쪽(`xmin`·`created_at`).

| 무리 | 쌍 | 양쪽 상태 | 결정 근거 |
| --- | --- | --- | --- |
| 2011~2018 히어로즈 | 1,121 | 한쪽에 본문·점수, 다른 쪽엔 `game_metadata` 1행뿐 | 본문 보유 |
| 2010 코드 차이 | 32 | 양쪽 다 점수·본문 없음 | 선적재 = 시대 정본 코드(`KIA`/`DB`, 레거시는 `HT`/`OB`) |
| 2014 한국시리즈 + 2018 | 8 | **양쪽 다 본문** | 큰 쪽이 진부분집합(예: 561행 대 478행) |

2010 의 32쌍은 두 신호(선적재 순서 · 시대 코드)가 **32/32 일치**하므로 순서 하나에 기대지 않는다. 규칙은 1,161쌍 전부에서 무승부 없이 결정된다.

`EA`/`WE`(올스타전 양쪽)는 프랜차이즈에 대응하지 않아 각자 다른 키를 유지한다. 같은 키로 접으면 올스타전 경기가 그날 클럽 경기와 충돌한다.

### 13.4 실행 결과와 되돌림

- `game` **27,666 → 26,505** (1,161행 삭제), 자식 5,561행 동반 삭제.
- 본문 테이블 행 수는 보존됨(오빔 없음), **고아 행 0**, 게이트 **0**.
- 되돌림: `data/archive/duplicate_games_rollback_20261017_005004.sql` (자식 먼저 → 부모 순, 22컬럼 전체 INSERT). 스냅샷: 같은 시각 `_snapshot_*.json`.

정리 도구: `scripts/maintenance/dedupe_duplicate_games.py` (드라이런 기본, `--apply` + `KBO_ALLOW_DUPLICATE_RETIRE=1` 이중 가드).

### 13.5 되돌릴 때의 주의

본문이 양쪽에 있던 8쌍은 지운 쪽이 **진부분집합**이었다. 본문이 없는 쪽(1,121쌍 + 32쌍)은 자식도 `game_metadata` 뿐이라 되돌리면 중복이 그대로 돌아온다. 되돌릴 이유가 생기면 `game_id` 로 어느 행을 되살릴지 먼저 정할 것 — 스냅샷에 양쪽 좌표가 모두 있다.

## 14. 전 컨테이너 PostgreSQL 무응답 (2026-10-17 관측)

§13의 중복 정리를 마친 뒤(되돌림 스냅샷 00:50) 다음 조회에서 **세 컨테이너가 동시에**
응답하지 않았다.

| 확인 항목 | 결과 |
| --- | --- |
| ICMP `ping 100.81.73.13` | 3/3 응답, 평균 9.6ms |
| Tailscale | `active; direct`, tx/rx 계속 증가 |
| TCP 5432 / 5435 / 55433 | **모두 연결 성공**(SYN 응답) |
| psycopg2 (5432, `connect_timeout=10` × 3) | **모두 `timeout expired`** |
| psycopg2 (5435, 55433) | **역시 timeout** |

### 14.1 §9.11과 무엇이 다른가

§9.11은 TCP 성공 + `server closed the connection unexpectedly`(서버가 즉시 끊음)였다.
지금은 TCP 성공 + **응답 없음**이다. TCP가 열린 채 PG가 침묵하는 형태는
**docker-proxy가 포워딩을 유지하는데 백엔드 컨테이너가 서 있지 않은** 경우와 일치한다.

결정적 차이는 **55433까지 timeout**이라는 점이다. 10-16에는 55433이
`password authentication failed`였으므로 그때는 **서버가 살아 있었다**. 지금은 별개
프로젝트 컨테이너까지 침묵하므로, 개별 서비스 정지보다 **호스트 전역**(Docker 데몬 또는
재부팅·절전) 가능성이 높다.

### 14.2 선행 작업과의 인과 가능성 (미확정)

§13에서 `game` 1,161행 + 자식 5,561행을 삭제했다. 대량 DELETE 뒤 autovacuum이 돌면
I/O가 포화되어 응답이 매달릴 수 있다. 다만 그것만으로 **별개 프로젝트 컨테이너까지**
멈추는 것은 설명되지 않으므로 인과는 **미확정**으로 둔다.

### 14.3 이 장애가 막은 것

- D7 `backfill_rag_index_identity` (§9.12 3번)
- 1982 병합 적용(§10)
- 폐기 인덱스의 커버리지 갭 조회 — `build_rag_index` 대상 17종에 게임별 기록
  (`game_batting_stats`·`game_inning_scores`·`game_pitching_stats`·`game_summary`·
  `game_metadata`·`game_flow_summary`·`kbo_seasons`)이 **없음**을 확인했고, 이들을
  대상에 추가할지 판단하려면 도메인 표본 조회가 필요하다

전부 읽기이거나 승인 대기였으므로 **손실은 없다**.

### 14.4 조치

§1대로 Mac에서 RDP·SSH·WinRM이 닫혀 있어 서버 앞에서만 가능하다. §2의 빠른 복구 카드를
따르되 **세 컨테이너가 함께 죽었으므로 Docker 데몬 상태부터** 본다.

### 14.5 회복 관측 (2026-10-17 02:10~02:13)

Mac 쪽에서 **02:10~02:13 사이에 회복**을 관측했다. `SELECT COUNT(*) FROM game` 이
26,505를 반환했고 ping은 3/3 0% 손실이었다. 회복 직후 §15의 재분류를 실행했고,
그 사이 §14.3의 읽기 작업도 모두 가능해졌다.

서버에서 무엇이 조치되었는지는 로그가 없어 **미확인**이다. 다만 §14.2의 대량 DELETE
autovacuum 가설은 이 회복 형태와 모순되지 않는다(자연 소멸과 조치를 구분할 근거가 없다).
같은 증상이 다시 오면 §14.4를 따르되, **이번처럼 몇 분~수십 분 안에 스스로 돌아올 수
있으므로 즉시 서버 작업을 시작하기 전에 1회 재시도**하는 것이 좋다.

### 14.6 회복 이후 실측 확인 (2026-10-19, 읽기 전용 프로브)

§14.5의 "서버에서 무엇이 조치되었는지는 미확인" 공백에 대한 답을 읽기 전용 프로브로
확인했다. 세 저장소 모두 정상 응답(PostgreSQL 16.15)이고 `game` 26,510행, 원장은
10-17 이후 33건 적재가 재개됐다.

결정적 증거는 **컨테이너 기동 시각**이다. `pg_postmaster_start_time()`이 세 컨테이너
모두 **2026-10-17 16:07:01~06 UTC (5초 간격)**으로 일치한다 — 호스트 또는 Docker
수준의 **일괄 재기동**이 일어났다. 이는 §14.5의 "조치 미확인"에 대한 답이며, §14.2의
autovacuum 가설(대량 DELETE 자연 소멸)과는 양립할 수 없다: autovacuum은 postmaster를
재기동하지 않는다.

운영 결론: 같은 증상 재발 시 §14.4를 따르되, **즉시 서버 작업을 시작하기 전에 1회
재시도**. 5~30분 내 자연 회복 가능성을 먼저 확인한다.

### 14.7 진단 정정 (2026-10-19): 호스트·디스크는 무죄, 원인은 컨테이너 레벨

§14는 5432·5435·55433 세 포트가 동시에 응답하지 않는 것을 "호스트 전역"으로
읽었다. 2026-10-19에 Windows 호스트에서 실측한 결과, **그 가정은 틀렸다.**

- **D: 디스크는 건강하다**: exFAT, 총 3.64 TiB 중 3.49 TiB 여유, `chkdsk` 정상,
  bad sector 없음, NTFS/볼륨 오류 없음. Windows Update 실패 2건만 기록됐다.
- **Windows 비정상 재부팅 증거 없음**: Kernel-Power 41, BugCheck 1001, shutdown
  이벤트(6005/6006/6008) 모두 해당 기간에 없다. 호스트는 한 번도 죽지 않았다.
- **PostgreSQL은 Windows 서비스가 아니다.** Docker 컨테이너 두 개다:
  - `bega_prod`: `Exited (0)`. 10-12 17:46 UTC가 마지막 정상 시각이고, 이후
    10-13 18:24 · 18:33 · 10-14 14:44에 자동 복구 루프를 돌았다. 이 컨테이너의
    init은 `bega_prod_user` / `bega_prod` role·DB가 **없는** 상태였고, 그래서
    인증 실패가 대량 발생했다.
  - `kbo_postgres`: 현재 활성 컨테이너(`100.81.73.13:5432`). 10-17 16:07 UTC
    기동, 1일 10시간 이상 가동 중, `is_in_recovery=false`, 8.8 GB, 26,510 games,
    `bega_prod_user`로 정상 접속. **이것이 정본이다.**
- **데이터는 D:에 직접 있지 않다.** `data_directory = /var/lib/postgresql/data`는
  컨테이너 내부 Docker volume이다. D:의 건강함은 DB 안정성과 무관하다.
- **Docker 로그 회전**으로 10-10 ~ 10-12 상세 로그는 현재 남아 있지 않다. 이것이
  §14.2의 "인과 미확정"을 확정 불가로 둔 이유다.

**정정된 결론**: 10-12 17:46 UTC의 중단은 D: 손상이 아니라 **`bega_prod` 컨테이너의
init 실패 + 비정상 종료**다. `kbo_postgres`가 그 자리를 이어받았고, 그때부터
서비스는 정상이다. §14의 "호스트 전역" 가설은 폐기한다. `kbo_postgres`의 role·DB
목록(`bega_prod_user`, `bega_prod`, `bega_dev`, `bega_restore_check`, `kbo`)으로
정본임이 확인됐다.

### 14.8 남은 정리 (선택, 파괴적이지 않음)

1. **죽은 `bega_prod` 컨테이너 제거** — compose/cron/스크립트에 `bega_prod`
   컨테이너명이 참조되지 않는지 먼저 grep. 확인 후 `docker rm bega_prod`.
2. **로그 회전 설정 상향 또는 외부 수집** — `logging_collector=off`,
   `log_destination=stderr`라 다음 장애에서 10-12 수준의 상세가 다시 사라진다.
3. **D6 백업 대조** — `D:\kbo_backup\pg_dumpall_kbo_postgres_20261012_204536.sql`
   (4.52 GB)의 game 수를 26,510과 비교. 백업은 10-12 20:45 UTC 덤프이므로
   중단(17:46) 이후 3시간의 변경분만 차이가 나야 정상이다.
4. **D7 RAG 신원 백필** — `kbo_postgres`가 정본임이 이번 진단으로 확정됐다.
   583,265행 NULL identity 백필 `--apply`는 결정 4 승인 + 이 진단 통과 후 진행.

### 14.9 이번 장애가 막은 것 (유지)

§14.3의 목록은 그대로 유효하다: 10-12 17:46 ~ 10-17 16:07 구간의 런 원장이
DB에 있어 **기록 자체가 불가능**했고, 그 침묵을 보상하는 경로는 없다. 다만
원인이 디스크가 아니라 컨테이너였으므로, §14.4의 "chkdsk/SMART" 조치는 더 이상
필요하지 않고 Docker 컨테이너 상태 모니터링이 그 자리를 대신한다.

## 15. pre-2001 동점 경기 `DRAW` 재분류 (2026-10-17 완료)

### 15.1 왜 `UNRESOLVED_MISSING` 이 틀렸는가

1982~2000 8,236행이 "결과를 알 수 없다"(`UNRESOLVED_MISSING`)로 저장돼 있었다. 그중
**196행은 동점**이었고 **1행은 `COMPLETED`** 였다. 동점은 결과가 없는 상태가 아니라
**무승부라는 결과 자체**이며, 저장소 정본(`src/utils/game_status.py`)도 두 점수가 같으면
`DRAW` 로 판정한다. 즉 이 197행은 다른 데이터가 아니라 **잘못된 상태 라벨**이었다.

`game_result_without_body` (warn)와는 무관하다 — 그 검사는 점수 컬럼만 보고
`game_status` 를 읽지 않는다. 실제로 재분류 뒤에도 8,281로 **변동이 없었다**.

### 15.2 도구와 안전장치

`scripts/maintenance/reclassify_historical_draws.py` (신규).

- 드라이런 기본. 쓰기에는 `--apply` **와** `KBO_ALLOW_HISTORICAL_RESTORE=1` 이 필요하다.
- 실행 전 스냅샷과 **행별** 되돌림 SQL을 남긴다. 묶음으로 한 status 를 복원하면 나머지
  절반이 오염되므로, 되돌림은 식별자마다 이전 값을 복원한다.
- 대상은 `game_date < 2001-01-01` + 점수 보유 + 동점 + `game_status IN
  ('UNRESOLVED_MISSING','COMPLETED')` 로 한정했다. 점수 없는 행은 동점이 아니고
  (NULL 은 등가가 아니다), 2001년 이후는 크롤러가 담당한다.
- 회귀 테스트 16건 (`tests/scripts/test_reclassify_historical_draws.py`): 선택 경계
  (미결정·현대·비활성·무점수·이미 DRAW), 드라이런 무쓰기, 상태 외 불변, 되돌림 재생,
  이중 가드.

### 15.3 실행 결과

드라이런이 197행(UNRESOLVED_MISSING 196 + COMPLETED 1, 1982~2000 전 시즌)을 확인했고
그대로 적용했다.

| 항목 | 전 | 후 |
| --- | --- | --- |
| pre-2001 `UNRESOLVED_MISSING` | 8,236 | **8,040** |
| pre-2001 `DRAW` | 0 | **197** |
| pre-2001 동점인데 `DRAW` 아님 | 197 | **0** |
| `game` 전체 행 | 26,505 | 26,505 |

멱등성 확인: 재실행 시 `tied_matched=0 updated=0`.

되돌림: `data/archive/historical_draws_snapshot_20261017_021310.json` +
`data/archive/historical_draws_rollback_20261017_021310.sql`.

게이트(재분류 후): `game_duplicate_identifiers` pass(0), `game_cancelled_with_scores`
pass(0), `game_result_without_body` warn(8,281, 변동 없음).

### 15.4 이 작업이 아닌 것

`data_quality_regression_pack` 의 **실패 3건**은 이 작업과 무관한 별도 트랙이다:
`player_season_batting_unaccounted_pa`·`player_season_batting_unreconciled_pa`·
`player_season_batting_missing_pa`. 재분류 전후로 동일하게 실패한다.
→ 2026-10-18 에 **§16** 으로 처리했다.

## 16. 시즌 PA 게이트를 2001 경계로 분리 (2026-10-18)

§15.4 가 별도 트랙으로 남겨 둔 실패 3건을 정리했다. 목표는 게이트를 초록으로 만드는 것이
아니라, **고칠 수 없는 것과 고칠 수 있는 것을 같은 빨강으로 보고하지 않는 것**이었다.

### 16.1 왜 나눌 수밖에 없었나

`player_season_batting_unaccounted_pa` 는 2,549행을 붙잡고 있었고 그중 2,122행이 2001년
이전이다. 이 행들은 `PA > AB+BB+HBP` 이고 두 희생타 컬럼이 모두 비어 있는데, **값을 채울
합법적 원천이 없다**:

| 확인 | 값 |
| --- | --- |
| `game_batting_stats` 의 최초 시즌 | **2001** |
| `game_batting_stats` 의 2001년 이전 행 | **0** |
| `player_game_batting` 의 2001년 이전 행 | **0** |
| 2001년 `unaccounted` 위반 행 | 1 |
| 2000년 `unaccounted` 위반 행 | 145 |

즉 경계는 임의값이 아니라 **게임 단위 기록이 시작되는 지점**이다. PA 정체성으로 값을
계산하면 통계를 지어내는 것이 되므로 복원이 아니라 조작이 된다.

이 2,122행이 실패로 집계되는 동안 게이트는 **추가된 날부터 빨강**이었고, 백필로 실제
고칠 수 있는 481행이 같은 음량으로 보고됐다. 늘 빨간 게이트는 읽히지 않는다.

### 16.2 무엇을 했나

- `player_season_batting_unaccounted_pa` → `season >= 2001`, **fail 유지**.
- `player_season_batting_unaccounted_pa_pre2001` → `season < 2001`, **informational
  (warn)**. `game_result_without_body` 가 pre-2001 박스스코어 공백에 이미 받는 처리와 같다.
- 두 검사의 `required_columns` 에 `season` 을 넣었다. 컬럼이 없는 DB 는 한쪽으로 몰아
  세지 않고 **unmeasurable(skipped)** 로 보고한다.
- `_BASELINE_CHECK_IDS` 에 pre-2001 검사를 추가했다. 이 행들이 정적이라는 보장은 없고
  §12.1 의 승인 기반 역사 쓰기가 바로 이 행들을 건드릴 수 있는 경로다.
- `_violated_rows` 가 필수 컬럼 부재를 먼저 확인하도록 고쳤다. 그렇지 않으면 기준선
  기록기가 팩이 "측정 불가"라고 부른 **같은 DB 에서 트레이스백**을 낸다.

### 16.3 실측 결과 (2026-10-18, 운영 DB)

```
{"ok": false, "check_count": 19, "failure_count": 3, ...}
```

| 검사 | 상태 | 건수 |
| --- | --- | --- |
| `player_season_batting_unaccounted_pa` | **fail** | **427** |
| `player_season_batting_unaccounted_pa_pre2001` | **warn** | **2,122** |
| `player_season_batting_unreconciled_pa` | fail | 23 |
| `player_season_batting_missing_pa` | fail | 31 |
| 합계 | | **2,603** |

427 + 2,122 + 23 + 31 = 2,603 으로 **분할 전 합계와 정확히 일치**한다. 행이 사라지거나
양쪽에 계상된 것이 아니며, 두 버킷의 교집합이 비어 있다는 것은 합성 행 스케일 테스트가
따로 단언한다.

`game_duplicate_identifiers` 는 **pass(0)** 이다(§13 정리 반영).

### 16.4 남은 빨강 481행과 그 성격

| 무리 | 행 | 성격 |
| --- | --- | --- |
| 2001+ `unaccounted` | 427 | `CRAWLER` 계보의 포스트시즌·시범 행. **381행은 게임 기록이 있어 백필 가능** |
| `unreconciled` | 23 | 실제 값 오류(예: 2001 `PA=490, AB=400, BB=125, HBP=400`) |
| `missing_pa` | 31 | 2026 `ROLLUP` 9 · 2025 `PROFILE` 18 · 2001 `CRAWLER` 4 |

427 안에 원천 결측이 남아 있다(2026 시범경기는 게임 기록이 없다). 시즌 경계로 **구분
가능한** 결측은 pre-2001 뿐이므로, 그 나머지는 이 작업의 범위 밖으로 명시해 둔다.

### 16.5 하지 않은 것

- **백필을 실행하지 않았다** — 도구도 만들지 않았다. 381행의 희생타를 게임 기록에서
  채우는 작업은 별도 승인 대상이다.
- **`--write-baseline` 을 실행하지 않았다.** 기준선은 DB(`pa_violation_baseline`)에 있고,
  새 검사 ID 가 추가됐으므로 다음 재기록 때 pre-2001 항목이 새로 들어간다. 재기록 없이
  비교하면 기존 `unaccounted_pa` 항목의 2,122행이 일시적으로 "복구됨"으로 보인다 —
  **게이트 판정에는 영향이 없고**(기준선 비교는 `ok` 를 바꾸지 않는다) 다음 기록에서
  정리된다.
- **운영 DB 에 쓰지 않았다.** 이 작업의 변경은 전부 코드와 테스트다.

### 16.6 되돌림

코드 변경(게이트 정의 2개·`_BASELINE_CHECK_IDS`·`_violated_rows` 가드)을 되돌리면 분할
전 2,549 단일 검사로 돌아간다. DB 변경이 없으므로 되돌림에 데이터 조작은 필요 없다.

### 16.7 함께 고친 테스트 오염

검증 중 리포지토리 루트에 `test_*_[0-9]/` 디렉터리 13개가 생겨 **staged 로 올라가 있는
것**을 발견했다. 원인은 `tests/test_data_quality_regression_pack_core.py` 의
`Path(self._tmpdir.name)` 였다 — `Path.name` 은 마지막 경로 성분만 취하므로 CWD 기준
상대경로가 되고, `tmp_path` 대신 **리포지토리 루트**에 썼다. 테스트는 반환값만 보므로
15곳 모두 조용히 통과했다.

`self._tmpdir` 로 고치고, 잘못 추가된 13개 디렉터리를 인덱스와 디스크에서 제거했다.
재발 방지는 픽스처가 아니라 호출부의 경로 표현이 문제였으므로 경로 자체를 고치는 것으로
충분하다.

## 17. Docker 백엔드 정지 — 원격 복구 수단 없음 (2026-11-09)

§14 는 "전 컨테이너 PostgreSQL 무응답"을 호스트 전역 가능성으로 남겼고, 그 뒤 다른 세션이
`bega_prod` 컨테이너 init 실패로 정정했다. 이번 것은 **그때와 다른 형태**다. 컨테이너 하나가
죽은 것이 아니라 **Windows 의 사용자 영역 프로세스가 광범위하게 멈췄고**, 원격에서 되살릴
채널이 하나도 남지 않았다.

### 17.1 확정된 상태

| 계층 | 관측 | 판정 |
| --- | --- | --- |
| Tailscale | `ch806-08` online/active, ping 정상 | 네트워크 정상 |
| Windows 커널·네이티브 서비스 | RPC 135 `bind_ack`, WSDAPI 5357 `HTTP/1.1 503` | **생존** |
| Docker 백엔드 | 5432·5435 `SSLRequest` 10초 무응답, 8000 `/health`·9090 `/-/healthy`·3000 `/api/health` 10초 무응답 | **멈춤** |
| Chrome 원격 데스크톱 | Google 릴레이 **오프라인** | 원격 화면 없음 |
| 원격 접속 계열 | 3389·445·139·5985·5986·47001·22 전부 사용 불가(§17.3) | **없음** |

**5432 가 SYN-ACK 를 돌려준다는 점이 핵심이다.** 프로세스가 죽으면 리스너도 함께 닫힌다.
리스너를 쥔 프로세스가 살아 있다는 뜻이므로, 이 상태는 "서비스 정지"가 아니라
**백엔드를 기다리며 멈춘(hung)** 것이다. 그래서 `Get-Service` 로 시작시키는 §2 카드가
듣지 않는다 — 서비스는 이미 Running 이다.

### 17.2 진단 정정 — "0바이트 수신"은 정지의 증거가 아니다

§14 에서 "응답 없음"을 `recv()` 가 0바이트를 돌려주는 것으로 판정했다. **그 측정으로는
정지와 정상을 구분할 수 없다.** PostgreSQL 과 HTTP 는 둘 다 **클라이언트가 먼저 말하는**
프로토콜이다. 아무것도 보내지 않고 `recv()` 하면 정상 서버도 타임아웃으로 0바이트를 준다.

PostgreSQL 은 `SSLRequest` 로 묻는다. 응답이 오면 살아 있고, 침묵하면 멈춘 것이다.

```python
import socket
import struct

s = socket.create_connection(("100.81.73.13", 5432), timeout=10)
s.sendall(struct.pack("!II", 8, 80877103))  # SSLRequest
print(s.recv(1))  # b"S" 지원 / b"N" 미지원 / 침묵 = 정지
```

HTTP 는 요청을 보내야 한다. `000` 은 응답 없음이다.

```bash
curl -m 5 -sS -o /dev/null -w '%{http_code}\n' http://100.81.73.13:8000/health
```

이 방법으로 5432·5435·8000·9090·3000 을 다시 재었고, **다섯 곳 모두 침묵**했다.

### 17.3 원격 채널 전수 실측 (2026-11-09)

| 채널 | 포트 | 결과 |
| --- | --- | --- |
| RDP | 3389 | 닫힘 |
| SMB (원격 `sc`) | 445 / 139 | 닫힘 |
| SSH | 22 | 연결됨, **25초간 배너 없음** → sshd 아님 |
| WinRM | 5985 / 5986 / 47001 | 닫힘 |
| Docker API | 2375 / 2376 | 닫힘 |
| Intel AMT / IPMI | 16992~16995 / 623 / 664 | 닫힘 |
| HTTPS·HTTP | 443 / 80 / 8888 | 닫힘 |
| VNC | 5900 / 5901 / 5800 | 닫힘 |
| HP iLO / rpcbind / NFS | 17988 / 111 / 2049 | 닫힘 |
| Chrome 원격 데스크톱 | Google 릴레이 | 오프라인 |

살아 있는 것은 **135(RPC) 와 5357(WSDAPI)** 뿐이다. §1 의 2026-10-05 표는 445·135 를
OPEN 으로 적고 있는데, **445 는 지금 닫혀 있다.** 그 표는 10-05 시점의 기록으로 읽고,
현재 상태는 이 표를 본다.

### 17.4 DCOM/WMI — 도달하지만 인증에서 막힌다

RPC 가 살아 있어 마지막 후보로 `Win32_Process` 원격 기동(재부팅용 `shutdown /r`)을 시도했다.
결과는 **도달 성공, 인증 실패**다.

- `DCOMConnection` 생성과 OXID 해석까지 성공한다.
- `Win32_Process` 활성화에서 `rpc_s_access_denied`.
- 원인은 자격증명 부재다. 계정 암호가 없고, Windows 의
  `Accounts: Limit local account use of blank passwords to console logon only` 정책이
  **빈 암호의 네트워크 로그온을 거부**한다. PIN 은 계정 암호가 아니므로 대체되지 않는다.

**추측 대입은 하지 않는다.** 계정 잠금 정책이 걸려 있으면 남은 채널까지 함께 닫힌다.
즉 이 경로는 "자격증명을 아는 사람"만 쓸 수 있고, 그것이 없다면 폐쇄다.

### 17.5 왜 재부팅 외에 수단이 없는가

서로 무관한 서비스가 **동시에** 멈췄다 — Docker Desktop, WSL2 백엔드, Chrome 원격 데스크톱
호스트. 커널과 네이티브 서비스만 응답한다. 개별 서비스 재시작으로 풀리는 형태가 아니고,
원격에서 새 사용자 세션을 만들 채널도 전부 닫혀 있다.

강제 차단의 위험은 이 시점에 낮다. 며칠째 쓰기를 받지 못해 **진행 중인 트랜잭션이 없다.**
다만 스케줄러도 같은 호스트에서 돌므로([`WINDOWS_SCHEDULER.md`](WINDOWS_SCHEDULER.md))
야간 파이프라인과 DLQ 잡도 함께 멈춰 있다. 복구 후 밀린 날짜를 한꺼번에 재실행하지 않는다
(§17.7-5).

### 17.6 현장 절차

1. 모니터·키보드가 붙어 있으면 `Ctrl+Alt+Del` → 우하단 전원 → **다시 시작**.
   정상 종료 경로라 가장 안전하다.
2. 화면이 뜨지 않으면 전원 버튼을 **5초 길게** 눌러 차단 → 10초 대기 → 다시 눌러 켠다.
3. 부팅 후 확인할 것 두 가지: **자동 로그인**이 되는지, 트레이에 **Docker Desktop** 이
   떠 있는지. 둘 중 하나가 아니면 백엔드는 다시 올라오지 않는다.

원격 콘센트로 전원을 내리는 경우에도 같다. 재인가 후 자동 로그인과 Docker 자동 시작이
걸려 있어야 스스로 올라온다(§17.9).

### 17.7 복구 직후 확인 순서

Mac 에서 위에서부터 실행한다.

1. **연결 판정** — §17.2 의 `SSLRequest`. `b"S"` 또는 `b"N"` 이면 살아 있다.
2. **마이그레이션** — `python3 -m src.cli.apply_postgres_migrations --check` → exit 0.
3. **골든셋** —
   `python3 -m src.cli.evaluate_rag_retrieval --dataset Docs/references/rag_golden_queries.json --variant bm25 --top-k 5`
   기대값(2026-11-07 기준): Recall@5 **0.9462** · MRR **0.8511** · hit **0.9667** · p95 **130ms**.
4. **감사** — `python3 -m src.cli.audit_rag_index --json --require-nonempty --require-postings`
   → `damage 0`, `consistent true`. 미완성(`embedding_missing`·`stale_keys`)은 실패가 아니다.
5. **밀린 크롤** — 스케줄러 로그에서 `crawl_daily_games` 의 마지막 성공 날짜를 확인하고,
   그 다음 날부터가 백필 대상인지 **판단해서** 실행한다. 일괄 재실행은 하지 않는다.

### 17.8 대체 DB 는 없다 (실측)

대기 중 골든셋 재측정이나 인덱스 작업이 가능한지 확인했고, **불가능**하다.

| 후보 | 실측 | 판정 |
| --- | --- | --- |
| 로컬 PostgreSQL 15.19 (Homebrew) | DB 23개, 최대 `bega` **13MB** | 운영 데이터 없음 |
| `data/kbo_dev.db` (SQLite, 1.2GB) | `rag_chunks` **162행** | 인덱스 대체 불가 |
| 덤프 파일 | `data/` 내 5MB 초과 `.dump`·`.sql` **0건** | 없음 |

따라서 이 구간에 할 수 있는 것은 코드·테스트·문서뿐이다. DB 를 요구하는 RAG 작업은
복구 후로 미룬다.

### 17.9 재발 방지 (복구 후 적용)

| 항목 | 명령·경로 | 이유 |
| --- | --- | --- |
| OpenSSH Server + 키 인증 | `Add-WindowsCapability -Online -Name OpenSSH.Server~~~~0.0.1.0` → `Set-Service sshd -StartupType Automatic` | 이번에 시도할 수 있었던 비상구가 **없었다** |
| Chrome 원격 데스크톱 자동 시작 | `Set-Service chromoting -StartupType Automatic` | 수동이면 재부팅 후 원격 화면이 없다 |
| Docker Desktop 자동 시작 | Settings → General → *Start Docker Desktop when you sign in* | 재부팅 후 백엔드가 스스로 올라온다 |
| 자동 로그인 | `netplwiz` | 사용자 세션이 올라와야 Docker 가 뜬다 |
| WSL2 메모리 상한 | `%UserProfile%\.wslconfig` → `[wsl2]` `memory=8GB` | 이번 정지가 메모리 압박이라면 재발을 막는다 |
| 커밋 시각 추적 | `ALTER SYSTEM SET track_commit_timestamp = on` 후 **재시작** | §10 의 `xmin` 판정이 상대 순서만 가능한 이유 |

우선순위는 **SSH** 다. 나머지는 재부팅 후 자동 복구를 돕는 것이고, SSH 는 다음 장애에서
사람이 개입할 수 있는 유일한 경로다.

### 17.10 진단 중 발견한 함정 — 로컬 VPN 킬스위치

이번에 Mac 이 DB 에 붙지 못한 원인 **하나**는 원격이 아니라 로컬이었다. NordVPN(NordLynx)의
`killSwitchEnabled=true` 가 Tailscale 인터페이스(utun7)의 TCP 를 차단했다.
**Disconnect 만으로는 부족하고 앱을 완전히 종료해야** 풀린다.

이 상태에서는 정상 서비스도 무응답으로 보이므로, 원격 장애를 판정하기 전에 로컬 VPN
킬스위치를 먼저 확인한다. 다만 이번 건은 킬스위치를 끈 뒤에도 §17.3 의 실측이 그대로
재현됐다 — **로컬 문제와 호스트 정지가 함께 있었다.**

> **2026-11-23 재확인 — 판별 신호와 해제 명령.** 이번에는 인터페이스가 **`utun6`** 이었고,
> 앱을 종료하는 대신 `scutil --nc stop "NordVPN - NordLynx"` 로 utun6 을 제거하자 기본 경로가
> `en1` 로 돌아오며 **즉시** 복구됐다(`100.108.105.65:5432` 14ms OPEN). 판별 신호는
> **"ICMP·TSMP 는 통과하는데 모든 TCP SYN 이 죽는다"** 이고, 이때 테일넷 자체 주소
> (`100.100.100.100:80`)까지 죽으므로 **원격을 의심하기 전에 로컬 VPN 을 먼저 본다.**
> 인터페이스 번호(`utunN`)는 부팅마다 달라지므로 번호로 판정하지 말고 `scutil --nc list` 로 본다.

### 17.11 외부 하트비트 — 감시 대상 밖에서 보는 유일한 신호

이번 장애에서 **아무 경보도 나가지 않았다.** Prometheus 는
`monitoring/prometheus/prometheus.yml` 에서 `scheduler:8000`·`api-server:8000` 을 스크레이프하고,
Alertmanager 도 **같은 Docker 스택**에 있다. 호스트가 멈추면 감시자와 피감시자가 함께 멈추므로,
"감시 대상이 죽었다"를 말해 줄 주체가 그 안에 없다.

죽은 자의 스위치(dead-man's switch)는 방향을 뒤집는다. 서비스가 **바깥으로** 핑을 보내고,
**핑이 끊긴 것**이 경보다. 관측자가 감시 대상 밖에 있으므로 이번 형태의 정지를 견딘다.

#### 동작 계약

| 항목 | 값 | 위치 |
| --- | --- | --- |
| 잡 | `heartbeat_ping` (`heartbeat_ping_job`) | `src/scheduler/jobs/sentinel.py` |
| 주기 | 10분 (`minute="*/10"`) | `src/scheduler/registry.py::job_specs` |
| 설정 | `KBO_HEARTBEAT_URL` — **비어 있으면 잡이 즉시 반환** | `src/monitoring/heartbeat.py` |
| 성공 판정 | **2xx 만** 성공 | 〃 |
| 타임아웃 | 10초 | `HEARTBEAT_TIMEOUT_SECONDS` |

- **리다이렉트를 따라가지 않는다.** URL 자체가 자격증명이라 3xx 를 따라가면 그 자격증명을
  응답이 지목한 곳으로 넘기게 된다. 따라서 3xx 는 실패다 — 스위치가 기록하지 못한 것이 맞다.
- **URL 은 비밀값이다.** 이 URL 을 가진 사람은 호스트를 대신해 핑을 보내 스위치를 조용하게
  만들 수 있다. 요청 **전에** `src.utils.log_masking.register_secret` 에 등록되므로
  `httpx` 가 INFO 로 남기는 전체 URL 에서도 `***` 로 치환된다. 실패 로그는 **예외 클래스명만**
  남기고 URL 과 `str(exc)` 는 남기지 않는다.
- **인시던트를 만들지 않는다.** `apply_incidents` 가 쓰는 원장은 이 잡이 살아남아야 하는 바로 그
  DB 안에 있고, 경보 주체는 외부 스위치다. `alert_warning`/`alert_success` 도 호출하지 않는다.
- **DB 게이트를 걸지 않는다.** `_with_db_fail_fast_guard` 를 붙이면 DB 장애 때 핑이 멈춰
  **"호스트 사망"으로 잘못 보고**된다. DB 장애는 `src.monitoring.db_availability` 계열이 맡는다.
  이 계약은 `tests/monitoring/test_heartbeat.py::test_it_pings_while_the_database_is_down` 이
  행동으로 고정한다(데코레이터를 추가하면 실패한다).

#### 설정 절차 (복구 후 1회)

1. healthchecks.io(또는 동등한 서비스)에서 체크를 만든다.
   - **Period 10분 / Grace 15분.** 경보는 마지막 핑으로부터 **25분** 뒤에 온다.
     한 번 걸러진 틱으로 호출이 울리지 않게 하려는 것이고, 호스트가 30분 멈춰 있으면 울린다.
2. 발급된 ping URL 을 서버의 `.env` 에 넣는다. **이 값을 티켓·채팅·로그에 붙이지 않는다.**

   ```dotenv
   KBO_HEARTBEAT_URL=https://hc-ping.com/<uuid>
   ```

3. 스케줄러를 재시작한다([`WINDOWS_SCHEDULER.md`](WINDOWS_SCHEDULER.md) §5).
   컨테이너로 돌리는 구성이라면 재생성으로 확실히 반영한다.

   ```powershell
   docker compose -f docker-compose.prod.yml up -d --force-recreate scheduler
   ```

4. 대시보드에서 **`Last Ping` 이 10분 이내**인지 확인한다. 계속 "never" 면 잡이 실패하고 있다.
   로그에서 아래 문구를 찾는다.

   ```
   [Heartbeat] ping failed (<예외 클래스명>)
   [Heartbeat] switch did not record the ping (HTTP <코드>)
   ```

5. 체크에 **알림 채널을 연결**한다. 아무도 받지 않는 경보는 경보가 아니다.

#### 경보를 읽는 법

| 하트비트 | DB(5432 `SSLRequest`)·HTTP(8000/9090) | 판정 | 조치 |
| --- | --- | --- | --- |
| 끊김 | 침묵 | **호스트 정지** | §17.6 현장 절차 |
| 끊김 | 응답 | 스케줄러 프로세스만 정지 | 스케줄러 재시작(§5) |
| 정상 | 침묵 | DB 만 정지 | 하트비트는 **정상이다** — 설계대로다. DB 경보 경로를 본다 |

#### 한계 (정직하게 남긴다)

- 이 핑은 **스케줄러 프로세스의 생존**을 말한다. 호스트의 모든 하위 시스템을 말하지 않는다.
  스케줄러가 살아 있고 DB 가 죽은 상태에서도 핑은 계속 나가며, 그건 의도된 동작이다.
- URL 이 틀렸거나 만료되면 **10분마다 WARNING 만 남고 경보는 울리지 않는다.**
  설정 직후 대시보드에서 한 번 확인하는 이유가 이것이다.
- 경보는 정지 **즉시**가 아니라 유예를 포함해 약 25분 뒤에 온다. 즉시성이 필요하면
  Period 를 줄이되, 스케줄러 재시작 한 번으로 오탐이 나지 않는 범위에서 정한다.
- 계획된 유지보수로 스케줄러를 내릴 때는 URL 을 지우지 말고 **체크를 일시정지**한다.
  지우면 복구 후 다시 설정해야 하고, 그 사이 공백은 아무도 모른다.

### 17.12 GitHub Actions 워치독 — 호스트 밖에서 DB 응답 자체를 본다 (2026-11-09 추가, 11-15 갱신)

§17.11 의 하트비트는 **설정을 마쳐야** 울리고(복구 후 1회), 구조적으로 **DB 만 침묵하는
상태**는 보지 못한다(스케줄러가 살아 있으면 핑은 계속 나간다 — 17.11 의 한계 1). 이번
주말(11-07~09)에는 두 구멍이 겹쳐 아무 신호도 없었다. 보완으로
`.github/workflows/db_availability_watchdog.yml` 을 추가했다 — **GitHub Actions(호스트
밖)** 에서 30분마다 DB 의 응답 자체를 확인한다.

- 경로: 주간 live 검증과 동일 — `LIVE_DB_READONLY_URL`(읽기 전용 역할) + Tailscale `tag:ci`.
- 프로브: `scripts/verification/check_db_availability.py` — TCP + **PostgreSQL 핸드셰이크**.
  사유를 구분한다: `tcp_unreachable`(호스트/방화벽) vs `postgres_silent`(포트는 열리고
  PG 가 침묵 — §17.1 이 실측한 바로 그 형태).
- 알림은 전이에만, **두 종류의 trouble 을 따로 기억**한다:
  - `db-watchdog-outage` — DB 미응답: 첫 실패 1건 + 회복 1건.
  - `db-watchdog-selfcheck` — 워치독 자체 고장(시크릿·Tailscale·의존성 설치): 1건,
    기전이 다시 돌면 조용히 해제.
  - 두 상태를 나눈 이유: 설정을 고친 뒤에도 DB 가 죽어 있으면 "DB 장애"를 알려야 하는데,
    한 상태로 합치면 "이미 알렸다"로 상속돼 침묵한다.
- 상태 캐시를 읽지 못하는 실행은 알림하지 않는다(모르고 "첫 실패"를 외치면 그게 스팸이다).
  실패가 이어지는 동안 각 실행은 red 로 끝나므로 실행 이력이 장애 기간을 남긴다.

**실측 기록 1 (2026-11-15)**: 저장소 시크릿 `TS_OAUTH_CLIENT_ID`·`TS_OAUTH_SECRET`·
`LIVE_DB_READONLY_URL` 이 **없다**(`gh secret list` 확인). 그래서
- 주간 `live_db_verification` 은 매주 "Check required secrets" 게이트에서 실패 중이고,
- 워치독의 첫 버전은 자체 고장 경로에 상태가 없어 **11-09~15 동안 30분마다
  "watchdog could not run" 알림을 보냈다**(~300건). 지금은 `selfcheck` 캐시로 1회만 보낸다.
  같은 실수를 반복하지 않으려면: **모든 "1회성" 알림에는 그 1회를 기억할 상태가 있어야 한다.**

**실측 기록 2 (2026-11-15): 크론 정밀도는 30분이 아니다.** `*/30` 을 요청했지만
11-09~15 6.1일 동안 실제 발화는 **22회 — 하루 3~4회, 간격 4~8시간**이었다(GitHub
schedule 의 best-effort 특성). 즉 이 워치독의 탐지 지연은 수 분이 아니라 **수 시간**이며,
그래도 이번 같은 다일 장애는 잡는다. 더 빠른 층이 필요하면 §17.11 하트비트(10분,
설정 후)가 그 역할이고, 30분급을 끝까지 원하면 외부 크론이 `workflow_dispatch` API 를
호출하는 업그레이드가 있다(토큰이 필요해 저장소 밖 설정이다).

**게이팅 실증 (같은 날, 수동 dispatch 2회)**: #1 → 자체고장 알림 **1건** + 캐시
`db-watchdog-selfcheck` 저장(`14:25:27Z`), #2 → 같은 고장인데 알림 스텝 **전부
skipped**(상태 히트). 스팸 수정이 실제로 동작한다.

**설정 절차 (DB 복구 후) — 실행 체크리스트**

사전 확인 (2026-11-29 재측정): `gh secret list`에 `LIVE_DB_READONLY_URL`은 **11-24 등록됨**.
남은 것은 `TS_OAUTH_CLIENT_ID` · `TS_OAUTH_SECRET` **2종뿐**이다. 워치독은 11-26~28에도 연속 failure였고
최근 로그(11-28 09:55 UTC run)의 원인도 딱 그 2개 — `Secret TS_OAUTH_CLIENT_ID is not set` /
`Secret TS_OAUTH_SECRET is not set`(self-check 게이트)다. DB 자체는 11-28 실측에서 살아 있었다
(`bega_prod` · game 26,525 · PostgreSQL 16.16), 즉 **DB는 정상인데 밖에서 확인할 수만 없는 상태**다.
Test Suite CI는 정상이다. 아래 2번(OAuth 클라이언트)과 4번의 시크릿 등록은 운영자 터미널에서 해야 한다
(에이전트는 비밀 값을 읽지 않는다).

- [ ] **1. DB 호스트 복구 확인.** 역할 생성은 DB가 살아 있어야 하므로 복구가 선행 조건이다.
      사용자 영역 프로세스가 멈춘 상태라면 §17.6~17.7(현장 재부팅)이 유일한 수단이고 코드로 해결되지 않는다.
- [ ] **2. Tailscale `tag:ci` OAuth 클라이언트 + 네트워크 경로.**
      - 관리 콘솔에서 OAuth 클라이언트 생성, scope `auth_keys` write, `tag:ci` 사용
      - ACL이 `tag:ci` → `100.108.105.65:5432`를 허용하는지 확인 (§18.1 — 옛 `100.81.73.13` 은 11-19부터 오프라인)
      - Windows 호스트(`돈통`) 방화벽이 tailnet 대역의 5432를 허용하는지 확인
- [ ] **3. 읽기 전용 역할 생성** (`bega_prod`, 쓰기 권한 없음):
      ```sql
      CREATE ROLE kbo_ci_ro LOGIN PASSWORD '<생성한 비밀번호>';
      GRANT CONNECT ON DATABASE bega_prod TO kbo_ci_ro;
      GRANT pg_read_all_data TO kbo_ci_ro;
      ```
      `pg_read_all_data`는 PostgreSQL 14+의 전역 읽기 권한(운영 DB 16.x). 이 역할로 DML/DDL이 되면 안 된다 —
      쓰기 가능한 역할을 쓰면 5번의 `--require-readonly-role`이 실패한다.
- [ ] **4. 저장소 시크릿 2종 등록** (`LIVE_DB_READONLY_URL`은 이미 있음). 값은 stdin으로 넘겨 argv에 남기지 않는다:
      ```bash
      # read -p 는 zsh 에서 "no coprocess" 로 실패하므로 printf 프롬프트를 쓴다 (bash/zsh 공통).
      printf 'TS_OAUTH_CLIENT_ID: ' >&2; read -rs V; printf '%s' "$V" | gh secret set TS_OAUTH_CLIENT_ID; unset V
      printf 'TS_OAUTH_SECRET: ' >&2;    read -rs V; printf '%s' "$V" | gh secret set TS_OAUTH_SECRET; unset V
      gh secret list   # 이름만 출력됨; 2종이 추가됐는지 확인
      ```
      OAuth 클라이언트는 2번에서 만든 `tag:ci`용 것의 **client id / secret**을 쓴다. `LIVE_DB_READONLY_URL`을
      다시 넣을 필요는 없지만, 값이 새 호스트(`100.108.105.65`)·읽기 전용 역할을 가리키는지만 확인한다.
      URL 형식:
      `postgresql+psycopg://kbo_ci_ro:<pw>@100.108.105.65:5432/bega_prod?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5`
      `&`가 포함되므로 반드시 따옴표로 감싼다. keepalives를 빼면 유휴 연결이 도중에 끊겨 spurious
      `PERSIST_TIMEOUT`으로 보고된다. **`DATABASE_URL`(쓰기 역할)을 절대 대입하지 않는다.**
- [ ] **5. CI 전에 로컬에서 읽기 전용 검사:**
      ```bash
      LIVE_DB_URL='postgresql+psycopg://kbo_ci_ro:…@100.108.105.65:5432/bega_prod' \
        venv/bin/python scripts/verification/verify_live_postgres.py --require-readonly-role
      ```
      exit 0 통과 / 1 실패 / 2 설정 오류.
- [ ] **6. 워치독 수동 dispatch 2회 연속** (Actions → DB Availability Watchdog → Run workflow):
      - 1회차: self-check 게이트를 통과해야 한다(로그에 `Secret ... is not set`가 없어야 함). DB가 죽어 있으면
        `db-watchdog-outage` 첫 알림 1건, 살아 있으면 조용한 성공.
      - 2회차: 같은 상태라면 알림 스텝이 전부 **skipped**여야 한다(캐시 히트). 여기서 알림이 또 오면 스팸 수정이 퇴행한 것이다.
      - 복구 직후 `db-watchdog-outage` 캐시가 없다면 첫 성공은 조용히 지나간다 — 알릴 장애가 없었으므로 그게 맞다.
- [ ] **7. `live_db_verification` 수동 1회** 실행해 통과 확인(주간 cron은 reviewed schedule이라 자동으로 안 돈다).
- [ ] **8. 스트릭 종료 확인:**
      `gh run list --workflow db_availability_watchdog.yml --limit 5`에서 failure 연속이 끊겼는지 본다.

**실측 결과 (2026-12-24 확인)**: 12-21 17:01~17:07에 3종 시크릿이 등록됐고, 같은 날 17:08 수동 실행이 **성공**했다. 이어 12-22까지 예약 실행이 **연속 5회 성공**했다. 12-23 01:35·08:27 두 실행은 `tcp_unreachable`(5초 타임아웃)로 실패했고, `db-watchdog-outage` 캐시가 없어 텔레그램 알림을 보냈다(설계된 동작). 같은 날 이 Mac에서는 5432가 열려 있었으므로, 그 두 시점의 일시적 도달 불가였는지 러너 대기열 경로의 지연이었는지는 소급 판정할 수 없다. **ACL 설정 문제로 단정할 근거는 없다** — 다만 5초 TCP 타임아웃은 릴레이 경로에서 오탐 여지가 있으므로, 반복되면 타임아웃 상향을 검토한다.

## 18. 호스트 이전과 자격증명 분기 (2026-11-23)

§17 이 기록한 정지(11-07~) 뒤 호스트가 **다른 Windows 기기로 옮겨졌다**. 그래서 §17.12 의
체크리스트가 가리키던 주소(`100.81.73.13`)는 이제 죽은 주소다. 이 절은 새 호스트의 실측과,
그 과정에서 드러난 **자격증명 분기**를 남긴다.

### 18.1 새 호스트

| 항목 | 값 |
| --- | --- |
| 이름 | `돈통` — `node.tail2a897d.ts.net` |
| 주소 | **`100.108.105.65`** |
| 상태 | Tailscale online/active, `CurAddr 192.168.35.209:41641`, relay `tok` |
| 이전 호스트 | `ch806-08` / `100.81.73.13` — 11-19 무렵부터 무응답 |
| 전환 시각 | 이 저장소 `.env` 의 mtime 이 **11-20 02:41** |

이전이 **호스트만** 바뀌었다는 증거: `.env.bak_20261120_tailscale_new_host`(이전 사본)와 현행
`.env` 는 **같은 역할(`bega_prod_user`)·같은 비밀번호 지문**을 갖고 있고 주소만 다르다. 즉
그 시점에 비밀번호는 바뀌지 않았고, 두 값이 갈라진 것은 **그 뒤 호스트 쪽에서** 일어났다.

### 18.2 포트 실측 (2026-11-23, 이 Mac 기준)

| 포트 | 상태 | 정체 |
| --- | --- | --- |
| 5432 | **OPEN** (14ms) | `kbo_postgres` — api-server 실측 `inet_server_addr()=172.18.0.4`, `current_database()=bega_prod` |
| 8000 | **OPEN** (21ms) | `kbo_api_server` — KBO Playwright Platform v1.5.0, 54 paths, `/openapi.json` 공개 |
| 3000 | **OPEN** | `browserless/chromium` |
| 445 | OPEN | SMB — `smbutil view -N` 인증 거부 |
| 22 · 3389 · 5985 · 5986 · 2375 · 2376 · 6379 · 9090 | 닫힘/타임아웃 | **원격 셸 경로 없음** — §17.5 의 결론이 유지된다 |

### 18.3 API 는 DB 자격증명 없이도 쓰는 관측 지점이다

자격증명이 틀려도 `:8000` 은 **실데이터를 서빙**한다. 호스트에 들어가지 못하는 상황에서
이것이 유일한 읽기 경로다.

| 경로 | 돌려주는 것 |
| --- | --- |
| `/status` | `games_count 26,525` · `players_count 8,066` · `latest_game_date 2026-11-11` · 락 상태 |
| `/api/v1/health/healing-status` | `score_inconsistent_count 42`, `discrepant_seasons [2026]` |
| `/api/rag/search` · `/api/v1/rag/search` | 청크 + `source_table` · `source_row_id` |
| `/api/v1/rag/ask` | 답변 + `provenance.record_key`(=`<table>:<pk>`) — **구조화 경로의 도메인 PK** |

즉 "인덱스 신원 ↔ 도메인 신원" 대조의 일부는 **HTTP 만으로** 가능하다(§18.5 의 신원 규약
주의 참조). 반대로 테이블 전체 분포(예: `embedding IS NULL` 잔량)는 여전히 SQL 이 필요하다.

`/api/pipeline/defects` 는 500 과 함께 **SQL 전문을 반환**한다(DSN 은 노출하지 않는다).
진단에는 유용하지만 응답 본문을 그대로 옮길 때는 내용을 확인할 것.

### 18.4 자격증명 분기 — 서버는 정상, 이 Mac 의 값이 낡았다

증상: 같은 `.env` 의 `bega_prod_user` 가 **호스트에서는 통과**하고(같은 host:port), **이 Mac
에서는 `28P01`** 로 거부된다. 이 조합은 둘로만 설명된다 — (A) 값이 서로 다르다, (B) 클라이언트가
값을 변형해 보낸다.

판별은 **드라이버를 쓰지 않는 SCRAM 핸드셰이크**로 한다. psycopg/libpq 를 거치지 않으므로
"클라이언트 버그"라는 가설이 판정에 섞이지 않는다.

```python
# 요지: client-first-message 는 gs2 헤더("n,,")를 포함해야 한다. 빠뜨리면 서버가
# "malformed SCRAM message" 로 거절하는데, 이는 인증 실패와 구별되지 않는다.
nonce = b64encode(os.urandom(18)).decode()
bare  = f"n=,r={nonce}"
send(b"p", b"SCRAM-SHA-256\x00" + pack("!I", len("n,," + bare)) + ("n,," + bare).encode())
# server-first → salted = pbkdf2_hmac("sha256", pw, salt, iters)
# ClientProof = ClientKey XOR HMAC(SHA256(ClientKey), f"{bare},{server_first},{final_no_proof}")
# 판정: R/12(SASLFinal) + R/0(Ok) = 통과, E/28P01 = 값 불일치
```

실측 결과:

| 후보 | 결과 |
| --- | --- |
| `.env` 의 값 (len 40, 대문자13·소문자19·숫자8·기호0) | **`28P01`** |
| 같은 값의 기계적 변형 17종 (줄바꿈·CRLF·앞뒤 공백·따옴표·`unquote`·재인코딩·대소문자·1~2자 절단·base64 디코드) | **전부 `28P01`** |
| 고의로 틀린 값 / 존재하지 않는 역할 | `28P01` (구별 불가 — §18.5) |

호스트 쪽 실측은 반대다: 같은 host:port 에 `bega_prod_user` 로 **exit 0**, `kbo_readonly` 로도
exit 0. 따라서 **(B) 는 기각**되고, **이 저장소 `.env` 의 값이 낡았다**는 결론만 남는다.

### 18.5 "password authentication failed" 가 말하지 않는 것

- **역할 부재와 비밀번호 불일치를 구별하지 못한다.** 존재하지 않는 역할도 `28P01` 이다.
  이 문구만 보고 "역할을 만들어야 한다"로 가면 틀린 조치를 한다.
- **서버가 죽었다는 뜻이 아니다.** SCRAM 교환이 성립했다는 것은 서버가 살아서 verifier 를
  계산했다는 뜻이다(§17.1 이 실측한 `postgres_silent` 와 정반대 상태).
- **포트 매핑 오류일 수도 있다**(`docker-compose.local.yml` 이 기록한 11-05 사고). 이번에는
  `inet_server_addr()=172.18.0.4` 로 `kbo_postgres` 임을 확인해 기각했다. 순서는 항상
  **(1) 핸드셰이크 성립 여부 → (2) 어느 인스턴스인가 → (3) 값이 맞는가**.
- **인덱스 신원 규약은 폐기 저장소와 다르다.** 현행 빌더의 `source_row_id` 는 자연키다
  (`game_lineups` → `20260515LGSK0_away`, `pbp` → `<game_id>_content_<sha256>`). 2026-10-17 에
  기록한 "`game` 0/6,199" 같은 숫자 PK 불일치는 **폐기 저장소**의 규약이며, 현재 코드로 만든
  인덱스에 그 기준을 적용하면 없는 불일치를 만든다.

### 18.6 조치 순서

1. **호스트의 정본 값을 이 Mac 으로 가져온다.** 값을 채팅·셸 히스토리에 남기지 않으려면
   `getpass` 로 받아 `.env` 를 in-place 갱신한다. 갱신 대상은 **host·port·role 이 모두 일치하는
   URL 만**이다(이 저장소는 `DATABASE_URL`·`PGVECTOR_URL`·`PGVECTOR_URL_DOCKER` 3개;
   `LOCAL_PG_URL` 은 `127.0.0.1:5434`/`postgres` 라 제외).
2. **바꾸기 전에 검증한다.** 저장 **전에** SCRAM 으로 통과를 확인하고, 실패하면 `.env` 를
   건드리지 않는다. 백업은 `.env.bak_<UTC>` 로 남긴다.
3. **회전을 권한다.** 이 저장소의 값은 11-03 이후 바뀌지 않았고 그 사이 진단 과정에서 한 번
   노출됐다. 회전은 호스트에서 한다:
   ```cmd
   docker exec -it kbo_postgres psql -U postgres -d bega_prod -c "ALTER ROLE bega_prod_user WITH PASSWORD '<새 값>'"
   ```
   (공식 이미지의 `pg_hba.conf` 는 **로컬 소켓을 trust** 로 두므로 컨테이너 안 `psql` 은
   비밀번호 없이 들어간다. 호스트 `.env` 도 함께 바꾸고 `api-server`·`scheduler` 를 재기동한다.)
4. **CI 시크릿도 함께 본다.** `gh secret list` 의 `DATABASE_URL` 은 **2026-11-22** 에 갱신됐다
   (11-15 기록의 10-20 값은 더 이상 현재가 아니다). 설정 **시각만**으로 주소가 새 호스트인지
   확정할 수는 없다 — 비밀 값은 읽지 않는다. §18.1의 새 주소를 가리키는지는 CI job으로 확인하고,
   읽기 전용 경로는 §17.12 체크리스트를 따른다.

### 18.7 하지 않은 것

- **호스트의 `.env` 를 읽지 못했다.** SMB(445)는 인증 거부, SSH/RDP/WinRM/Docker API 는 닫힘.
  값을 옮기는 일은 사람이 한 번 해야 한다.
- **비밀번호를 추측으로 맞히지 않았다.** 보유한 92조합 + 기계적 변형 17종이 전부 실패했고,
  더 넓히는 것은 브루트포스이므로 하지 않는다.
- **`pg_hba.conf` 를 trust 로 열지 않았다.** tailnet 전체에 무비밀번호 접근을 여는 것은 이
  장애의 해결책이 아니라 다음 장애의 원인이다.

### 18.8 로컬 접속 복구 뒤 재검증에서 드러난 것 (2026-11-28)

11-28에 이 Mac의 `.env`를 갱신해 접속이 복구됐고(`set_db_password.py`, 저장 전 SCRAM 검증),
`current_user=bega_prod_user` · `current_database()=bega_prod` · game 26,525건이 확인됐다.
그 상태에서 돌린 게이트는 **호스트 11-23 결과와 달랐다**:

| 게이트 | 11-23 호스트 | 11-28 로컬 |
| --- | --- | --- |
| `rag_chunks` 총계 | 380,477 | **380,356** |
| `audit_rag_index` | `consistent true` | **exit 1** — `missing_search_indexes` |
| `audit_rag_coverage` | `missing 0` | **exit 1** — `missing 3` (2026 KS) |

원인은 **11-26 18:33 UTC의 PostgreSQL 재시작·재구성**이다(`pg_postmaster_start_time()` 실측).
`schema_migrations`에는 068·069가 11-01 `applied`로 남아 있지만, 카탈로그에는
`vector_cosine_ops` 인덱스가 **하나도 없다** — HNSW(10-31)와 ivfflat(068)이 둘 다 사라졌다.
이력 테이블만 보는 `apply_postgres_migrations --check`는 exit 0이고, 인덱스의 실체를 보는
`audit_rag_index`만 실패한다. **이 둘은 서로를 대신할 수 없다.**

`coverage missing 3`도 실제다: `20261106KTSS0` · `20261107KTSS0` · `20261108KTSS0`은
`COMPLETED`에 점수까지 있는데 `source_table='games'` 청크가 0건이다.

`census unsafe 8,956`은 11-23의 8,959와 같은 자리다. 이번에는 `existing_natural_target`
가 **8,956으로 정확히 일치**했다 — 즉 "재키할 수 없음"이 아니라 **자연키 청크가 이미
있음**이고, 실제 대기 대상은 `safe_rekey_candidates 51`건뿐이다.

운영 교훈:

- **마이그레이션 이력은 인덱스의 존재를 증명하지 않는다.** 재구성·복원 뒤에는
  `apply_postgres_migrations --check`와 `audit_rag_index`를 **둘 다** 돌린다.
- **ivfflat 빌드는 `maintenance_work_mem`을 요구한다.** 380K×1536차원·`lists=400`에서
  기본 64MB는 `memory required is 120 MB`로 즉시 거부된다. 세션에 512MB를 준 뒤
  `CREATE INDEX CONCURRENTLY`로 재생성한다(쓰기 차단 없음).
- **`CONCURRENTLY` 실패는 무효 인덱스를 남긴다.** `IF NOT EXISTS`가 그 이름에 매칭해
  다음 실행을 조용히 건너뛰므로, `pg_index.indisvalid`까지 확인해야 한다.

#### 11-28 인덱스 재생성 시도와 중단

`lists=400`·`maintenance_work_mem=512MB`로 `CREATE INDEX CONCURRENTLY`를 시도했고,
약 10분 뒤 서버가 연결을 끊었다. 호스트 로그의 `server process exited with exit code 2`
는 **backend 종료**였고 postmaster는 살아 있었다 — `pg_postmaster_start_time()`이 시도
전후 모두 **2026-11-26 18:33 UTC**로 동일하다(전체 재부팅이 아니라 나머지 backend
재초기화). 약 2분간 새 연결이 `database system is in recovery mode`로 거부됐다.
같은 날 **11-27 17:34 UTC**에도 동일 패턴이 한 번 더 있었다(이번 시도와 무관한 상시
불안정 신호).

제약은 컨테이너가 아니라 **WSL VM 전체**다: `.wslconfig` `memory=3GB`·`processors=2`,
`vmmemWSL` private bytes 3,117MB, 호스트 가용 물리메모리 639MB/6GB, E: 디스크 약 10MB/s.
postgres 컨테이너自身는 307MB/2.84GB로 여유가 있어도 VM 상한이 먼저 걸린다.

시도 후 남은 상태: `idx_rag_chunks_embedding_ivfflat` **416MB, `indisvalid=false`**.
첫 시도(64MB 거부)가 만든 무효 인덱스는 스크립트가 DROP했고, 지금 것은 두 번째 시도가
만든 것이다. **이 인덱스는 플래너가 쓰지 않고, `IF NOT EXISTS`만 속인다.**
다시 만들기 전에 반드시 정리해야 하며, 메모리 여유가 생기기 전에는 재시도하지 않는다.

**11-28 처리**: 운영자 승인으로 `DROP INDEX CONCURRENTLY`를 실행했다. 실행 전
`indisvalid=false`와 `vector_cosine_ops` 정의를 가드로 확인했고, DROP 후 같은 이름의
인덱스는 0개다. 데이터는 변경되지 않았다. **인덱스 자체는 여전히 없으므로
`audit_rag_index`의 `missing_search_indexes` 실패는 그대로다** — 이것은 숨길 것이 아니라
메모리 여유가 생길 때까지의 알려진 상태다.

같은 날 누락된 KS 3경기도 재인덱싱했다. 먼저 `--dry-run`으로 정확히 3청크임을 확인하고
(임베딩 API 200, `write_enabled=False`), 그 뒤 쓰기 가드
(`RAG_TARGET_ENV=production` + `RAG_INDEX_ALLOW_WRITE=1` +
`RAG_INDEX_ALLOW_PRODUCTION_WRITE=1`)로 실행했다. 결과:

- `rag_chunks` **380,356 → 380,359** (`primary = vector` 유지)
- `audit_rag_coverage --require-recent 2` **exit 0, `missing 0`, `gaps []`**
- `audit_rag_index` **exit 1** — 유일한 사유는 `missing_search_indexes`;
  `damage 0`, `incomplete 5,708`은 그대로

즉 **데이터 갭은 닫혔고, 남은 것은 물리 인덱스 하나다.** 인덱스가 없는 동안 dense
검색은 exact scan으로 동작하므로 정확도는 유지되지만 지연이 크게 늘어난다. 그 뒤
같은 날 재생성에 성공했다 — 아래 절을 참조한다.

#### 11-28 인덱스 재생성 성공 (lists=100, 6.3분)

`migrations/postgresql/068`의 `lists=400` 대신 **측정된 조합인 `lists=100`**으로 만들었다.
`memory required is 120 MB`는 `lists × 50` 표본(20,000행 × 1536차원 × 4B)의 요구량이므로
400에서만 발생한다. 100이면 31MB라 기본 `maintenance_work_mem` 안에 들어간다.
또한 `ANN_PROBES=5`는 **lists=100에서 측정된 값**이고, lists만 올리면 방문 비율이 5%→1.25%
로 줄어 재현율이 오히려 내려간다. 재현율이 부족하면 lists가 아니라 런타임 probes를 올린다.

실행 (이 Mac에서, 워치독 붙음):

```bash
python3 -m scripts.maintenance.build_hnsw_index_guarded \
  --kind ivfflat --lists 100 --mem 128MB --concurrently --max-minutes 45
```

`max_parallel_maintenance_workers=0`이 핵심이다. 11-28 실패는 512MB × 2 워커가 3GB
WSL VM을 넘긴 것이고, `/dev/shm`도 그 워커 세그먼트를 못 담았다. 프로브는 6~277ms로
워치독 임계(3,000ms)를 한 번도 넘지 않았고, **6.3분**에 완료됐다.

결과:

- `idx_rag_chunks_embedding_ivfflat` **유효**, **2,958MB**, `vector_cosine_ops`, `lists=100`
- `audit_rag_index` **exit 0** — `missing_search_indexes []`, `damage 0`,
  `incomplete 5,708`(119 missing + 5,589 stale)은 그대로, `consistent true`
- `audit_rag_coverage` exit 0, `missing 0`
- 골든셋 vector: **Recall@5 0.9462** (11-07 기준과 동일), MRR 0.8389, hit 0.9667

지연은 개선이 더 필요하다. 골든셋 p50 533ms / p95 3,162ms이며, 여기에는 OpenRouter
질의 임베딩 왕복(실측 648~1,222ms)이 포함된다. DB 단독은 필터 없이 2,395ms,
`source_table` 필터 282ms, `game_date` 필터 179ms다. HNSW(ef_search=200)가 지연 면에서는
우위였으므로, 500ms SLA를 맞춰야 하면 별도 유지보수 창에서 guarded HNSW 빌드를 검토한다.

도구 수정: 같은 실행의 마지막 보고 단계에서 `:n::regclass` 캐스트가 SQLAlchemy 바인딩과
충돌해 **빌드는 성공했는데 exit 1**이 났다. `CAST(:n AS regclass)`로 고치고, 보고 실패가
빌드 성공을 뒤집지 않도록 보고 블록을 `try/except`로 분리했다(회귀 테스트 9건).

### 18.9 인증 끊김 재발 진단 (2026-12-23) — URL별 자격증명 불일치

증상: 같은 세션 안에서 연결이 성공과 `28P01`을 오갔고, 간헐적으로 `FATAL` 거부가 났다.

읽기 전용 실측:

| 항목 | 값 |
|---|---|
| 주소 | `100.108.105.65` = `node.tail2a897d.ts.net`, TCP 5432 열림 |
| 현재 서버 | `inet_server_addr()=172.18.0.7` (11-23 기록은 `172.18.0.4`), `pg_postmaster_start_time()=2026-12-23 12:54:29 UTC` (진단 시점 uptime 약 2시간) |
| 현재 `.env` 지문 | `DATABASE_URL`·`PGVECTOR_URL` 모두 **40자, sha256 앞 `b7160db4a4a2`** |
| 12-22 백업 지문 | `PGVECTOR_URL`이 **43자, `e1e910d63bb1`** 로 달랐고, `DATABASE_URL`이 비어 있던 백업도 있음 |
| 12-23 00:49 KST 백업 | 두 URL이 같은 40자 값으로 일치 |

해석: `28P01`이 **코드 경로에 따라 갈렸다**는 것은 서버 비밀번호가 틀린 것이 아니라
**클라이언트 URL별 값이 서로 달랐다**는 뜻이다. `PGVECTOR_URL`을 쓰는 벡터 경로만 실패하고
`DATABASE_URL` 경로는 성공할 수 있다. 컨테이너 재생성 중에는 연결 거부가 별개로 겹친다.

운영 절차:

1. `28P01`이면 바로 회전하지 말고 **TCP 도달성 → 서버 신원(`inet_server_addr`, `pg_postmaster_start_time`) → URL별 지문 비교** 순서로 본다.
2. 지문은 비밀번호를 출력하지 않고 **sha256 앞 12자와 길이**만 비교한다.
3. `DATABASE_URL`·`PGVECTOR_URL`·`PGVECTOR_URL_DOCKER`는 host·port·role·값을 **같게 유지**한다.
4. 서버 신원이 바뀌었으면(컨테이너 재생성) 시작·회복이 끝난 뒤 재시도한다.
5. 그래도 결정적으로 실패하면 §18.6대로 호스트 정본 값을 `getpass`로 받아 저장 전 SCRAM 검증한다.
6. 노출이 의심되면 호스트에서 회전하고 `.env`·`api-server`·`scheduler`를 함께 갱신한다.
