# Read-only diagnostic snapshot of the Windows/WSL2/Docker host.
# Used when the KBO stack becomes unresponsive; see
# Docs/runbooks/DOCKER_HOST_STABILITY.md (Phase 5).
# It never reads .env, credentials, wallet files, or notification URLs.
param(
    [string]$OutDir = 'E:\Server\KBO_playwright\data\diagnostics'
)

$ErrorActionPreference = 'Continue'
New-Item -ItemType Directory -Path $OutDir -Force | Out-Null
$stamp = Get-Date -Format 'yyyyMMddTHHmmss'
$out = Join-Path $OutDir "docker_host_$stamp.txt"
$lines = [System.Collections.Generic.List[string]]::new()

function Add-Line([string]$Text) { $script:lines.Add($Text) }

Add-Line "CAPTURED=$([DateTime]::Now.ToString('o'))"
Add-Line "HOST=$env:COMPUTERNAME"
Add-Line '--- MEMORY ---'
try {
    $os = Get-CimInstance Win32_OperatingSystem
    Add-Line "total_kb=$($os.TotalVisibleMemorySize) free_kb=$($os.FreePhysicalMemory)"
} catch { Add-Line "memory query failed: $($_.Exception.GetType().Name)" }
try {
    Add-Line "available_mb=$((Get-Counter '\Memory\Available MBytes').CounterSamples[0].CookedValue)"
} catch { Add-Line 'available_mb unavailable' }
try {
    Get-Process vmmemWSL -ErrorAction Stop | ForEach-Object {
        Add-Line "vmmemWSL pid=$($_.Id) working_set_mb=$([math]::Round($_.WorkingSet64 / 1MB, 1))"
    }
} catch { Add-Line 'vmmemWSL not running' }

Add-Line '--- HOST SHUTDOWN EVENTS (Kernel-Power 41 / EventLog 6008 / BugCheck 1001) ---'
try {
    Get-WinEvent -FilterHashtable @{ LogName = 'System'; Id = 41, 6008, 1001 } -MaxEvents 8 |
        ForEach-Object {
            $pb = ($_.Properties | Where-Object { $_.Value -is [long] -and $_.Value -gt 116444736000000000 } | Select-Object -First 1).Value
            $pbText = if ($pb) { [DateTime]::FromFileTimeUtc($pb).AddHours(9).ToString('o') } else { '-' }
            Add-Line "$($_.TimeCreated.ToString('o')) id=$($_.Id) provider=$($_.ProviderName) powerbutton_kst=$pbText"
        }
} catch { Add-Line "event log query failed: $($_.Exception.GetType().Name)" }

Add-Line '--- DOCKER ---'
try {
    Add-Line "engine=$(docker version --format '{{.Server.Version}}' 2>&1)"
    docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}' 2>&1 | ForEach-Object { Add-Line $_ }
} catch { Add-Line "docker query failed: $($_.Exception.GetType().Name)" }

Add-Line '--- DOCKER MONITOR API TIMEOUTS (per rotated log) ---'
try {
    Get-ChildItem "$env:LOCALAPPDATA\Docker\log\host" -File -Filter 'monitor.log*' |
        ForEach-Object {
            $count = (Select-String -Path $_.FullName -Pattern 'context deadline exceeded|Internal Server Error' -CaseSensitive:$false).Count
            Add-Line "$($_.Name) timeouts=$count"
        }
} catch { Add-Line "monitor log scan failed: $($_.Exception.GetType().Name)" }

Add-Line '--- CRAWLER MEMORY EXHAUSTION SIGNALS ---'
try {
    $p = 'E:\Server\KBO_playwright\logs\crawl_failures.log'
    if (Test-Path $p) {
        $hits = Select-String -Path $p -Pattern 'Cannot allocate memory|MemoryError|OOM' -CaseSensitive:$false
        Add-Line "count=$($hits.Count)"
        $hits | Select-Object -Last 5 | ForEach-Object { Add-Line $_.Line }
    }
} catch { Add-Line "crawl log scan failed: $($_.Exception.GetType().Name)" }

Add-Line '--- LOCKS ---'
try {
    Get-ChildItem 'E:\Server\KBO_playwright\data\locks' -File -ErrorAction Stop |
        ForEach-Object { Add-Line "$($_.Name) size=$($_.Length) modified=$($_.LastWriteTime.ToString('o'))" }
} catch { Add-Line 'locks directory unavailable' }

$lines | Set-Content -Path $out -Encoding UTF8
Write-Output "DIAGNOSTICS=$out"
