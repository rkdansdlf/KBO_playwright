#Requires -Version 5.1
<#
.SYNOPSIS
    Deploy the KBO scheduler on the Windows host: pull, stamp provenance,
    restart the scheduled task, and verify the startup log line.

.DESCRIPTION
    Run from the repository root ON THE WINDOWS HOST, outside the nightly
    chain window (00:00-02:40 KST). Companion procedure:
    Docs/runbooks/DEPLOYMENT_PROVENANCE.md (operator checklist).

    Steps: git pull -> record HEAD sha -> write KBO_GIT_SHA and
    RECONCILIATION_MODE=observe into .env (and the User environment) ->
    restart the scheduled task -> check the "Build provenance" log line.

.PARAMETER TaskName
    Name of the Windows scheduled task that runs the scheduler.

.PARAMETER Branch
    Branch to pull. Default: release/phase1-5-production-readiness.

.PARAMETER ForceWindow
    Override the nightly-chain window guard. Only for an operator who has
    confirmed no job is running.

.EXAMPLE
    .\scripts\deployment\deploy_host.ps1 -TaskName "KBO Scheduler"
#>
param(
    [Parameter(Mandatory = $true)][string]$TaskName,
    [string]$Branch = 'release/phase1-5-production-readiness',
    [switch]$ForceWindow
)

$ErrorActionPreference = 'Stop'

if (-not (Test-Path '.git')) {
    throw "Run this from the repository root (no .git found in $PWD)."
}

$now = Get-Date
if (-not $ForceWindow -and (($now.Hour -lt 2) -or ($now.Hour -eq 2 -and $now.Minute -lt 40))) {
    throw "Nightly chain window (00:00-02:40 KST): scheduler restart is refused. Use -ForceWindow only after confirming no job is running."
}

Write-Host "== Pulling $Branch =="
git fetch origin
git pull origin $Branch
if ($LASTEXITCODE -ne 0) { throw "git pull failed ($LASTEXITCODE)" }
$sha = (git rev-parse HEAD).Trim()
Write-Host "Deploying revision: $sha"

Write-Host "== Stamping provenance + OBSERVE mode into .env =="
$envPath = Join-Path (Get-Location) '.env'
if (-not (Test-Path $envPath)) { throw ".env not found at $envPath" }
$content = [System.IO.File]::ReadAllText($envPath)
foreach ($pair in @(
    @{ Key = 'KBO_GIT_SHA'; Value = $sha },
    @{ Key = 'RECONCILIATION_MODE'; Value = 'observe' }
)) {
    $pattern = "(?m)^$([regex]::Escape($pair.Key))=.*$"
    $line = "$($pair.Key)=$($pair.Value)"
    if ($content -match $pattern) {
        $content = $content -replace $pattern, $line
    } else {
        if ($content -and -not $content.EndsWith("`n")) { $content += "`n" }
        $content += "$line`n"
    }
    [Environment]::SetEnvironmentVariable($pair.Key, $pair.Value, 'User')
}
$utf8NoBom = New-Object System.Text.UTF8Encoding $false
[System.IO.File]::WriteAllText($envPath, $content, $utf8NoBom)

Write-Host "== Restarting scheduled task: $TaskName =="
Stop-ScheduledTask -TaskName $TaskName
Start-Sleep -Seconds 2
$leftovers = Get-CimInstance Win32_Process -Filter "Name = 'python.exe'" |
    Where-Object { $_.CommandLine -like '*scheduler.py*' }
if ($leftovers) {
    foreach ($proc in $leftovers) {
        Write-Host "Stopping leftover scheduler process PID $($proc.ProcessId)"
        Stop-Process -Id $proc.ProcessId -Force
    }
    Start-Sleep -Seconds 1
}
Start-ScheduledTask -TaskName $TaskName
Start-Sleep -Seconds 10

Write-Host "== Verifying startup provenance line =="
$logPath = Join-Path (Get-Location) 'logs\scheduler.log'
if (Test-Path $logPath) {
    $hits = Get-Content $logPath -Tail 80 | Select-String 'Build provenance'
    if ($hits) {
        $hits | ForEach-Object { Write-Host $_.Line }
        if (($hits.Line | Select-Object -Last 1) -like "*git_sha=$sha*") {
            Write-Host "OK: scheduler reports the deployed revision."
        } else {
            Write-Host "WARNING: last provenance line does not name $sha -- check the log."
        }
    } else {
        Write-Host "WARNING: no 'Build provenance' line in the last 80 log lines yet; wait and re-check."
    }
} else {
    Write-Host "WARNING: $logPath not found; check the task's log location (runbook section 7)."
}

Write-Host "Done. OBSERVE decisions are logged at the next 07:05 tick; no job executes in observe mode."
