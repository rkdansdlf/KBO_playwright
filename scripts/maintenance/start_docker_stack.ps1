# KBO Docker stack auto-start after logon / reboot.
#
# `restart: always` only revives containers while the Docker engine stays alive.
# The 2026-11-22/25 incidents killed the engine/host, so nothing came back.
# This script is launched from the user Startup folder 2 minutes after logon.
# It is idempotent: `docker compose up -d` is safe to run repeatedly.
param(
    [int]$DelaySeconds = 120
)

$ErrorActionPreference = 'Stop'
Start-Sleep -Seconds $DelaySeconds

$root = 'E:\Server\KBO_playwright'
Set-Location $root

# dev.yml healthcheck targets bega_prod; make the container database match.
$env:POSTGRES_DB = 'bega_prod'

# rag-vectors is intentionally excluded: its external volume kbo_pgvector is
# absent on this host and PGVECTOR_URL points at kbo_postgres anyway.
$services = @(
    'postgres', 'browserless', 'scheduler', 'api-server',
    'prometheus', 'alertmanager', 'grafana'
)

$log = Join-Path $root 'logs\compose_boot.log'
$marker = Join-Path $root 'data\last_runs\compose_boot.json'

& docker compose `
    -f docker-compose.dev.yml `
    -f docker-compose.local.yml `
    --profile local-db `
    up -d @services *> $log

$code = $LASTEXITCODE
[pscustomobject]@{
    ts   = (Get-Date -Format o)
    exit = $code
    ok   = ($code -eq 0)
} | ConvertTo-Json | Set-Content -Path $marker -Encoding UTF8

exit $code
