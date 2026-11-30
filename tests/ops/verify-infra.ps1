#Requires -Version 7.0
param(
    [ValidateSet('V05', 'V06')][string] $Gate = 'V05'
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$composeFile = Join-Path $repo 'infra/local/compose.yaml'

# V05: Static Compose validation and safety checks
$configOutput = & docker compose -f $composeFile --profile '*' config 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "V05 docker compose config failed: $($configOutput -join [Environment]::NewLine)"
}
$configText = $configOutput -join [Environment]::NewLine
if ($configText -match 'host_ip:\s*0\.0\.0\.0') {
    throw 'V05 failed: Compose exposes a non-loopback host binding (0.0.0.0).'
}
if ($configText -match ':latest\b') {
    throw 'V05 failed: Compose references an unpinned :latest image tag.'
}
Write-Host 'V05 passed: Compose config valid, pinned images, loopback-only host bindings.'

if ($Gate -eq 'V05') { exit 0 }

# V06: Disposable live protocol and isolation probes
$project = "ticketing-probe-$([guid]::NewGuid().ToString('N').Substring(0, 8))"
$env:COMPOSE_PROJECT_NAME = $project
$env:POSTGRES_PORT = '15432'
$env:ADMISSION_REDIS_PORT = '16389'
$env:DYNAMODB_PORT = '18000'
$env:LOCALSTACK_PORT = '14566'

try {
    & docker compose -p $project -f $composeFile --profile inventory --profile admission --profile postgres --profile aws-local up -d --wait
    if ($LASTEXITCODE -ne 0) { throw "V06 compose up failed (exit $LASTEXITCODE)." }

    & (Join-Path $PSScriptRoot 'probe-redis.ps1') -Project $project -ComposeFile $composeFile
    if ($LASTEXITCODE -ne 0) { throw 'V06 Redis probe failed.' }

    & (Join-Path $PSScriptRoot 'probe-postgres.ps1') -Project $project -ComposeFile $composeFile
    if ($LASTEXITCODE -ne 0) { throw 'V06 PostgreSQL probe failed.' }

    & (Join-Path $PSScriptRoot 'probe-aws.ps1') -Project $project -ComposeFile $composeFile
    if ($LASTEXITCODE -ne 0) { throw 'V06 AWS local emulator probe failed.' }

    Write-Host "V06 passed for disposable project $project."
} finally {
    & docker compose -p $project -f $composeFile --profile '*' down -v --remove-orphans 2>&1 | Out-Null
}
exit 0
