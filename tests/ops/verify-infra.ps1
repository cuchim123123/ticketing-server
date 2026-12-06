#Requires -Version 7.0
param(
    [ValidateSet('V05', 'V06')][string] $Gate = 'V05'
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$composeFile = Join-Path $repo 'infra/local/compose.yaml'

# V05: Static Compose validation and safety checks across all 7 profiles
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
foreach ($requiredProfile in @('inventory', 'admission', 'postgres', 'aws-local', 'streaming', 'projection', 'observability')) {
    if ($configText -notmatch "(?m)^\s*-\s+$requiredProfile\s*$") {
        throw "V05 failed: expected Compose profile '$requiredProfile' not present in resolved config."
    }
}
Write-Host 'V05 passed: Compose config valid across all 7 profiles, pinned images, loopback-only host bindings.'

if ($Gate -eq 'V05') { exit 0 }

# V06: Disposable live protocol, configuration, and isolation probes
$project = "ticketing-probe-$([guid]::NewGuid().ToString('N').Substring(0, 8))"
$env:COMPOSE_PROJECT_NAME = $project
$env:POSTGRES_PORT = '15432'
$env:ADMISSION_REDIS_PORT = '16389'
$env:DYNAMODB_PORT = '18000'
$env:LOCALSTACK_PORT = '14566'
$env:REDIS_INV_1_PORT = '17001'
$env:REDIS_INV_2_PORT = '17002'
$env:REDIS_INV_3_PORT = '17003'
$env:REDIS_INV_4_PORT = '17004'
$env:REDIS_INV_5_PORT = '17005'
$env:REDIS_INV_6_PORT = '17006'

try {
    & docker compose -p $project -f $composeFile --profile inventory --profile admission --profile postgres --profile aws-local up -d
    if ($LASTEXITCODE -ne 0) { throw "V06 compose up failed (exit $LASTEXITCODE)." }

    foreach ($job in @('redis-inv-bootstrap', 'aws-local-bootstrap')) {
        $deadline = [DateTime]::UtcNow.AddSeconds(180)
        while ($true) {
            $state = (& docker compose -p $project -f $composeFile ps -a --format '{{.State}}|{{.ExitCode}}' $job 2>&1) -join ''
            if ($state -match 'exited\|0') { break }
            if ($state -match 'exited\|[1-9]') {
                $logs = (& docker compose -p $project -f $composeFile logs $job 2>&1) -join "`n"
                throw "Bootstrap container $job failed: $state`n$logs"
            }
            if ([DateTime]::UtcNow -gt $deadline) { throw "Timed out waiting for bootstrap container $job ($state)" }
            Start-Sleep -Seconds 2
        }
    }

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
