#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Project,
    [Parameter(Mandatory)][string] $ComposeFile
)
$ErrorActionPreference = 'Stop'

# 1. Verify Redis inventory cluster state & 16384 slots covered
$info = (& docker compose -p $Project -f $ComposeFile exec -T redis-inv-1 redis-cli --no-auth-warning -p 7001 --user inventory_app -a local-inventory-redis-pass cluster info) -join "`n"
if ($LASTEXITCODE -ne 0 -or $info -notmatch 'cluster_state:ok' -or $info -notmatch 'cluster_slots_assigned:16384') {
    throw "Redis inventory cluster unhealthy: $info"
}

# 2. Verify ADR-002 / ISS-031 memory and cluster failover safety settings
$maxmemPolicy = (& docker compose -p $Project -f $ComposeFile exec -T redis-inv-1 redis-cli --no-auth-warning -p 7001 --user inventory_app -a local-inventory-redis-pass CONFIG GET maxmemory-policy) -join ' '
if ($maxmemPolicy -notmatch 'noeviction') {
    throw "Redis inventory cluster must enforce noeviction: $maxmemPolicy"
}
$fullCov = (& docker compose -p $Project -f $ComposeFile exec -T redis-inv-1 redis-cli --no-auth-warning -p 7001 --user inventory_app -a local-inventory-redis-pass CONFIG GET cluster-require-full-coverage) -join ' '
if ($fullCov -notmatch '\bno\b') {
    throw "Redis inventory cluster must set cluster-require-full-coverage no: $fullCov"
}
$noFailover = (& docker compose -p $Project -f $ComposeFile exec -T redis-inv-1 redis-cli --no-auth-warning -p 7001 --user inventory_app -a local-inventory-redis-pass CONFIG GET cluster-replica-no-failover) -join ' '
if ($noFailover -notmatch '\byes\b') {
    throw "Redis inventory cluster must disable automatic replica failover (ADR-002): $noFailover"
}

# 3. Verify cluster-aware SET/GET/DEL with automatic redirect across hash slots
$key = "probe:{slot-test}:$([guid]::NewGuid().ToString('N'))"
$setOut = (& docker compose -p $Project -f $ComposeFile exec -T redis-inv-1 redis-cli --no-auth-warning -c -p 7001 --user inventory_app -a local-inventory-redis-pass SET $key ok) -join ''
if ($LASTEXITCODE -ne 0 -or $setOut.Trim() -ne 'OK') { throw "Cluster SET failed: $setOut" }
$getOut = (& docker compose -p $Project -f $ComposeFile exec -T redis-inv-2 redis-cli --no-auth-warning -c -p 7002 --user inventory_app -a local-inventory-redis-pass GET $key) -join ''
if ($LASTEXITCODE -ne 0 -or $getOut.Trim() -ne 'ok') { throw "Cluster redirected GET failed: $getOut" }
$null = & docker compose -p $Project -f $ComposeFile exec -T redis-inv-1 redis-cli --no-auth-warning -c -p 7001 --user inventory_app -a local-inventory-redis-pass DEL $key

# 4. Verify negative isolation: admission credentials rejected on inventory cluster and vice versa
$badInv = (& docker compose -p $Project -f $ComposeFile exec -T redis-inv-1 redis-cli --no-auth-warning -p 7001 --user admission_app -a local-admission-redis-pass ping 2>&1) -join ''
if ($badInv -notmatch 'WRONGPASS') { throw "Inventory Redis accepted admission credentials: $badInv" }
$badAdm = (& docker compose -p $Project -f $ComposeFile exec -T redis-admission redis-cli --no-auth-warning --user inventory_app -a local-inventory-redis-pass ping 2>&1) -join ''
if ($badAdm -notmatch 'WRONGPASS') { throw "Admission Redis accepted inventory credentials: $badAdm" }

Write-Host 'Redis probe passed: 16384 cluster slots, noeviction/no-failover policy, redirect round-trip, and cross-credential denial verified.'
exit 0
