#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Project,
    [Parameter(Mandatory)][string] $ComposeFile
)
$ErrorActionPreference = 'Stop'

# 1. Positive: each probe runtime role connects to its own DB and runs SELECT 1
$okA = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-probe-a-pass postgres psql -U probe_a_app -d probe_a_db -tAc 'SELECT 1') -join ''
if ($LASTEXITCODE -ne 0 -or $okA.Trim() -ne '1') { throw "probe_a_app failed on probe_a_db: $okA" }
$okB = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-probe-b-pass postgres psql -U probe_b_app -d probe_b_db -tAc 'SELECT 1') -join ''
if ($LASTEXITCODE -ne 0 -or $okB.Trim() -ne '1') { throw "probe_b_app failed on probe_b_db: $okB" }

# 2. Negative: cross-DB connection must fail for authorization reasons
$cross = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-probe-a-pass postgres psql -U probe_a_app -d probe_b_db -tAc 'SELECT 1' 2>&1) -join ''
if ($LASTEXITCODE -eq 0 -or $cross -notmatch 'permission denied') {
    throw "Cross-database isolation failed (probe_a_app -> probe_b_db): $cross"
}

# 3. Negative: runtime role must not be able to create databases or roles
$elevated = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-probe-a-pass postgres psql -U probe_a_app -d probe_a_db -tAc 'CREATE ROLE rogue_role' 2>&1) -join ''
if ($LASTEXITCODE -eq 0 -or $elevated -notmatch 'permission denied') {
    throw "Privilege isolation failed (CREATE ROLE succeeded): $elevated"
}

# 4. Verify logical WAL level (Debezium CDC), btree_gist in catalog_db, and all 7 service roles + debezium_cdc
$walLevel = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-admin-pass-only postgres psql -U ticketing_admin -d postgres -tAc 'SHOW wal_level') -join ''
if ($LASTEXITCODE -ne 0 -or $walLevel.Trim() -ne 'logical') {
    throw "PostgreSQL wal_level must be logical for Debezium CDC, got: $walLevel"
}
$gist = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-catalog-pass postgres psql -U catalog_app -d catalog_db -tAc "SELECT extname FROM pg_extension WHERE extname = 'btree_gist'") -join ''
if ($LASTEXITCODE -ne 0 -or $gist.Trim() -ne 'btree_gist') {
    throw "btree_gist extension missing in catalog_db: $gist"
}
$roleCheck = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-admin-pass-only postgres psql -U ticketing_admin -d postgres -tAc "SELECT count(*) FROM pg_roles WHERE rolname IN ('identity_app','catalog_app','campaign_app','admission_app','booking_app','payment_app','ticketing_app','debezium_cdc')") -join ''
if ($LASTEXITCODE -ne 0 -or $roleCheck.Trim() -ne '8') {
    throw "Expected all 7 service roles + debezium_cdc (8), found: $roleCheck"
}

Write-Host 'PostgreSQL probe passed: per-DB ownership, cross-DB denial, non-superuser isolation, logical WAL, btree_gist, and 8 roles verified.'
exit 0
