#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Project,
    [Parameter(Mandatory)][string] $ComposeFile
)
$ErrorActionPreference = 'Stop'

# Positive: each runtime role connects to its own DB and runs SELECT 1
$okA = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-probe-a-pass postgres psql -U probe_a_app -d probe_a_db -tAc 'SELECT 1') -join ''
if ($LASTEXITCODE -ne 0 -or $okA.Trim() -ne '1') { throw "probe_a_app failed on probe_a_db: $okA" }
$okB = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-probe-b-pass postgres psql -U probe_b_app -d probe_b_db -tAc 'SELECT 1') -join ''
if ($LASTEXITCODE -ne 0 -or $okB.Trim() -ne '1') { throw "probe_b_app failed on probe_b_db: $okB" }

# Negative: cross-DB connection must fail for authorization reasons
$cross = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-probe-a-pass postgres psql -U probe_a_app -d probe_b_db -tAc 'SELECT 1' 2>&1) -join ''
if ($LASTEXITCODE -eq 0 -or $cross -notmatch 'permission denied') {
    throw "Cross-database isolation failed (probe_a_app -> probe_b_db): $cross"
}

# Negative: runtime role must not be able to create databases or roles
$elevated = (& docker compose -p $Project -f $ComposeFile exec -T -e PGPASSWORD=local-probe-a-pass postgres psql -U probe_a_app -d probe_a_db -tAc 'CREATE ROLE rogue_role' 2>&1) -join ''
if ($LASTEXITCODE -eq 0 -or $elevated -notmatch 'permission denied') {
    throw "Privilege isolation failed (CREATE ROLE succeeded): $elevated"
}

Write-Host 'PostgreSQL probe passed: per-DB ownership, cross-DB denial, and non-superuser isolation verified.'
exit 0
