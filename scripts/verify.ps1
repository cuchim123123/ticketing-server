#Requires -Version 7.0
param(
    [ValidateSet('All', 'V01', 'V02', 'V03', 'V04', 'V05', 'V06', 'V07', 'V08', 'V09')]
    [string] $Gate = 'All',
    [string] $Service,
    [switch] $ColdCache
)
$ErrorActionPreference = 'Stop'
$repository = Split-Path -Parent $PSScriptRoot
$paths = @(& "$PSScriptRoot/discover-services.ps1")
if ($Service) {
    if ($Service -cnotin $paths) { throw "Unknown service: $Service" }
    $paths = @($Service)
}

if ($Gate -in @('All', 'V01', 'V02', 'V03', 'V04', 'V07', 'V08', 'V09')) {
    foreach ($path in $paths) {
        $global:LASTEXITCODE = 0
        & (Join-Path $repository "$path/build-support/verify.ps1") -Gate $Gate -ColdCache:$ColdCache
        if ($LASTEXITCODE -ne 0) {
            throw "Verification gate $Gate failed for $path with exit code $LASTEXITCODE."
        }
    }
}

if (-not $Service -and $Gate -in @('V05', 'V06')) {
    $infraRunner = Join-Path $repository 'tests/ops/verify-infra.ps1'
    if (-not (Test-Path -LiteralPath $infraRunner -PathType Leaf)) {
        throw "Infrastructure verification runner is missing: $infraRunner"
    }
    $global:LASTEXITCODE = 0
    & $infraRunner -Gate $Gate
    if ($LASTEXITCODE -ne 0) {
        throw "Infrastructure gate $Gate failed with exit code $LASTEXITCODE."
    }
}

exit 0
