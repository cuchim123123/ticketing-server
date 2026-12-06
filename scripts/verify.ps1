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

# Verify OpenAPI route parity, canonical JSON envelope schema, and Protobuf parity
if ($Gate -in @('All', 'V03', 'V04', 'V09')) {
    $contractVerifier = Join-Path $PSScriptRoot 'verify-contracts.ps1'
    if (Test-Path -LiteralPath $contractVerifier -PathType Leaf) {
        foreach ($path in $paths) {
            $global:LASTEXITCODE = 0
            & $contractVerifier -Service $path
            if ($LASTEXITCODE -ne 0) {
                throw "Contract verification failed for $path with exit code $LASTEXITCODE."
            }
        }
    }
    $canonicalRoot = Join-Path $repository 'contracts/grpc/proto'
    foreach ($path in $paths) {
        $svcProtoRoot = Join-Path $repository "$path/src/main/protobuf"
        if (-not (Test-Path -LiteralPath $svcProtoRoot -PathType Container)) { continue }
        foreach ($protoFile in Get-ChildItem -LiteralPath $svcProtoRoot -Filter '*.proto' -Recurse -File) {
            $rel = [IO.Path]::GetRelativePath($svcProtoRoot, $protoFile.FullName)
            $canonicalFile = Join-Path $canonicalRoot $rel
            if (-not (Test-Path -LiteralPath $canonicalFile -PathType Leaf)) {
                throw "Proto drift detected: $path/src/main/protobuf/$rel has no canonical counterpart in contracts/grpc/proto/."
            }
            $svcHash = (Get-FileHash -LiteralPath $protoFile.FullName -Algorithm SHA256).Hash
            $canHash = (Get-FileHash -LiteralPath $canonicalFile -Algorithm SHA256).Hash
            if ($svcHash -ne $canHash) {
                throw "Proto drift detected: $path/src/main/protobuf/$rel differs from contracts/grpc/proto/$rel."
            }
        }
    }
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

if (-not $Service -and $Gate -in @('All', 'V05', 'V06')) {
    $infraRunner = Join-Path $repository 'tests/ops/verify-infra.ps1'
    if (-not (Test-Path -LiteralPath $infraRunner -PathType Leaf)) {
        throw "Infrastructure verification runner is missing: $infraRunner"
    }
    $infraGate = if ($Gate -eq 'All') { 'V05' } else { $Gate }
    $global:LASTEXITCODE = 0
    & $infraRunner -Gate $infraGate
    if ($LASTEXITCODE -ne 0) {
        throw "Infrastructure gate $infraGate failed with exit code $LASTEXITCODE."
    }
}

exit 0
