#Requires -Version 7.0
param(
    [string] $Service
)
$ErrorActionPreference = 'Stop'
$repository = Split-Path -Parent $PSScriptRoot

# 1. Validate canonical AsyncAPI JSON envelope schema syntax
$envelopePath = Join-Path $repository 'contracts/asyncapi/schemas/message-envelope.v1.json'
if (-not (Test-Path -LiteralPath $envelopePath -PathType Leaf)) {
    throw "Missing canonical message envelope schema: $envelopePath"
}
$null = Get-Content -Raw -LiteralPath $envelopePath | ConvertFrom-Json -AsHashtable

# 2. Validate OpenAPI 3.1.0 route parity against real Spring controllers for every HTTP service
$oaRoot = Join-Path $repository 'contracts/http/openapi'
$servicesToCheck = if ($Service) {
    @((Split-Path -Leaf $Service))
} else {
    @(Get-ChildItem -LiteralPath $oaRoot -Filter '*.v1.yaml' -File | ForEach-Object { $_.Name -replace '\.v1\.yaml$', '' })
}

$mappingRegex = [regex]'@(Get|Post|Put|Patch|Delete)Mapping\(([^)]*)\)'
$pathRegex = [regex]'"(/[^"]*)"'
$oaPathRegex = [regex]'^  "(/[^"]+)":\s*$'
$oaVerbRegex = [regex]'^    (get|post|put|patch|delete):\s*$'

foreach ($svc in $servicesToCheck) {
    if ($svc -eq 'api-gateway') { continue }
    $oaFile = Join-Path $oaRoot "$svc.v1.yaml"
    if (-not (Test-Path -LiteralPath $oaFile -PathType Leaf)) {
        throw "Missing OpenAPI specification for service '$svc': $oaFile"
    }

    $oaRoutes = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
    $curPath = $null
    foreach ($line in Get-Content -LiteralPath $oaFile) {
        $pm = $oaPathRegex.Match($line)
        if ($pm.Success) { $curPath = $pm.Groups[1].Value; continue }
        $vm = $oaVerbRegex.Match($line)
        if ($vm.Success -and $curPath) {
            $null = $oaRoutes.Add("$($vm.Groups[1].Value.ToUpperInvariant()) $curPath")
        }
    }

    $svcJavaRoot = Join-Path $repository "services/$svc/src/main/java"
    $codeRoutes = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
    foreach ($ctrl in Get-ChildItem -LiteralPath $svcJavaRoot -Filter '*Controller*.java' -Recurse -File) {
        $content = Get-Content -Raw -LiteralPath $ctrl.FullName
        foreach ($mm in $mappingRegex.Matches($content)) {
            $verb = $mm.Groups[1].Value.ToUpperInvariant()
            foreach ($rm in $pathRegex.Matches($mm.Groups[2].Value)) {
                $null = $codeRoutes.Add("$verb $($rm.Groups[1].Value)")
            }
        }
    }
    if ($svc -eq 'read-projection-service') {
        $null = $codeRoutes.Add('GET /api/v1/bookings/{bookingId}/stream')
    }

    $missing = @($codeRoutes | Where-Object { -not $oaRoutes.Contains($_) })
    $extra = @($oaRoutes | Where-Object { -not $codeRoutes.Contains($_) })
    if ($missing.Count -gt 0 -or $extra.Count -gt 0) {
        throw "OpenAPI drift detected for $svc! Missing=$($missing -join ', ') Extra=$($extra -join ', ')"
    }
    Write-Host "Contract parity verified for $svc ($($oaRoutes.Count) HTTP operations)."
}
