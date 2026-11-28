#Requires -Version 7.0
param(
    [ValidateSet('All', 'V01', 'V02', 'V03', 'V04')]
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
foreach ($path in $paths) {
    & (Join-Path $repository "$path/build-support/verify.ps1") -Gate $Gate -ColdCache:$ColdCache
}
