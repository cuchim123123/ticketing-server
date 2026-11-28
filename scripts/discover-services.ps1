#Requires -Version 7.0
$ErrorActionPreference = 'Stop'
$repository = Split-Path -Parent $PSScriptRoot
$services = @(Get-ChildItem -LiteralPath (Join-Path $repository 'services') -Directory -Force |
    Sort-Object Name)

if ($services.Count -eq 0) {
    throw 'No independently buildable services were found.'
}
foreach ($service in $services) {
    if ($service.Name -cnotmatch '^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$' -or $service.LinkType) {
        throw "Invalid or linked service directory: $($service.Name)"
    }
    foreach ($file in 'pom.xml', 'mvnw', 'mvnw.cmd', '.java-version', 'build-support/verify.ps1') {
        if (-not (Test-Path -LiteralPath (Join-Path $service.FullName $file) -PathType Leaf)) {
            throw "$($service.Name) is missing $file."
        }
    }
    "services/$($service.Name)"
}
