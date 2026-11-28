#Requires -Version 7.0
param(
    [Parameter(Mandatory)]
    [string] $Repository
)
$ErrorActionPreference = 'Stop'
$lines = @(Get-Content -LiteralPath (Join-Path $PSScriptRoot 'deps-resolved.sha256'))
$entries = [System.Collections.Generic.Dictionary[string, string]]::new(
    [StringComparer]::OrdinalIgnoreCase)
foreach ($line in $lines) {
    if ($line -cnotmatch '^([0-9a-f]{64})  ([A-Za-z0-9_+.-]+(?:/[A-Za-z0-9_+.-]+)+\.(?:jar|pom))$') {
        throw "Invalid dependency lock entry: $line"
    }
    $path = $Matches[2]
    $sha = $Matches[1]
    if ($path -match '(?:^|/)\.{1,2}(?:/|$)') { throw "Invalid artifact path: $path" }
    $entries.Add($path, $sha)
}
if ($entries.Count -eq 0) { throw 'The Maven artifact lock is empty.' }
$curlName = if ($IsWindows) { 'curl.exe' } else { 'curl' }
$curl = (Get-Command $curlName -CommandType Application -TotalCount 1).Source

$verified = @($entries.GetEnumerator() | ForEach-Object -Parallel {
    $ErrorActionPreference = 'Stop'
    $path = $_.Key
    $sha = $_.Value
    $destination = Join-Path $using:Repository $path
    $null = New-Item -ItemType Directory -Force -Path (Split-Path -Parent $destination)
    $arguments = @('--fail', '--silent', '--show-error', '--retry', '4', '--retry-all-errors',
        '--connect-timeout', '15', '--max-time', '60', '--output', $destination,
        "https://repo.maven.apache.org/maven2/$path")
    $errorLog = "$destination.download-error"
    & $using:curl @arguments 2> $errorLog
    if ($LASTEXITCODE -ne 0) {
        throw "Could not download $path (curl exit $LASTEXITCODE). $(Get-Content -Raw -LiteralPath $errorLog)"
    }
    Remove-Item -LiteralPath $errorLog
    if ((Get-FileHash -LiteralPath $destination -Algorithm SHA256).Hash -ne $sha) {
        throw "SHA-256 mismatch for $path"
    }
    $path
} -ThrottleLimit 6)

if ($verified.Count -ne $entries.Count) {
    throw "Verified $($verified.Count) of $($entries.Count) locked Maven artifacts."
}

Write-Host "Verified $($entries.Count) locked Maven artifacts."
