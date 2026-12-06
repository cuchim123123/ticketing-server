#Requires -Version 7.0
param(
    [Parameter(Mandatory)]
    [string] $Repository,
    [switch] $ColdCache
)
$ErrorActionPreference = 'Stop'
$lock = Join-Path $PSScriptRoot 'deps-resolved.sha256'
$lines = @(Get-Content -LiteralPath $lock)
$entries = [System.Collections.Generic.Dictionary[string, string]]::new(
    [StringComparer]::OrdinalIgnoreCase)
foreach ($line in $lines) {
    if ($line -cnotmatch '^([0-9a-f]{64})  ([A-Za-z0-9_+.-]+(?:/[A-Za-z0-9_+.-]+)+\.(?:jar|pom|exe))$') {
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
$cache = $null
if (-not $ColdCache) {
    $key = (Get-FileHash -LiteralPath $lock -Algorithm SHA256).Hash.ToLowerInvariant()
    $cache = Join-Path ([IO.Path]::GetTempPath()) "ticketing-maven-cache/$key"
}

$verified = @($entries.GetEnumerator() | ForEach-Object -Parallel {
    $ErrorActionPreference = 'Stop'
    $path = $_.Key
    $sha = $_.Value
    $destination = Join-Path $using:Repository $path
    $null = New-Item -ItemType Directory -Force -Path (Split-Path -Parent $destination)
    $cacheRoot = $using:cache
    $cached = if ($cacheRoot) { Join-Path $cacheRoot $path }
    if ($cached -and (Test-Path -LiteralPath $cached -PathType Leaf)) {
        Copy-Item -LiteralPath $cached -Destination $destination
        if ((Get-FileHash -LiteralPath $destination -Algorithm SHA256).Hash -eq $sha) {
            $path
            return
        }
    }
    $mirrors = @(
        "https://repo.maven.apache.org/maven2/$path",
        "https://maven-central.storage-download.googleapis.com/maven2/$path"
    )
    $errorLog = "$destination.download-error"
    $downloaded = $false
    foreach ($url in $mirrors) {
        $arguments = @('--fail', '--silent', '--show-error', '--retry', '6', '--retry-delay', '2',
            '--retry-max-time', '120', '--retry-all-errors', '--connect-timeout', '15', '--max-time', '60',
            '--output', $destination, $url)
        & $using:curl @arguments 2> $errorLog
        if ($LASTEXITCODE -eq 0) {
            $downloaded = $true
            break
        }
    }
    if (-not $downloaded) {
        throw "Could not download $path (curl exit $LASTEXITCODE). $(Get-Content -Raw -LiteralPath $errorLog)"
    }
    Remove-Item -LiteralPath $errorLog
    if ((Get-FileHash -LiteralPath $destination -Algorithm SHA256).Hash -ne $sha) {
        throw "SHA-256 mismatch for $path"
    }
    if ($cached) {
        $null = New-Item -ItemType Directory -Force -Path (Split-Path -Parent $cached)
        $temp = "$cached.$([guid]::NewGuid()).part"
        try {
            Copy-Item -LiteralPath $destination -Destination $temp
            [IO.File]::Move($temp, $cached, $true)
        } finally {
            if (Test-Path -LiteralPath $temp) { Remove-Item -LiteralPath $temp -Force }
        }
    }
    $path
} -ThrottleLimit 4)

if ($verified.Count -ne $entries.Count) {
    throw "Verified $($verified.Count) of $($entries.Count) locked Maven artifacts."
}

Write-Host "Verified $($entries.Count) locked Maven artifacts."
