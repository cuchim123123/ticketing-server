#Requires -Version 7.0
param([ValidateSet('All', 'V01', 'V02', 'V03', 'V04')][string] $Gate = 'All')
$ErrorActionPreference = 'Stop'
$service = Split-Path -Parent $PSScriptRoot
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin/java' } else { 'java' }
if ($IsWindows -and $env:JAVA_HOME) { $java += '.exe' }
$javaVersion = (Get-Content -Raw -LiteralPath (Join-Path $service '.java-version')).Trim()
$javaOutput = (& $java -XshowSettings:properties -version 2>&1 | Out-String)
if ($LASTEXITCODE -ne 0 -or
    $javaOutput -notmatch "(?m)^\s*java\.runtime\.version = $([regex]::Escape($javaVersion))(?:-LTS)?\s*$" -or
    $javaOutput -notmatch '(?m)^\s*java\.vendor = Eclipse Adoptium\s*$') {
    throw "Set JAVA_HOME to Eclipse Temurin JDK $javaVersion."
}
if (-not $IsWindows -and -not (Get-Command unzip -ErrorAction SilentlyContinue)) {
    throw 'Install unzip for Maven Wrapper ZIP checksum verification.'
}

$scratch = New-Item -ItemType Directory -Path (
    Join-Path ([IO.Path]::GetTempPath()) "ticketing-foundation-$([guid]::NewGuid())")
$mavenRepo = Join-Path $scratch.FullName 'maven'
$settings = Join-Path $PSScriptRoot 'maven-settings.xml'
$wrapper = if ($IsWindows) { '.\mvnw.cmd' } else { './mvnw' }
$mavenArgs = @('-B', '-ntp', '-o', '-s', $settings, '-gs', $settings, "-Dmaven.repo.local=$mavenRepo")

function Invoke-Maven {
    & $wrapper @mavenArgs @args
    if ($LASTEXITCODE -ne 0) { throw "Maven failed with exit $LASTEXITCODE." }
}

function Assert-TestReports([string[]] $Suites) {
    foreach ($suite in $Suites) {
        $reportFile = Join-Path 'target/surefire-reports' "TEST-ticketing.inventoryreservation.architecture.$suite.xml"
        [xml] $report = Get-Content -Raw -LiteralPath $reportFile
        $result = $report.testsuite
        if ([int] $result.tests -lt 1 -or [int] $result.skipped -ne 0 -or
            [int] $result.failures -ne 0 -or [int] $result.errors -ne 0) {
            throw "The required suite did not run cleanly: $suite"
        }
    }
}

function Get-BuildArtifactHash {
    $jars = @(Get-ChildItem -LiteralPath 'target' -Filter '*.jar' -File)
    if ($jars.Count -ne 1) { throw "Expected one JAR, found $($jars.Count)." }
    $archive = [IO.Compression.ZipFile]::OpenRead($jars[0].FullName)
    try {
        $payload = @($archive.Entries | Where-Object { -not $_.FullName.StartsWith('META-INF/') })
        if ($payload.Count -ne 0) { throw 'The tooling-only JAR contains runtime or fixture payload.' }
    } finally {
        $archive.Dispose()
    }
    (Get-FileHash -LiteralPath $jars[0].FullName).Hash
}

try {
    & "$PSScriptRoot/restore-dependencies.ps1" -Repository $mavenRepo
    Push-Location $service
    try {
        $fixtures = @('RuleFixtureTest', 'TransportFixtureTest')
        $allSuites = @('ArchitectureTest') + $fixtures
        switch ($Gate) {
            'V03' {
                Invoke-Maven clean test '-Dtest=ArchitectureTest'
                Assert-TestReports 'ArchitectureTest'
            }
            'V04' {
                Invoke-Maven clean test "-Dtest=$($fixtures -join ',')"
                Assert-TestReports $fixtures
            }
            default {
                Invoke-Maven clean verify
                Assert-TestReports $allSuites
                $first = Get-BuildArtifactHash
            }
        }
        if ($Gate -in @('All', 'V04')) {
            & "$PSScriptRoot/test-compiler.ps1" -Scratch $scratch.FullName -Repository $mavenRepo
            & "$PSScriptRoot/test-artifact-boundary.ps1" -Scratch $scratch.FullName -Repository $mavenRepo
        }
    } finally {
        Pop-Location
    }
    if ($Gate -in @('All', 'V01', 'V02')) {
        $isolated = New-Item -ItemType Directory -Path (Join-Path $scratch.FullName 'isolated service')
        Get-ChildItem -LiteralPath $service -Force | Where-Object Name -ne 'target' |
            Copy-Item -Destination $isolated.FullName -Recurse
        Push-Location $isolated.FullName
        try {
            Invoke-Maven clean verify
            Assert-TestReports $allSuites
            $second = Get-BuildArtifactHash
            if ($first -ne $second) { throw "JAR digest changed: $first and $second" }
            Write-Host "Independent offline builds produced SHA-256 $first."
        } finally {
            Pop-Location
        }
    }
    Write-Host "$Gate passed for $(Split-Path -Leaf $service)."
} finally {
    Remove-Item -LiteralPath $scratch.FullName -Recurse -Force
}
