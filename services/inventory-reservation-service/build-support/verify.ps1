#Requires -Version 7.0
param(
    [ValidateSet('All', 'V01', 'V02', 'V03', 'V04', 'V07', 'V08', 'V09')][string] $Gate = 'All',
    [switch] $ColdCache
)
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

[xml] $servicePom = Get-Content -Raw -LiteralPath (Join-Path $service 'pom.xml')
$basePackage = $servicePom.project.properties.'architecture.basePackage'.Trim()
$groupId = $servicePom.project.groupId.Trim()
$artifactId = $servicePom.project.artifactId.Trim()

$scratch = New-Item -ItemType Directory -Path (
    Join-Path ([IO.Path]::GetTempPath()) "ticketing-foundation-$([guid]::NewGuid())")
$mavenRepo = Join-Path $scratch.FullName 'maven'
$wrapper = if ($IsWindows) { '.\mvnw.cmd' } else { './mvnw' }
. (Join-Path $PSScriptRoot 'foundation-archive.ps1')

function Invoke-Maven {
    $settings = (Resolve-Path -LiteralPath 'build-support/maven-settings.xml').Path
    $mavenArgs = @('-B', '-ntp', '-o', '-s', $settings, '-gs', $settings, "-Dmaven.repo.local=$mavenRepo")
    & $wrapper @mavenArgs @args
    if ($LASTEXITCODE -ne 0) { throw "Maven failed with exit $LASTEXITCODE." }
}

function Assert-Reports([string] $Directory, [string[]] $Suites) {
    foreach ($suite in $Suites) {
        $reportFile = Join-Path $Directory "TEST-$suite.xml"
        [xml] $report = Get-Content -Raw -LiteralPath $reportFile
        $result = $report.testsuite
        if ([int] $result.tests -lt 1 -or [int] $result.skipped -ne 0 -or
            [int] $result.failures -ne 0 -or [int] $result.errors -ne 0) {
            throw "The required suite did not run cleanly: $suite"
        }
    }
}

function Get-BuildArtifactHash {
    $jars = @(Get-ChildItem -LiteralPath 'target' -Filter '*.jar' -File | Where-Object Name -notlike '*.original')
    if ($jars.Count -ne 1) { throw "Expected one JAR, found $($jars.Count)." }
    Assert-FoundationArchive $jars[0].FullName $groupId $artifactId $basePackage
    (Get-FileHash -LiteralPath $jars[0].FullName).Hash
}

try {
    & "$PSScriptRoot/restore-dependencies.ps1" -Repository $mavenRepo -ColdCache:$ColdCache
    Push-Location $service
    try {
        $archPrefix = "$basePackage.architecture"
        $fixtures = @('NamingFixtureTest', 'RuleFixtureTest', 'TransportFixtureTest')
        $fixtureFqns = $fixtures | ForEach-Object { "$archPrefix.$_" }
        $allSurefire = @("$archPrefix.ArchitectureTest") + $fixtureFqns
        $opsFailsafe = @("$basePackage.operations.LifecycleIT", "$basePackage.operations.ObservabilityIT")
        switch ($Gate) {
            'V03' {
                Invoke-Maven clean test '-Dtest=ArchitectureTest'
                Assert-Reports 'target/surefire-reports' @("$archPrefix.ArchitectureTest")
            }
            'V04' {
                Invoke-Maven clean test "-Dtest=$($fixtures -join ',')"
                Assert-Reports 'target/surefire-reports' $fixtureFqns
            }
            'V07' {
                Invoke-Maven clean verify '-Dit.test=LifecycleIT' '-Dtest=ConfigurationTest'
                Assert-Reports 'target/surefire-reports' @("$basePackage.operations.ConfigurationTest")
                Assert-Reports 'target/failsafe-reports' @("$basePackage.operations.LifecycleIT")
            }
            'V08' {
                Invoke-Maven clean verify '-Dit.test=ObservabilityIT' '-Dtest=ConfigurationTest'
                Assert-Reports 'target/surefire-reports' @("$basePackage.operations.ConfigurationTest")
                Assert-Reports 'target/failsafe-reports' @("$basePackage.operations.ObservabilityIT")
            }
            default {
                Invoke-Maven clean verify
                Assert-Reports 'target/surefire-reports' ($allSurefire + @("$basePackage.operations.ConfigurationTest"))
                Assert-Reports 'target/failsafe-reports' $opsFailsafe
                $first = Get-BuildArtifactHash
                $jar = (Get-ChildItem -LiteralPath 'target' -Filter '*.jar' -File | Where-Object Name -notlike '*.original').FullName
                & "$PSScriptRoot/test-archive.ps1" -Scratch $scratch.FullName -Jar $jar -GroupId $groupId -ArtifactId $artifactId -BasePackage $basePackage
            }
        }
    } finally {
        Pop-Location
    }
    if ($Gate -in @('All', 'V01', 'V02', 'V09')) {
        $isolated = New-Item -ItemType Directory -Path (Join-Path $scratch.FullName 'isolated service')
        Get-ChildItem -LiteralPath $service -Force | Where-Object Name -ne 'target' |
            Copy-Item -Destination $isolated.FullName -Recurse
        Push-Location $isolated.FullName
        try {
            Invoke-Maven clean verify
            Assert-Reports 'target/surefire-reports' ($allSurefire + @("$basePackage.operations.ConfigurationTest"))
            Assert-Reports 'target/failsafe-reports' $opsFailsafe
            $second = Get-BuildArtifactHash
            if ($first -ne $second) { throw "JAR digest changed: $first and $second" }
            Write-Host "Independent offline builds produced SHA-256 $first."
        } finally {
            Pop-Location
        }
    }
    if ($Gate -in @('All', 'V04', 'V09')) {
        Push-Location $service
        try {
            & "$PSScriptRoot/test-compiler.ps1" -Scratch $scratch.FullName -Repository $mavenRepo
            & "$PSScriptRoot/test-artifact-boundary.ps1" -Scratch $scratch.FullName -Repository $mavenRepo
            & "$PSScriptRoot/test-architecture.ps1" -Scratch $scratch.FullName -Repository $mavenRepo
        } finally {
            Pop-Location
        }
    }
    Write-Host "$Gate passed for $(Split-Path -Leaf $service)."
} finally {
    Remove-Item -LiteralPath $scratch.FullName -Recurse -Force
}

# The negative probes validate nonzero Maven exits. Report the verifier's own status to callers.
exit 0
