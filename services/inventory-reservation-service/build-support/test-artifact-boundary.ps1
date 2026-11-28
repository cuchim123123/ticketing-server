#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Scratch,
    [Parameter(Mandatory)][string] $Repository
)
$ErrorActionPreference = 'Stop'
$service = Split-Path -Parent $PSScriptRoot
$wrapperName = if ($IsWindows) { 'mvnw.cmd' } else { 'mvnw' }
$settings = Join-Path $PSScriptRoot 'maven-settings.xml'
$project = New-Item -ItemType Directory -Path (Join-Path $Scratch 'artifact-boundary')
$fixtureRepo = Join-Path $project.FullName 'maven'
Copy-Item -LiteralPath $Repository -Destination $fixtureRepo -Recurse
$pom = Join-Path $project.FullName 'pom.xml'

function New-FixtureArtifact($Group, $Artifact, $Dependency = '') {
    $dir = Join-Path $fixtureRepo "$($Group.Replace('.', '/'))/$Artifact/1.0.0"
    $null = New-Item -ItemType Directory -Force -Path $dir
    @"
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>$Group</groupId><artifactId>$Artifact</artifactId><version>1.0.0</version>
  $Dependency
</project>
"@ | Set-Content -LiteralPath (Join-Path $dir "$Artifact-1.0.0.pom")
    $zip = [IO.Compression.ZipFile]::Open((Join-Path $dir "$Artifact-1.0.0.jar"), 'Create')
    $zip.Dispose()
}

New-FixtureArtifact 'ticketing.services' 'internal-fixture'
New-FixtureArtifact 'fixture' 'bridge' @'
<dependencies><dependency>
  <groupId>ticketing.services</groupId><artifactId>internal-fixture</artifactId><version>1.0.0</version>
</dependency></dependencies>
'@

[xml] $sourcePom = Get-Content -Raw -LiteralPath (Join-Path $service 'pom.xml')
$dependency = $sourcePom.CreateElement('dependency', $sourcePom.Project.NamespaceURI)
$dependency.InnerXml = '<groupId>fixture</groupId><artifactId>bridge</artifactId><version>1.0.0</version>'
$null = $sourcePom.Project.SelectSingleNode("*[local-name()='dependencies']").AppendChild($dependency)
$sourcePom.Save($pom)
$mavenArgs = @('-B', '-ntp', '-o', '-s', $settings, '-gs', $settings,
    "-Dmaven.repo.local=$fixtureRepo", '-f', $pom, 'validate')

Push-Location $service
try {
    $output = & (Join-Path $service $wrapperName) @mavenArgs 2>&1
    $status = $LASTEXITCODE
} finally {
    Pop-Location
}
$diagnostic = $output -join [Environment]::NewLine
if ($status -ne 1 -or $diagnostic -notmatch 'BannedDependencies failed' -or
    $diagnostic -notmatch 'ticketing\.services:internal-fixture:jar:1\.0\.0') {
    throw "A7 fixture failed to identify the forbidden transitive service artifact (exit $status).$([Environment]::NewLine)$diagnostic"
}
Write-Host 'A7 rejected the transitive ticketing.services:internal-fixture artifact.'
