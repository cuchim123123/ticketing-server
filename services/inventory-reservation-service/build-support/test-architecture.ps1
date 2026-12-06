#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Scratch,
    [Parameter(Mandatory)][string] $Repository
)
$ErrorActionPreference = 'Stop'
$nativeWrapper = if ($IsWindows) { './mvnw.cmd' } else { './mvnw' }
$origin = Split-Path -Parent $PSScriptRoot
$project = New-Item -ItemType Directory -Path (Join-Path $Scratch 'architecture-probes')
Get-ChildItem -LiteralPath $origin -Force | Where-Object Name -ne 'target' |
    Copy-Item -Destination $project.FullName -Recurse
$testBaseDir = Join-Path $project.FullName 'src/test/java/ticketing/inventoryreservation'
if (Test-Path -LiteralPath $testBaseDir) { Get-ChildItem -LiteralPath $testBaseDir -Directory | Where-Object Name -ne 'architecture' | Remove-Item -Recurse -Force }
$settings = Join-Path $project.FullName 'build-support/maven-settings.xml'
$mavenArgs = @('-B', '-ntp', '-o', '-s', $settings, '-gs', $settings, "-Dmaven.repo.local=$Repository",
    '-Dtest=ArchitectureTest', 'clean', 'test')

function Invoke-ArchitectureProbe([string] $Label, [string[]] $Findings = @()) {
    $output = & $nativeWrapper @mavenArgs 2>&1
    $status = $LASTEXITCODE
    $diagnostic = $output -join [Environment]::NewLine
    $expectedExit = if ($Findings.Count) { 1 } else { 0 }
    if ($status -ne $expectedExit) { throw "$Label exited $status. $diagnostic" }
    foreach ($finding in $Findings) {
        if (-not $diagnostic.Contains($finding)) { throw "$Label missed '$finding'. $diagnostic" }
    }
    Write-Host "Architecture probe passed: $Label"
}

function Add-JavaSource([string] $Root, [string] $Package, [string] $Name, [string] $Body) {
    $folder = New-Item -ItemType Directory -Force -Path (Join-Path $Root $Package.Replace('.', '/'))
    $file = Join-Path $folder.FullName "$Name.java"
    "package $Package;$([Environment]::NewLine)$Body" | Set-Content -LiteralPath $file
    $file
}

$base = 'ticketing.inventoryreservation'
$feature = "$base.modules.sample"
Push-Location $project.FullName
try {
    $good = Add-JavaSource 'src/main/java' "$feature.domain.valueobjects" Label @'
public record Label(String label) {
  public boolean valid() { return java.util.regex.Pattern.matches("[a-z]+", label); }
}
'@
    Invoke-ArchitectureProbe 'owned source and pure validation'

    $portPackage = "$feature.application.ports.outbound"
    $port = Add-JavaSource 'src/main/java' $portPackage Reader @'
import java.io.File;
public interface Reader { java.sql.Connection read(); }
'@
    Invoke-ArchitectureProbe 'production source and bytecode rules' @(
        'A1 source Reader.java -> java.io.File',
        "A1 Method <$portPackage.Reader.read()> has return type <java.sql.Connection>")
    Remove-Item -LiteralPath $port

    $pom = Get-Content -Raw -LiteralPath 'pom.xml'
    $sibling = New-Item -ItemType Directory -Path (Join-Path $Scratch 'sibling-src')
    $null = Add-JavaSource $sibling.FullName "$feature.domain.valueobjects" Sample 'public record Sample() {}'
    $escaped = [Security.SecurityElement]::Escape($sibling.FullName)
    $pom.Replace('<build>', "<build><sourceDirectory>$escaped</sourceDirectory>") |
        Set-Content -LiteralPath 'pom.xml'
    Invoke-ArchitectureProbe 'foreign effective source root' @('A7 production source root must be')

    $localRoot = [Security.SecurityElement]::Escape((Join-Path $project.FullName 'src/main/java'))
    $protoRoot = [Security.SecurityElement]::Escape((Join-Path $project.FullName 'target/generated-sources/protobuf'))
    $roots = "<compileSourceRoots><compileSourceRoot>$localRoot</compileSourceRoot><compileSourceRoot>$protoRoot</compileSourceRoot><compileSourceRoot>$escaped</compileSourceRoot></compileSourceRoots>"
    $compiler = '<artifactId>maven-compiler-plugin</artifactId>'
    $extraRoot = "<executions><execution><id>default-compile</id><configuration>$roots</configuration></execution></executions>"
    $pom.Replace($compiler, "$compiler$extraRoot") | Set-Content -LiteralPath 'pom.xml'
    Invoke-ArchitectureProbe 'additional compiler source root' @('A7 compiler input outside the owned production tree')

    $pom | Set-Content -LiteralPath 'pom.xml'
    $linked = Join-Path (Split-Path -Parent $good) 'linked'
    $externalDirectory = New-Item -ItemType Directory -Path (Join-Path $Scratch 'linked-source')
    "package $feature.domain.valueobjects.linked; public record Sample() {}" |
        Set-Content -LiteralPath (Join-Path $externalDirectory.FullName 'Sample.java')
    $linkType = if ($IsWindows) { 'Junction' } else { 'SymbolicLink' }
    $null = New-Item -ItemType $linkType -Path $linked -Target $externalDirectory.FullName
    try {
        Invoke-ArchitectureProbe 'linked source outside service' @('A7 compiler input outside the owned production tree')
    } finally {
        Remove-Item -LiteralPath $linked -Force
    }

    $artifact = New-Item -ItemType Directory -Force -Path (Join-Path $Repository 'audit/ownership-fixture/1.0.0')
    $coordinate = '<groupId>audit</groupId><artifactId>ownership-fixture</artifactId><version>1.0.0</version>'
    "<project><modelVersion>4.0.0</modelVersion>$coordinate</project>" |
        Set-Content -LiteralPath (Join-Path $artifact.FullName 'ownership-fixture-1.0.0.pom')
    $pom.Replace('<dependencies>', "<dependencies><dependency>$coordinate</dependency>") |
        Set-Content -LiteralPath 'pom.xml'
    $fixtureSources = Join-Path $Scratch 'external-java'
    $fixtureClasses = New-Item -ItemType Directory -Path (Join-Path $Scratch 'external-classes')
    $jdkBin = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin' } else { '' }
    $javac = if ($jdkBin) { Join-Path $jdkBin 'javac' } else { 'javac' }
    $jar = if ($jdkBin) { Join-Path $jdkBin 'jar' } else { 'jar' }
    $ordinary = Add-JavaSource $fixtureSources 'audit.library' Pure 'public record Pure(String value) {}'
    $archive = Join-Path $artifact.FullName 'ownership-fixture-1.0.0.jar'
    & $javac -d $fixtureClasses.FullName $ordinary
    if ($LASTEXITCODE) { throw 'Could not compile the external dependency fixture.' }
    & $jar --create --file $archive -C $fixtureClasses.FullName .
    if ($LASTEXITCODE) { throw 'Could not create the external dependency fixture.' }
    Invoke-ArchitectureProbe 'ordinary external artifact'

    $private = "$base.sharedkernel"
    $pure = Add-JavaSource $fixtureSources $private Pure 'public record Pure(String value) {}'
    $bridge = Add-JavaSource $fixtureSources $private Bridge 'public record Bridge(java.sql.Connection handle) {}'
    & $javac -d $fixtureClasses.FullName $pure $bridge
    if ($LASTEXITCODE) { throw 'Could not compile the ownership fixtures.' }
    & $jar --create --file $archive -C $fixtureClasses.FullName .
    if ($LASTEXITCODE) { throw 'Could not create the ownership fixture JAR.' }
    $null = Add-JavaSource 'src/main/java' $portPackage Reader "public interface Reader { $private.Bridge read(); }"
    $privatePath = $private.Replace('.', '/')
    Invoke-ArchitectureProbe 'external classes claiming a service namespace' @(
        "A2 service-private class in external artifact: ownership-fixture-1.0.0.jar -> $privatePath/Pure.class",
        "A2 service-private class in external artifact: ownership-fixture-1.0.0.jar -> $privatePath/Bridge.class",
        "A2 reference to service-private type outside owned output: Method <$portPackage.Reader.read()> has return type <$private.Bridge>")
} finally {
    Pop-Location
}
