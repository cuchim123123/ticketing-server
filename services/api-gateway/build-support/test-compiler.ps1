#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Scratch,
    [Parameter(Mandatory)][string] $Repository
)
$ErrorActionPreference = 'Stop'
$service = Split-Path -Parent $PSScriptRoot
$wrapper = if ($IsWindows) { '.\mvnw.cmd' } else { './mvnw' }
$settings = Join-Path $PSScriptRoot 'maven-settings.xml'
$project = New-Item -ItemType Directory -Path (Join-Path $Scratch 'compiler-fixture')
$pom = Join-Path $project.FullName 'pom.xml'
Copy-Item -LiteralPath (Join-Path $service 'pom.xml') -Destination $pom
$source = New-Item -ItemType Directory -Force -Path (
    Join-Path $project.FullName 'src/main/java/ticketing/inventoryreservation/bootstrap')
@'
package ticketing.inventoryreservation.bootstrap;

import java.util.List;

public final class UncheckedFixture {
  public List<String> cast(Object input) {
    return (List<String>) input;
  }
}
'@ | Set-Content -LiteralPath (Join-Path $source.FullName 'UncheckedFixture.java')

$output = & $wrapper -B -ntp -o -s $settings -gs $settings "-Dmaven.repo.local=$Repository" -f $pom compile 2>&1
$status = $LASTEXITCODE
$diagnostic = $output -join [Environment]::NewLine
if ($status -ne 1 -or $diagnostic -notmatch 'UncheckedFixture\.java.*unchecked cast' -or
    $diagnostic -notmatch 'warnings found and -Werror specified') {
    throw "A6 fixture did not reject an unchecked cast (exit $status).$([Environment]::NewLine)$diagnostic"
}
Write-Host 'A6 rejected an unchecked cast using the production compiler configuration.'
