#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Scratch,
    [Parameter(Mandatory)][string] $Jar,
    [Parameter(Mandatory)][string] $GroupId,
    [Parameter(Mandatory)][string] $ArtifactId
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'foundation-archive.ps1')

$entries = @('META-INF/audit-marker.txt', 'META-INF/versions/21/Unexpected.class')
for ($index = 0; $index -lt $entries.Count; $index++) {
    $fixture = Join-Path $Scratch "archive-fixture-$index.jar"
    Copy-Item -LiteralPath $Jar -Destination $fixture
    $archive = [IO.Compression.ZipFile]::Open($fixture, 'Update')
    try {
        $null = $archive.CreateEntry($entries[$index])
    } finally {
        $archive.Dispose()
    }
    $expected = "Unexpected foundation JAR entry: $($entries[$index])"
    try {
        Assert-FoundationArchive $fixture $GroupId $ArtifactId
        throw "Archive gate accepted $($entries[$index])."
    } catch {
        if ($_.Exception.Message -cne $expected) { throw }
    }
}
Write-Host 'Archive probe rejected both a resource and a versioned class entry.'
