#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Scratch,
    [Parameter(Mandatory)][string] $Jar,
    [Parameter(Mandatory)][string] $GroupId,
    [Parameter(Mandatory)][string] $ArtifactId,
    [string] $BasePackage = ''
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'foundation-archive.ps1')

$cases = @(
    @{ Entry = 'META-INF/audit-marker.txt'; Expected = 'Unexpected foundation JAR entry: META-INF/audit-marker.txt' },
    @{ Entry = 'META-INF/versions/21/Unexpected.class'; Expected = 'Unexpected foundation JAR entry: META-INF/versions/21/Unexpected.class' },
    @{ Entry = 'BOOT-INF/classes/ticketing/inventoryreservation/operations/LifecycleIT.class'; Expected = 'Test or fixture entry leaked into service JAR: BOOT-INF/classes/ticketing/inventoryreservation/operations/LifecycleIT.class' }
)
for ($index = 0; $index -lt $cases.Count; $index++) {
    $fixture = Join-Path $Scratch "archive-fixture-$index.jar"
    Copy-Item -LiteralPath $Jar -Destination $fixture
    $archive = [IO.Compression.ZipFile]::Open($fixture, 'Update')
    try {
        $null = $archive.CreateEntry($cases[$index].Entry)
    } finally {
        $archive.Dispose()
    }
    try {
        Assert-FoundationArchive $fixture $GroupId $ArtifactId $BasePackage
        throw "Archive gate accepted $($cases[$index].Entry)."
    } catch {
        if ($_.Exception.Message -cne $cases[$index].Expected) { throw }
    }
}
Write-Host 'Archive probe rejected metadata, versioned class, and leaked test entries.'
