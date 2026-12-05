#Requires -Version 7.0

function Assert-FoundationArchive(
    [string] $Path,
    [string] $GroupId,
    [string] $ArtifactId,
    [string] $BasePackage = ''
) {
    $descriptor = "META-INF/maven/$GroupId/$ArtifactId"
    $required = @('META-INF/MANIFEST.MF', "$descriptor/pom.xml", "$descriptor/pom.properties")
    $basePath = if ($BasePackage) { "BOOT-INF/classes/$($BasePackage.Replace('.', '/'))/" } else { '' }
    $archive = [IO.Compression.ZipFile]::OpenRead($Path)
    try {
        $entries = @($archive.Entries | ForEach-Object FullName)
        $isBootJar = ($entries -contains 'BOOT-INF/') -or ($entries | Where-Object { $_.StartsWith('BOOT-INF/') }).Count -gt 0
        foreach ($file in $required) {
            if (@($entries -ceq $file).Count -ne 1) { throw "Expected one service JAR entry: $file" }
        }
        foreach ($entry in $entries) {
            if ($entry.EndsWith('/')) { continue }
            if ($entry -ceq 'META-INF/MANIFEST.MF' -or $entry -ceq "$descriptor/pom.xml" -or $entry -ceq "$descriptor/pom.properties") {
                continue
            }
            if (-not $isBootJar) {
                throw "Unexpected foundation JAR entry: $entry"
            }
            if ($entry -ceq 'META-INF/services/java.nio.file.spi.FileSystemProvider') { continue }
            if ($entry.StartsWith('META-INF/')) {
                throw "Unexpected foundation JAR entry: $entry"
            }
            if ($entry.StartsWith('org/springframework/boot/loader/')) { continue }
            if ($entry.StartsWith('BOOT-INF/lib/') -and $entry.EndsWith('.jar')) { continue }
            if ($entry -ceq 'BOOT-INF/classpath.idx' -or $entry -ceq 'BOOT-INF/layers.idx') { continue }
            if ($entry.StartsWith('BOOT-INF/classes/')) {
                if ($entry -match '(?:Test|IT)(?:\$[^/]*)?\.class$' -or
                    $entry -match '/architecture/' -or
                    $entry -match '/operations/' -or
                    $entry -match 'TestProbe') {
                    throw "Test or fixture entry leaked into service JAR: $entry"
                }
                if ($entry.EndsWith('.class') -and $basePath -and
                    -not $entry.StartsWith($basePath) -and
                    -not $entry.StartsWith('BOOT-INF/classes/ticketing/contracts/')) {
                    throw "Unexpected class outside service namespace in JAR: $entry"
                }
                continue
            }
            throw "Unexpected foundation JAR entry: $entry"
        }
    } finally {
        $archive.Dispose()
    }
}
