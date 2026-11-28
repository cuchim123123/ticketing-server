#Requires -Version 7.0

function Assert-FoundationArchive([string] $Path, [string] $GroupId, [string] $ArtifactId) {
    $descriptor = "META-INF/maven/$GroupId/$ArtifactId"
    $directories = @('META-INF/', 'META-INF/maven/', "META-INF/maven/$GroupId/", "$descriptor/")
    $required = @('META-INF/MANIFEST.MF', "$descriptor/pom.xml", "$descriptor/pom.properties")
    $archive = [IO.Compression.ZipFile]::OpenRead($Path)
    try {
        $files = @(foreach ($entry in $archive.Entries) {
            if ($entry.FullName -cnotin $directories) { $entry.FullName }
        })
        foreach ($file in $files) {
            if ($file -cnotin $required) { throw "Unexpected foundation JAR entry: $file" }
        }
        foreach ($file in $required) {
            if (@($files -ceq $file).Count -ne 1) { throw "Expected one foundation JAR entry: $file" }
        }
    } finally {
        $archive.Dispose()
    }
}
