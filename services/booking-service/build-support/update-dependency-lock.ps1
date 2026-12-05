#Requires -Version 7.0
param([switch] $Check)
$ErrorActionPreference = 'Stop'
$service = Split-Path -Parent $PSScriptRoot
$scratch = New-Item -ItemType Directory -Path (
    Join-Path ([IO.Path]::GetTempPath()) "ticketing-dependency-resolution-$([guid]::NewGuid())")
$settings = Join-Path $PSScriptRoot 'maven-settings.xml'
$wrapper = if ($IsWindows) { './mvnw.cmd' } else { './mvnw' }
$lock = Join-Path $PSScriptRoot 'deps-resolved.sha256'

Push-Location $service
try {
    & $wrapper -B -ntp -C -s $settings -gs $settings "-Dmaven.repo.local=$($scratch.FullName)" clean verify
    if ($LASTEXITCODE) { throw "Maven resolution failed with exit $LASTEXITCODE." }
    $entries = [Collections.Generic.SortedDictionary[string, string]]::new([StringComparer]::Ordinal)
    Get-ChildItem -LiteralPath $scratch.FullName -File -Recurse |
        Where-Object Extension -in @('.jar', '.pom', '.exe') | ForEach-Object {
            $path = [IO.Path]::GetRelativePath($scratch.FullName, $_.FullName).Replace('\', '/')
            $entries.Add($path, (Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash.ToLowerInvariant())
        }
    if ($entries.Count -eq 0) { throw 'Maven did not resolve any artifacts.' }
    $lines = foreach ($entry in $entries.GetEnumerator()) { "$($entry.Value)  $($entry.Key)" }
    $content = [string]::Join([char]10, $lines) + [char]10
    if ($Check) {
        if ([IO.File]::ReadAllText($lock) -cne $content) { throw 'The Maven artifact lock differs from clean resolution.' }
        Write-Host "Lock matches clean resolution of $($entries.Count) Maven artifacts."
    } else {
        [IO.File]::WriteAllText($lock, $content)
        Write-Host "Wrote $($entries.Count) Maven artifacts. Review the lock diff and run the offline verification."
    }
} finally {
    Pop-Location
    Remove-Item -LiteralPath $scratch.FullName -Recurse -Force
}
