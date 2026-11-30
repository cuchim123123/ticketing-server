$pidsFile = Join-Path $PSScriptRoot 'pids.json'
if (Test-Path $pidsFile) {
  $pids = Get-Content $pidsFile -Raw | ConvertFrom-Json
  foreach ($prop in $pids.PSObject.Properties) {
    $pidVal = [int]$prop.Value
    try {
      Stop-Process -Id $pidVal -Force -ErrorAction SilentlyContinue
      Write-Host "Stopped $($prop.Name) (PID=$pidVal)"
    } catch {}
  }
  Remove-Item -Force $pidsFile -ErrorAction SilentlyContinue
}
