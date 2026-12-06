$pidsFile = if ($env:TICKETING_LIVE_PID_FILE) { $env:TICKETING_LIVE_PID_FILE } else { Join-Path ([System.IO.Path]::GetTempPath()) 'ticketing-live-pids.json' }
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
