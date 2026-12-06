$ErrorActionPreference = 'Stop'
$root = Resolve-Path (Join-Path $PSScriptRoot '..\..')

$javaCmd = if ($env:JAVA_BIN) {
  $env:JAVA_BIN
} elseif ($env:JAVA_HOME -and (Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe'))) {
  Join-Path $env:JAVA_HOME 'bin\java.exe'
} else {
  (Get-Command java -ErrorAction Stop).Source
}

$pythonCmd = if ($env:PYTHON_BIN) { $env:PYTHON_BIN } else { (Get-Command python -ErrorAction Stop).Source }
$logsDir = if ($env:TICKETING_LIVE_LOG_DIR) { $env:TICKETING_LIVE_LOG_DIR } else { Join-Path ([System.IO.Path]::GetTempPath()) 'ticketing-live-logs' }
$pidsFile = if ($env:TICKETING_LIVE_PID_FILE) { $env:TICKETING_LIVE_PID_FILE } else { Join-Path ([System.IO.Path]::GetTempPath()) 'ticketing-live-pids.json' }
New-Item -ItemType Directory -Force -Path $logsDir | Out-Null

if (Test-Path $pidsFile) {
  & (Join-Path $PSScriptRoot 'stop-services.ps1')
}

$egressToken = if ($env:EGRESS_INTERNAL_AUTH_TOKEN) { $env:EGRESS_INTERNAL_AUTH_TOKEN } else { 'local-egress-internal-token' }
$grpcToken = if ($env:GRPC_INTERNAL_AUTH_TOKEN) { $env:GRPC_INTERNAL_AUTH_TOKEN } else { 'local-grpc-internal-token' }
$stripePort = if ($env:STRIPE_SIM_PORT) { $env:STRIPE_SIM_PORT } else { '18099' }
$gwRateLimit = if ($env:GATEWAY_RATE_LIMIT_PER_MIN) { $env:GATEWAY_RATE_LIMIT_PER_MIN } else { '600' }
$kafkaRelay = if ($env:KAFKA_RELAY_ENABLED) { $env:KAFKA_RELAY_ENABLED } else { 'true' }

$pids = @{}

$env:STRIPE_SIM_HOST = '127.0.0.1'
$env:STRIPE_SIM_PORT = $stripePort
$stripeProc = Start-Process -FilePath $pythonCmd `
  -ArgumentList @('-u', 'tests\live\local-stripe-sim.py') `
  -WorkingDirectory $root `
  -RedirectStandardOutput (Join-Path $logsDir 'local-stripe-sim.out.log') `
  -RedirectStandardError (Join-Path $logsDir 'local-stripe-sim.err.log') `
  -PassThru -WindowStyle Hidden
$pids['local-stripe-sim'] = $stripeProc.Id

$services = @(
  @{ name = 'identity-service'; port = 8082; mgmt = 9082; grpc = 9182; env = @{} },
  @{ name = 'payment-egress-gateway'; port = 8090; mgmt = 9090; grpc = 0; env = @{
      EGRESS_INTERNAL_AUTH_TOKEN = $egressToken
      TICKETING_EGRESS_ALLOW_INSECURE_LOCAL_FOR_TESTS = 'true'
      TICKETING_EGRESS_ALLOWED_HOSTS_0 = 'api.stripe.com'
      TICKETING_EGRESS_ALLOWED_HOSTS_1 = '127.0.0.1'
      TICKETING_EGRESS_PROVIDER_ALLOWED_HOSTS_STRIPE_0 = 'api.stripe.com'
      TICKETING_EGRESS_PROVIDER_ALLOWED_HOSTS_STRIPE_1 = '127.0.0.1'
  }},
  @{ name = 'inventory-reservation-service'; port = 8081; mgmt = 9081; grpc = 9181; env = @{} },
  @{ name = 'event-catalog-service'; port = 8083; mgmt = 9083; grpc = 9183; env = @{} },
  @{ name = 'sales-campaign-service'; port = 8084; mgmt = 9084; grpc = 9184; env = @{} },
  @{ name = 'payment-integration-service'; port = 8085; mgmt = 9085; grpc = 9185; env = @{
      STRIPE_SECRET_KEY = 'sk_test_local_e2e_only'
      STRIPE_WEBHOOK_SECRET = 'whsec_local_e2e_only'
      STRIPE_API_BASE_URL = "http://127.0.0.1:$stripePort"
      PAYMENT_EGRESS_URL = 'http://127.0.0.1:8090'
      PAYMENT_EGRESS_TOKEN = $egressToken
  }},
  @{ name = 'admission-service'; port = 8086; mgmt = 9086; grpc = 9186; env = @{} },
  @{ name = 'booking-service'; port = 8087; mgmt = 9087; grpc = 9187; env = @{} },
  @{ name = 'ticketing-service'; port = 8088; mgmt = 9088; grpc = 9188; env = @{} },
  @{ name = 'read-projection-service'; port = 8089; mgmt = 9089; grpc = 0; env = @{} },
  @{ name = 'api-gateway'; port = 8080; mgmt = 9080; grpc = 0; env = @{
      GATEWAY_RATE_LIMIT_PER_MIN = $gwRateLimit
  }}
)

$commonEnv = @{
  OTEL_TRACES_EXPORT_ENABLED = 'false'
  AWS_ACCESS_KEY_ID = 'local'
  AWS_SECRET_ACCESS_KEY = 'local'
  AWS_REGION = 'ap-southeast-1'
  AWS_DEFAULT_REGION = 'ap-southeast-1'
  GRPC_INTERNAL_AUTH_TOKEN = $grpcToken
  IDENTITY_KAFKA_RELAY_ENABLED = $kafkaRelay
  CATALOG_KAFKA_RELAY_ENABLED = $kafkaRelay
  CAMPAIGN_KAFKA_RELAY_ENABLED = $kafkaRelay
  ADMISSION_KAFKA_RELAY_ENABLED = $kafkaRelay
  BOOKING_KAFKA_RELAY_ENABLED = $kafkaRelay
  PAYMENT_KAFKA_RELAY_ENABLED = $kafkaRelay
  TICKETING_KAFKA_RELAY_ENABLED = $kafkaRelay
}

foreach ($svc in $services) {
  $relJar = "services\$($svc.name)\target\$($svc.name)-0.1.0.jar"
  $jar = Join-Path $root $relJar
  if (-not (Test-Path $jar)) {
    throw "Missing JAR for $($svc.name): $jar"
  }
  $outPath = Join-Path $logsDir "$($svc.name).out.log"
  $errPath = Join-Path $logsDir "$($svc.name).err.log"

  $merged = @{}
  foreach ($k in $commonEnv.Keys) { $merged[$k] = $commonEnv[$k] }
  foreach ($k in $svc.env.Keys) { $merged[$k] = $svc.env[$k] }

  $saved = @{}
  foreach ($k in $merged.Keys) {
    $saved[$k] = [System.Environment]::GetEnvironmentVariable($k, 'Process')
    [System.Environment]::SetEnvironmentVariable($k, $merged[$k], 'Process')
  }
  try {
    $proc = Start-Process -FilePath $javaCmd `
      -ArgumentList @('-Xms128m', '-Xmx384m', '-jar', $relJar) `
      -WorkingDirectory $root `
      -RedirectStandardOutput $outPath `
      -RedirectStandardError $errPath `
      -PassThru -WindowStyle Hidden
  } finally {
    foreach ($k in $saved.Keys) {
      [System.Environment]::SetEnvironmentVariable($k, $saved[$k], 'Process')
    }
  }
  $pids[$svc.name] = $proc.Id
  Write-Host "Started $($svc.name) (PID=$($proc.Id)) port=$($svc.port) mgmt=$($svc.mgmt)"

  if ($svc.name -eq 'identity-service') {
    for ($i = 0; $i -lt 60; $i++) {
      try {
        $r = Invoke-WebRequest -UseBasicParsing -Uri "http://127.0.0.1:9082/actuator/health/readiness" -TimeoutSec 2
        if ($r.StatusCode -eq 200) { break }
      } catch {}
      Start-Sleep -Seconds 1
    }
  }
}

$pids | ConvertTo-Json | Set-Content -Path $pidsFile -Encoding UTF8

$deadline = (Get-Date).AddSeconds(150)
$ready = @{}
while ((Get-Date) -lt $deadline) {
  $allUp = $true
  foreach ($svc in $services) {
    if ($ready[$svc.name]) { continue }
    $httpOk = $false
    try {
      $r = Invoke-WebRequest -UseBasicParsing -Uri "http://127.0.0.1:$($svc.mgmt)/actuator/health/readiness" -TimeoutSec 2
      if ($r.StatusCode -eq 200 -and $r.Content -match 'UP') { $httpOk = $true }
    } catch {}
    $grpcOk = ($svc.grpc -eq 0)
    if ($httpOk -and -not $grpcOk) {
      try {
        $tcp = New-Object System.Net.Sockets.TcpClient
        $ar = $tcp.BeginConnect('127.0.0.1', $svc.grpc, $null, $null)
        if ($ar.AsyncWaitHandle.WaitOne(300, $false)) {
          $tcp.EndConnect($ar)
          $grpcOk = $true
        }
        $tcp.Close()
      } catch {}
    }
    if ($httpOk -and $grpcOk) {
      $ready[$svc.name] = $true
      Write-Host "READY: $($svc.name) (HTTP :$($svc.port), mgmt :$($svc.mgmt), gRPC :$($svc.grpc))"
    } else {
      $allUp = $false
    }
  }
  if ($allUp) { break }
  Start-Sleep -Seconds 2
}

$failed = @($services | Where-Object { -not $ready[$_.name] })
if ($failed.Count -gt 0) {
  Write-Host "FAILED TO REACH READY STATE:"
  foreach ($f in $failed) {
    Write-Host "=== $($f.name) ==="
    Get-Content -Tail 40 (Join-Path $logsDir "$($f.name).out.log") -ErrorAction SilentlyContinue
    Get-Content -Tail 40 (Join-Path $logsDir "$($f.name).err.log") -ErrorAction SilentlyContinue
  }
  exit 1
}

Write-Host "ALL_11_SERVICES_AND_8_GRPC_SERVERS_READY"
