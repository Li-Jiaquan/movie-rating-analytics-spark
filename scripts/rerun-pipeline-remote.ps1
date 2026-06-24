param(
  [string]$HostName = "192.168.153.129",

  [string]$User = "hadoop",

  [string]$RemoteProjectDir = "/home/hadoop/course-design",

  [string]$MySqlHost = "127.0.0.1",

  [string]$MySqlPort = "3306",

  [string]$MySqlDatabase = "spark_movie",

  [string]$MySqlUser = "spark",

  [string]$MySqlPassword = "1234",

  [int]$WaitTimeoutSeconds = 900,

  [switch]$SkipUpload,

  [switch]$SkipDashboardSync
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$scriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$localClusterScript = Join-Path $scriptRoot "vm\cluster-control.sh"
$localRerunScript = Join-Path $scriptRoot "vm\rerun-pipeline.sh"
$remoteScriptDir = "$RemoteProjectDir/scripts/vm"
$remoteClusterScript = "$remoteScriptDir/cluster-control.sh"
$remoteRerunScript = "$remoteScriptDir/rerun-pipeline.sh"
$remoteLogin = "$User@$HostName"
$projectRoot = Split-Path -Parent $scriptRoot
$dashboardDir = Join-Path $projectRoot "dashboard"
$dashboardSyncScript = Join-Path $dashboardDir "sync-dashboard-data.ps1"
$dashboardServerScript = Join-Path $dashboardDir "start-dashboard-server.js"
$dashboardUrl = "http://localhost:8080"

foreach ($path in @($localClusterScript, $localRerunScript)) {
  if (-not (Test-Path $path)) {
    throw "Local script not found: $path"
  }
}

if (-not (Test-Path $dashboardSyncScript)) {
  throw "Dashboard sync script not found: $dashboardSyncScript"
}

if (-not (Test-Path $dashboardServerScript)) {
  throw "Dashboard server script not found: $dashboardServerScript"
}

if (-not $SkipUpload) {
  Write-Host "Uploading VM rerun scripts to $remoteLogin ..."
  ssh $remoteLogin "mkdir -p $remoteScriptDir"
  scp $localClusterScript "${remoteLogin}:$remoteClusterScript" | Out-Null
  scp $localRerunScript "${remoteLogin}:$remoteRerunScript" | Out-Null
  ssh $remoteLogin "chmod +x $remoteClusterScript $remoteRerunScript"
}

$remoteCommand = @"
MYSQL_HOST='$MySqlHost' \
MYSQL_PORT='$MySqlPort' \
MYSQL_DATABASE='$MySqlDatabase' \
MYSQL_USER='$MySqlUser' \
MYSQL_PASSWORD='$MySqlPassword' \
WAIT_TIMEOUT_SECONDS='$WaitTimeoutSeconds' \
bash '$remoteRerunScript'
"@

Write-Host "Running full pipeline rerun on $remoteLogin ..."
ssh $remoteLogin $remoteCommand

if (-not $SkipDashboardSync) {
  Write-Host "Syncing dashboard after remote rerun ..."
  powershell -ExecutionPolicy Bypass -File $dashboardSyncScript

  $listener = Get-NetTCPConnection -LocalPort 8080 -State Listen -ErrorAction SilentlyContinue
  if ($listener) {
    Write-Host "Dashboard server is already listening on $dashboardUrl"
  } else {
    Write-Host "Starting dashboard server ..."
    Start-Process -FilePath "node" -ArgumentList ".\start-dashboard-server.js" -WorkingDirectory $dashboardDir | Out-Null
    Start-Sleep -Seconds 2
  }

  Write-Host "Dashboard URL: $dashboardUrl"
}
