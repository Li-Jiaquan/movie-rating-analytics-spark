param(
  [ValidateSet("start", "stop", "restart", "status")]
  [string]$Action = "status",

  [string]$HostName = "192.168.153.129",

  [string]$User = "hadoop",

  [string]$RemoteProjectDir = "/home/hadoop/course-design",

  [switch]$SkipUpload
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$scriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$localVmScript = Join-Path $scriptRoot "vm\cluster-control.sh"
$remoteScriptDir = "$RemoteProjectDir/scripts/vm"
$remoteScriptPath = "$remoteScriptDir/cluster-control.sh"
$remoteLogin = "$User@$HostName"

if (-not (Test-Path $localVmScript)) {
  throw "Local VM script not found: $localVmScript"
}

if (-not $SkipUpload) {
  Write-Host "Uploading VM cluster script to $remoteLogin ..."
  ssh $remoteLogin "mkdir -p $remoteScriptDir"
  scp $localVmScript "${remoteLogin}:$remoteScriptPath" | Out-Null
  ssh $remoteLogin "chmod +x $remoteScriptPath"
}

Write-Host "Running action '$Action' on $remoteLogin ..."
ssh $remoteLogin "bash $remoteScriptPath $Action"
