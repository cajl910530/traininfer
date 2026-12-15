<#
.SYNOPSIS
  Install and control the TrainInfer console as a Windows scheduled task.
.DESCRIPTION
  Runs console/server.py under Task Scheduler so the control plane is not a
  child of any developer terminal, IDE or agent session.
  Actions: install / uninstall / start / stop / status / health / logs
#>
param(
  [ValidateSet("install", "uninstall", "start", "stop", "status", "health", "logs")]
  [string]$Action = "status",
  [string]$TaskName = "TrainInferConsole",
  [int]$Port = 8081,
  [string]$Python = "",
  [string]$DataDir = ""
)
$ErrorActionPreference = "Stop"
$Root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$LogDir = Join-Path $Root "logs"
$LogFile = Join-Path $LogDir "console-service.log"
if (-not (Test-Path $LogDir)) { New-Item -ItemType Directory -Path $LogDir | Out-Null }
if (-not $Python) {
  $cmd = Get-Command python -ErrorAction SilentlyContinue
  if (-not $cmd) { throw "Python not found; pass -Python <path-to-python.exe>" }
  $Python = $cmd.Source
}

function Get-ConsoleProcess {
  $conn = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
  if ($conn) { return Get-Process -Id $conn.OwningProcess -ErrorAction SilentlyContinue }
  return $null
}

switch ($Action) {
  "install" {
    $dataArg = ""
    if ($DataDir) { $dataArg = " --data `"$DataDir`"" }
    $wrapper = Join-Path $PSScriptRoot ".run-console.cmd"
    $lines = @(
      "@echo off",
      "cd /d `"$Root`"",
      "`"$Python`" console\server.py --port $Port$dataArg >> `"$LogFile`" 2>&1"
    )
    Set-Content -Path $wrapper -Value $lines -Encoding ASCII
    $schedAction = New-ScheduledTaskAction -Execute $wrapper -WorkingDirectory $Root
    $trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
    $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
      -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
      -MultipleInstances IgnoreNew -StartWhenAvailable
    Register-ScheduledTask -TaskName $TaskName -Action $schedAction -Trigger $trigger -Settings $settings `
      -Description "TrainInfer console control plane (port $Port)" -Force | Out-Null
    Write-Output "Installed scheduled task $TaskName -> http://127.0.0.1:$Port (log: $LogFile)"
  }
  "uninstall" {
    Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
    $proc = Get-ConsoleProcess
    if ($proc) { Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue }
    Write-Output "Removed task $TaskName and stopped the console on port $Port"
  }
  "start" {
    $proc = Get-ConsoleProcess
    if ($proc) { Write-Output "Console already listening on port $Port (PID $($proc.Id))"; break }
    Start-ScheduledTask -TaskName $TaskName
    for ($i = 0; $i -lt 20; $i++) {
      Start-Sleep -Milliseconds 500
      try {
        $resp = Invoke-WebRequest -UseBasicParsing -Uri "http://127.0.0.1:$Port/healthz" -TimeoutSec 2
        if ($resp.StatusCode -eq 200) { Write-Output "Console started on port $Port"; break }
      } catch { }
    }
    $proc = Get-ConsoleProcess
    if (-not $proc) { throw "Console did not start; see $LogFile" }
  }
  "stop" {
    Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    $proc = Get-ConsoleProcess
    if ($proc) { Stop-Process -Id $proc.Id -Force; Write-Output "Stopped console PID $($proc.Id)" }
    else { Write-Output "Console is not running on port $Port" }
  }
  "status" {
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    $proc = Get-ConsoleProcess
    if ($task) {
      $info = Get-ScheduledTaskInfo -TaskName $TaskName
      Write-Output "Task: $TaskName state=$($task.State) lastRun=$($info.LastRunTime) lastResult=$($info.LastTaskResult)"
    } else { Write-Output "Task: $TaskName not installed" }
    if ($proc) { Write-Output "Process: PID $($proc.Id) listening on $Port" }
    else { Write-Output "Process: not listening on $Port" }
  }
  "health" {
    try {
      $resp = Invoke-WebRequest -UseBasicParsing -Uri "http://127.0.0.1:$Port/healthz" -TimeoutSec 3
      Write-Output "HTTP $($resp.StatusCode) $($resp.Content)"
    } catch { Write-Output "UNHEALTHY: $($_.Exception.Message)"; exit 1 }
  }
  "logs" {
    if (Test-Path $LogFile) { Get-Content -Path $LogFile -Tail 60 }
    else { Write-Output "No log file at $LogFile" }
  }
}
