[CmdletBinding()]
param(
    [ValidateRange(1, 600)]
    [int]$WaitSeconds = 120
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$projectRoot = $PSScriptRoot
$pythonPath = Join-Path $projectRoot ".venv\Scripts\python.exe"
$controlPath = Join-Path $projectRoot "worker_control.py"
$runtimePath = Join-Path $projectRoot "logs\local_workers"
$worker1StopFile = Join-Path $runtimePath "worker-1.stop"

if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw "Missing virtual-environment Python: $pythonPath"
}

New-Item -ItemType Directory -Path $runtimePath -Force | Out-Null
New-Item -ItemType File -Path $worker1StopFile -Force | Out-Null
Write-Host "Graceful stop requested for worker-1."

$runningCheck = @"
from channel_jobs import get_worker_statuses
canonical = {"worker-1"}
running = any(
    row["worker_id"] in canonical and row["state"] == "running"
    for row in get_worker_statuses()
)
raise SystemExit(1 if running else 0)
"@
$deadline = [DateTime]::UtcNow.AddSeconds($WaitSeconds)
$stopped = $false
do {
    & $pythonPath -c $runningCheck
    if ($LASTEXITCODE -eq 0) {
        $stopped = $true
        break
    }
    Start-Sleep -Seconds 1
} while ([DateTime]::UtcNow -lt $deadline)

if ($stopped) {
    Remove-Item -LiteralPath $worker1StopFile -Force `
        -ErrorAction SilentlyContinue
    Write-Host "worker-1 stopped cleanly."
} else {
    Write-Warning (
        "Timed out waiting for graceful shutdown. No processes were killed; " +
        "the worker-specific stop files remain in place."
    )
}

& $pythonPath $controlPath status
