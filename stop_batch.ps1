[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [ValidatePattern('^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$')]
    [string]$Batch,
    [ValidateRange(1, 600)]
    [int]$WaitSeconds = 120
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$projectRoot = $PSScriptRoot
$pythonPath = Join-Path $projectRoot ".venv\Scripts\python.exe"
$controlPath = Join-Path $projectRoot "worker_control.py"
$runtimePath = Join-Path $projectRoot ("logs\batch_runtime\" + $Batch)
$pidFile = Join-Path $runtimePath "worker_pids.json"
$activeStates = @("running", "waiting_for_network")

if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw "Missing virtual-environment Python: $pythonPath"
}
if (-not (Test-Path -LiteralPath $pidFile -PathType Leaf)) {
    Write-Host "No launcher PID record exists for batch $Batch."
    & $pythonPath $controlPath batch-status --batch $Batch
    exit $LASTEXITCODE
}

function Invoke-ControlJson {
    param([Parameter(Mandatory)][string[]]$ControlArguments)
    $output = & $pythonPath $controlPath @ControlArguments 2>&1
    if ($LASTEXITCODE -ne 0) {
        throw ($output -join [Environment]::NewLine)
    }
    return (($output -join [Environment]::NewLine) | ConvertFrom-Json)
}

$storedPids = Get-Content -LiteralPath $pidFile -Raw | ConvertFrom-Json
$registeredWorkers = @(
    Invoke-ControlJson @("batch-workers", "--batch", $Batch, "--json")
)
$targets = @(
    $registeredWorkers | Where-Object {
        $expectedPid = if ($_.worker_id -eq "worker-1") {
            $storedPids.'worker-1'
        } else {
            $null
        }
        $null -ne $expectedPid -and
        $_.process_id -eq $expectedPid -and
        $_.state -in $activeStates
    }
)

if ($targets.Count -eq 0) {
    Remove-Item -LiteralPath $pidFile -Force
    Write-Host "No matching active batch workers remain; stale PID data removed."
    & $pythonPath $controlPath batch-status --batch $Batch
    exit $LASTEXITCODE
}

foreach ($target in $targets) {
    $stopFile = Join-Path $runtimePath ($target.worker_id + ".stop")
    New-Item -ItemType File -Path $stopFile -Force | Out-Null
    Write-Host (
        "Graceful stop requested for $($target.worker_id) " +
        "(PID $($target.process_id))."
    )
}

$deadline = [DateTime]::UtcNow.AddSeconds($WaitSeconds)
$stopped = $false
do {
    Start-Sleep -Seconds 1
    $current = @(
        Invoke-ControlJson @(
            "batch-workers", "--batch", $Batch, "--json"
        )
    )
    $stillRunning = @(
        foreach ($target in $targets) {
            $current | Where-Object {
                $_.worker_id -eq $target.worker_id -and
                $_.process_id -eq $target.process_id -and
                $_.state -in $activeStates
            }
        }
    )
    if ($stillRunning.Count -eq 0) {
        $stopped = $true
        break
    }
} while ([DateTime]::UtcNow -lt $deadline)

if ($stopped) {
    & $pythonPath $controlPath batch-stop --batch $Batch --json | Out-Null
    Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
    foreach ($workerId in @("worker-1")) {
        $stopFile = Join-Path $runtimePath ($workerId + ".stop")
        Remove-Item -LiteralPath $stopFile -Force -ErrorAction SilentlyContinue
    }
    Write-Host "Selected batch workers stopped cleanly."
} else {
    Write-Warning (
        "Timed out waiting for graceful shutdown. No process was killed; " +
        "the selected worker stop files remain in place."
    )
}

& $pythonPath $controlPath batch-status --batch $Batch
exit $LASTEXITCODE
