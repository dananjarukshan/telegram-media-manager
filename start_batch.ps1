[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [ValidatePattern('^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$')]
    [string]$Batch
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$projectRoot = $PSScriptRoot
$pythonPath = Join-Path $projectRoot ".venv\Scripts\python.exe"
$workerPath = Join-Path $projectRoot "worker.py"
$controlPath = Join-Path $projectRoot "worker_control.py"
$exportPath = Join-Path $projectRoot "export_lists.py"
$databasePath = Join-Path $projectRoot "data\telegram_links.db"
$powershellPath = (Get-Command powershell.exe -ErrorAction Stop).Source
$runtimePath = Join-Path $projectRoot ("logs\batch_runtime\" + $Batch)
$pidFile = Join-Path $runtimePath "worker_pids.json"
$worker1StopFile = Join-Path $runtimePath "worker-1.stop"
$activeStates = @("running", "waiting_for_network")

if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw "Missing virtual-environment Python: $pythonPath"
}
if (-not (Test-Path -LiteralPath $workerPath -PathType Leaf)) {
    throw "Missing worker entry point: $workerPath"
}
if (-not (Test-Path -LiteralPath $databasePath -PathType Leaf)) {
    throw "Shared SQLite database does not exist: $databasePath"
}

function ConvertTo-PowerShellLiteral {
    param([Parameter(Mandatory)][string]$Value)
    return "'" + $Value.Replace("'", "''") + "'"
}

function Invoke-ControlJson {
    param([Parameter(Mandatory)][string[]]$ControlArguments)
    $output = & $pythonPath $controlPath @ControlArguments 2>&1
    if ($LASTEXITCODE -ne 0) {
        throw ($output -join [Environment]::NewLine)
    }
    return (($output -join [Environment]::NewLine) | ConvertFrom-Json)
}

function Test-WorkerProcessExists {
    param([Parameter(Mandatory)][int]$WorkerProcessId)
    try {
        Get-Process -Id $WorkerProcessId -ErrorAction Stop | Out-Null
        return $true
    } catch {
        return $false
    }
}

function Start-BatchWorker {
    param(
        [Parameter(Mandatory)][string]$WorkerId,
        [Parameter(Mandatory)][string]$Account,
        [Parameter(Mandatory)][string]$StopFile
    )
    $command = @(
        "Set-Location -LiteralPath $(ConvertTo-PowerShellLiteral $projectRoot)"
        "& $(ConvertTo-PowerShellLiteral $pythonPath) " +
            "$(ConvertTo-PowerShellLiteral $workerPath) " +
            "--worker-id $(ConvertTo-PowerShellLiteral $WorkerId) " +
            "--account $(ConvertTo-PowerShellLiteral $Account) " +
            "--batch $(ConvertTo-PowerShellLiteral $Batch) " +
            "--stop-file $(ConvertTo-PowerShellLiteral $StopFile)"
        "exit `$LASTEXITCODE"
    ) -join "; "
    $encodedCommand = [Convert]::ToBase64String(
        [Text.Encoding]::Unicode.GetBytes($command)
    )
    $process = Start-Process -FilePath $powershellPath `
        -ArgumentList @(
            "-NoLogo", "-NoProfile", "-EncodedCommand", $encodedCommand
        ) `
        -WorkingDirectory $projectRoot -PassThru
    Write-Host (
        "Started $WorkerId ($Account) in PowerShell PID $($process.Id)."
    )
}

$mutex = [Threading.Mutex]::new(
    $false, ("Local\TelegramMediaManager.Batch." + $Batch)
)
$ownsMutex = $false
try {
    try {
        $ownsMutex = $mutex.WaitOne(0)
    } catch [Threading.AbandonedMutexException] {
        $ownsMutex = $true
    }
    if (-not $ownsMutex) {
        throw "Another launcher is already starting batch $Batch."
    }

    New-Item -ItemType Directory -Path $runtimePath -Force | Out-Null

    $registeredWorkers = @(
        Invoke-ControlJson @("batch-workers", "--batch", $Batch, "--json")
    )
    $activeWorkers = @(
        $registeredWorkers | Where-Object {
            $_.state -in $activeStates -and
            $_.process_id -and
            (Test-WorkerProcessExists ([int]$_.process_id))
        }
    )
    if ($activeWorkers.Count -gt 0) {
        throw (
            "Batch $Batch already has active workers. " +
            "No additional workers were started."
        )
    }

    if (Test-Path -LiteralPath $pidFile -PathType Leaf) {
        Remove-Item -LiteralPath $pidFile -Force
    }

    & $pythonPath $controlPath preflight-local --batch $Batch
    if ($LASTEXITCODE -ne 0) {
        throw "Batch preflight failed. No workers were started."
    }

    $lifecycle = Invoke-ControlJson @(
        "batch-summary", "--batch", $Batch, "--json"
    )
    if ([int]$lifecycle.total -eq 0) {
        throw (
            "Batch $Batch exists but contains no jobs. Import the manual " +
            "link file before starting workers."
        )
    }
    if ($lifecycle.state -ne "running") {
        & $pythonPath $exportPath --batch $Batch
        & $pythonPath $controlPath batch-summary --batch $Batch
        Write-Host "No workers were needed because the batch is terminal."
        return
    }

    Invoke-ControlJson @(
        "batch-start", "--batch", $Batch, "--json"
    ) | Out-Null
    Remove-Item -LiteralPath $worker1StopFile -Force `
        -ErrorAction SilentlyContinue

    Start-BatchWorker -WorkerId "worker-1" -Account "account1" `
        -StopFile $worker1StopFile

    $deadline = [DateTime]::UtcNow.AddSeconds(60)
    $worker1 = $null
    do {
        Start-Sleep -Milliseconds 500
        $registeredWorkers = @(
            Invoke-ControlJson @(
                "batch-workers", "--batch", $Batch, "--json"
            )
        )
        $worker1 = $registeredWorkers | Where-Object {
            $_.worker_id -eq "worker-1" -and
            $_.account_profile -eq "account1" -and
            $_.state -in $activeStates -and
            $_.process_id
        } | Select-Object -First 1
        if ($null -ne $worker1) {
            break
        }
        $lifecycle = Invoke-ControlJson @(
            "batch-summary", "--batch", $Batch, "--json"
        )
        if ($lifecycle.state -ne "running") {
            & $pythonPath $exportPath --batch $Batch
            & $pythonPath $controlPath batch-summary --batch $Batch
            return
        }
    } while ([DateTime]::UtcNow -lt $deadline)

    if ($null -eq $worker1) {
        New-Item -ItemType File -Path $worker1StopFile -Force | Out-Null
        throw (
            "worker-1 did not register within 60 seconds. Graceful " +
            "stop files were created; no processes were forcibly killed."
        )
    }

    $pidPayload = [ordered]@{
        "worker-1" = [int]$worker1.process_id
    } | ConvertTo-Json -Compress
    $temporaryPidFile = $pidFile + "." + $PID + ".tmp"
    [IO.File]::WriteAllText(
        $temporaryPidFile,
        $pidPayload,
        [Text.UTF8Encoding]::new($false)
    )
    Move-Item -LiteralPath $temporaryPidFile -Destination $pidFile -Force

    Write-Host "worker-1 is running for batch $Batch."
    Write-Host "Status: .\batch_status.ps1 -Batch $Batch"
    Write-Host "Stop:   .\stop_batch.ps1 -Batch $Batch"
} finally {
    if ($ownsMutex) {
        $mutex.ReleaseMutex()
    }
    $mutex.Dispose()
}
