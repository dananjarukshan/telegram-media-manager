[CmdletBinding()]
param(
    [ValidatePattern('^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$')]
    [string]$BatchName = "main_200_batch"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$projectRoot = $PSScriptRoot
$pythonPath = Join-Path $projectRoot ".venv\Scripts\python.exe"
$workerPath = Join-Path $projectRoot "worker.py"
$controlPath = Join-Path $projectRoot "worker_control.py"
$runtimePath = Join-Path $projectRoot "logs\local_workers"
$powershellPath = (Get-Command powershell.exe -ErrorAction Stop).Source

if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw "Missing virtual-environment Python: $pythonPath"
}
if (-not (Test-Path -LiteralPath $workerPath -PathType Leaf)) {
    throw "Missing worker entry point: $workerPath"
}

& $pythonPath $controlPath preflight-local --batch $BatchName
if ($LASTEXITCODE -ne 0) {
    throw "Local worker preflight failed. No workers were started."
}

New-Item -ItemType Directory -Path $runtimePath -Force | Out-Null
$worker1StopFile = Join-Path $runtimePath "worker-1.stop"
Remove-Item -LiteralPath $worker1StopFile -Force `
    -ErrorAction SilentlyContinue

function ConvertTo-PowerShellLiteral {
    param([Parameter(Mandatory)][string]$Value)
    return "'" + $Value.Replace("'", "''") + "'"
}

function Start-LocalWorker {
    param(
        [Parameter(Mandatory)][string]$WorkerId,
        [Parameter(Mandatory)][string]$Account,
        [Parameter(Mandatory)][string]$StopFile,
        [Parameter(Mandatory)][string]$Batch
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
        -ArgumentList @("-NoLogo", "-NoProfile", "-EncodedCommand", $encodedCommand) `
        -WorkingDirectory $projectRoot -PassThru
    Write-Host "Started $WorkerId ($Account) in PowerShell PID $($process.Id)."
}

Start-LocalWorker -WorkerId "worker-1" -Account "account1" `
    -StopFile $worker1StopFile -Batch $BatchName

Write-Host "The local account1 worker was launched for batch $BatchName."
Write-Host "Status: .\local_worker_status.ps1"
Write-Host "Stop:   .\stop_local_workers.ps1"
