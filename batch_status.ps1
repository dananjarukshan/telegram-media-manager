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
$controlPath = Join-Path $projectRoot "worker_control.py"

if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw "Missing virtual-environment Python: $pythonPath"
}

& $pythonPath $controlPath batch-status --batch $Batch
exit $LASTEXITCODE
