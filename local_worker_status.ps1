[CmdletBinding()]
param()

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$projectRoot = $PSScriptRoot
$pythonPath = Join-Path $projectRoot ".venv\Scripts\python.exe"
$controlPath = Join-Path $projectRoot "worker_control.py"

if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw "Missing virtual-environment Python: $pythonPath"
}

& $pythonPath $controlPath status
exit $LASTEXITCODE
