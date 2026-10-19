# Terminal 1 : API d'inférence (charge models\classifier.keras une seule fois). Ctrl+C pour arrêter.
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
& .\.venv\Scripts\python.exe modules\ml-service\app.py
