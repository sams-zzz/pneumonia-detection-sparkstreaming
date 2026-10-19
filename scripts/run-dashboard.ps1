# Terminal 4 : tableau de bord Streamlit (http://localhost:8501).
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
& .\.venv\Scripts\python.exe -m streamlit run modules\dashboard\app.py
