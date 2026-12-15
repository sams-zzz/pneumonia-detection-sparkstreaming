# =====================================================================================================
# FICHIER : scripts/run-dashboard.ps1
# RÔLE    : lance la page web Streamlit (modules\dashboard\app.py) avec le Python du .venv.
# =====================================================================================================
# Terminal 2 : tableau de bord Streamlit (http://localhost:8501).
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
& .\.venv\Scripts\python.exe -m streamlit run modules\dashboard\app.py
