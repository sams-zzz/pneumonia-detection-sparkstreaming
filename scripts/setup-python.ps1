# Crée l'environnement Python (.venv) et installe les dépendances du service ML et de Streamlit.
# Usage (PowerShell, n'importe quel dossier) :  .\scripts\setup-python.ps1
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

# TensorFlow n'existe pas pour Python 3.13+ sous toutes les plateformes : on vise 3.12, sinon 3.11.
$py = $null
foreach ($v in @("3.12", "3.11")) {
    & py "-$v" --version 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) { $py = $v; break }
}
if (-not $py) {
    Write-Error "Python 3.12 ou 3.11 introuvable. Installez-le depuis https://www.python.org/downloads/windows/ (cocher 'py launcher')."
}
Write-Host "Création de .venv avec Python $py"
& py "-$py" -m venv .venv
& .\.venv\Scripts\python.exe -m pip install --upgrade pip
& .\.venv\Scripts\python.exe -m pip install -r modules\ml-service\requirements.txt
& .\.venv\Scripts\python.exe -c "import tensorflow as tf, keras; print('TensorFlow', tf.__version__, '- Keras', keras.__version__)"
Write-Host "OK. Activez l'environnement avec : .\.venv\Scripts\Activate.ps1"
