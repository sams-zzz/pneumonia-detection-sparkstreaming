# =====================================================================================================
# FICHIER : scripts/benchmark.ps1
# RÔLE    : raccourci Windows pour lancer le benchmark Python (run_benchmark.py) avec le Python du .venv.
# =====================================================================================================
# Benchmarks du pipeline (débit réel en images/s, latence de bout en bout) : voir modules\benchmark\run_benchmark.py.
# Arrêtez d'abord le Consumer et le Producer "normaux" (le benchmark lance les siens, avec des dossiers séparés).
# Exemples :
#   .\scripts\benchmark.ps1 --quick                 vérification rapide (1 répétition, 100 images max)
#   .\scripts\benchmark.ps1                         plan complet (modules\benchmark\plan.csv, 3 répétitions)
#   .\scripts\benchmark.ps1 --phase P1 --model      une phase + benchmark du modèle seul
#   .\scripts\benchmark.ps1 --model-only            modèle seul (prétraitement + ONNX, sans Spark)
#   .\scripts\benchmark.ps1 --rebuild-launcher      après une modification du code Scala
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
& .\.venv\Scripts\python.exe modules\benchmark\run_benchmark.py @args
