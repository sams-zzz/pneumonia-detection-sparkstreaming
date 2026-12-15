# =====================================================================================================
# FICHIER : scripts/export-model.ps1
# RÔLE    : convertit models\classifier.keras en models\classifier.onnx (commande "export" de train_model.py).
# =====================================================================================================
# Étape 1 (une fois, et après chaque ré-entraînement) : exporte le modèle Keras au format ONNX.
# Le fichier models\classifier.onnx est ensuite chargé par le Consumer Spark (aucun service à lancer).
# Options : .\scripts\export-model.ps1 --model models\classifier_retrained.keras
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
& .\.venv\Scripts\python.exe modules\ml-service\train_model.py export @args
