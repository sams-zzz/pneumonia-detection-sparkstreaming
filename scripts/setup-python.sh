#!/bin/bash
# FICHIER : scripts/setup-python.sh — RÔLE : crée .venv et installe les dépendances Python (macOS/Linux).
# Équivalent macOS/Linux de setup-python.ps1 : crée .venv (Python 3.12 ou 3.11) et installe les dépendances.
cd "$(dirname "$0")/.." || exit 1
PY=$(command -v python3.12 || command -v python3.11) || { echo "Python 3.12 ou 3.11 introuvable"; exit 1; }
"$PY" -m venv .venv && .venv/bin/python -m pip install --upgrade pip && .venv/bin/python -m pip install -r modules/ml-service/requirements.txt
.venv/bin/python -c "import tensorflow as tf, keras, onnxruntime; print('TensorFlow', tf.__version__, '- Keras', keras.__version__, '- onnxruntime', onnxruntime.__version__)"
