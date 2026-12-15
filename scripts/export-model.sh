#!/bin/bash
# FICHIER : scripts/export-model.sh — RÔLE : export Keras -> ONNX avec le Python du .venv (macOS/Linux).
# Équivalent macOS/Linux de export-model.ps1 : Keras -> models/classifier.onnx (chargé par le Consumer).
cd "$(dirname "$0")/.." && .venv/bin/python modules/ml-service/train_model.py export "$@"
