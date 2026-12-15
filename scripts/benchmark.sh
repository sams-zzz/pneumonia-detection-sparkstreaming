#!/bin/bash
# FICHIER : scripts/benchmark.sh — RÔLE : lance run_benchmark.py avec le Python du .venv (macOS/Linux).
# Équivalent macOS/Linux de benchmark.ps1. Exemple : ./scripts/benchmark.sh --quick
cd "$(dirname "$0")/.." && .venv/bin/python modules/benchmark/run_benchmark.py "$@"
