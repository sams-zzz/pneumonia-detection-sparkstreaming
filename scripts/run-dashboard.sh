#!/bin/bash
# FICHIER : scripts/run-dashboard.sh — RÔLE : lance le tableau de bord Streamlit (macOS/Linux), http://localhost:8501.
cd "$(dirname "$0")/.." && .venv/bin/python -m streamlit run modules/dashboard/app.py
