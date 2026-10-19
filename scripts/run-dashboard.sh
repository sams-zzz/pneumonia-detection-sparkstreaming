#!/bin/bash
cd "$(dirname "$0")/.." && .venv/bin/python -m streamlit run modules/dashboard/app.py
