#!/bin/bash
# FICHIER : scripts/send-image.sh — RÔLE : démo en direct, envoie des images via send_image.py (macOS/Linux).
# Équivalent macOS/Linux de send-image.ps1. Exemple : ./scripts/send-image.sh data/chest_xray/test/NORMAL/IM-0001-0001.jpeg
imgs=(); for f in "$@"; do imgs+=("$(cd "$(dirname "$f")" && pwd)/$(basename "$f")"); done
cd "$(dirname "$0")/.." && .venv/bin/python modules/dashboard/send_image.py "${imgs[@]}"
