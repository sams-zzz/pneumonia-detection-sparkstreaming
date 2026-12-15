#!/bin/bash
# FICHIER : scripts/reset-pipeline.sh — RÔLE : vide les dossiers produits par le pipeline (macOS/Linux).
# Équivalent macOS/Linux de reset-pipeline.ps1 : remet le pipeline à zéro (images déposées, résultats,
# checkpoints, journaux). Ne touche jamais au dataset, au modèle, aux métriques ni aux résultats de benchmark.
cd "$(dirname "$0")/.." || exit 1
targets="data/incoming output/predictions output/aggregates checkpoint/consumer checkpoint/producer logs"
echo "Seront supprimés :"; for t in $targets; do echo "  $PWD/$t"; done
read -r -p "Confirmer (o/N) ? " answer
[ "$answer" = "o" ] || { echo "Annulé."; exit 0; }
for t in $targets; do rm -rf "$t"; mkdir -p "$t"; done
echo "Pipeline réinitialisé."
