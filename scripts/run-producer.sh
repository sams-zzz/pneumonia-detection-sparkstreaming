#!/bin/bash
# FICHIER : scripts/run-producer.sh — RÔLE : lance le Producer (macOS/Linux).
# Équivalent macOS/Linux de run-producer.ps1. Exemple : ./scripts/run-producer.sh producer.batch-size=10
cd "$(dirname "$0")/.." && . scripts/_launch.sh && start_app producer.FileProducer "$@"
