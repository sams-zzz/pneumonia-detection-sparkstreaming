#!/bin/bash
# FICHIER : scripts/run-consumer.sh — RÔLE : lance le Consumer Spark (macOS/Linux).
# Équivalent macOS/Linux de run-consumer.ps1. Exemple : ./scripts/run-consumer.sh consumer.trigger-interval-ms=500
cd "$(dirname "$0")/.." && . scripts/_launch.sh && start_app consumer.StreamingJob "$@"
