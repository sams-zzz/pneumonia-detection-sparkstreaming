#!/bin/bash
# FICHIER : scripts/run-streaming.sh — RÔLE : identique à run-consumer.sh (ancien nom gardé pour compatibilité).
# Équivalent macOS/Linux de run-consumer.ps1 (nom d'origine conservé).
cd "$(dirname "$0")/.." && . scripts/_launch.sh && start_app consumer.StreamingJob "$@"
