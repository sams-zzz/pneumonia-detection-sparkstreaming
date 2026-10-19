#!/bin/bash
# Équivalent macOS/Linux de run-producer.ps1. Exemple : ./scripts/run-producer.sh producer.batch-size=10
cd "$(dirname "$0")/.." && sbt "producer/run $*"
