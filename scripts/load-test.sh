#!/bin/bash
# Équivalent macOS/Linux de load-test.ps1. Usage : ./scripts/load-test.sh [images] [taille_lot]
cd "$(dirname "$0")/.." && sbt "producer/run producer.limit=${1:-200} producer.batch-size=${2:-50} producer.interval-ms=0 producer.shuffle-seed=42"
