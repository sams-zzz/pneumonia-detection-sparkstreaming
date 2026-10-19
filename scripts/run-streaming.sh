#!/bin/bash
# Équivalent macOS/Linux de run-consumer.ps1 (nom d'origine conservé).
cd "$(dirname "$0")/.." && sbt "consumer/run $*"
