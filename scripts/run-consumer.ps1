# =====================================================================================================
# FICHIER : scripts/run-consumer.ps1
# RÔLE    : lance le Consumer Spark (classe consumer.StreamingJob) via la fonction de _launch.ps1.
# =====================================================================================================
# Terminal 1 : Consumer Spark Structured Streaming. Charge models\classifier.onnx (ONNX Runtime), puis surveille data\incoming.
# Surcharges possibles : .\scripts\run-consumer.ps1 consumer.trigger-interval-ms=500 consumer.max-files-per-trigger=10
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
. "$PSScriptRoot\_launch.ps1"
Start-PipelineApp "consumer.StreamingJob" $args
