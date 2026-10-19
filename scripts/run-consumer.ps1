# Terminal 2 : Consumer Spark Structured Streaming. Attend que le service ML réponde, puis surveille data\incoming.
# Surcharges possibles : .\scripts\run-consumer.ps1 consumer.max-files-per-trigger=10
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$extra = ($args -join " ")
sbt "consumer/run $extra"
