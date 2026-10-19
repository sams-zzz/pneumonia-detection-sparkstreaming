# Terminal 3 : Producer (copie les images par lots dans data\incoming).
# Exemples :
#   .\scripts\run-producer.ps1
#   .\scripts\run-producer.ps1 producer.batch-size=10 producer.interval-ms=1000
#   .\scripts\run-producer.ps1 --reset            (oublie l'historique et renvoie tout)
#   .\scripts\run-producer.ps1 producer.mode=loop
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$extra = ($args -join " ")
sbt "producer/run $extra"
