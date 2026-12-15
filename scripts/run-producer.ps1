# =====================================================================================================
# FICHIER : scripts/run-producer.ps1
# RÔLE    : lance le Producer (classe producer.FileProducer) via la fonction de _launch.ps1.
# =====================================================================================================
# Terminal 3 : Producer (publie les images par lots dans data\incoming, à cadence fixe).
# Exemples :
#   .\scripts\run-producer.ps1
#   .\scripts\run-producer.ps1 producer.batch-size=10 producer.interval-ms=1000
#   .\scripts\run-producer.ps1 --reset            (oublie l'historique et renvoie tout)
#   .\scripts\run-producer.ps1 producer.loop=true producer.max-images=1000   (rejoue le dataset en boucle)
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
. "$PSScriptRoot\_launch.ps1"
Start-PipelineApp "producer.FileProducer" $args
