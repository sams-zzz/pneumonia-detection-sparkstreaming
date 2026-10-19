# Test de charge : envoie N images (défaut 200) par gros lots sans pause, en ordre reproductible.
# Le Consumer et le service ML doivent tourner. Comparez ensuite débit et latence dans Streamlit.
# Usage : .\scripts\load-test.ps1 [-Images 200] [-BatchSize 50]
param([int]$Images = 200, [int]$BatchSize = 50)
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
sbt "producer/run producer.limit=$Images producer.batch-size=$BatchSize producer.interval-ms=0 producer.shuffle-seed=42"
