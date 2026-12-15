# =====================================================================================================
# FICHIER : scripts/send-image.ps1
# ROLE    : demo en direct. Envoie une ou plusieurs images via modules\dashboard\send_image.py, qui les
#           depose proprement dans data\incoming et chronometre leur traitement par le Consumer.
# =====================================================================================================
# Demo "une image en direct" : depose une ou plusieurs images dans data\incoming et affiche le temps de chaque etape.
# Le Consumer doit tourner (run-consumer.ps1). Exemple :
#   .\scripts\send-image.ps1 data\chest_xray\test\PNEUMONIA\person1_virus_6.jpeg
$ErrorActionPreference = "Stop"
$images = @($args | ForEach-Object { (Resolve-Path $_).Path })
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$env:PYTHONIOENCODING = "utf-8"
& .\.venv\Scripts\python.exe modules\dashboard\send_image.py @images
