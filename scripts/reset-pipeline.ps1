# Remet le pipeline à zéro pour une nouvelle démonstration :
# supprime les images déposées, les résultats, les checkpoints et les journaux.
# Ne touche JAMAIS au dataset original, au modèle ni aux métriques (artifacts).
# Arrêtez le Consumer et le Producer avant de lancer ce script.
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$targets = @("data\incoming", "output\predictions", "checkpoint\consumer", "checkpoint\producer", "logs")
Write-Host "Seront supprimés :" ; $targets | ForEach-Object { Write-Host "  $Root\$_" }
$answer = Read-Host "Confirmer (o/N) ?"
if ($answer -ne "o") { Write-Host "Annulé."; exit 0 }
foreach ($t in $targets) {
    if (Test-Path $t) { Remove-Item -Recurse -Force $t }
    New-Item -ItemType Directory -Force $t | Out-Null
}
Write-Host "Pipeline réinitialisé."
