# Vérifie les prérequis Windows avant de lancer le pipeline.
# Usage : .\scripts\check-env.ps1
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$ok = $true

function Check($label, $condition, $hint) {
    if ($condition) { Write-Host "[OK]  $label" -ForegroundColor Green }
    else { Write-Host "[KO]  $label -> $hint" -ForegroundColor Red; $script:ok = $false }
}

$javaVersion = (& java -version 2>&1 | Select-Object -First 1) -as [string]
Check "Java : $javaVersion" ($javaVersion -match '"17\.') "Installez un JDK 17 (ex. Eclipse Temurin 17) et mettez-le dans JAVA_HOME / PATH"
Check "sbt disponible" ($null -ne (Get-Command sbt -ErrorAction SilentlyContinue)) "Installez sbt (https://www.scala-sbt.org/download)"
$hadoop = $env:HADOOP_HOME
Check "HADOOP_HOME défini ($hadoop)" ([bool]$hadoop) "Créez C:\hadoop\bin avec winutils.exe + hadoop.dll (Hadoop 3.3.x), puis HADOOP_HOME=C:\hadoop"
if ($hadoop) {
    Check "winutils.exe présent" (Test-Path (Join-Path $hadoop "bin\winutils.exe")) "Copiez winutils.exe dans $hadoop\bin"
    Check "hadoop.dll présent" (Test-Path (Join-Path $hadoop "bin\hadoop.dll")) "Copiez hadoop.dll dans $hadoop\bin"
}
Check ".venv Python présent" (Test-Path ".venv\Scripts\python.exe") "Lancez .\scripts\setup-python.ps1"
Check "Modèle models\classifier.keras" (Test-Path "models\classifier.keras") "Copiez le modèle exporté dans models\classifier.keras"

# Chemin du dataset tel que configuré
$line = Select-String -Path config.properties -Pattern '^producer\.source-dir=(.*)$' | Select-Object -First 1
$src = if ($line) { $line.Matches[0].Groups[1].Value.Trim() } else { "data/chest_xray/test" }
$srcPath = if ([System.IO.Path]::IsPathRooted($src)) { $src } else { Join-Path $Root $src }
Check "Source du Producer : $srcPath" (Test-Path $srcPath) "Corrigez producer.source-dir dans config.properties (utilisez des / )"

if ($ok) { Write-Host "`nEnvironnement prêt." -ForegroundColor Green } else { Write-Host "`nCorrigez les points KO ci-dessus." -ForegroundColor Yellow; exit 1 }
