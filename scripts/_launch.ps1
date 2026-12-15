# =====================================================================================================
# FICHIER : scripts/_launch.ps1
# ROLE    : bibliotheque PowerShell (pas un script a lancer). Definit Start-PipelineApp, qui compile le
#           projet si besoin (via sbt) puis lance une classe Scala dans un processus Java independant.
# UTILISE PAR : run-consumer.ps1 et run-producer.ps1 (charge avec ". _launch.ps1").
# =====================================================================================================
# Fonction commune a run-consumer.ps1 et run-producer.ps1 (ne pas lancer directement).
# sbt verrouille le projet tant qu'il tourne : deux "sbt ...run" simultanes se bloquent ("Create a new server?").
# sbt ne sert donc qu'a compiler ; chaque application tourne ensuite dans son propre processus Java.
function Start-PipelineApp([string]$MainClass, [string[]]$AppArgs) {
    $launcher = Join-Path (Get-Location) "target\benchmark\java-launch.args"

    # Un seul terminal compile a la fois ; l'autre attend puis reutilise le resultat.
    $mutex = New-Object System.Threading.Mutex($false, "pneumonia-pipeline-build")
    try { [void]$mutex.WaitOne() } catch [System.Threading.AbandonedMutexException] { }
    try {
        $sources = @(Get-ChildItem modules -Recurse -File -Include *.scala, *.sbt | Where-Object { $_.FullName -notmatch '\\src\\test\\' })
        $sources += @(Get-ChildItem build.sbt, project\*.scala, project\build.properties)
        $newest = ($sources | Sort-Object LastWriteTime | Select-Object -Last 1).LastWriteTime
        if (-not (Test-Path $launcher) -or (Get-Item $launcher).LastWriteTime -lt $newest) {
            Write-Host "Compilation du projet (premier lancement ou code modifie)..."
            Write-Host "Si sbt demande 'Create a new server?', fermez d'abord les autres sbt de ce projet."
            & sbt "benchmark/run"
            if ($LASTEXITCODE -ne 0) { throw "La compilation sbt a echoue." }
            if (-not (Test-Path $launcher)) { throw "Fichier de lancement absent : $launcher" }
            (Get-Item $launcher).LastWriteTime = Get-Date
        }
    } finally { $mutex.ReleaseMutex() }

    $java = "java"
    if ($env:JAVA_HOME) { $java = Join-Path $env:JAVA_HOME "bin\java.exe" }
    [Console]::OutputEncoding = [System.Text.Encoding]::UTF8
    & $java "@$launcher" $MainClass @AppArgs
}
