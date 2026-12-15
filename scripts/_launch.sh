#!/bin/bash
# =====================================================================================================
# FICHIER : scripts/_launch.sh
# RÔLE    : bibliothèque bash (pas un script à lancer). Définit start_app : compile si besoin, puis lance
#           une classe Scala dans son propre processus Java.
# UTILISÉ PAR : run-consumer.sh, run-producer.sh, run-streaming.sh (chargé avec ". scripts/_launch.sh").
# =====================================================================================================
# Fonction commune à run-consumer.sh et run-producer.sh (équivalent de _launch.ps1).
# sbt ne sert qu'à compiler : deux "sbt …run" simultanés se bloquent. Chaque application a son propre processus Java.
start_app() {
  local launcher="target/benchmark/java-launch.args" main="$1"; shift
  if [ ! -f "$launcher" ] || [ -n "$(find modules project/*.scala project/build.properties build.sbt \
      \( -name '*.scala' -o -name '*.sbt' -o -name build.properties \) -not -path '*/src/test/*' -newer "$launcher")" ]; then
    echo "Compilation du projet (premier lancement ou code modifié)…"
    sbt "benchmark/run" && touch "$launcher" || return 1
  fi
  "${JAVA_HOME:+$JAVA_HOME/bin/}java" "@$launcher" "$main" "$@"
}
