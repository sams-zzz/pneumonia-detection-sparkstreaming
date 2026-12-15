// =====================================================================================================
// FICHIER : modules/common/build.sbt
// RÔLE    : réglages sbt du module common (outils partagés par producer et consumer) : nom et bibliothèques.
// =====================================================================================================

name := "common"

libraryDependencies ++= Seq(
  "com.typesafe"   % "config"    % BuildSettings.typesafeConfig,
  "org.scalatest" %% "scalatest" % BuildSettings.scalaTestVersion % Test
)
