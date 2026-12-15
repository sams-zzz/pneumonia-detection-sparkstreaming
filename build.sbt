// =====================================================================================================
// FICHIER : build.sbt (racine du projet)
// RÔLE    : décrire le projet Scala pour sbt : quels modules existent, où ils sont, et qui dépend de qui.
//           "sbt compile" / "sbt test" à la racine traitent tous les modules.
// =====================================================================================================

// Build multi-module : common (utilitaires partagés), producer (Spark Core), consumer (Structured Streaming),
// benchmark (lancement rapide des expériences de performance).
// Les réglages partagés (versions, options JVM pour Spark sur Java 17) sont dans project/BuildSettings.scala,
// les dépendances propres à chaque module restent dans modules/<module>/build.sbt.

ThisBuild / scalaVersion := BuildSettings.scalaVersion
ThisBuild / version      := "0.3.0"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked")

lazy val common = project.in(file("modules/common"))

lazy val producer = project.in(file("modules/producer"))
  .dependsOn(common)
  .settings(BuildSettings.sparkRunSettings)

lazy val consumer = project.in(file("modules/consumer"))
  .dependsOn(common)
  .settings(BuildSettings.sparkRunSettings)

// Ne contient que WriteLauncher : son classpath = Producer + Consumer, réutilisé par modules/benchmark/run_benchmark.py.
lazy val benchmark = project.in(file("modules/benchmark"))
  .dependsOn(producer, consumer)
  .settings(BuildSettings.sparkRunSettings)

// Projet racine : `sbt compile` / `sbt test` à la racine traitent tous les modules.
lazy val root = project.in(file("."))
  .aggregate(common, producer, consumer, benchmark)
  .settings(
    name := "spark-streaming-pneumonia",
    publish / skip := true
  )
