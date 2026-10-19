// Build multi-module : common (utilitaires partagés), producer (Spark Core), consumer (Structured Streaming).
// Les réglages partagés (versions, options JVM pour Spark sur Java 17) sont dans project/BuildSettings.scala,
// les dépendances propres à chaque module restent dans modules/<module>/build.sbt.

ThisBuild / scalaVersion := BuildSettings.scalaVersion
ThisBuild / version      := "0.2.0"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked")

lazy val common = project.in(file("modules/common"))

lazy val producer = project.in(file("modules/producer"))
  .dependsOn(common)
  .settings(BuildSettings.sparkRunSettings)

lazy val consumer = project.in(file("modules/consumer"))
  .dependsOn(common)
  .settings(BuildSettings.sparkRunSettings)

// Projet racine : `sbt compile` / `sbt test` à la racine traitent les trois modules.
lazy val root = project.in(file("."))
  .aggregate(common, producer, consumer)
  .settings(
    name := "spark-streaming-pneumonia",
    publish / skip := true
  )
