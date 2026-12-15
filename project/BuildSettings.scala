// =====================================================================================================
// FICHIER : project/BuildSettings.scala
// RÔLE    : réglages sbt partagés par tous les modules : versions des bibliothèques, et options Java
//           nécessaires pour faire tourner Spark 3.5 sur Java 17. Utilisé par build.sbt et modules/*/build.sbt.
// =====================================================================================================

import sbt.*
import sbt.Keys.*

/** Réglages partagés par tous les modules (versions et options JVM). */
object BuildSettings {
  val scalaVersion     = "2.13.12"
  val sparkVersion     = "3.5.0"
  val typesafeConfig   = "1.4.3"
  val scalaTestVersion = "3.2.19"
  val onnxRuntimeVersion = "1.19.2"

  /** Spark 3.5 accède à des classes internes du JDK : sous Java 17, il faut les "ouvrir" explicitement,
    * sinon on obtient des IllegalAccessError (ex. sun.nio.ch.DirectBuffer). Liste reprise de
    * org.apache.spark.launcher.JavaModuleOptions (ce que spark-submit ajoute automatiquement). */
  val sparkJava17Options: Seq[String] = Seq(
    "-XX:+IgnoreUnrecognizedVMOptions",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
    "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    "-Djdk.reflect.useDirectMethodHandle=false"
  )

  /** `run` et `test` dans une JVM séparée (fork) : indispensable pour passer les options Java 17 à Spark
    * et pour que Spark ne partage pas le classloader de sbt. Le répertoire de travail est la racine du
    * projet, ce qui permet de trouver config.properties sans chemin absolu. */
  val sparkRunSettings: Seq[Def.Setting[?]] = Seq(
    Compile / run / fork          := true,
    Compile / run / baseDirectory := (ThisBuild / baseDirectory).value,
    Compile / run / javaOptions  ++= sparkJava17Options ++ Seq("-Xmx2g"),
    Compile / run / outputStrategy := Some(StdoutOutput),
    Test / fork                   := true,
    Test / javaOptions           ++= sparkJava17Options ++ Seq("-Xmx2g"),
    // sbt 2 met les classes dans un .jar par defaut ; les tests lisent leurs ressources comme des fichiers.
    Test / exportJars             := false,
    Test / parallelExecution      := false
  )
}
