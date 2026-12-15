// =====================================================================================================
// FICHIER : WriteLauncher.scala (module benchmark) — programme "benchmark.WriteLauncher"
// RÔLE    : écrire une seule fois le fichier target/benchmark/java-launch.args (options Java + liste de
//           toutes les bibliothèques). Ensuite, Producer et Consumer se lancent directement avec
//           "java @target/benchmark/java-launch.args <classe>" : rapide, et sans conflit entre deux sbt.
// LANCÉ PAR : sbt "benchmark/run", appelé automatiquement par scripts/_launch.ps1 / _launch.sh et run_benchmark.py.
// =====================================================================================================

package benchmark

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._

/** Prépare le lancement rapide du Producer et du Consumer pour les benchmarks.
  *
  * Un benchmark lance le Producer et le Consumer des dizaines de fois (une fois par expérience et par
  * répétition). Passer par sbt à chaque fois coûterait ~30 s et deux sbt simultanés se gênent. On écrit donc,
  * une seule fois, un fichier d'arguments Java (`@fichier`, Java 9+) contenant :
  *   - les options de la JVM de ce programme (les --add-opens nécessaires à Spark sous Java 17, -Xmx…),
  *     reprises de BuildSettings.sparkJava17Options car sbt lance ce programme avec `fork := true` ;
  *   - le classpath complet (Spark, ONNX Runtime, Producer, Consumer), qui est celui de ce programme.
  * Le script de benchmark lance ensuite `java @target/benchmark/java-launch.args consumer.StreamingJob …`.
  *
  * Lancement : sbt "benchmark/run"   (le script de benchmark le fait tout seul si le fichier manque)
  */
object WriteLauncher {

  def main(args: Array[String]): Unit = {
    val out = Paths.get(args.headOption.getOrElse("target/benchmark/java-launch.args")).toAbsolutePath
    val jvmOptions = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filterNot(o => o.startsWith("-agentlib") || o.startsWith("-javaagent") || o.startsWith("-Xdebug") ||
        o.startsWith("-Dfile.encoding") || o.startsWith("-Dlauncher."))
    // Slashs "/" : acceptés par Java sur tous les systèmes, et l'antislash est un caractère d'échappement
    // dans les fichiers d'arguments.
    // sbt fournit les vrais chemins des .jar (modules/benchmark/build.sbt) : ceux de ce processus sont temporaires.
    val realClasspath = Option(System.getProperty("launcher.classpath-file")).map { f =>
      Files.readAllLines(Paths.get(f), StandardCharsets.UTF_8).asScala.mkString(java.io.File.pathSeparator)
    }
    val classpath = realClasspath.getOrElse(expandPathingJar(System.getProperty("java.class.path"))).replace('\\', '/')
    val lines = (jvmOptions :+ "-Dfile.encoding=UTF-8" :+ "-cp" :+ classpath).map(quote)
    Files.createDirectories(out.getParent)
    Files.write(out, lines.asJava, StandardCharsets.UTF_8)
    println(s"Fichier de lancement écrit : $out (${classpath.split(java.io.File.pathSeparator).length} entrées de classpath)")
  }

  /** Certains lanceurs passent le classpath via un unique "pathing jar" (attribut Class-Path du manifeste),
    * souvent temporaire. Dans ce cas on recopie les vraies entrées pour que le fichier reste valable. */
  private def expandPathingJar(classpath: String): String = {
    val entries = classpath.split(java.io.File.pathSeparator).filter(_.nonEmpty)
    if (entries.length != 1 || !entries(0).toLowerCase.endsWith(".jar")) classpath
    else scala.util.Try {
      val jar = new java.util.jar.JarFile(entries(0))
      try Option(jar.getManifest).flatMap(m => Option(m.getMainAttributes.getValue("Class-Path"))) finally jar.close()
    }.toOption.flatten match {
      case Some(cp) if cp.trim.nonEmpty =>
        val base = new java.io.File(entries(0)).getAbsoluteFile.getParentFile.toURI
        cp.trim.split("\\s+").map(u => new java.io.File(base.resolve(u)).getAbsolutePath).mkString(java.io.File.pathSeparator)
      case _ => classpath
    }
  }

  private def quote(s: String): String = if (s.exists(c => c == ' ' || c == '"')) "\"" + s.replace("\"", "\\\"") + "\"" else s
}
