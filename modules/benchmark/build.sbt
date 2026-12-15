// =====================================================================================================
// FICHIER : modules/benchmark/build.sbt
// RÔLE    : réglages sbt du module benchmark (qui ne contient que WriteLauncher) : nom, classe principale, et
//           transmission à WriteLauncher de la vraie liste des .jar.
// =====================================================================================================

name := "benchmark"

// Aucune dépendance propre : tout vient de producer et consumer (dependsOn dans build.sbt).
Compile / mainClass := Some("benchmark.WriteLauncher")

// `run` copie le classpath dans target/bg-jobs, supprimé quand sbt se termine. On transmet donc à WriteLauncher
// les vrais chemins des .jar, dans un fichier (trop longs pour une ligne de commande Windows).
Compile / run / javaOptions += Def.uncached {
  val converter = fileConverter.value
  val jars = (Runtime / fullClasspathAsJars).value.map(a => converter.toPath(a.data).toAbsolutePath.toString)
  val file = (ThisBuild / baseDirectory).value / "target" / "benchmark" / "classpath.txt"
  IO.writeLines(file, jars)
  s"-Dlauncher.classpath-file=$file"
}
