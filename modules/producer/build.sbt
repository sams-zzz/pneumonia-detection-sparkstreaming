// =====================================================================================================
// FICHIER : modules/producer/build.sbt
// RÔLE    : réglages sbt propres au module producer : son nom, ses bibliothèques et sa classe principale.
//           (Les réglages communs à tous les modules sont dans project/BuildSettings.scala.)
// =====================================================================================================

name := "producer"

// hadoop-common et slf4j-api ne sont plus déclarés : spark-core 3.5.0 les apporte déjà dans des versions
// compatibles (Hadoop 3.3.4), les redéclarer ne faisait que risquer un conflit de versions.
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % BuildSettings.sparkVersion,
  "org.scalatest"    %% "scalatest"  % BuildSettings.scalaTestVersion % Test
)

Compile / mainClass := Some("producer.FileProducer")
