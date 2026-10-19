name := "producer"

// hadoop-common et slf4j-api ne sont plus déclarés : spark-core 3.5.0 les apporte déjà dans des versions
// compatibles (Hadoop 3.3.4), les redéclarer ne faisait que risquer un conflit de versions.
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % BuildSettings.sparkVersion,
  "org.scalatest"    %% "scalatest"  % BuildSettings.scalaTestVersion % Test
)

Compile / mainClass := Some("producer.FileProducer")
