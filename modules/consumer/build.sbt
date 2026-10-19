name := "consumer"

// Le client HTTP (java.net.http) est inclus dans Java 17 et Jackson est fourni par Spark :
// aucune dépendance supplémentaire n'est nécessaire pour appeler le service ML.
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % BuildSettings.sparkVersion,
  "org.apache.spark" %% "spark-sql"  % BuildSettings.sparkVersion,
  "org.scalatest"    %% "scalatest"  % BuildSettings.scalaTestVersion % Test
)

Compile / mainClass := Some("consumer.StreamingJob")
