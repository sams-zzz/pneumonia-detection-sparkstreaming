// =====================================================================================================
// FICHIER : modules/consumer/build.sbt
// RÔLE    : réglages sbt propres au module consumer : nom, bibliothèques (Spark SQL pour le streaming,
//           ONNX Runtime pour exécuter le modèle) et classe principale.
// =====================================================================================================

name := "consumer"

// onnxruntime : exécute dans la JVM le modèle exporté au format ONNX par le service ML (Python).
// Même version que le projet de référence ; elle lit les modèles jusqu'à l'opset 21 (le nôtre : opset 17).
libraryDependencies ++= Seq(
  "org.apache.spark"         %% "spark-core"  % BuildSettings.sparkVersion,
  "org.apache.spark"         %% "spark-sql"   % BuildSettings.sparkVersion,
  "com.microsoft.onnxruntime" % "onnxruntime" % BuildSettings.onnxRuntimeVersion,
  "org.scalatest"            %% "scalatest"   % BuildSettings.scalaTestVersion % Test
)

Compile / mainClass := Some("consumer.StreamingJob")
