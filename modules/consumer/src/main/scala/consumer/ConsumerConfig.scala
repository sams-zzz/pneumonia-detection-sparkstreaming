// =====================================================================================================
// FICHIER : ConsumerConfig.scala (module consumer)
// RÔLE    : regrouper les réglages du Consumer (sections consumer.*, pipeline.* et ml.min-image-side de
//           config.properties) dans des objets typés, les vérifier (validate) et les afficher (describe).
//           Les réglages envoyés aux tâches Spark sont dans de petites classes sérialisables à part.
// UTILISÉ PAR : StreamingJob, BatchInference, Aggregations, ModelBenchmark.
// =====================================================================================================

package consumer

import common.{FileUtils, PipelineConfig}

import java.nio.file.Path

/** Paramètres de l'inférence (modèle ONNX). Sérialisable : envoyé aux tâches Spark.
  * Le chemin est une String (java.nio.file.Path n'est pas sérialisable). */
final case class InferenceSettings(
  modelPath: String,
  batchSize: Int,          // images prédites en un seul appel au modèle (par tâche Spark)
  onnxThreads: Int,        // threads ONNX Runtime par appel (0 = défaut ONNX Runtime : tous les cœurs)
  minImageSide: Int,       // images plus petites rejetées (IMAGE_TOO_SMALL), comme à l'entraînement
  modelWaitSeconds: Int    // au démarrage, attente du fichier .onnx s'il n'est pas encore exporté
)

/** Règles de validation locale des fichiers, avant le décodage. Sérialisable également. */
final case class ValidationSettings(maxFileBytes: Long, extensions: Set[String])

/** Agrégations en temps d'événement (fenêtres + watermark), calculées sur les résultats du Consumer. */
final case class AggregationSettings(
  enabled: Boolean,
  dir: Path,               // window_counts.csv et stats_by_label.csv
  windowDuration: String,  // ex. "10 seconds"
  watermark: String,       // ex. "30 seconds" : retard maximal accepté pour une image
  triggerMs: Long
)

final case class ConsumerConfig(
  appName: String,
  master: String,
  incomingDir: Path,
  outputDir: Path,
  checkpointDir: Path,
  batchLogFile: Path,
  triggerIntervalMs: Long,
  maxFilesPerTrigger: Int,
  shufflePartitions: Int,
  validation: ValidationSettings,
  inference: InferenceSettings,
  aggregations: AggregationSettings,
  readyFile: Option[Path]  // écrit quand les requêtes sont démarrées (utilisé par le benchmark)
) {

  def validate(): Seq[String] = {
    val errors = Seq.newBuilder[String]
    if (triggerIntervalMs <= 0) errors += s"consumer.trigger-interval-ms doit être > 0 (actuellement $triggerIntervalMs)"
    if (maxFilesPerTrigger <= 0) errors += s"consumer.max-files-per-trigger doit être > 0 (actuellement $maxFilesPerTrigger)"
    if (shufflePartitions <= 0) errors += "consumer.shuffle-partitions doit être > 0"
    if (validation.maxFileBytes <= 0) errors += "consumer.max-file-bytes doit être > 0"
    if (validation.extensions.isEmpty || !validation.extensions.subsetOf(FileUtils.DefaultImageExtensions))
      errors += s"consumer.extensions doit être un sous-ensemble de jpg,jpeg,png (reçu : ${validation.extensions.mkString(",")})"
    if (inference.batchSize <= 0) errors += "consumer.inference-batch-size doit être > 0"
    if (inference.onnxThreads < 0) errors += "consumer.onnx-threads doit être >= 0 (0 = défaut ONNX Runtime)"
    if (inference.minImageSide < 0) errors += "ml.min-image-side doit être >= 0"
    if (inference.modelWaitSeconds < 0) errors += "consumer.model-wait-seconds doit être >= 0"
    if (!inference.modelPath.toLowerCase.endsWith(".onnx"))
      errors += s"pipeline.onnx-model-path doit désigner un fichier .onnx (reçu : ${inference.modelPath})"
    if (aggregations.triggerMs <= 0) errors += "consumer.aggregates-trigger-ms doit être > 0"
    Seq("consumer.window-duration" -> aggregations.windowDuration, "consumer.watermark" -> aggregations.watermark)
      .filterNot { case (_, v) => ConsumerConfig.DurationPattern.matches(v.trim.toLowerCase) }
      .foreach { case (k, v) => errors += s"$k invalide : '$v' (attendu par ex. « 10 seconds » ou « 1 minute »)" }
    // Répertoires séparés : sinon Spark lirait ses propres résultats ou checkpoints comme des images.
    val dirs = Seq("pipeline.output-dir" -> outputDir, "consumer.checkpoint-dir" -> checkpointDir,
      "pipeline.aggregates-dir" -> aggregations.dir)
    dirs.foreach { case (k, d) =>
      if (d.startsWith(incomingDir) || incomingDir.startsWith(d)) errors += s"$k ($d) et le répertoire surveillé ($incomingDir) doivent être séparés"
    }
    if (checkpointDir.startsWith(outputDir) || aggregations.dir.startsWith(outputDir))
      errors += s"checkpoint et agrégats ne doivent pas être à l'intérieur de pipeline.output-dir ($outputDir)"
    errors.result()
  }

  def describe: String =
    s"""répertoire surveillé = $incomingDir
       |résultats            = $outputDir (Parquet, writeStream.format("parquet"))
       |checkpoint           = $checkpointDir
       |déclenchement        = toutes les $triggerIntervalMs ms, au plus $maxFilesPerTrigger fichier(s) par micro-batch
       |modèle ONNX          = ${inference.modelPath} (lots de ${inference.batchSize} images, ${if (inference.onnxThreads == 0) "threads ONNX par défaut" else s"${inference.onnxThreads} thread(s) ONNX"})
       |agrégations          = ${if (aggregations.enabled) s"fenêtres de ${aggregations.windowDuration}, watermark ${aggregations.watermark} -> ${aggregations.dir}" else "désactivées"}
       |métriques            = $batchLogFile""".stripMargin
}

object ConsumerConfig {

  val DurationPattern = """^\d+\s+(millisecond|milliseconds|second|seconds|minute|minutes|hour|hours)$""".r

  def from(c: PipelineConfig): ConsumerConfig = ConsumerConfig(
    appName            = c.string("consumer.app-name"),
    master             = c.string("consumer.master"),
    incomingDir        = c.path("pipeline.incoming-dir"),
    outputDir          = c.path("pipeline.output-dir"),
    checkpointDir      = c.path("consumer.checkpoint-dir"),
    batchLogFile       = c.path("consumer.batch-log-file"),
    triggerIntervalMs  = c.long("consumer.trigger-interval-ms"),
    maxFilesPerTrigger = c.int("consumer.max-files-per-trigger"),
    shufflePartitions  = c.int("consumer.shuffle-partitions"),
    validation = ValidationSettings(
      maxFileBytes = c.long("consumer.max-file-bytes"),
      extensions   = c.list("consumer.extensions").map(_.toLowerCase.stripPrefix(".")).toSet
    ),
    inference = InferenceSettings(
      modelPath        = c.path("pipeline.onnx-model-path").toString,
      batchSize        = c.int("consumer.inference-batch-size"),
      onnxThreads      = c.int("consumer.onnx-threads"),
      minImageSide     = c.int("ml.min-image-side"),
      modelWaitSeconds = c.int("consumer.model-wait-seconds")
    ),
    aggregations = AggregationSettings(
      enabled        = c.boolean("consumer.aggregations"),
      dir            = c.path("pipeline.aggregates-dir"),
      windowDuration = c.string("consumer.window-duration"),
      watermark      = c.string("consumer.watermark"),
      triggerMs      = c.long("consumer.aggregates-trigger-ms")
    ),
    readyFile = c.optPath("consumer.ready-file")
  )

  def load(args: Seq[String]): ConsumerConfig = from(PipelineConfig.load(args))
}
