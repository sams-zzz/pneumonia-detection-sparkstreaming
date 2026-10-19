package consumer

import common.{FileUtils, PipelineConfig}

import java.net.URI
import java.nio.file.Path

/** Paramètres du service ML. Sérialisable : envoyé aux tâches Spark qui appellent l'API. */
final case class MlServiceSettings(
  baseUrl: String,
  requestBatchSize: Int,
  requestTimeoutMs: Long,
  maxRetries: Int,
  retryBackoffMs: Long,
  startupWaitSeconds: Int
)

/** Règles de validation locale des fichiers, avant tout appel au modèle. Sérialisable également. */
final case class ValidationSettings(maxFileBytes: Long, extensions: Set[String])

final case class ConsumerConfig(
  appName: String,
  master: String,
  incomingDir: Path,
  outputDir: Path,
  checkpointDir: Path,
  batchLogFile: Path,
  triggerIntervalMs: Long,
  maxFilesPerTrigger: Int,
  validation: ValidationSettings,
  ml: MlServiceSettings
) {

  def validate(): Seq[String] = {
    val errors = Seq.newBuilder[String]
    if (triggerIntervalMs <= 0) errors += s"consumer.trigger-interval-ms doit être > 0 (actuellement $triggerIntervalMs)"
    if (maxFilesPerTrigger <= 0) errors += s"consumer.max-files-per-trigger doit être > 0 (actuellement $maxFilesPerTrigger)"
    if (validation.maxFileBytes <= 0) errors += "consumer.max-file-bytes doit être > 0"
    if (validation.extensions.isEmpty || !validation.extensions.subsetOf(FileUtils.DefaultImageExtensions))
      errors += s"consumer.extensions doit être un sous-ensemble de jpg,jpeg,png (reçu : ${validation.extensions.mkString(",")})"
    if (ml.requestBatchSize <= 0) errors += "ml.request-batch-size doit être > 0"
    if (ml.requestTimeoutMs <= 0) errors += "ml.request-timeout-ms doit être > 0"
    if (ml.maxRetries < 0) errors += "ml.max-retries doit être >= 0"
    if (ml.startupWaitSeconds < 0) errors += "ml.startup-wait-seconds doit être >= 0"
    val uriOk = try {
      val u = URI.create(ml.baseUrl); (u.getScheme == "http" || u.getScheme == "https") && u.getHost != null
    } catch { case _: IllegalArgumentException => false }
    if (!uriOk) errors += s"ml.service-url invalide : '${ml.baseUrl}' (attendu : http://hôte:port)"
    if (outputDir.startsWith(incomingDir) || checkpointDir.startsWith(incomingDir))
      errors += "output et checkpoint ne doivent pas être à l'intérieur du répertoire surveillé"
    errors.result()
  }

  def describe: String =
    s"""répertoire surveillé = $incomingDir
       |résultats            = $outputDir
       |checkpoint           = $checkpointDir
       |déclenchement        = toutes les $triggerIntervalMs ms, au plus $maxFilesPerTrigger fichier(s) par micro-batch
       |service ML           = ${ml.baseUrl} (lots de ${ml.requestBatchSize} images, ${ml.maxRetries} nouvelle(s) tentative(s))""".stripMargin
}

object ConsumerConfig {

  def from(c: PipelineConfig): ConsumerConfig = ConsumerConfig(
    appName            = c.string("consumer.app-name"),
    master             = c.string("consumer.master"),
    incomingDir        = c.path("pipeline.incoming-dir"),
    outputDir          = c.path("pipeline.output-dir"),
    checkpointDir      = c.path("consumer.checkpoint-dir"),
    batchLogFile       = c.path("consumer.batch-log-file"),
    triggerIntervalMs  = c.long("consumer.trigger-interval-ms"),
    maxFilesPerTrigger = c.int("consumer.max-files-per-trigger"),
    validation = ValidationSettings(
      maxFileBytes = c.long("consumer.max-file-bytes"),
      extensions   = c.list("consumer.extensions").map(_.toLowerCase.stripPrefix(".")).toSet
    ),
    ml = MlServiceSettings(
      baseUrl            = c.string("ml.service-url").stripSuffix("/"),
      requestBatchSize   = c.int("ml.request-batch-size"),
      requestTimeoutMs   = c.long("ml.request-timeout-ms"),
      maxRetries         = c.int("ml.max-retries"),
      retryBackoffMs     = c.long("ml.retry-backoff-ms"),
      startupWaitSeconds = c.int("ml.startup-wait-seconds")
    )
  )

  def load(args: Seq[String]): ConsumerConfig = from(PipelineConfig.load(args))
}
