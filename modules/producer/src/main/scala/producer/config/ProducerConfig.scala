package producer.config

import common.{FileUtils, PipelineConfig}

import java.nio.file.{Files, Path}

sealed trait RunMode
object RunMode {
  /** Envoie toutes les images pas encore envoyées, puis s'arrête. */
  case object Once extends RunMode
  /** Comme Once, puis continue de surveiller la source pour envoyer les nouvelles images qui y arrivent. */
  case object Loop extends RunMode

  def parse(raw: String): RunMode = raw.trim.toLowerCase match {
    case "once" => Once
    case "loop" => Loop
    case other  => throw new IllegalArgumentException(s"producer.mode='$other' invalide (valeurs possibles : once, loop)")
  }
}

final case class ProducerConfig(
  appName: String,
  master: String,
  sourceDir: Path,
  destinationDir: Path,
  batchSize: Int,
  intervalMs: Long,
  mode: RunMode,
  pollIntervalMs: Long,
  recursive: Boolean,
  extensions: Set[String],
  shuffle: Boolean,
  shuffleSeed: Option[Long],
  limit: Int,
  copyParallelism: Int,
  stateFile: Path,
  batchLogFile: Path
) {

  /** Liste des problèmes de configuration (vide si tout est correct). */
  def validate(): Seq[String] = {
    val errors = Seq.newBuilder[String]
    if (!Files.isDirectory(sourceDir))
      errors += s"producer.source-dir introuvable ou n'est pas un dossier : $sourceDir"
    if (batchSize <= 0) errors += s"producer.batch-size doit être > 0 (actuellement $batchSize)"
    if (intervalMs < 0) errors += s"producer.interval-ms doit être >= 0 (actuellement $intervalMs)"
    if (pollIntervalMs <= 0) errors += s"producer.poll-interval-ms doit être > 0 (actuellement $pollIntervalMs)"
    if (limit == 0 || limit < -1) errors += s"producer.limit doit valoir -1 (illimité) ou être > 0 (actuellement $limit)"
    if (copyParallelism <= 0) errors += s"producer.copy-parallelism doit être > 0 (actuellement $copyParallelism)"
    val unsupported = extensions -- FileUtils.DefaultImageExtensions
    if (extensions.isEmpty || unsupported.nonEmpty)
      errors += s"producer.extensions doit être un sous-ensemble de jpg,jpeg,png (reçu : ${extensions.mkString(",")})"
    // Si la destination est dans la source (ou l'inverse), le Producer relirait ses propres copies.
    if (destinationDir == sourceDir || destinationDir.startsWith(sourceDir) || sourceDir.startsWith(destinationDir))
      errors += s"La source ($sourceDir) et le répertoire surveillé ($destinationDir) ne doivent pas se chevaucher"
    errors.result()
  }

  def describe: String =
    s"""source       = $sourceDir
       |destination  = $destinationDir
       |lots         = $batchSize image(s) toutes les $intervalMs ms, mode=${mode.toString.toLowerCase}
       |extensions   = ${extensions.toSeq.sorted.mkString(",")} (récursif=$recursive)
       |ordre        = ${if (shuffle) s"aléatoire (graine=${shuffleSeed.getOrElse("aucune")})" else "alphabétique"}
       |limite       = ${if (limit < 0) "aucune" else limit}
       |état         = $stateFile""".stripMargin
}

object ProducerConfig {

  def from(c: PipelineConfig): ProducerConfig = ProducerConfig(
    appName         = c.string("producer.app-name"),
    master          = c.string("producer.master"),
    sourceDir       = c.path("producer.source-dir"),
    destinationDir  = c.path("pipeline.incoming-dir"),
    batchSize       = c.int("producer.batch-size"),
    intervalMs      = c.long("producer.interval-ms"),
    mode            = RunMode.parse(c.string("producer.mode")),
    pollIntervalMs  = c.long("producer.poll-interval-ms"),
    recursive       = c.boolean("producer.recursive"),
    extensions      = c.list("producer.extensions").map(_.toLowerCase.stripPrefix(".")).toSet,
    shuffle         = c.boolean("producer.shuffle"),
    shuffleSeed     = c.optLong("producer.shuffle-seed"),
    limit           = c.int("producer.limit"),
    copyParallelism = c.int("producer.copy-parallelism"),
    stateFile       = c.path("producer.state-file"),
    batchLogFile    = c.path("producer.batch-log-file")
  )

  /** Charge config.properties (+ surcharges `clé=valeur` passées en arguments). */
  def load(args: Seq[String] = Seq.empty): ProducerConfig = from(PipelineConfig.load(args))
}
