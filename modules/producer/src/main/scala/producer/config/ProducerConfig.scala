// =====================================================================================================
// FICHIER : ProducerConfig.scala (module producer)
// RÔLE    : regrouper tous les réglages du Producer (section producer.* de config.properties) dans un objet
//           typé, les vérifier (validate) et les afficher (describe).
// UTILISÉ PAR : FileProducer.main.
// =====================================================================================================

package producer.config

import common.{FileUtils, PipelineConfig}

import java.nio.file.{Files, Path}

/** Paramètres du Producer (section `producer.*` de config.properties).
  *
  * Les quatre paramètres demandés par le sujet : `batch-size`, `interval-ms`, `recursive` et `loop`.
  * Les autres servent à rendre les expériences reproductibles (ordre, graine, nombre d'images) et traçables
  * (journaux des lots et manifeste de publication).
  */
final case class ProducerConfig(
  appName: String,
  master: String,
  sourceDir: Path,
  destinationDir: Path,
  batchSize: Int,          // images publiées par lot
  intervalMs: Long,        // période entre le DÉBUT de deux lots (cadence fixe, voir FileProducer.run)
  recursive: Boolean,      // parcourir aussi les sous-dossiers de la source (NORMAL/, PNEUMONIA/)
  loop: Boolean,           // rejouer le dataset en boucle (noms uniques à chaque tour)
  maxImages: Int,          // nombre maximum d'images publiées pendant ce run (-1 = illimité)
  extensions: Set[String],
  shuffle: Boolean,
  shuffleSeed: Option[Long],
  copyParallelism: Int,    // nombre de tâches Spark pour copier un lot
  stateFile: Path,         // images déjà publiées (pour ne pas les renvoyer au run suivant)
  batchLogFile: Path,      // une ligne par lot
  manifestFile: Path       // une ligne par image : heure exacte de publication (sert à mesurer la latence)
) {

  /** Débit d'arrivée visé, en images par seconde. */
  def targetRate: Double = if (intervalMs <= 0) Double.PositiveInfinity else batchSize * 1000.0 / intervalMs

  /** Liste des problèmes de configuration (vide si tout est correct). */
  def validate(): Seq[String] = {
    val errors = Seq.newBuilder[String]
    if (!Files.isDirectory(sourceDir))
      errors += s"producer.source-dir introuvable ou n'est pas un dossier : $sourceDir"
    if (batchSize <= 0) errors += s"producer.batch-size doit être > 0 (actuellement $batchSize)"
    if (intervalMs < 0) errors += s"producer.interval-ms doit être >= 0 (actuellement $intervalMs)"
    if (maxImages == 0 || maxImages < -1) errors += s"producer.max-images doit valoir -1 (illimité) ou être > 0 (actuellement $maxImages)"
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
    s"""source       = $sourceDir (récursif=$recursive)
       |destination  = $destinationDir
       |lots         = $batchSize image(s) toutes les $intervalMs ms (débit visé ${fmtRate(targetRate)} img/s)
       |boucle       = $loop, maximum = ${if (maxImages < 0) "aucun" else maxImages} image(s)
       |ordre        = ${if (shuffle) s"aléatoire (graine=${shuffleSeed.getOrElse("aucune : ordre différent à chaque run")})" else "alphabétique"}
       |journaux     = $batchLogFile, $manifestFile""".stripMargin

  private def fmtRate(r: Double): String = if (r.isInfinite) "illimité" else f"$r%.1f"
}

object ProducerConfig {

  def from(c: PipelineConfig): ProducerConfig = ProducerConfig(
    appName         = c.string("producer.app-name"),
    master          = c.string("producer.master"),
    sourceDir       = c.path("producer.source-dir"),
    destinationDir  = c.path("pipeline.incoming-dir"),
    batchSize       = c.int("producer.batch-size"),
    intervalMs      = c.long("producer.interval-ms"),
    recursive       = c.boolean("producer.recursive"),
    loop            = c.boolean("producer.loop"),
    maxImages       = c.int("producer.max-images"),
    extensions      = c.list("producer.extensions").map(_.toLowerCase.stripPrefix(".")).toSet,
    shuffle         = c.boolean("producer.shuffle"),
    shuffleSeed     = c.optLong("producer.shuffle-seed"),
    copyParallelism = c.int("producer.copy-parallelism"),
    stateFile       = c.path("producer.state-file"),
    batchLogFile    = c.path("producer.batch-log-file"),
    manifestFile    = c.path("producer.manifest-file")
  )

  /** Charge config.properties (+ surcharges `clé=valeur` passées en arguments). */
  def load(args: Seq[String] = Seq.empty): ProducerConfig = from(PipelineConfig.load(args))
}
