// =====================================================================================================
// FICHIER : Producer.scala (module producer) — programme principal "producer.FileProducer"
// RÔLE    : simuler l'arrivée de radiographies : trouver les images du dataset, puis les copier par lots,
//           à rythme fixe (batch-size images toutes les interval-ms), dans data/incoming où le Consumer
//           les détecte. Tout est fait avec Spark Core (binaryFiles, parallelize, foreachPartition).
// LANCÉ PAR : scripts/run-producer.ps1 (et par le benchmark).
// =====================================================================================================

package producer

import common.{ConsoleLog, FileUtils, ImageNaming, WindowsSupport}
import org.apache.hadoop.fs.{Path => HPath}
import org.apache.spark.{SparkConf, SparkContext}
import producer.config.ProducerConfig
import producer.helpers.AtomicCopier.{CopyResult, CopyTask}
import producer.helpers.{AtomicCopier, BatchLog, FileBatcher, ManifestLog, SentFilesState}

import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters._
import scala.util.Random
import scala.util.control.NonFatal

/** Producer (Microservice 1, Scala / Spark Core) : simule l'arrivée de radiographies en publiant les images
  * du dataset, lot par lot, dans le répertoire surveillé par le Consumer.
  *
  * Comme demandé par le sujet, il est entièrement basé sur Spark :
  *   - découverte des fichiers source avec `sc.binaryFiles` (seuls les chemins sont lus, pas le contenu) ;
  *   - copie des images d'un lot en parallèle avec `sc.parallelize(...).foreachPartition` ;
  *   - copie avec `FileUtil.copy` de Hadoop, puis renommage atomique (voir AtomicCopier).
  *
  * Paramètres : batch-size, interval-ms, recursive, loop, max-images (voir config.properties).
  *
  * Cadence FIXE : le lot k démarre à t0 + k x interval-ms, quelle que soit la durée de la copie. Le débit
  * d'arrivée vaut donc batch-size / interval-ms (si la copie d'un lot dure plus que l'intervalle, le lot
  * suivant part immédiatement et le retard est noté dans lag_ms). C'est ce qui permet de faire varier le
  * débit de façon contrôlée pendant les benchmarks.
  *
  * Lancement : sbt "producer/run"   (options : --reset, clé=valeur, --config <fichier>)
  */
object FileProducer {

  private val log = new ConsoleLog("producer")

  /** Image source et noms qu'elle aura dans le répertoire surveillé. */
  final case class Candidate(source: Path, split: String, label: String, originalName: String) {
    /** Nom au tour `cycle` de la boucle : le tour 0 garde le nom de base, les suivants sont préfixés pour
      * rester uniques (Spark ignore un fichier déjà vu au même chemin). Split et label restent décodables. */
    def destinationName(cycle: Int = 0): String =
      ImageNaming.encode(split, label, if (cycle == 0) originalName else f"c$cycle%03d-$originalName")
  }

  /** Bilan d'un run. */
  final case class RunSummary(published: Int, skipped: Int, failed: Int, batches: Int, lateBatches: Int,
                              firstStartMs: Long, lastStartMs: Long, intervalMs: Long) {
    /** Débit d'arrivée obtenu : images publiées / durée couverte par les lots (n lots = n intervalles). */
    def achievedRate: Double = {
      val span = lastStartMs - firstStartMs + intervalMs
      if (published == 0 || span <= 0) 0.0 else published * 1000.0 / span
    }
  }

  def main(args: Array[String]): Unit = {
    val reset = args.contains("--reset")
    val cfg =
      try ProducerConfig.load(args.toSeq.filterNot(_ == "--reset"))
      catch {
        case NonFatal(e) =>
          log.error(s"Configuration invalide : ${e.getMessage}")
          sys.exit(2)
      }
    val errors = cfg.validate()
    if (errors.nonEmpty) {
      errors.foreach(e => log.error(e))
      sys.exit(2)
    }
    WindowsSupport.hadoopHomeProblem().foreach { problem => log.error(problem); sys.exit(3) }

    log.info("Démarrage avec la configuration :\n" + cfg.describe)
    Files.createDirectories(cfg.destinationDir)
    val removed = AtomicCopier.cleanupTempFiles(cfg.destinationDir)
    if (removed > 0) log.warn(s"$removed fichier(s) temporaire(s) d'un arrêt précédent supprimé(s)")

    val state = new SentFilesState(cfg.stateFile)
    if (reset) {
      state.reset()
      log.warn("--reset : l'historique des envois est effacé, toutes les images seront renvoyées " +
        "(les fichiers déjà présents dans le répertoire surveillé sont ignorés).")
    } else if (state.size > 0 && !cfg.loop) log.info(s"${state.size} image(s) déjà envoyée(s) lors des runs précédents")

    val sc = new SparkContext(new SparkConf().setAppName(cfg.appName).setMaster(cfg.master)
      .set("spark.ui.enabled", "false"))
    sc.setLogLevel("WARN")

    val running = new AtomicBoolean(true)
    sys.addShutdownHook(running.set(false))

    try {
      val s = run(sc, cfg, state, new BatchLog(cfg.batchLogFile), new ManifestLog(cfg.manifestFile), running)
      log.info(f"Terminé : ${s.published}%d image(s) publiée(s) en ${s.batches}%d lot(s), débit obtenu " +
        f"${s.achievedRate}%.2f img/s (visé : ${if (cfg.targetRate.isInfinite) "illimité" else f"${cfg.targetRate}%.2f"}), " +
        s"${s.lateBatches} lot(s) en retard, ${s.failed} échec(s). Total historique : ${state.size}.")
    } finally sc.stop()
  }

  /** Découverte des images source avec `sc.binaryFiles` (seuls les chemins sont utilisés : le contenu n'est
    * lu qu'au moment de la copie). Ordre déterministe : tri par chemin, puis mélange avec la graine. */
  def discover(sc: SparkContext, cfg: ProducerConfig): Vector[Candidate] = {
    sc.hadoopConfiguration.setBoolean("mapreduce.input.fileinputformat.input.dir.recursive", cfg.recursive)
    val extensions = cfg.extensions
    val paths = sc.binaryFiles(cfg.sourceDir.toUri.toString).keys
      .filter { p =>
        val name = new HPath(p).getName
        !FileUtils.isHiddenOrTemporary(name) && extensions.contains(FileUtils.extensionOf(name))
      }
      .collect()
      .map(p => Paths.get(new HPath(p).toUri))
      .sortBy(_.toString)
      .toVector

    val all = paths.map { p =>
      val (split, label) = ImageNaming.inferOrigin(p)
      Candidate(p, split, label, p.getFileName.toString)
    }
    // Deux fichiers sources ne doivent jamais viser le même nom de destination.
    val unique = all.groupBy(_.destinationName()).values.map(_.head).toVector.sortBy(_.source.toString)
    if (unique.size < all.size)
      log.warn(s"${all.size - unique.size} image(s) ignorée(s) car leur nom de destination existait déjà")
    if (!cfg.shuffle) unique
    else cfg.shuffleSeed.map(new Random(_)).getOrElse(new Random()).shuffle(unique)
  }

  /** Suite des (image, nom de destination) à publier : une seule fois les images pas encore envoyées, ou
    * en boucle sur tout le dataset (noms uniques à chaque tour), dans la limite de max-images. */
  def publicationSequence(candidates: Vector[Candidate], cfg: ProducerConfig,
                          state: SentFilesState): Iterator[(Candidate, String)] = {
    val base: Iterator[(Candidate, String)] =
      if (cfg.loop) {
        if (candidates.isEmpty) Iterator.empty
        else Iterator.from(0).flatMap(cycle => candidates.iterator.map(c => c -> c.destinationName(cycle)))
      } else candidates.iterator.map(c => c -> c.destinationName()).filterNot { case (_, name) => state.contains(name) }
    if (cfg.maxImages < 0) base else base.take(cfg.maxImages)
  }

  /** Boucle principale : un lot toutes les interval-ms (cadence fixe), jusqu'à épuisement ou arrêt. */
  def run(sc: SparkContext, cfg: ProducerConfig, state: SentFilesState, batchLog: BatchLog, manifest: ManifestLog,
          running: AtomicBoolean): RunSummary = {
    val candidates = discover(sc, cfg)
    log.info(s"${candidates.size} image(s) trouvée(s) dans ${cfg.sourceDir}")
    val batches = FileBatcher.batch(publicationSequence(candidates, cfg, state), cfg.batchSize)
    if (!batches.hasNext) {
      log.info(if (candidates.isEmpty) "Aucune image dans la source."
               else "Aucune nouvelle image à envoyer (toutes ont déjà été envoyées : utilisez --reset pour recommencer).")
      return RunSummary(0, 0, 0, 0, 0, 0L, 0L, cfg.intervalMs)
    }

    val copies = sc.collectionAccumulator[CopyResult]("copies")
    val t0Nanos = System.nanoTime()
    val t0Wall = System.currentTimeMillis()
    var k = 0
    var published, skipped, failed, late = 0
    var firstStart, lastStart = 0L
    while (running.get() && batches.hasNext) {
      val batch = batches.next()
      val scheduledNanos = t0Nanos + k * cfg.intervalMs * 1000000L
      sleepUntil(scheduledNanos, running)
      if (running.get()) {
        val scheduledWall = t0Wall + k * cfg.intervalMs
        val batchId = batchLog.nextBatchId()
        val tasks = batch.map { case (c, name) => CopyTask(c.source.toString, cfg.destinationDir.toString, name) }
        val startedAt = System.currentTimeMillis()

        // Spark Core : les copies du lot sont réparties entre plusieurs tâches et exécutées en parallèle.
        // L'accumulateur rapporte au driver le résultat (et l'heure de publication) de chaque copie.
        copies.reset()
        sc.parallelize(tasks, math.max(1, math.min(cfg.copyParallelism, tasks.size)))
          .foreachPartition { part =>
            val ctx = new AtomicCopier.Context // un système de fichiers Hadoop par partition, pas par image
            part.foreach(task => copies.add(AtomicCopier.copy(task, ctx)))
          }
        val results = copies.value.asScala.toVector.sortBy(_.publishedAtMs)
        val finishedAt = System.currentTimeMillis()

        val ok = results.filter(_.status == AtomicCopier.Copied)
        val skip = results.count(_.status == AtomicCopier.Skipped)
        val ko = results.filter(_.status == AtomicCopier.Failed)
        if (!cfg.loop) state.markSent(results.filter(_.status != AtomicCopier.Failed).map(_.task.destinationName))
        published += ok.size; skipped += skip; failed += ko.size
        if (startedAt - scheduledWall > math.max(50L, cfg.intervalMs / 10)) late += 1
        if (firstStart == 0L) firstStart = startedAt
        lastStart = startedAt
        batchLog.append(batchId, scheduledWall, startedAt, finishedAt, cfg.intervalMs, tasks.size, ok.size, skip, ko.size,
          published.toLong)
        manifest.append(batchId, results)

        log.info(f"Lot #$batchId%d : ${tasks.size}%d image(s) -> ${ok.size}%d publiée(s), $skip%d déjà présente(s), " +
          f"${ko.size}%d échec(s) en ${finishedAt - startedAt}%d ms (retard ${math.max(0L, startedAt - scheduledWall)}%d ms)" +
          f" | total $published%d")
        if (ok.exists(!_.atomic)) log.warn("   renommage atomique non disponible sur ce système de fichiers : renommage simple")
        ko.foreach(r => log.error(s"   ! ${r.task.source} : ${r.error.getOrElse("erreur inconnue")}"))
      }
      k += 1
    }
    RunSummary(published, skipped, failed, k, late, firstStart, lastStart, cfg.intervalMs)
  }

  /** Attente jusqu'à l'heure prévue (horloge monotone), interrompue proprement par Ctrl+C. */
  private def sleepUntil(deadlineNanos: Long, running: AtomicBoolean): Unit =
    while (running.get() && System.nanoTime() < deadlineNanos)
      Thread.sleep(math.min(50L, math.max(1L, (deadlineNanos - System.nanoTime()) / 1000000L)))
}
