package producer

import common.{ConsoleLog, FileUtils, ImageNaming}
import org.apache.spark.{SparkConf, SparkContext}
import producer.config.{ProducerConfig, RunMode}
import producer.helpers.AtomicCopier.CopyTask
import producer.helpers.{AtomicCopier, BatchLog, FileBatcher, SentFilesState}

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Random
import scala.util.control.NonFatal

/** Producer : simule l'arrivée progressive de radiographies en copiant les images du dataset, par lots,
  * dans le répertoire surveillé par le Consumer.
  *
  * Rôle de Spark Core : chaque lot devient un RDD de tâches de copie (sc.parallelize) exécutées en
  * parallèle par les executors, puis le driver récupère le résultat de chaque copie (collect) pour
  * mettre à jour l'état et les logs.
  *
  * Lancement : sbt "producer/run"   (options : --reset, clé=valeur, --config <fichier>)
  */
object FileProducer {

  private val log = new ConsoleLog("producer")

  /** Image candidate : chemin source + nom qu'elle aura dans le répertoire surveillé. */
  final case class Candidate(source: Path, destinationName: String)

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

    log.info("Démarrage avec la configuration :\n" + cfg.describe)
    Files.createDirectories(cfg.destinationDir)
    val removed = AtomicCopier.cleanupTempFiles(cfg.destinationDir)
    if (removed > 0) log.warn(s"$removed fichier(s) temporaire(s) d'un arrêt précédent supprimé(s)")

    val state = new SentFilesState(cfg.stateFile)
    if (reset) {
      state.reset()
      log.warn("--reset : l'historique des envois est effacé, toutes les images seront renvoyées " +
        "(les fichiers déjà présents dans le répertoire surveillé sont ignorés).")
    } else if (state.size > 0) log.info(s"${state.size} image(s) déjà envoyée(s) lors des runs précédents")

    val batchLog = new BatchLog(cfg.batchLogFile)
    val sc = new SparkContext(new SparkConf().setAppName(cfg.appName).setMaster(cfg.master)
      .set("spark.ui.enabled", "false"))
    sc.setLogLevel("WARN")

    val running = new AtomicBoolean(true)
    sys.addShutdownHook(running.set(false))

    try {
      val sent = run(sc, cfg, state, batchLog, running)
      log.info(s"Terminé : $sent image(s) envoyée(s) pendant ce run, ${state.size} au total.")
    } finally sc.stop()
  }

  /** Boucle principale. Retourne le nombre d'images copiées pendant ce run. */
  def run(sc: SparkContext, cfg: ProducerConfig, state: SentFilesState, batchLog: BatchLog,
          running: AtomicBoolean): Int = {
    var sentThisRun = 0
    var keepGoing = true
    while (keepGoing && running.get()) {
      val remainingQuota = if (cfg.limit < 0) Int.MaxValue else cfg.limit - sentThisRun
      val pending = selectPending(cfg, state).take(remainingQuota)

      if (pending.isEmpty) {
        if (cfg.mode == RunMode.Once || remainingQuota <= 0) {
          if (sentThisRun == 0) log.info("Aucune nouvelle image à envoyer (toutes ont déjà été envoyées : utilisez --reset pour recommencer).")
          keepGoing = false
        } else {
          log.info(s"En attente de nouvelles images dans ${cfg.sourceDir} (vérification toutes les ${cfg.pollIntervalMs} ms)…")
          sleep(cfg.pollIntervalMs, running)
        }
      } else {
        log.info(s"${pending.size} image(s) à envoyer en lots de ${cfg.batchSize}")
        val batches = FileBatcher.batch(pending, cfg.batchSize).toVector
        batches.zipWithIndex.foreach { case (batch, i) =>
          if (running.get()) {
            sentThisRun += sendBatch(sc, cfg, batch, state, batchLog, sentThisRun, pending.size)
            val isLast = i == batches.size - 1
            if (!isLast || cfg.mode == RunMode.Loop) sleep(cfg.intervalMs, running)
          }
        }
        if (cfg.mode == RunMode.Once) keepGoing = false
      }
    }
    sentThisRun
  }

  /** Images de la source qui n'ont pas encore été envoyées, dans l'ordre configuré. */
  def selectPending(cfg: ProducerConfig, state: SentFilesState): Vector[Candidate] = {
    val all = FileUtils.listImages(cfg.sourceDir, cfg.extensions, cfg.recursive).map { p =>
      val (split, label) = ImageNaming.inferOrigin(p)
      Candidate(p, ImageNaming.encode(split, label, p.getFileName.toString))
    }
    // Deux fichiers sources ne doivent jamais viser le même nom de destination.
    val unique = all.groupBy(_.destinationName).values.map(_.head).toVector.sortBy(_.source.toString)
    if (unique.size < all.size)
      log.warn(s"${all.size - unique.size} image(s) ignorée(s) car leur nom de destination existait déjà")
    val notSent = unique.filterNot(c => state.contains(c.destinationName))
    if (!cfg.shuffle) notSent
    else cfg.shuffleSeed.map(new Random(_)).getOrElse(new Random()).shuffle(notSent)
  }

  private def sendBatch(sc: SparkContext, cfg: ProducerConfig, batch: Seq[Candidate], state: SentFilesState,
                        batchLog: BatchLog, alreadySent: Int, total: Int): Int = {
    val batchId = batchLog.nextBatchId()
    val tasks = batch.map(c => CopyTask(c.source.toString, cfg.destinationDir.toString, c.destinationName))
    val started = System.nanoTime()
    // Spark Core : un RDD de tâches de copie, réparties sur plusieurs partitions, exécutées en parallèle.
    val results = sc.parallelize(tasks, math.min(cfg.copyParallelism, tasks.size))
      .map(AtomicCopier.copy)
      .collect()
      .toSeq
    val elapsedMs = (System.nanoTime() - started) / 1000000

    val copied  = results.count(_.status == AtomicCopier.Copied)
    val skipped = results.count(_.status == AtomicCopier.Skipped)
    val failed  = results.filter(_.status == AtomicCopier.Failed)

    state.markSent(results.filter(_.status != AtomicCopier.Failed).map(_.task.destinationName))
    batchLog.append(batchId, batch.size, copied, skipped, failed.size, elapsedMs)

    val done = alreadySent + copied + skipped
    log.info(f"Lot #$batchId%d : ${batch.size}%d image(s) -> $copied%d copiée(s), $skipped%d déjà présente(s), " +
      f"${failed.size}%d échec(s) en $elapsedMs%d ms | progression $done%d/$total%d")
    results.filter(_.status == AtomicCopier.Copied).foreach(r => log.info(s"   + ${r.task.destinationName} (${r.bytes} octets)"))
    failed.foreach(r => log.error(s"   ! ${r.task.source} : ${r.error.getOrElse("erreur inconnue")}"))
    copied
  }

  private def sleep(ms: Long, running: AtomicBoolean): Unit = {
    val end = System.currentTimeMillis() + ms
    while (running.get() && System.currentTimeMillis() < end)
      Thread.sleep(math.min(200L, math.max(1L, end - System.currentTimeMillis())))
  }
}
