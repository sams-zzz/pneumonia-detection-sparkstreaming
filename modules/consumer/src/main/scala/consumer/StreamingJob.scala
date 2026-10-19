package consumer

import common.{ConsoleLog, WindowsSupport}
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryListener, Trigger}
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Dataset, SaveMode, SparkSession}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardOpenOption}
import java.time.Instant
import scala.util.control.NonFatal

/** Consumer : surveille le répertoire d'arrivée avec Spark Structured Streaming et classe chaque nouvelle
  * radiographie via le service ML.
  *
  * Flux d'un micro-batch :
  *   source binaryFile (nouveaux fichiers seulement, grâce au checkpoint)
  *     -> Dataset[IncomingFile]
  *     -> mapPartitions : validation + appel HTTP /predict par lots   (BatchInference)
  *     -> Dataset[PredictionRecord]
  *     -> Parquet dans output/predictions/batch_<id>/  (écrasé si le batch est rejoué => pas de doublon)
  *
  * Lancement : sbt "consumer/run"   (surcharges possibles : clé=valeur, --config <fichier>)
  */
object StreamingJob {

  private val log = new ConsoleLog("consumer")

  /** Schéma fixe de la source binaryFile. Le fournir explicitement est obligatoire en streaming
    * (Spark refuse d'inférer le schéma d'une source de fichiers en streaming). */
  val BinaryFileSchema: StructType = StructType(Seq(
    StructField("path", StringType, nullable = false),
    StructField("modificationTime", TimestampType, nullable = false),
    StructField("length", LongType, nullable = false),
    StructField("content", BinaryType, nullable = true)
  ))

  val ConsumerLogHeader = "batch_id,files,ok,rejected,duration_ms,started_at_iso,finished_at_iso"

  def main(args: Array[String]): Unit = {
    val cfg =
      try ConsumerConfig.load(args.toSeq)
      catch {
        case NonFatal(e) =>
          log.error(s"Configuration invalide : ${e.getMessage}")
          sys.exit(2)
      }
    val errors = cfg.validate()
    if (errors.nonEmpty) { errors.foreach(e => log.error(e)); sys.exit(2) }
    WindowsSupport.hadoopHomeProblem().foreach { problem => log.error(problem); sys.exit(3) }

    log.info("Démarrage avec la configuration :\n" + cfg.describe)
    Seq(cfg.incomingDir, cfg.outputDir, cfg.checkpointDir).foreach(Files.createDirectories(_))

    val client = new InferenceClient(cfg.ml)
    log.info(s"Vérification du service ML (${cfg.ml.baseUrl}/health)…")
    val ready = client.waitUntilReady(cfg.ml.startupWaitSeconds,
      reason => log.warn(s"Service ML pas encore prêt ($reason), nouvelle tentative dans 5 s"))
    if (!ready) {
      log.error(s"Service ML indisponible après ${cfg.ml.startupWaitSeconds} s. Lancez-le d'abord : scripts\\run-ml-service.ps1")
      sys.exit(4)
    }
    client.health().foreach(info => log.info(s"Service ML prêt : $info"))

    val spark = SparkSession.builder()
      .appName(cfg.appName)
      .master(cfg.master)
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(new TerminationListener)

    val query = start(spark, cfg, Trigger.ProcessingTime(cfg.triggerIntervalMs))
    log.info(s"En écoute sur ${cfg.incomingDir} (interface Spark : http://localhost:4040). Ctrl+C pour arrêter.")
    query.awaitTermination()
  }

  /** Construit et démarre la requête de streaming (séparé de main pour les tests d'intégration). */
  def start(spark: SparkSession, cfg: ConsumerConfig, trigger: Trigger): StreamingQuery = {
    val incoming = spark.readStream
      .format("binaryFile")
      .schema(BinaryFileSchema)
      .option("maxFilesPerTrigger", cfg.maxFilesPerTrigger.toLong)
      .load(uri(cfg.incomingDir))

    // Fonction typée explicitement : évite l'ambiguïté Scala/Java des surcharges de foreachBatch.
    val sink: (DataFrame, Long) => Unit = (batch, batchId) => processBatch(cfg, batch, batchId)

    incoming.writeStream
      .queryName("pneumonia-inference")
      .option("checkpointLocation", uri(cfg.checkpointDir))
      .trigger(trigger)
      .foreachBatch(sink)
      .start()
  }

  /** Traitement d'un micro-batch. Exécuté sur le driver ; les mapPartitions s'exécutent sur les executors. */
  def processBatch(cfg: ConsumerConfig, batch: DataFrame, batchId: Long): Unit = {
    val spark = batch.sparkSession
    import spark.implicits._

    val startedAt = Instant.now()
    // Copies locales sérialisables : la closure ne doit pas capturer cfg (java.nio.file.Path n'est pas sérialisable).
    val ml = cfg.ml
    val validation = cfg.validation

    val results: Dataset[PredictionRecord] = batch.as[IncomingFile]
      .mapPartitions(files => BatchInference.processPartition(files, batchId, ml, validation))

    // Un dossier par micro-batch, écrasé si Spark rejoue ce batch après une panne : écriture idempotente.
    val target = batchDir(cfg.outputDir, batchId)
    results.coalesce(1).write.mode(SaveMode.Overwrite).parquet(uri(target))

    // Relecture du petit fichier écrit (et non recalcul de `results`, qui rappellerait le modèle).
    val counts = spark.read.parquet(uri(target)).groupBy("status").count().collect()
      .map(r => r.getString(0) -> r.getLong(1)).toMap
    val ok = counts.getOrElse(PredictionRecord.StatusOk, 0L)
    val rejected = counts.getOrElse(PredictionRecord.StatusRejected, 0L)
    val finishedAt = Instant.now()
    val durationMs = finishedAt.toEpochMilli - startedAt.toEpochMilli

    appendBatchLog(cfg.batchLogFile, s"$batchId,${ok + rejected},$ok,$rejected,$durationMs,$startedAt,$finishedAt")
    log.info(s"Micro-batch $batchId : ${ok + rejected} fichier(s) -> OK=$ok, REJECTED=$rejected en $durationMs ms -> $target")
    if (rejected > 0)
      spark.read.parquet(uri(target)).where($"status" === PredictionRecord.StatusRejected)
        .select("file_name", "error_code", "error_message").collect()
        .foreach(r => log.warn(s"   rejeté ${r.getString(0)} : ${r.getString(1)} (${r.getString(2)})"))
  }

  def batchDir(outputDir: Path, batchId: Long): Path = outputDir.resolve(f"batch_$batchId%06d")

  private def uri(p: Path): String = p.toAbsolutePath.toUri.toString

  private def appendBatchLog(file: Path, line: String): Unit = {
    Option(file.getParent).foreach(Files.createDirectories(_))
    if (!Files.exists(file) || Files.size(file) == 0)
      Files.write(file, java.util.List.of(ConsumerLogHeader), StandardCharsets.UTF_8)
    Files.write(file, java.util.List.of(line), StandardCharsets.UTF_8, StandardOpenOption.APPEND)
  }

  /** Affiche clairement la cause si la requête s'arrête sur une erreur (ex. service ML injoignable). */
  private class TerminationListener extends StreamingQueryListener {
    override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = ()
    override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = ()
    override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit =
      event.exception match {
        case Some(e) =>
          log.error(s"La requête s'est arrêtée sur une erreur : ${e.linesIterator.take(3).mkString(" | ")}")
          log.error("Le micro-batch en cours n'a pas été validé : il sera rejoué au prochain démarrage (aucune perte).")
        case None => log.info("Requête arrêtée proprement.")
      }
  }
}
