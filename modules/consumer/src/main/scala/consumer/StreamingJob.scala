// =====================================================================================================
// FICHIER : StreamingJob.scala (module consumer) — programme principal "consumer.StreamingJob"
// RÔLE    : le cœur du projet. Charge le modèle ONNX, démarre Spark Structured Streaming qui surveille
//           data/incoming, et pour chaque micro-batch : lit les nouvelles images, les valide, les prépare,
//           les classe (NORMAL / PNEUMONIA) et écrit une ligne par image dans output/predictions (Parquet).
// LANCÉ PAR : scripts/run-consumer.ps1 (et par le benchmark).
// =====================================================================================================

package consumer

import common.{ConsoleLog, WindowsSupport}
import consumer.PredictionRecord.{StatusFailed, StatusOk, StatusRejected}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Dataset, SparkSession}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.util.control.NonFatal

/** Consumer (Microservice 2, Scala / Spark Structured Streaming) : surveille le répertoire d'arrivée et classe
  * chaque nouvelle radiographie avec le modèle ONNX exporté par le service ML, exécuté ICI, dans la JVM.
  *
  * Les 5 étapes du sujet, dans une seule requête de streaming ("predictions") :
  *   1. Read      spark.readStream.format("binaryFile")      nouveaux fichiers seulement (checkpoint)
  *   2. Parse     Dataset[IncomingFile]                       chemin, date, taille, octets
  *   3. Transform validation + décodage + redimensionnement   ImageValidation / ImagePreprocessing
  *   4. Predict   modèle ONNX chargé au démarrage             BatchInference / OnnxModel
  *   5. Write     writeStream.format("parquet").start(output) une ligne par image (OK / REJECTED / FAILED)
  * Les étapes 2 à 4 s'exécutent dans les tâches Spark (mapPartitions), une par partition, en parallèle.
  *
  * Requêtes secondaires (si consumer.aggregations=true) : agrégations par fenêtre de temps avec watermark et
  * tableau par classe, calculées en relisant output/ comme un flux (voir Aggregations).
  *
  * Garanties : la source fichier + le checkpoint + le puits Parquet de Spark donnent des résultats écrits
  * exactement une fois (un micro-batch rejoué après une panne ne crée pas de doublon : Spark n'enregistre ses
  * fichiers qu'une fois validés). L'inférence, elle, peut être refaite pour un micro-batch rejoué
  * (au-moins-une-fois) : sans conséquence, le modèle est déterministe et sans effet de bord.
  *
  * Lancement : sbt "consumer/run"   (surcharges possibles : clé=valeur, --config <fichier>)
  */
object StreamingJob {

  private val log = new ConsoleLog("consumer")

  val PredictionsQuery = "predictions"
  val ObservedMetrics  = "batch_stats"

  /** Schéma fixe de la source binaryFile. Le fournir explicitement est obligatoire en streaming
    * (Spark refuse d'inférer le schéma d'une source de fichiers en streaming). */
  val BinaryFileSchema: StructType = StructType(Seq(
    StructField("path", StringType, nullable = false),
    StructField("modificationTime", TimestampType, nullable = false),
    StructField("length", LongType, nullable = false),
    StructField("content", BinaryType, nullable = true)
  ))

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
    cfg.readyFile.foreach(Files.deleteIfExists)

    // Le modèle est chargé AVANT de démarrer le flux (comme demandé : "chargé au démarrage").
    waitForModel(cfg.inference) match {
      case Some(info) =>
        log.info(s"Modèle ONNX chargé : version ${info.version}, entrée ${info.imageSize}x${info.imageSize}x3, " +
          s"seuil ${info.threshold}, classes ${info.classNames.mkString("/")}")
      case None =>
        log.error(s"Modèle ONNX indisponible après ${cfg.inference.modelWaitSeconds} s : ${cfg.inference.modelPath}. " +
          "Exportez-le d'abord : python modules/ml-service/train_model.py export")
        sys.exit(4)
    }

    val spark = SparkSession.builder()
      .appName(cfg.appName)
      .master(cfg.master)
      .config("spark.sql.shuffle.partitions", cfg.shufflePartitions.toString) // petits volumes : 200 par défaut serait lent
      .config("spark.ui.showConsoleProgress", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    startAll(spark, cfg)
    cfg.readyFile.foreach { f =>
      Option(f.getParent).foreach(Files.createDirectories(_))
      Files.write(f, s"ready ${System.currentTimeMillis()}".getBytes(StandardCharsets.UTF_8))
    }
    log.info(s"En écoute sur ${cfg.incomingDir} (interface Spark : http://localhost:4040). Ctrl+C pour arrêter.")
    spark.streams.awaitAnyTermination()
  }

  /** Démarre la requête d'inférence (+ les agrégations si activées) et branche le suivi des métriques. */
  def startAll(spark: SparkSession, cfg: ConsumerConfig): Seq[StreamingQuery] = {
    spark.streams.addListener(new MetricsListener(cfg.batchLogFile, cfg.triggerIntervalMs, cfg.maxFilesPerTrigger))
    val predictions = start(spark, cfg, Trigger.ProcessingTime(cfg.triggerIntervalMs))
    val aggregations = if (cfg.aggregations.enabled) Aggregations.start(spark, cfg) else Seq.empty
    predictions +: aggregations
  }

  /** Étapes 1 à 4 : flux de fichiers -> une ligne de résultat par fichier. */
  def predictions(spark: SparkSession, cfg: ConsumerConfig): Dataset[PredictionRecord] = {
    import spark.implicits._
    // Copies locales sérialisables : la closure ne doit pas capturer cfg (java.nio.file.Path n'est pas sérialisable).
    val inference = cfg.inference
    val validation = cfg.validation
    spark.readStream
      .format("binaryFile")
      .schema(BinaryFileSchema)
      .option("maxFilesPerTrigger", cfg.maxFilesPerTrigger.toLong)
      .load(uri(cfg.incomingDir))
      .as[IncomingFile]
      .mapPartitions(files => BatchInference.processPartition(files, inference, validation))
  }

  /** Requête "predictions" complète : étapes 1 à 5. Séparée de main pour les tests d'intégration. */
  def start(spark: SparkSession, cfg: ConsumerConfig, trigger: Trigger): StreamingQuery =
    predictions(spark, cfg)
      // Compteurs calculés PENDANT l'écriture (pas d'action Spark en plus) ; lus par MetricsListener.
      .observe(ObservedMetrics,
        count(lit(1)).as("rows"),
        sum(when(col("status") === StatusOk, 1).otherwise(0)).as("ok"),
        sum(when(col("status") === StatusRejected, 1).otherwise(0)).as("rejected"),
        sum(when(col("status") === StatusFailed, 1).otherwise(0)).as("failed"),
        avg(col("preprocess_ms")).as("avg_preprocess_ms"),
        avg(col("inference_ms")).as("avg_inference_ms"))
      .writeStream
      .queryName(PredictionsQuery)
      .format("parquet")
      .option("checkpointLocation", uri(cfg.checkpointDir.resolve(PredictionsQuery)))
      .trigger(trigger)
      .start(uri(cfg.outputDir))

  /** Attend que le fichier .onnx existe et soit valide. None si le délai est dépassé. */
  private def waitForModel(inference: InferenceSettings): Option[ModelInfo] = {
    val deadline = System.currentTimeMillis() + inference.modelWaitSeconds * 1000L
    var info: Option[ModelInfo] = None
    var lastError = ""
    while (info.isEmpty) {
      try info = Some(OnnxModel.get(inference.modelPath, inference.onnxThreads).info)
      catch {
        case e: OnnxModel.ModelUnavailableException =>
          if (System.currentTimeMillis() >= deadline) return None
          if (e.getMessage != lastError) { log.warn(s"${e.getMessage} (nouvel essai toutes les 5 s)"); lastError = e.getMessage }
          Thread.sleep(5000)
      }
    }
    info
  }

  def uri(p: Path): String = p.toAbsolutePath.toUri.toString
}
