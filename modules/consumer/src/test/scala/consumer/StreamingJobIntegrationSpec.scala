// =====================================================================================================
// FICHIER : StreamingJobIntegrationSpec.scala (tests du module consumer)
// RÔLE    : test "grandeur nature" du Consumer : vraie requête Spark Structured Streaming sur un dossier
//           temporaire, vrai modèle ONNX de test, écriture Parquet, métriques, redémarrage sans doublon
//           (checkpoint), agrégations, et comportement si le modèle est absent.
// =====================================================================================================

package consumer

import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.{Encoders, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.awt.image.BufferedImage
import java.io.ByteArrayOutputStream
import java.nio.file.{Files, Path, Paths}
import javax.imageio.ImageIO
import scala.jdk.CollectionConverters._

/** Test de bout en bout du Consumer : vraie requête Structured Streaming (source binaryFile, checkpoint,
  * puits Parquet writeStream.format("parquet"), métriques, agrégations) avec un vrai modèle ONNX.
  *
  * Le modèle de test (src/test/resources/test-model.onnx) respecte le contrat du vrai modèle mais "prédit"
  * PNEUMONIA pour une image claire et NORMAL pour une image sombre : on teste ici la plomberie du pipeline,
  * pas la qualité du modèle (évaluée côté Python).
  *
  * Trigger.AvailableNow traite tout ce qui est disponible puis s'arrête : cela simule un arrêt/redémarrage.
  */
class StreamingJobIntegrationSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private val testModel = Paths.get(getClass.getResource("/test-model.onnx").toURI)

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[2]").appName("consumer-it")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  /** Image unie : claire (=> PNEUMONIA avec le modèle de test) ou sombre (=> NORMAL). */
  private def image(format: String, bright: Boolean, side: Int = 160): Array[Byte] = {
    val img = new BufferedImage(side, side, BufferedImage.TYPE_BYTE_GRAY)
    val g = img.createGraphics(); g.setColor(if (bright) java.awt.Color.WHITE else java.awt.Color.BLACK)
    g.fillRect(0, 0, side, side); g.dispose()
    val out = new ByteArrayOutputStream(); ImageIO.write(img, format, out); out.toByteArray
  }

  private def config(root: Path): ConsumerConfig = {
    val model = root.resolve("models/classifier.onnx")
    Files.createDirectories(model.getParent)
    Files.copy(testModel, model)
    ConsumerConfig(
      appName = "it", master = "local[2]",
      incomingDir = root.resolve("incoming"), outputDir = root.resolve("output/predictions"),
      checkpointDir = root.resolve("checkpoint"), batchLogFile = root.resolve("logs/consumer.csv"),
      triggerIntervalMs = 500, maxFilesPerTrigger = 3, shufflePartitions = 2,
      validation = ValidationSettings(1000000, Set("jpg", "jpeg", "png")),
      inference = InferenceSettings(model.toString, batchSize = 2, onnxThreads = 1, minImageSide = 100, modelWaitSeconds = 0),
      aggregations = AggregationSettings(enabled = true, root.resolve("output/aggregates"), "10 seconds", "30 seconds", 500),
      readyFile = None)
  }

  /** Lance la requête jusqu'à épuisement des fichiers disponibles, comme un démarrage puis un arrêt. */
  private def runOnce(cfg: ConsumerConfig): Unit = {
    val listener = new MetricsListener(cfg.batchLogFile, cfg.triggerIntervalMs, cfg.maxFilesPerTrigger)
    spark.streams.addListener(listener)
    try {
      val q = StreamingJob.start(spark, cfg, Trigger.AvailableNow())
      q.awaitTermination()
      q.exception.foreach(e => fail(e))
      waitFor(s"métriques de ${cfg.batchLogFile}") { // le listener reçoit les événements de façon asynchrone
        val rows = batchLog(cfg)
        rows.map(_("num_input_rows").toLong).sum == results(cfg).size
      }
    } finally spark.streams.removeListener(listener)
  }

  private def waitFor(what: String, timeoutMs: Long = 15000)(cond: => Boolean): Unit = {
    val deadline = System.currentTimeMillis() + timeoutMs
    while (!cond) {
      if (System.currentTimeMillis() > deadline) fail(s"délai dépassé : $what")
      Thread.sleep(100)
    }
  }

  /** Lecture comme le ferait un utilisateur Spark : le journal _spark_metadata ne liste que les fichiers validés. */
  private def results(cfg: ConsumerConfig): Seq[PredictionRecord] =
    if (!Files.exists(cfg.outputDir.resolve("_spark_metadata"))) Seq.empty
    else spark.read.schema(Encoders.product[PredictionRecord].schema).parquet(StreamingJob.uri(cfg.outputDir))
      .as[PredictionRecord](Encoders.product[PredictionRecord]).collect().toSeq

  private def batchLog(cfg: ConsumerConfig): Seq[Map[String, String]] =
    if (!Files.exists(cfg.batchLogFile)) Seq.empty
    else {
      val lines = Files.readAllLines(cfg.batchLogFile).asScala.toSeq
      val header = lines.head.split(",")
      lines.tail.map(l => header.zip(l.split(",", -1)).toMap)
    }

  test("répertoire vide : aucune sortie, aucune erreur") {
    val root = Files.createTempDirectory("consumer-empty")
    val cfg = config(root)
    Files.createDirectories(cfg.incomingDir)
    runOnce(cfg)
    assert(results(cfg).isEmpty)
    assert(batchLog(cfg).isEmpty, "pas de ligne de métriques pour un micro-batch vide")
  }

  test("images valides et invalides, plusieurs micro-batches, métriques, redémarrage sans doublon") {
    val root = Files.createTempDirectory("consumer-it")
    val cfg = config(root)
    val in = cfg.incomingDir
    Files.createDirectories(in)
    Files.write(in.resolve("test__NORMAL__n1.jpeg"), image("jpeg", bright = false))
    Files.write(in.resolve("test__NORMAL__n2.jpeg"), image("jpeg", bright = false))
    Files.write(in.resolve("test__PNEUMONIA__p1.jpeg"), image("jpeg", bright = true))
    Files.write(in.resolve("test__PNEUMONIA__corrompu.jpeg"), Array[Byte](0xFF.toByte, 0xD8.toByte, 0xFF.toByte, 1, 2, 3))
    Files.write(in.resolve("test__NORMAL__petite.png"), image("png", bright = false, side = 60))
    Files.write(in.resolve("notes.txt"), "texte".getBytes)
    Files.write(in.resolve(".en-cours.jpeg.tmp"), image("jpeg", bright = true)) // fichier temporaire du Producer : ignoré

    runOnce(cfg)
    val first = results(cfg)
    assert(first.size == 6, "6 fichiers visibles (le .tmp est ignoré)")
    val byName = first.map(r => r.file_name -> r).toMap
    assert(byName("test__NORMAL__n1.jpeg").predicted_label.contains("NORMAL"))
    val p1 = byName("test__PNEUMONIA__p1.jpeg")
    assert(p1.predicted_label.contains("PNEUMONIA") && p1.true_label.contains("PNEUMONIA"))
    assert(p1.pneumonia_probability.exists(_ > 0.99) && p1.model_version.contains("test-model") && p1.threshold.contains(0.5))
    assert(p1.inference_ms.isDefined && p1.preprocess_ms.isDefined)
    assert(byName("test__PNEUMONIA__corrompu.jpeg").error_code.contains("DECODE_ERROR"))
    assert(byName("test__NORMAL__petite.png").error_code.contains("IMAGE_TOO_SMALL"))
    assert(byName("notes.txt").error_code.contains("UNSUPPORTED_EXTENSION"))
    assert(first.count(_.status == "OK") == 3)
    assert(first.forall(_.batch_id >= 0), "numéro de micro-batch transmis aux tâches Spark")
    assert(first.map(_.batch_id).distinct.size >= 2, "maxFilesPerTrigger=3 => au moins 2 micro-batches")
    assert(first.forall(_.latency_ms >= 0))

    // Métriques par micro-batch (StreamingQueryListener + observe) cohérentes avec les résultats.
    val log = batchLog(cfg)
    assert(Files.readAllLines(cfg.batchLogFile).asScala.head == MetricsListener.Header)
    assert(log.map(_("ok").toLong).sum == 3 && log.map(_("rejected").toLong).sum == 3 && log.map(_("failed").toLong).sum == 0)
    assert(log.forall(r => r("num_input_rows").toLong <= 3), "maxFilesPerTrigger respecté")
    assert(log.forall(r => r("committed_at_ms").toLong >= r("trigger_start_ms").toLong))
    assert(log.map(_("batch_id").toLong).toSet == first.map(_.batch_id).toSet, "batch_id identiques des deux côtés")

    // Redémarrage sans nouveau fichier : le checkpoint empêche tout retraitement.
    runOnce(cfg)
    assert(results(cfg).size == 6)
    assert(batchLog(cfg).size == log.size, "aucun nouveau micro-batch pour des fichiers déjà traités")

    // Nouveau fichier après redémarrage : seul celui-ci est traité.
    Files.write(in.resolve("test__PNEUMONIA__p2.png"), image("png", bright = true))
    runOnce(cfg)
    val all = results(cfg)
    assert(all.size == 7)
    assert(all.map(_.file_name).distinct.size == 7, "aucun doublon")

    // Agrégations (fenêtres de temps avec watermark + tableau par classe), relues depuis output/ comme un flux.
    val trigger = Trigger.AvailableNow()
    Seq(Aggregations.startWindows(spark, cfg, trigger), Aggregations.startStats(spark, cfg, trigger)).foreach { q =>
      q.awaitTermination(); q.exception.foreach(e => fail(e))
    }
    val windows = Files.readAllLines(cfg.aggregations.dir.resolve("window_counts.csv")).asScala
    assert(windows.head == Aggregations.WindowHeader)
    val perCategory = windows.tail.groupBy(_.split(",")(2)).map { case (k, ls) => k -> ls.map(_.split(",")(3).toInt).sum }
    assert(perCategory == Map("NORMAL" -> 2, "PNEUMONIA" -> 2, "REJECTED" -> 3), perCategory)
    val stats = Files.readAllLines(cfg.aggregations.dir.resolve("stats_by_label.csv")).asScala
    assert(stats.head == Aggregations.StatsHeader)
    assert(stats.exists(_.startsWith("PNEUMONIA,PNEUMONIA,2,")) && stats.exists(_.startsWith("INCONNU,REJECTED,1,")), stats)
  }

  test("modèle introuvable : la requête s'arrête avec une erreur claire (rien n'est validé)") {
    val root = Files.createTempDirectory("consumer-nomodel")
    val cfg0 = config(root)
    val cfg = cfg0.copy(inference = cfg0.inference.copy(modelPath = root.resolve("absent.onnx").toString))
    Files.createDirectories(cfg.incomingDir)
    Files.write(cfg.incomingDir.resolve("test__NORMAL__n1.jpeg"), image("jpeg", bright = false))
    val q = StreamingJob.start(spark, cfg, Trigger.AvailableNow())
    intercept[Exception](q.awaitTermination())
    assert(q.exception.exists(_.getMessage.contains("introuvable")))
    assert(results(cfg).isEmpty, "aucun résultat validé : le micro-batch sera rejoué au redémarrage")
  }
}
