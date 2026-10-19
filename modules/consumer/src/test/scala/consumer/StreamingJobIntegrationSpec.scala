package consumer

import com.fasterxml.jackson.databind.ObjectMapper
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.awt.image.BufferedImage
import java.io.ByteArrayOutputStream
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.Base64
import java.util.concurrent.atomic.AtomicInteger
import javax.imageio.ImageIO
import scala.jdk.CollectionConverters._

/** Test de bout en bout du Consumer : vraie requête Structured Streaming (source binaryFile, checkpoint,
  * foreachBatch, Parquet) face à un faux service ML HTTP. Le faux service répond PNEUMONIA si le nom contient
  * "PNEUMONIA", NORMAL sinon, et rejette ce qu'ImageIO ne sait pas décoder : on teste ici la plomberie du
  * pipeline, pas la qualité du modèle (testée côté Python).
  *
  * Trigger.AvailableNow traite tout ce qui est disponible puis s'arrête : cela simule un arrêt/redémarrage.
  */
class StreamingJobIntegrationSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private var server: HttpServer = _
  private val predictCalls = new AtomicInteger(0)
  private val mapper = new ObjectMapper()

  override def beforeAll(): Unit = {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/health", (ex: HttpExchange) => respond(ex, 200, """{"model_version":"stub","threshold":0.5}"""))
    server.createContext("/predict", (ex: HttpExchange) => handlePredict(ex))
    server.start()
    spark = SparkSession.builder().master("local[2]").appName("consumer-it")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
    if (server != null) server.stop(0)
  }

  private def handlePredict(ex: HttpExchange): Unit = {
    predictCalls.incrementAndGet()
    val req = mapper.readTree(ex.getRequestBody)
    val out = mapper.createObjectNode().put("model_version", "stub").put("threshold", 0.5)
    val results = out.putArray("results")
    req.path("images").elements().asScala.foreach { img =>
      val r = results.addObject().put("id", img.path("id").asText())
      val bytes = Base64.getDecoder.decode(img.path("content_base64").asText())
      val decoded = scala.util.Try(ImageIO.read(new java.io.ByteArrayInputStream(bytes))).toOption.flatMap(Option(_))
      decoded match {
        case Some(image) =>
          val p = if (img.path("filename").asText().contains("PNEUMONIA")) 0.9 else 0.1
          r.put("status", "OK").put("label", if (p > 0.5) "PNEUMONIA" else "NORMAL")
            .put("probability_pneumonia", p).put("confidence", math.max(p, 1 - p))
            .put("width", image.getWidth).put("height", image.getHeight)
        case None =>
          r.put("status", "REJECTED").put("error_code", "DECODE_ERROR").put("error_message", "illisible")
      }
    }
    respond(ex, 200, mapper.writeValueAsString(out))
  }

  private def respond(ex: HttpExchange, code: Int, body: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    ex.getResponseHeaders.add("Content-Type", "application/json")
    ex.sendResponseHeaders(code, bytes.length.toLong)
    ex.getResponseBody.write(bytes)
    ex.close()
  }

  private def jpeg(): Array[Byte] = {
    val img = new BufferedImage(120, 120, BufferedImage.TYPE_INT_RGB)
    val out = new ByteArrayOutputStream()
    ImageIO.write(img, "jpeg", out)
    out.toByteArray
  }

  private def config(root: Path): ConsumerConfig = ConsumerConfig(
    appName = "it", master = "local[2]",
    incomingDir = root.resolve("incoming"), outputDir = root.resolve("output"),
    checkpointDir = root.resolve("checkpoint"), batchLogFile = root.resolve("logs/consumer.csv"),
    triggerIntervalMs = 500, maxFilesPerTrigger = 3,
    validation = ValidationSettings(1000000, Set("jpg", "jpeg", "png")),
    ml = MlServiceSettings(s"http://127.0.0.1:${server.getAddress.getPort}", 2, 10000, 1, 50, 5))

  /** Lance la requête jusqu'à épuisement des fichiers disponibles, comme un démarrage puis un arrêt. */
  private def runOnce(cfg: ConsumerConfig): Unit = {
    val q = StreamingJob.start(spark, cfg, Trigger.AvailableNow())
    q.awaitTermination()
    q.exception.foreach(e => fail(e))
  }

  private def results(cfg: ConsumerConfig) =
    spark.read.parquet(cfg.outputDir.toUri.toString.stripSuffix("/") + "/batch_*").as[PredictionRecord](
      org.apache.spark.sql.Encoders.product[PredictionRecord]).collect().toSeq

  test("répertoire vide : aucune sortie, aucune erreur") {
    val root = Files.createTempDirectory("consumer-empty")
    val cfg = config(root)
    Files.createDirectories(cfg.incomingDir)
    runOnce(cfg)
    assert(!Files.exists(cfg.outputDir) || Files.list(cfg.outputDir).count() == 0)
  }

  test("images valides et invalides, plusieurs micro-batches, redémarrage sans doublon") {
    val root = Files.createTempDirectory("consumer-it")
    val cfg = config(root)
    val in = cfg.incomingDir
    Files.createDirectories(in)
    Files.write(in.resolve("test__NORMAL__n1.jpeg"), jpeg())
    Files.write(in.resolve("test__NORMAL__n2.jpeg"), jpeg())
    Files.write(in.resolve("test__PNEUMONIA__p1.jpeg"), jpeg())
    Files.write(in.resolve("test__PNEUMONIA__corrompu.jpeg"), Array[Byte](0xFF.toByte, 0xD8.toByte, 0xFF.toByte, 1, 2, 3))
    Files.write(in.resolve("notes.txt"), "texte".getBytes)
    Files.write(in.resolve(".en-cours.jpeg.tmp"), jpeg()) // fichier temporaire du Producer : doit être ignoré

    runOnce(cfg)
    val first = results(cfg)
    assert(first.size == 5, "5 fichiers visibles (le .tmp est ignoré)")
    val byName = first.map(r => r.file_name -> r).toMap
    assert(byName("test__NORMAL__n1.jpeg").predicted_label.contains("NORMAL"))
    assert(byName("test__PNEUMONIA__p1.jpeg").predicted_label.contains("PNEUMONIA"))
    assert(byName("test__PNEUMONIA__p1.jpeg").true_label.contains("PNEUMONIA"))
    assert(byName("test__PNEUMONIA__p1.jpeg").pneumonia_probability.contains(0.9))
    assert(byName("test__PNEUMONIA__corrompu.jpeg").error_code.contains("DECODE_ERROR"))
    assert(byName("notes.txt").error_code.contains("UNSUPPORTED_EXTENSION"))
    assert(first.count(_.status == "OK") == 3)
    assert(first.map(_.batch_id).distinct.size >= 2, "maxFilesPerTrigger=3 => au moins 2 micro-batches")
    assert(first.forall(_.latency_ms >= 0))

    // Redémarrage sans nouveau fichier : le checkpoint empêche tout retraitement.
    val callsBefore = predictCalls.get()
    runOnce(cfg)
    assert(results(cfg).size == 5)
    assert(predictCalls.get() == callsBefore, "aucun appel au modèle pour des fichiers déjà traités")

    // Nouveau fichier après redémarrage : seul celui-ci est traité.
    Files.write(in.resolve("test__NORMAL__n3.png"), {
      val out = new ByteArrayOutputStream(); ImageIO.write(new BufferedImage(110, 110, BufferedImage.TYPE_INT_RGB), "png", out); out.toByteArray
    })
    runOnce(cfg)
    val all = results(cfg)
    assert(all.size == 6)
    assert(all.map(_.file_name).distinct.size == 6, "aucun doublon")
    assert(Files.readAllLines(cfg.batchLogFile).asScala.head == StreamingJob.ConsumerLogHeader)
  }

  test("un micro-batch rejoué réécrit son propre dossier : pas de doublon") {
    val root = Files.createTempDirectory("consumer-replay")
    val cfg = config(root)
    Files.createDirectories(cfg.incomingDir)
    Files.write(cfg.incomingDir.resolve("test__NORMAL__a.jpeg"), jpeg())
    val df = spark.read.format("binaryFile").load(cfg.incomingDir.toUri.toString)
    StreamingJob.processBatch(cfg, df, 0L)
    StreamingJob.processBatch(cfg, df, 0L) // même batchId : simulation d'un rejeu après panne
    assert(results(cfg).size == 1)
  }
}
