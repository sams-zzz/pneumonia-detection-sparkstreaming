package producer

import common.PipelineConfig
import org.apache.spark.{SparkConf, SparkContext}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import producer.config.ProducerConfig
import producer.helpers.AtomicCopier.CopyTask
import producer.helpers.{AtomicCopier, BatchLog, FileBatcher, SentFilesState}

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters._

class ProducerSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var sc: SparkContext = _

  override def beforeAll(): Unit =
    sc = new SparkContext(new SparkConf().setMaster("local[2]").setAppName("producer-spec").set("spark.ui.enabled", "false"))

  override def afterAll(): Unit = if (sc != null) sc.stop()

  /** Mini dataset : test/NORMAL (2 images) et test/PNEUMONIA (3 images). */
  private def fixture(): (Path, ProducerConfig) = {
    val root = Files.createTempDirectory("producer-spec")
    val source = root.resolve("chest_xray/test")
    Seq("NORMAL/n1.jpeg", "NORMAL/n2.jpeg", "PNEUMONIA/p1.jpeg", "PNEUMONIA/p2.jpg", "PNEUMONIA/p3.png").foreach { rel =>
      val f = source.resolve(rel); Files.createDirectories(f.getParent); Files.write(f, Array.fill[Byte](100)(7))
    }
    val props =
      """producer.source-dir=chest_xray/test
        |pipeline.incoming-dir=incoming
        |producer.batch-size=2
        |producer.interval-ms=0
        |producer.shuffle=false
        |producer.state-file=state/sent.txt
        |producer.batch-log-file=logs/producer.csv
        |""".stripMargin
    (root, ProducerConfig.from(PipelineConfig.fromString(props, root.resolve("config.properties"))))
  }

  private def incomingNames(cfg: ProducerConfig): Set[String] =
    Files.list(cfg.destinationDir).iterator().asScala.map(_.getFileName.toString).toSet

  test("FileBatcher découpe en lots de taille fixe, le dernier pouvant être plus petit") {
    assert(FileBatcher.batch(1 to 5, 2).map(_.toList).toList == List(List(1, 2), List(3, 4), List(5)))
    intercept[IllegalArgumentException](FileBatcher.batch(Seq(1), 0))
  }

  test("validation : source introuvable et chevauchement source/destination détectés") {
    val (_, cfg) = fixture()
    assert(cfg.validate().isEmpty)
    assert(cfg.copy(sourceDir = cfg.sourceDir.resolve("absent")).validate().exists(_.contains("introuvable")))
    assert(cfg.copy(destinationDir = cfg.sourceDir.resolve("NORMAL")).validate().exists(_.contains("chevaucher")))
    assert(cfg.copy(batchSize = 0).validate().exists(_.contains("batch-size")))
  }

  test("AtomicCopier : copie complète, pas de fichier temporaire restant, deuxième copie ignorée") {
    val (_, cfg) = fixture()
    Files.createDirectories(cfg.destinationDir)
    val src = cfg.sourceDir.resolve("NORMAL/n1.jpeg")
    val task = CopyTask(src.toString, cfg.destinationDir.toString, "test__NORMAL__n1.jpeg")
    assert(AtomicCopier.copy(task).status == AtomicCopier.Copied)
    assert(incomingNames(cfg) == Set("test__NORMAL__n1.jpeg"))
    assert(Files.readAllBytes(cfg.destinationDir.resolve("test__NORMAL__n1.jpeg")).sameElements(Files.readAllBytes(src)))
    assert(AtomicCopier.copy(task).status == AtomicCopier.Skipped)
    val missing = AtomicCopier.copy(task.copy(source = src.resolveSibling("absent.jpeg").toString, destinationName = "x.jpeg"))
    assert(missing.status == AtomicCopier.Failed && missing.error.isDefined)
    assert(incomingNames(cfg) == Set("test__NORMAL__n1.jpeg"), "un échec ne doit laisser aucun fichier temporaire")
  }

  test("AtomicCopier : nettoyage des fichiers temporaires d'un arrêt brutal") {
    val dir = Files.createTempDirectory("tmp-clean")
    Files.write(dir.resolve(".a.jpeg.tmp"), Array[Byte](1))
    Files.write(dir.resolve("b.jpeg"), Array[Byte](1))
    assert(AtomicCopier.cleanupTempFiles(dir) == 1)
    assert(Files.exists(dir.resolve("b.jpeg")))
  }

  test("run (mode once) : tout est envoyé par lots, avec label dans le nom ; un second run n'envoie rien") {
    val (_, cfg) = fixture()
    Files.createDirectories(cfg.destinationDir)
    val state = new SentFilesState(cfg.stateFile)
    val log = new BatchLog(cfg.batchLogFile)
    assert(FileProducer.run(sc, cfg, state, log, new AtomicBoolean(true)) == 5)
    assert(incomingNames(cfg) == Set("test__NORMAL__n1.jpeg", "test__NORMAL__n2.jpeg", "test__PNEUMONIA__p1.jpeg",
      "test__PNEUMONIA__p2.jpg", "test__PNEUMONIA__p3.png"))
    val logLines = Files.readAllLines(cfg.batchLogFile).asScala
    assert(logLines.head == BatchLog.Header)
    assert(logLines.tail.map(_.split(",")(1).toInt) == Seq(2, 2, 1), "3 lots : 2 + 2 + 1")

    // Redémarrage : l'état persistant empêche tout renvoi.
    val reloaded = new SentFilesState(cfg.stateFile)
    assert(reloaded.size == 5)
    assert(FileProducer.run(sc, cfg, reloaded, new BatchLog(cfg.batchLogFile), new AtomicBoolean(true)) == 0)
  }

  test("run : la limite est respectée et les images suivantes partent au run d'après") {
    val (_, cfg) = fixture()
    val limited = cfg.copy(limit = 3)
    Files.createDirectories(cfg.destinationDir)
    val state = new SentFilesState(cfg.stateFile)
    assert(FileProducer.run(sc, limited, state, new BatchLog(cfg.batchLogFile), new AtomicBoolean(true)) == 3)
    assert(FileProducer.run(sc, limited, state, new BatchLog(cfg.batchLogFile), new AtomicBoolean(true)) == 2)
    assert(incomingNames(cfg).size == 5)
  }

  test("ordre aléatoire reproductible avec une graine") {
    val (_, cfg) = fixture()
    val seeded = cfg.copy(shuffle = true, shuffleSeed = Some(42L))
    val state = new SentFilesState(cfg.stateFile)
    val a = FileProducer.selectPending(seeded, state).map(_.destinationName)
    val b = FileProducer.selectPending(seeded, state).map(_.destinationName)
    assert(a == b && a.toSet.size == 5)
  }
}
