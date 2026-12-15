// =====================================================================================================
// FICHIER : ProducerSpec.scala (tests du module producer)
// RÔLE    : tests automatiques du Producer, lancés par "sbt test" : découpage en lots, configuration,
//           copie atomique, découverte avec Spark, publication complète, max-images, mélange, mode loop
//           et cadence fixe. Chaque test fabrique un mini-dataset dans un dossier temporaire.
// =====================================================================================================

package producer

import common.{ImageNaming, PipelineConfig}
import org.apache.spark.{SparkConf, SparkContext}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import producer.config.ProducerConfig
import producer.helpers.AtomicCopier.CopyTask
import producer.helpers.{AtomicCopier, BatchLog, FileBatcher, ManifestLog, SentFilesState}

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters._

class ProducerSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var sc: SparkContext = _

  override def beforeAll(): Unit =
    sc = new SparkContext(new SparkConf().setMaster("local[2]").setAppName("producer-spec").set("spark.ui.enabled", "false"))

  override def afterAll(): Unit = if (sc != null) sc.stop()

  /** Mini dataset : test/NORMAL (2 images) et test/PNEUMONIA (3 images), plus des fichiers à ignorer. */
  private def fixture(extra: String = ""): (Path, ProducerConfig) = {
    val root = Files.createTempDirectory("producer-spec")
    val source = root.resolve("chest_xray/test")
    Seq("NORMAL/n1.jpeg", "NORMAL/n2.jpeg", "PNEUMONIA/p1.jpeg", "PNEUMONIA/p2.jpg", "PNEUMONIA/p3.png",
        "PNEUMONIA/notes.txt", "NORMAL/.cache.jpeg").foreach { rel =>
      val f = source.resolve(rel); Files.createDirectories(f.getParent); Files.write(f, Array.fill[Byte](100)(7))
    }
    val props =
      s"""producer.source-dir=chest_xray/test
        |pipeline.incoming-dir=incoming
        |producer.batch-size=2
        |producer.interval-ms=0
        |producer.shuffle=false
        |producer.state-file=state/sent.txt
        |producer.batch-log-file=logs/producer.csv
        |producer.manifest-file=logs/manifest.csv
        |$extra
        |""".stripMargin
    val cfg = ProducerConfig.from(PipelineConfig.fromString(props, root.resolve("config.properties")))
    Files.createDirectories(cfg.destinationDir)
    (root, cfg)
  }

  private def run(cfg: ProducerConfig, state: SentFilesState) =
    FileProducer.run(sc, cfg, state, new BatchLog(cfg.batchLogFile), new ManifestLog(cfg.manifestFile), new AtomicBoolean(true))

  private def incomingNames(cfg: ProducerConfig): Set[String] =
    Files.list(cfg.destinationDir).iterator().asScala.map(_.getFileName.toString).toSet

  private def csv(file: Path): Seq[Array[String]] = Files.readAllLines(file).asScala.drop(1).map(_.split(",")).toSeq

  test("FileBatcher découpe en lots de taille fixe, le dernier pouvant être plus petit (aussi sur une suite infinie)") {
    assert(FileBatcher.batch(1 to 5, 2).map(_.toList).toList == List(List(1, 2), List(3, 4), List(5)))
    assert(FileBatcher.batch(Iterator.from(0), 3).take(2).map(_.toList).toList == List(List(0, 1, 2), List(3, 4, 5)))
    intercept[IllegalArgumentException](FileBatcher.batch(Seq(1), 0))
  }

  test("config.properties du projet : toutes les clés du Producer sont présentes et valides") {
    val file = Iterator.iterate(java.nio.file.Paths.get("").toAbsolutePath)(_.getParent).takeWhile(_ != null)
      .map(_.resolve("config.properties")).find(Files.isRegularFile(_)).get
    val cfg = ProducerConfig.from(PipelineConfig.load(Seq("--config", file.toString)))
    // Seule erreur acceptée ici : le dataset absent de la machine de test.
    assert(cfg.validate().forall(_.contains("producer.source-dir")), cfg.validate())
    assert(cfg.batchSize == 10 && cfg.intervalMs == 1000 && !cfg.loop && cfg.maxImages == -1 && cfg.shuffleSeed.contains(42L))
  }

  test("validation : source introuvable, chevauchement, paramètres invalides") {
    val (_, cfg) = fixture()
    assert(cfg.validate().isEmpty)
    assert(cfg.copy(sourceDir = cfg.sourceDir.resolve("absent")).validate().exists(_.contains("introuvable")))
    assert(cfg.copy(destinationDir = cfg.sourceDir.resolve("NORMAL")).validate().exists(_.contains("chevaucher")))
    assert(cfg.copy(batchSize = 0).validate().exists(_.contains("batch-size")))
    assert(cfg.copy(maxImages = 0).validate().exists(_.contains("max-images")))
    assert(cfg.shuffleSeed.contains(42L), "graine par défaut : ordre reproductible d'une expérience à l'autre")
  }

  test("AtomicCopier : copie Hadoop complète, pas de .tmp ni de .crc, deuxième copie ignorée, échec propre") {
    val (_, cfg) = fixture()
    val src = cfg.sourceDir.resolve("NORMAL/n1.jpeg")
    val task = CopyTask(src.toString, cfg.destinationDir.toString, "test__NORMAL__n1.jpeg")
    val r = AtomicCopier.copy(task)
    assert(r.status == AtomicCopier.Copied && r.atomic && r.bytes == 100 && r.publishedAtMs > 0)
    assert(incomingNames(cfg) == Set("test__NORMAL__n1.jpeg"), "ni fichier temporaire ni fichier de contrôle .crc")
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

  test("découverte avec sc.binaryFiles : récursive ou non, extensions et fichiers cachés filtrés") {
    val (_, cfg) = fixture()
    val names = FileProducer.discover(sc, cfg).map(_.destinationName())
    assert(names.toSet == Set("test__NORMAL__n1.jpeg", "test__NORMAL__n2.jpeg", "test__PNEUMONIA__p1.jpeg",
      "test__PNEUMONIA__p2.jpg", "test__PNEUMONIA__p3.png"))
    assert(FileProducer.discover(sc, cfg.copy(recursive = false)).isEmpty, "non récursif : les sous-dossiers sont ignorés")
    Files.write(cfg.sourceDir.resolve("racine.png"), Array[Byte](1, 2))
    assert(FileProducer.discover(sc, cfg.copy(recursive = false)).map(_.originalName) == Vector("racine.png"))
  }

  test("run : tout est publié par lots (2+2+1), manifeste et journal complets ; un second run n'envoie rien") {
    val (_, cfg) = fixture()
    val state = new SentFilesState(cfg.stateFile)
    val s = run(cfg, state)
    assert(s.published == 5 && s.batches == 3 && s.failed == 0)
    assert(incomingNames(cfg) == Set("test__NORMAL__n1.jpeg", "test__NORMAL__n2.jpeg", "test__PNEUMONIA__p1.jpeg",
      "test__PNEUMONIA__p2.jpg", "test__PNEUMONIA__p3.png"))
    assert(Files.readAllLines(cfg.batchLogFile).asScala.head == BatchLog.Header)
    assert(csv(cfg.batchLogFile).map(_(6).toInt) == Seq(2, 2, 1), "colonne size : 3 lots de 2 + 2 + 1")
    val manifest = csv(cfg.manifestFile)
    assert(Files.readAllLines(cfg.manifestFile).asScala.head == ManifestLog.Header)
    assert(manifest.size == 5 && manifest.forall(_(2) == AtomicCopier.Copied) && manifest.forall(_(4).toLong > 0))
    assert(manifest.map(_(1).replace("\"", "")).toSet == incomingNames(cfg), "une ligne de manifeste par image publiée")

    val reloaded = new SentFilesState(cfg.stateFile)
    assert(reloaded.size == 5)
    assert(run(cfg, reloaded).published == 0)
  }

  test("run : max-images est respecté et les images suivantes partent au run d'après") {
    val (_, cfg) = fixture("producer.max-images=3")
    val state = new SentFilesState(cfg.stateFile)
    assert(run(cfg, state).published == 3)
    assert(run(cfg, state).published == 2)
    assert(incomingNames(cfg).size == 5)
  }

  test("ordre aléatoire reproductible avec une graine, différent avec une autre graine") {
    val (_, cfg) = fixture()
    val seeded = cfg.copy(shuffle = true, shuffleSeed = Some(42L))
    val a = FileProducer.discover(sc, seeded).map(_.originalName)
    val b = FileProducer.discover(sc, seeded).map(_.originalName)
    assert(a == b && a.toSet.size == 5)
    val others = (1L to 5L).map(seed => FileProducer.discover(sc, cfg.copy(shuffle = true, shuffleSeed = Some(seed))).map(_.originalName))
    assert(others.exists(_ != a), "une autre graine donne un autre ordre")
  }

  test("loop : le dataset est rejoué avec des noms uniques, label conservé, arrêt à max-images") {
    val (_, cfg) = fixture("producer.loop=true\nproducer.max-images=12\nproducer.batch-size=5")
    val s = run(cfg, new SentFilesState(cfg.stateFile))
    assert(s.published == 12 && s.batches == 3)
    val names = incomingNames(cfg)
    assert(names.size == 12)
    assert(names.count(_.contains("__c001-")) == 5 && names.count(_.contains("__c002-")) == 2)
    assert(names.forall(n => ImageNaming.decode(n).label.isDefined), "vérité terrain toujours lisible dans le nom")
  }

  test("cadence fixe : un lot toutes les interval-ms, mesurée depuis le début du lot") {
    val (_, cfg) = fixture("producer.interval-ms=300")
    val started = System.nanoTime()
    val s = run(cfg, new SentFilesState(cfg.stateFile))
    val elapsedMs = (System.nanoTime() - started) / 1e6
    assert(s.batches == 3 && elapsedMs >= 590, s"3 lots à 300 ms d'écart : au moins 600 ms (mesuré $elapsedMs)")
    val rows = csv(cfg.batchLogFile)
    val scheduled = rows.map(_(1).toLong)
    assert(scheduled.sliding(2).forall(p => p(1) - p(0) == 300), "heures prévues espacées exactement de 300 ms")
    val starts = rows.map(_(2).toLong)
    assert(starts.sliding(2).forall(p => p(1) - p(0) >= 250 && p(1) - p(0) < 900), s"débuts réels : $starts")
  }
}
