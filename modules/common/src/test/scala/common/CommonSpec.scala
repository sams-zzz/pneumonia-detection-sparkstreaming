// =====================================================================================================
// FICHIER : CommonSpec.scala (tests du module common)
// RÔLE    : tests automatiques (ScalaTest) de PipelineConfig, ImageNaming et FileUtils.
//           Lancés par "sbt test" : chaque test("...") { ... } doit passer sans erreur.
// =====================================================================================================

package common

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path, Paths}

class CommonSpec extends AnyFunSuite {

  private def tempDir(): Path = Files.createTempDirectory("common-spec")

  test("PipelineConfig : chemins relatifs résolus depuis le dossier du fichier de configuration") {
    val root = tempDir()
    val cfg = PipelineConfig.fromString("pipeline.incoming-dir=data/incoming\nproducer.batch-size=7", root.resolve("config.properties"))
    assert(cfg.path("pipeline.incoming-dir") == root.toAbsolutePath.resolve("data/incoming").normalize())
    assert(cfg.int("producer.batch-size") == 7)
    assert(cfg.int("producer.interval-ms") == 1000, "valeur par défaut attendue")
  }

  test("PipelineConfig : les surcharges clé=valeur l'emportent sur le fichier") {
    val (file, overrides) = PipelineConfig.parseArgs(Seq("--config", "x.properties", "producer.batch-size=9", "--reset"))
    assert(file.contains("x.properties"))
    assert(overrides == Map("producer.batch-size" -> "9"))
    val cfg = PipelineConfig.fromString("producer.batch-size=3", tempDir().resolve("c.properties"), overrides)
    assert(cfg.int("producer.batch-size") == 9)
  }

  test("PipelineConfig : valeur vide => None, nombre invalide => message explicite") {
    val cfg = PipelineConfig.fromString("producer.shuffle-seed=\nproducer.max-images=abc", tempDir().resolve("c.properties"))
    assert(cfg.optLong("producer.shuffle-seed").isEmpty)
    val e = intercept[IllegalArgumentException](cfg.int("producer.max-images"))
    assert(e.getMessage.contains("producer.max-images"))
  }

  test("PipelineConfig : chemin Windows ayant perdu ses antislashs refusé") {
    val e = intercept[IllegalArgumentException](PipelineConfig.resolvePath(tempDir(), "C:Usersmoidata", "k"))
    assert(e.getMessage.contains("antislash"))
  }

  test("ImageNaming : encode / decode aller-retour") {
    val name = ImageNaming.encode("test", "PNEUMONIA", "person1_virus_6.jpeg")
    assert(name == "test__PNEUMONIA__person1_virus_6.jpeg")
    assert(ImageNaming.decode(name) == ImageNaming.Origin(Some("test"), Some("PNEUMONIA"), "person1_virus_6.jpeg"))
    assert(ImageNaming.decode("photo.jpeg") == ImageNaming.Origin(None, None, "photo.jpeg"))
  }

  test("ImageNaming : split et label déduits des dossiers du dataset") {
    assert(ImageNaming.inferOrigin(Paths.get("/d/chest_xray/test/NORMAL/IM-1.jpeg")) == ("test", "NORMAL"))
    assert(ImageNaming.inferOrigin(Paths.get("/d/chest_xray/train/pneumonia/p.jpeg")) == ("train", "PNEUMONIA"))
    assert(ImageNaming.inferOrigin(Paths.get("/d/autres/x.png")) == ("autres", "UNKNOWN"))
  }

  test("FileUtils : images filtrées par extension, fichiers cachés/temporaires ignorés, récursion") {
    val root = tempDir()
    Files.createDirectories(root.resolve("NORMAL"))
    Seq("NORMAL/a.jpeg", "NORMAL/b.PNG", "c.jpg", "notes.txt", ".d.jpeg.tmp", "_e.jpg").foreach(p => Files.write(root.resolve(p), Array[Byte](1)))
    val names = FileUtils.listImages(root, FileUtils.DefaultImageExtensions, recursive = true).map(_.getFileName.toString)
    assert(names.toSet == Set("a.jpeg", "b.PNG", "c.jpg"))
    assert(FileUtils.listImages(root, FileUtils.DefaultImageExtensions, recursive = false).map(_.getFileName.toString) == Vector("c.jpg"))
    assert(FileUtils.listFiles(root.toString).size == 3)
  }
}
