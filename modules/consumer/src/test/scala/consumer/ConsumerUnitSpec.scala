// =====================================================================================================
// FICHIER : ConsumerUnitSpec.scala (tests du module consumer)
// RÔLE    : tests unitaires du Consumer, sans démarrer de streaming : configuration, validation des fichiers,
//           décodage, conversion RGB, traitement d'un paquet d'images avec un faux modèle (OK / REJECTED /
//           FAILED), agrégats, et vrai modèle ONNX de test (chargement, prédiction, rechargement).
// =====================================================================================================

package consumer

import org.scalatest.funsuite.AnyFunSuite

import java.awt.image.BufferedImage
import java.io.ByteArrayOutputStream
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.sql.Timestamp
import javax.imageio.ImageIO
import scala.jdk.CollectionConverters._

class ConsumerUnitSpec extends AnyFunSuite {

  private val validation = ValidationSettings(maxFileBytes = 1000000, extensions = Set("jpg", "jpeg", "png"))
  private val jpegMagic = Array[Byte](0xFF.toByte, 0xD8.toByte, 0xFF.toByte, 0xE0.toByte, 1, 2, 3)
  private val pngMagic = Array[Byte](0x89.toByte, 'P'.toByte, 'N'.toByte, 'G'.toByte, 0x0D, 0x0A, 0x1A, 0x0A, 0)
  private val modelInfo = ModelInfo("fake", 0.5, 150, Seq("NORMAL", "PNEUMONIA"))

  private def image(format: String, w: Int, h: Int, gray: Int): Array[Byte] = {
    val img = new BufferedImage(w, h, BufferedImage.TYPE_BYTE_GRAY)
    val g = img.createGraphics(); g.setColor(new java.awt.Color(gray, gray, gray)); g.fillRect(0, 0, w, h); g.dispose()
    val out = new ByteArrayOutputStream(); ImageIO.write(img, format, out); out.toByteArray
  }

  private def incoming(name: String, bytes: Array[Byte]) =
    IncomingFile(s"file:/data/incoming/$name", new Timestamp(System.currentTimeMillis() - 1000), bytes.length.toLong, bytes)

  /** Fichier de test (src/test/resources) copié dans un dossier temporaire. */
  private def resource(name: String): Path = Paths.get(getClass.getResource(s"/$name").toURI)

  test("config.properties du projet : toutes les clés du Consumer sont présentes et valides") {
    val file = Iterator.iterate(Paths.get("").toAbsolutePath)(_.getParent).takeWhile(_ != null)
      .map(_.resolve("config.properties")).find(Files.isRegularFile(_)).get
    val cfg = ConsumerConfig.from(common.PipelineConfig.load(Seq("--config", file.toString)))
    assert(cfg.validate().isEmpty, cfg.validate())
    assert(cfg.triggerIntervalMs == 2000 && cfg.aggregations.enabled && cfg.inference.onnxThreads == 1 && cfg.readyFile.isEmpty)
  }

  test("validation : JPEG et PNG reconnus par leur signature") {
    assert(ImageValidation.validate("a.jpeg", jpegMagic, validation) == Right("JPEG"))
    assert(ImageValidation.validate("a.PNG", pngMagic, validation) == Right("PNG"))
  }

  test("validation : chaque cas de rejet a son code") {
    val small = validation.copy(maxFileBytes = 1000)
    def code(name: String, bytes: Array[Byte]) = ImageValidation.validate(name, bytes, small).left.map(_.code)
    assert(code("a.txt", jpegMagic) == Left("UNSUPPORTED_EXTENSION"))
    assert(code("a.jpeg", Array.emptyByteArray) == Left("EMPTY_FILE"))
    assert(code("a.jpeg", jpegMagic ++ Array.fill[Byte](2000)(0)) == Left("FILE_TOO_LARGE"))
    assert(code("a.jpeg", "pas une image".getBytes) == Left("NOT_AN_IMAGE"))
    assert(code("faux.jpeg", pngMagic) == Right("PNG"), "c'est le contenu qui compte, pas l'extension")
  }

  test("décodage : images invalides refusées avec un code explicite") {
    def code(bytes: Array[Byte]) = ImagePreprocessing.decode(bytes, 100).left.map(_.code)
    val jpeg = image("jpeg", 300, 260, 90)
    assert(code(jpeg).isRight)
    assert(code(jpeg.take(jpeg.length / 2)) == Left("DECODE_ERROR"), "JPEG tronqué")
    assert(code(jpegMagic) == Left("DECODE_ERROR"), "signature JPEG mais contenu illisible")
    assert(code(image("png", 90, 300, 90)) == Left("IMAGE_TOO_SMALL"))
    assert(code(image("bmp", 300, 300, 90)) == Left("UNSUPPORTED_FORMAT"))
    assert(code(Array.emptyByteArray) == Left("EMPTY_FILE"))
  }

  test("conversion RGB : un gris reste le même gris dans les 3 canaux (pas de correction de couleur)") {
    val rgb = ImagePreprocessing.decode(image("png", 120, 110, 128), 0).toOption.get
    assert(rgb.pixels.forall(_ == 128))
    val tensor = ImagePreprocessing.toTensor(rgb, 150)
    assert(tensor.length == 150 * 150 * 3, "tenseur à plat, ordre NHWC")
    assert(tensor.forall(_ == 128f / 255f))
  }

  test("nom de fichier extrait d'un chemin Spark (URI)") {
    assert(BatchInference.fileNameOf("file:/C:/projet/data/incoming/test__NORMAL__a.jpeg") == "test__NORMAL__a.jpeg")
    assert(BatchInference.fileNameOf("file:///home/u/data/incoming/b.png") == "b.png")
  }

  test("lot : une ligne par fichier, prédiction et seuil appliqués, rejets expliqués") {
    val files = Seq(
      incoming("test__PNEUMONIA__p.jpeg", image("jpeg", 300, 300, 200)),
      incoming("test__NORMAL__n.png", image("png", 300, 300, 30)),
      incoming("test__NORMAL__petit.png", image("png", 50, 50, 30)),
      incoming("notes.txt", "texte".getBytes))
    var calls = 0
    // Faux modèle : probabilité = luminosité moyenne (le vrai modèle ONNX est testé plus bas).
    val fake: Seq[Array[Float]] => Array[Double] = batch => {
      calls += 1; batch.map(img => img.sum.toDouble / (150 * 150 * 3)).toArray
    }
    val out = BatchInference.processChunk(files, 7L, modelInfo, fake, validation, minImageSide = 100)
    assert(calls == 1, "toutes les images valides du lot sont prédites en un seul appel")
    val byName = out.map(r => r.file_name -> r).toMap
    assert(out.size == 4 && out.forall(_.batch_id == 7L))
    assert(out.forall(r => r.preprocess_ms.exists(_ >= 0) && !r.processed_at.before(r.processing_started_at)))
    val p = byName("test__PNEUMONIA__p.jpeg")
    assert(p.status == "OK" && p.predicted_label.contains("PNEUMONIA") && p.true_label.contains("PNEUMONIA"))
    assert(p.pneumonia_probability.exists(v => math.abs(v - 200.0 / 255) < 0.01))
    assert(p.confidence == p.pneumonia_probability && p.model_version.contains("fake") && p.image_width.contains(300))
    val n = byName("test__NORMAL__n.png")
    assert(n.predicted_label.contains("NORMAL") && n.confidence.exists(c => math.abs(c - (1 - 30.0 / 255)) < 0.01))
    assert(byName("test__NORMAL__petit.png").error_code.contains("IMAGE_TOO_SMALL"))
    assert(byName("notes.txt").error_code.contains("UNSUPPORTED_EXTENSION"))
    assert(byName("notes.txt").inference_ms.isEmpty && p.inference_ms.isDefined)
  }

  test("lot : une image qui fait échouer le modèle est FAILED, les autres sont quand même prédites") {
    val files = Seq(
      incoming("test__NORMAL__a.png", image("png", 300, 300, 30)),
      incoming("test__NORMAL__poison.png", image("png", 300, 300, 255)),
      incoming("test__NORMAL__b.png", image("png", 300, 300, 60)))
    // Faux modèle qui plante dès qu'il voit une image blanche (simule une erreur d'inférence).
    val flaky: Seq[Array[Float]] => Array[Double] = batch =>
      if (batch.exists(_.forall(_ == 1f))) throw new IllegalStateException("erreur ONNX simulée") else batch.map(_ => 0.2).toArray
    val out = BatchInference.processChunk(files, 1L, modelInfo, flaky, validation, minImageSide = 100).map(r => r.file_name -> r).toMap
    assert(out("test__NORMAL__a.png").status == "OK" && out("test__NORMAL__b.png").status == "OK")
    val poison = out("test__NORMAL__poison.png")
    assert(poison.status == "FAILED" && poison.error_code.contains("INFERENCE_ERROR") && poison.error_message.exists(_.contains("simulée")))
    assert(poison.predicted_label.isEmpty)

    // Sortie impossible (NaN) : FAILED aussi, jamais une prédiction fausse présentée comme OK.
    val nan: Seq[Array[Float]] => Array[Double] = batch => batch.map(_ => Double.NaN).toArray
    assert(BatchInference.processChunk(files.take(1), 1L, modelInfo, nan, validation, 100).head.status == "FAILED")
  }

  test("agrégats : mode update, les lignes de même clé sont remplacées") {
    val file = Files.createTempDirectory("upsert").resolve("w.csv")
    def row(v: Any*) = org.apache.spark.sql.Row(v: _*)
    Aggregations.upsert(file, Aggregations.WindowHeader, 3, Seq(row("t1", "t2", "NORMAL", 2L, 0.9, 10.0), row("t1", "t2", "PNEUMONIA", 1L, 0.8, 12.0)))
    Aggregations.upsert(file, Aggregations.WindowHeader, 3, Seq(row("t1", "t2", "NORMAL", 5L, 0.7, 11.0)))
    val lines = Files.readAllLines(file).asScala
    assert(lines.head == Aggregations.WindowHeader && lines.size == 3)
    assert(lines.contains("t1,t2,NORMAL,5,0.7,11.0") && lines.contains("t1,t2,PNEUMONIA,1,0.8,12.0"))
  }

  test("modèle ONNX : métadonnées lues, prédiction par lot, contrat vérifié") {
    val model = OnnxModel.load(resource("test-model.onnx").toFile)
    assert(model.info == ModelInfo("test-model", 0.5, 150, Seq("NORMAL", "PNEUMONIA")))
    val white = Array.fill(150 * 150 * 3)(1f)
    val black = Array.fill(150 * 150 * 3)(0f)
    val probs = model.predict(Seq(white, black))
    assert(probs.length == 2 && probs(0) > 0.99 && probs(1) < 0.01)
    assert(model.predict(Seq.empty).isEmpty)
    intercept[IllegalArgumentException](model.predict(Seq(Array.fill(10)(0f))))
    model.close()
  }

  test("modèle ONNX : fichier absent => erreur claire ; fichier remplacé => rechargé") {
    val dir = Files.createTempDirectory("onnx-reload")
    val path = dir.resolve("model.onnx")
    intercept[OnnxModel.ModelUnavailableException](OnnxModel.get(path.toString))

    Files.copy(resource("test-model.onnx"), path)
    var reloads = 0
    val first = OnnxModel.get(path.toString, onReload = _ => reloads += 1)
    assert(OnnxModel.get(path.toString, onReload = _ => reloads += 1) eq first, "même fichier : pas de rechargement")
    assert(reloads == 1)

    // Nouvel export (même contenu, date différente) : le Consumer le recharge tout seul.
    Files.copy(resource("test-model.onnx"), path, StandardCopyOption.REPLACE_EXISTING)
    path.toFile.setLastModified(path.toFile.lastModified() + 5000)
    assert(!(OnnxModel.get(path.toString, onReload = _ => reloads += 1) eq first) && reloads == 2)

    // Export corrompu : on garde le modèle précédent au lieu d'arrêter le streaming.
    Files.write(path, "pas un modèle".getBytes)
    path.toFile.setLastModified(path.toFile.lastModified() + 10000)
    assert(OnnxModel.get(path.toString).info.version == "test-model")
  }
}
