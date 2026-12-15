// =====================================================================================================
// FICHIER : PreprocessingParitySpec.scala (tests du module consumer)
// RÔLE    : prouver que la préparation d'image en Scala donne EXACTEMENT les mêmes pixels que Pillow (Python),
//           utilisé à l'entraînement. Compare, pixel par pixel, notre redimensionnement 150x150 avec des images
//           de référence produites par Pillow (src/test/resources/parity/*.expected.png).
// =====================================================================================================

package consumer

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._

/** Le prétraitement Scala doit donner EXACTEMENT les mêmes pixels que celui de l'entraînement (Python / Pillow).
  *
  * Les fichiers `<image>.expected.png` ont été produits par Pillow avec le code d'entraînement
  * (modules/ml-service/tests/make_parity_fixtures.py) : JPEG gris et couleur, PNG gris, à palette et avec
  * transparence, réduction et agrandissement. Aucun écart n'est toléré.
  */
class PreprocessingParitySpec extends AnyFunSuite {

  private val dir = Paths.get(getClass.getResource("/parity").toURI)
  private val inputs = Files.list(dir).iterator().asScala.map(_.getFileName.toString)
    .filterNot(_.endsWith(".expected.png")).toSeq.sorted

  test("des images de référence sont présentes") {
    assert(inputs.size >= 5)
  }

  inputs.foreach { name =>
    test(s"parité Pillow : $name") {
      val decoded = ImagePreprocessing.decode(Files.readAllBytes(dir.resolve(name)), minSide = 0)
      assert(decoded.isRight, decoded)
      val ours = ImagePreprocessing.resizeBicubic(decoded.toOption.get, 150, 150)
      val expected = ImagePreprocessing.decode(Files.readAllBytes(dir.resolve(s"$name.expected.png")), 0).toOption.get
      assert(ours.width == 150 && ours.height == 150)
      val differing = ours.pixels.indices.count(i => ours.pixels(i) != expected.pixels(i))
      assert(differing == 0, s"$differing valeurs différentes de Pillow sur ${ours.pixels.length}")
    }
  }
}
