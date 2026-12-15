// =====================================================================================================
// FICHIER : FileUtils.scala (module common)
// RÔLE    : petites fonctions sur les fichiers : extension d'un nom, fichiers cachés/temporaires à ignorer,
//           et liste triée des images d'un dossier.
// UTILISÉ PAR : le Producer (liste des images), le Consumer (validation de l'extension), les tests.
// =====================================================================================================

package common

import java.io.File
import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters._

object FileUtils {

  val DefaultImageExtensions: Set[String] = Set("jpg", "jpeg", "png")

  /** Extension en minuscules, sans le point ("" si absente). */
  def extensionOf(fileName: String): String = {
    val idx = fileName.lastIndexOf('.')
    if (idx <= 0 || idx == fileName.length - 1) "" else fileName.substring(idx + 1).toLowerCase
  }

  /** Fichiers ignorés par la source de fichiers Spark (et donc à ne jamais compter comme images) :
    * ceux qui commencent par "." ou "_". Le Producer s'en sert pour ses fichiers temporaires. */
  def isHiddenOrTemporary(fileName: String): Boolean =
    fileName.startsWith(".") || fileName.startsWith("_")

  /** Liste les images de `root` (récursivement ou non), triées par chemin pour un ordre reproductible. */
  def listImages(root: Path, extensions: Set[String], recursive: Boolean): Vector[Path] = {
    if (!Files.isDirectory(root)) Vector.empty
    else {
      val stream = if (recursive) Files.walk(root) else Files.list(root)
      try {
        stream.iterator().asScala
          .filter(p => Files.isRegularFile(p))
          .filter { p =>
            val name = p.getFileName.toString
            !isHiddenOrTemporary(name) && extensions.contains(extensionOf(name))
          }
          .toVector
          .sortBy(_.toString)
      } finally stream.close()
    }
  }

  /** API d'origine conservée : images JPEG/JPG/PNG de `path`, sous-dossiers compris. */
  def listFiles(path: String): List[File] =
    listImages(Paths.get(path), DefaultImageExtensions, recursive = true).map(_.toFile).toList
}
