// =====================================================================================================
// FICHIER : CsvLog.scala (module common)
// RÔLE    : écrire les journaux CSV du pipeline (logs/*.csv) ligne par ligne, et réécrire un CSV entier sans
//           qu'un lecteur (Streamlit, benchmark) ne tombe jamais sur un fichier à moitié écrit.
// UTILISÉ PAR : BatchLog / ManifestLog (producer), MetricsListener et Aggregations (consumer).
// =====================================================================================================

package common

import java.nio.charset.StandardCharsets
import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, StandardCopyOption, StandardOpenOption}
import scala.jdk.CollectionConverters._

/** Fichier CSV écrit en continu (lignes ajoutées à la fin), lu par Streamlit et par le benchmark.
  * Si le fichier existe avec un autre en-tête (ancienne version du projet), il est mis de côté (.old)
  * au lieu de mélanger deux schémas dans le même fichier. */
class CsvLog(val file: Path, val header: String) {

  Option(file.getParent).foreach(Files.createDirectories(_))
  if (Files.isRegularFile(file) && Files.size(file) > 0) {
    val firstLine = Files.readAllLines(file, StandardCharsets.UTF_8).asScala.headOption.getOrElse("")
    if (firstLine != header)
      Files.move(file, file.resolveSibling(file.getFileName.toString + ".old"), StandardCopyOption.REPLACE_EXISTING)
  }
  if (!Files.isRegularFile(file) || Files.size(file) == 0)
    Files.write(file, java.util.List.of(header), StandardCharsets.UTF_8)

  def append(lines: Seq[String]): Unit = synchronized {
    if (lines.nonEmpty) Files.write(file, lines.asJava, StandardCharsets.UTF_8, StandardOpenOption.APPEND)
  }

  /** Lignes de données déjà présentes (sans l'en-tête). */
  def rows: Seq[String] = Files.readAllLines(file, StandardCharsets.UTF_8).asScala.drop(1).toSeq
}

object CsvLog {

  /** Valeur texte protégée pour le CSV (virgules, guillemets). */
  def quote(s: String): String = "\"" + s.replace("\"", "\"\"").replace("\n", " ").replace("\r", " ") + "\""

  /** Remplace tout le contenu d'un CSV d'un coup (fichier temporaire puis renommage) : un lecteur (Streamlit)
    * voit soit l'ancienne version complète, soit la nouvelle, jamais un fichier à moitié écrit. */
  def writeAtomically(file: Path, header: String, lines: Seq[String]): Unit = {
    Option(file.getParent).foreach(Files.createDirectories(_))
    val tmp = file.resolveSibling(s".${file.getFileName}.tmp")
    Files.write(tmp, (header +: lines).asJava, StandardCharsets.UTF_8)
    try Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
    catch { case _: AtomicMoveNotSupportedException => Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING) }
  }
}
