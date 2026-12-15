// =====================================================================================================
// FICHIER : SentFilesState.scala (module producer)
// RÔLE    : la "mémoire" du Producer : la liste des images déjà envoyées, gardée dans
//           checkpoint/producer/sent-files.txt, pour ne pas les renvoyer au lancement suivant.
// UTILISÉ PAR : FileProducer (main, publicationSequence, run).
// =====================================================================================================

package producer.helpers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardOpenOption}
import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** Mémoire persistante du Producer : un fichier texte avec le nom (dans le répertoire surveillé) de chaque
  * image déjà envoyée, une par ligne.
  *
  * Au redémarrage, ces images ne sont pas renvoyées. Le fichier est complété APRÈS chaque lot : en cas
  * d'arrêt brutal au milieu d'un lot, une image peut être recopiée, mais AtomicCopier la détecte comme déjà
  * présente (SKIPPED_EXISTS). Résultat : aucune image n'est perdue ni dupliquée côté Consumer.
  */
final class SentFilesState(val file: Path) {

  private val sent = mutable.HashSet.empty[String]

  if (Files.isRegularFile(file))
    Files.readAllLines(file, StandardCharsets.UTF_8).asScala.map(_.trim).filter(_.nonEmpty).foreach(sent += _)

  def contains(name: String): Boolean = sent.contains(name)

  def size: Int = sent.size

  def markSent(names: Seq[String]): Unit = {
    val fresh = names.filterNot(sent.contains)
    if (fresh.nonEmpty) {
      Option(file.getParent).foreach(Files.createDirectories(_))
      Files.write(file, fresh.asJava, StandardCharsets.UTF_8,
        StandardOpenOption.CREATE, StandardOpenOption.APPEND, StandardOpenOption.WRITE)
      sent ++= fresh
    }
  }

  /** Oublie tout ce qui a été envoyé (option --reset). */
  def reset(): Unit = {
    Files.deleteIfExists(file)
    sent.clear()
  }
}
