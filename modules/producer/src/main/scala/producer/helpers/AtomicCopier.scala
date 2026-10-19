package producer.helpers

import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, Paths, StandardCopyOption}
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** Copie "tout ou rien" d'une image vers le répertoire surveillé.
  *
  * Problème : si on copie directement image.jpeg dans le dossier surveillé, Spark peut lister le fichier
  * pendant la copie et lire une image tronquée.
  * Solution :
  *   1. copier vers ".image.jpeg.tmp" dans le MÊME dossier. Spark ignore les fichiers qui commencent
  *      par "." ou "_", il ne verra donc jamais ce fichier temporaire ;
  *   2. renommer en "image.jpeg" avec ATOMIC_MOVE. Sur un même disque, un renommage est atomique :
  *      le fichier final apparaît d'un coup, complet.
  *
  * Les champs sont des String (et non des Path) car ces objets sont envoyés aux tâches Spark :
  * ils doivent être sérialisables.
  */
object AtomicCopier {

  val Copied  = "COPIED"
  val Skipped = "SKIPPED_EXISTS"
  val Failed  = "FAILED"

  final case class CopyTask(source: String, destinationDir: String, destinationName: String)

  final case class CopyResult(task: CopyTask, status: String, bytes: Long, error: Option[String])

  def tempNameFor(destinationName: String): String = s".$destinationName.tmp"

  def copy(task: CopyTask): CopyResult = {
    val dir  = Paths.get(task.destinationDir)
    val dest = dir.resolve(task.destinationName)
    val tmp  = dir.resolve(tempNameFor(task.destinationName))
    try {
      if (Files.exists(dest)) {
        // Déjà déposé (ex. Producer interrompu après la copie mais avant la mise à jour de son état) :
        // on ne réécrit pas, Spark ignorerait de toute façon un fichier déjà vu au même chemin.
        CopyResult(task, Skipped, Files.size(dest), None)
      } else {
        Files.copy(Paths.get(task.source), tmp, StandardCopyOption.REPLACE_EXISTING)
        try Files.move(tmp, dest, StandardCopyOption.ATOMIC_MOVE)
        catch { case _: AtomicMoveNotSupportedException => Files.move(tmp, dest) }
        CopyResult(task, Copied, Files.size(dest), None)
      }
    } catch {
      case NonFatal(e) =>
        try Files.deleteIfExists(tmp) catch { case NonFatal(_) => () }
        CopyResult(task, Failed, 0L, Some(s"${e.getClass.getSimpleName}: ${e.getMessage}"))
    }
  }

  /** Supprime les fichiers temporaires laissés par un arrêt brutal pendant une copie. */
  def cleanupTempFiles(dir: Path): Int = {
    if (!Files.isDirectory(dir)) 0
    else {
      val stream = Files.list(dir)
      try {
        val stale = stream.iterator().asScala
          .filter(p => Files.isRegularFile(p))
          .filter { p => val n = p.getFileName.toString; n.startsWith(".") && n.endsWith(".tmp") }
          .toVector
        stale.foreach(Files.deleteIfExists)
        stale.size
      } finally stream.close()
    }
  }
}
