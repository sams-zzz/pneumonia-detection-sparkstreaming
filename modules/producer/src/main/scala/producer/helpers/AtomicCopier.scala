// =====================================================================================================
// FICHIER : AtomicCopier.scala (module producer)
// RÔLE    : copier UNE image dans data/incoming de façon "tout ou rien" : copie vers un fichier caché
//           ".nom.tmp" avec Hadoop (FileUtil.copy), puis renommage instantané en "nom". Le Consumer ne voit
//           donc jamais une image à moitié copiée.
// UTILISÉ PAR : FileProducer.run, à l'intérieur des tâches Spark (foreachPartition).
// =====================================================================================================

package producer.helpers

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, FileUtil, Path => HPath}

import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, Paths, StandardCopyOption}
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** Publication "tout ou rien" d'une image dans le répertoire surveillé.
  *
  * Problème : si on copie directement image.jpeg dans le dossier surveillé, Spark peut lister le fichier
  * pendant la copie et lire une image tronquée.
  * Solution, en deux temps :
  *   1. copie avec `FileUtil.copy` de Hadoop (la même couche d'entrées/sorties que Spark, comme demandé par le
  *      sujet) vers ".image.jpeg.tmp", dans le MÊME dossier. Spark ignore les fichiers qui commencent par
  *      "." ou "_" : il ne verra jamais ce fichier temporaire ;
  *   2. renommage en "image.jpeg" avec ATOMIC_MOVE. Dans un même dossier (donc un même disque), un renommage
  *      est atomique : le fichier final apparaît d'un coup, complet. Si le système de fichiers ne le permet pas
  *      (cas rare : certains partages réseau), on fait un renommage simple et `atomic = false` le signale.
  *
  * Les champs sont des String (et non des Path) car ces objets voyagent vers les tâches Spark :
  * ils doivent être sérialisables.
  */
object AtomicCopier {

  val Copied  = "COPIED"
  val Skipped = "SKIPPED_EXISTS"
  val Failed  = "FAILED"

  final case class CopyTask(source: String, destinationDir: String, destinationName: String)

  /** Résultat d'une publication. `publishedAtMs` = heure (horloge système, ms) à laquelle le fichier est
    * devenu visible dans le répertoire surveillé : c'est le point de départ de la latence de bout en bout. */
  final case class CopyResult(task: CopyTask, status: String, bytes: Long, publishedAtMs: Long,
                              atomic: Boolean, error: Option[String])

  /** Système de fichiers Hadoop local "brut" : pas de fichiers de contrôle .crc à côté des images. */
  final class Context {
    val conf = new Configuration()
    val fs: FileSystem = FileSystem.getLocal(conf).getRaw
  }

  def tempNameFor(destinationName: String): String = s".$destinationName.tmp"

  def copy(task: CopyTask): CopyResult = copy(task, new Context)

  def copy(task: CopyTask, ctx: Context): CopyResult = {
    val dir  = Paths.get(task.destinationDir)
    val dest = dir.resolve(task.destinationName)
    val tmp  = dir.resolve(tempNameFor(task.destinationName))
    try {
      if (Files.exists(dest)) {
        // Déjà publiée (ex. Producer interrompu après la copie mais avant la mise à jour de son état) :
        // on ne réécrit pas ; Spark ignorerait de toute façon un fichier déjà vu au même chemin.
        CopyResult(task, Skipped, Files.size(dest), System.currentTimeMillis(), atomic = true, None)
      } else {
        val src = hadoopPath(Paths.get(task.source))
        if (!ctx.fs.exists(src)) throw new java.io.FileNotFoundException(s"source introuvable : ${task.source}")
        if (!FileUtil.copy(ctx.fs, src, ctx.fs, hadoopPath(tmp), false, true, ctx.conf))
          throw new java.io.IOException(s"FileUtil.copy a échoué pour ${task.source}")
        val atomic =
          try { Files.move(tmp, dest, StandardCopyOption.ATOMIC_MOVE); true }
          catch { case _: AtomicMoveNotSupportedException => Files.move(tmp, dest); false }
        CopyResult(task, Copied, Files.size(dest), System.currentTimeMillis(), atomic, None)
      }
    } catch {
      case NonFatal(e) =>
        try Files.deleteIfExists(tmp) catch { case NonFatal(_) => () }
        CopyResult(task, Failed, 0L, System.currentTimeMillis(), atomic = true, Some(s"${e.getClass.getSimpleName}: ${e.getMessage}"))
    }
  }

  private def hadoopPath(p: Path): HPath = new HPath(p.toAbsolutePath.toUri)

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
