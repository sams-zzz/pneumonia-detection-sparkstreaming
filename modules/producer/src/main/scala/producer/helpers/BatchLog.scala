// =====================================================================================================
// FICHIER : BatchLog.scala (module producer)
// RÔLE    : les deux journaux CSV du Producer :
//           - logs/producer-batches.csv  : une ligne par lot (heure prévue, retard, durée de copie...) ;
//           - logs/producer-manifest.csv : une ligne par image, avec l'heure exacte de publication (T1),
//             point de départ de la latence de bout en bout mesurée par le benchmark et le dashboard.
// UTILISÉ PAR : FileProducer.run.
// =====================================================================================================

package producer.helpers

import common.CsvLog

import java.nio.file.Path

/** Journal des lots du Producer (logs/producer-batches.csv) : une ligne par lot publié.
  *
  *  - scheduled_at_ms : heure prévue du lot (début + numéro du lot x intervalle : cadence fixe) ;
  *  - started_at_ms / finished_at_ms : début et fin réels de la publication du lot ;
  *  - lag_ms : retard du lot sur l'heure prévue (> 0 si la copie d'un lot dure plus que l'intervalle) ;
  *  - copy_ms : durée de la publication du lot (job Spark compris).
  * Les heures sont en millisecondes depuis 1970 (horloge système), comparables à celles du Consumer
  * puisque les deux tournent sur la même machine.
  */
final class BatchLog(file: Path) extends CsvLog(file, BatchLog.Header) {

  private var lastId: Long = rows.flatMap(_.split(",").headOption.flatMap(_.toLongOption)).maxOption.getOrElse(0L)

  def nextBatchId(): Long = { lastId += 1; lastId }

  def append(batchId: Long, scheduledAtMs: Long, startedAtMs: Long, finishedAtMs: Long, intervalMs: Long,
             size: Int, copied: Int, skipped: Int, failed: Int, cumulativeCopied: Long): Unit =
    append(Seq(Seq(batchId, scheduledAtMs, startedAtMs, finishedAtMs, math.max(0L, startedAtMs - scheduledAtMs),
      intervalMs, size, copied, skipped, failed, finishedAtMs - startedAtMs, cumulativeCopied).mkString(",")))
}

object BatchLog {
  val Header = "batch_id,scheduled_at_ms,started_at_ms,finished_at_ms,lag_ms,interval_ms,size,copied,skipped,failed," +
    "copy_ms,cumulative_copied"
}

/** Manifeste de publication (logs/producer-manifest.csv) : une ligne par image, avec l'heure exacte à
  * laquelle elle est devenue visible pour le Consumer. C'est la référence pour mesurer la latence de bout en
  * bout (on ne se fie pas à la date de modification du fichier, qui dépend du système de fichiers). */
final class ManifestLog(file: Path) extends CsvLog(file, ManifestLog.Header) {
  def append(batchId: Long, results: Seq[AtomicCopier.CopyResult]): Unit =
    append(results.map { r =>
      Seq(batchId.toString, CsvLog.quote(r.task.destinationName), r.status, r.bytes.toString, r.publishedAtMs.toString,
        r.atomic.toString, CsvLog.quote(r.error.getOrElse(""))).mkString(",")
    })
}

object ManifestLog {
  val Header = "batch_id,file_name,status,bytes,published_at_ms,atomic,error"
}
