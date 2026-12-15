// =====================================================================================================
// FICHIER : MetricsListener.scala (module consumer)
// RÔLE    : "écouteur" que Spark prévient à la fin de chaque micro-batch. Il écrit une ligne de mesures dans
//           logs/consumer-batches.csv (durées, nombre d'images, OK/REJECTED/FAILED, heure de fin T5) et
//           affiche le résumé "Micro-batch N : ..." dans le terminal.
// UTILISÉ PAR : StreamingJob.startAll ; le CSV est lu par le dashboard, le benchmark et send_image.py.
// =====================================================================================================

package consumer

import common.{ConsoleLog, CsvLog}
import org.apache.spark.sql.Row
import org.apache.spark.sql.streaming.StreamingQueryListener

import java.nio.file.Path
import java.time.Instant
import scala.util.Try

/** Métriques de chaque micro-batch de la requête "predictions", écrites dans logs/consumer-batches.csv.
  *
  * Elles viennent de l'API de suivi de Spark (StreamingQueryListener) : aucune action Spark supplémentaire
  * n'est lancée pour les calculer, donc la mesure ne ralentit pas ce qu'elle mesure.
  *   - durées internes de Spark (durationMs) : triggerExecution (tout le micro-batch), addBatch (lecture +
  *     prétraitement + inférence + écriture Parquet), latestOffset/getBatch (découverte des nouveaux fichiers),
  *     walCommit/commitOffsets (checkpoint) ;
  *   - compteurs OK / REJECTED / FAILED et durées moyennes, calculés pendant le traitement grâce à
  *     Dataset.observe (voir StreamingJob) ;
  *   - committed_at_ms : heure à laquelle Spark annonce le micro-batch terminé (résultats écrits ET validés
  *     dans le checkpoint). C'est T5, la fin de la latence de bout en bout de chaque image du batch.
  */
final class MetricsListener(batchLogFile: Path, triggerIntervalMs: Long, maxFilesPerTrigger: Int)
  extends StreamingQueryListener {

  import MetricsListener._

  private val log = new ConsoleLog("consumer")
  private val csv = new CsvLog(batchLogFile, Header)

  override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit =
    log.info(s"Requête '${event.name}' démarrée")

  override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {
    val p = event.progress
    if (p.name == StreamingJob.PredictionsQuery && p.numInputRows > 0) {
      val committedAt = System.currentTimeMillis()
      val d = p.durationMs
      def dur(k: String): Long = Option(d.get(k)).map(_.longValue).getOrElse(0L)
      val obs: Option[Row] = Option(p.observedMetrics).flatMap(m => Option(m.get(StreamingJob.ObservedMetrics)))
      def obsLong(f: String): Long = obs.flatMap(r => Try(Option(r.getAs[Any](f))).toOption.flatten)
        .map(_.toString.toDouble.toLong).getOrElse(0L)
      def obsDouble(f: String): String = obs.flatMap(r => Try(Option(r.getAs[Any](f))).toOption.flatten)
        .map(v => num(v.toString.toDouble)).getOrElse("")
      val triggerStart = Try(Instant.parse(p.timestamp).toEpochMilli).getOrElse(committedAt - dur("triggerExecution"))
      val ok = obsLong("ok"); val rejected = obsLong("rejected"); val failed = obsLong("failed")
      csv.append(Seq(Seq(
        p.batchId, p.numInputRows, ok, rejected, failed, triggerStart, committedAt,
        dur("triggerExecution"), dur("addBatch"), dur("getBatch"), dur("latestOffset"), dur("queryPlanning"),
        dur("walCommit"), dur("commitOffsets"), obsDouble("avg_preprocess_ms"), obsDouble("avg_inference_ms"),
        fmt(p.inputRowsPerSecond), fmt(p.processedRowsPerSecond), triggerIntervalMs, maxFilesPerTrigger
      ).mkString(",")))
      log.info(f"Micro-batch ${p.batchId}%d : ${p.numInputRows}%d fichier(s) -> OK=$ok%d, REJECTED=$rejected%d, " +
        f"FAILED=$failed%d en ${dur("triggerExecution")}%d ms (${p.processedRowsPerSecond}%.1f img/s)")
    }
  }

  override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit =
    event.exception match {
      case Some(e) =>
        log.error(s"Une requête s'est arrêtée sur une erreur : ${e.linesIterator.take(3).mkString(" | ")}")
        log.error("Le micro-batch en cours n'a pas été validé : il sera rejoué au prochain démarrage (aucune perte).")
      case None => log.info("Requête arrêtée proprement.")
    }

  private def fmt(v: Double): String = if (v.isNaN || v.isInfinite) "" else num(v)

  /** Nombre au format CSV, toujours avec un point décimal (une JVM en français écrirait "12,5"). */
  private def num(v: Double): String = "%.3f".formatLocal(java.util.Locale.ROOT, v)
}

object MetricsListener {
  val Header: String = Seq("batch_id", "num_input_rows", "ok", "rejected", "failed", "trigger_start_ms", "committed_at_ms",
    "trigger_execution_ms", "add_batch_ms", "get_batch_ms", "latest_offset_ms", "query_planning_ms", "wal_commit_ms",
    "commit_offsets_ms", "avg_preprocess_ms", "avg_inference_ms", "input_rows_per_s", "processed_rows_per_s",
    "trigger_interval_ms", "max_files_per_trigger").mkString(",")
}
