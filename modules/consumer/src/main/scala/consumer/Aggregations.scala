// =====================================================================================================
// FICHIER : Aggregations.scala (module consumer)
// RÔLE    : deux requêtes de streaming secondaires qui relisent les résultats (output/predictions) et
//           calculent en continu : (1) le nombre d'images par fenêtre de 10 s et par catégorie, avec
//           watermark ; (2) le tableau vraie classe x classe prédite (matrice de confusion). Résultats écrits
//           en CSV dans output/aggregates, affichés par le dashboard.
// UTILISÉ PAR : StreamingJob.startAll (si consumer.aggregations=true).
// =====================================================================================================

package consumer

import common.CsvLog
import consumer.PredictionRecord.StatusOk
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.{DataFrame, Encoders, Row, SparkSession}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters._

/** Agrégations en temps réel (étape "Transform : agrégation" du sujet), calculées sur les résultats du Consumer.
  *
  * Elles relisent output/predictions comme un flux (source Parquet) : Spark ne lit que les fichiers validés par
  * la requête "predictions" (journal _spark_metadata), et le modèle n'est PAS rappelé. On n'alourdit donc pas
  * la requête d'inférence, dont on mesure les performances.
  *
  *  1. window_counts : nombre d'images par fenêtre de temps (consumer.window-duration) et par catégorie
  *     (NORMAL, PNEUMONIA, REJECTED, FAILED), selon l'heure d'arrivée de l'image (temps d'événement :
  *     received_at). Le watermark (consumer.watermark) indique à Spark qu'une image ne peut pas arriver avec
  *     plus de ce retard : il peut alors oublier les vieilles fenêtres, ce qui borne la mémoire (l'état).
  *     Mode "update" : à chaque déclenchement, seules les fenêtres modifiées sont réécrites dans le CSV.
  *  2. stats_by_label : tableau cumulé (vérité terrain x catégorie prédite) = matrice de confusion en continu,
  *     avec confiance et durées moyennes. Mode "complete". Pas de fenêtre ici : l'état est borné par le nombre
  *     de combinaisons (3 vérités x 4 catégories), il ne grandit pas avec le flux.
  */
object Aggregations {

  val WindowQuery = "window_counts"
  val StatsQuery  = "stats_by_label"
  val WindowHeader = "window_start,window_end,category,images,avg_confidence,avg_latency_ms"
  val StatsHeader  = "true_label,category,images,avg_confidence,avg_latency_ms,avg_preprocess_ms,avg_inference_ms"

  def start(spark: SparkSession, cfg: ConsumerConfig): Seq[StreamingQuery] = {
    val a = cfg.aggregations
    val trigger = Trigger.ProcessingTime(a.triggerMs)
    Files.createDirectories(a.dir)
    Seq(startWindows(spark, cfg, trigger), startStats(spark, cfg, trigger))
  }

  /** Résultats du Consumer relus comme un flux, avec la catégorie de chaque image. */
  private def results(spark: SparkSession, cfg: ConsumerConfig): DataFrame =
    spark.readStream
      .schema(Encoders.product[PredictionRecord].schema)
      .parquet(StreamingJob.uri(cfg.outputDir))
      .withColumn("category", when(col("status") === StatusOk, col("predicted_label")).otherwise(col("status")))

  def startWindows(spark: SparkSession, cfg: ConsumerConfig, trigger: Trigger): StreamingQuery = {
    val windows = results(spark, cfg)
      .withWatermark("received_at", cfg.aggregations.watermark)
      .groupBy(window(col("received_at"), cfg.aggregations.windowDuration), col("category"))
      .agg(count(lit(1)).as("images"), avg("confidence").as("avg_confidence"), avg("latency_ms").as("avg_latency_ms"))
      .select(
        date_format(col("window.start"), "yyyy-MM-dd'T'HH:mm:ss").as("window_start"),
        date_format(col("window.end"), "yyyy-MM-dd'T'HH:mm:ss").as("window_end"),
        col("category"), col("images"),
        round(col("avg_confidence"), 4).as("avg_confidence"), round(col("avg_latency_ms"), 1).as("avg_latency_ms"))

    val file = cfg.aggregations.dir.resolve("window_counts.csv")
    val sink: (DataFrame, Long) => Unit = (batch, _) => upsert(file, WindowHeader, keyColumns = 3, batch.collect().toSeq)
    windows.writeStream
      .queryName(WindowQuery)
      .outputMode("update")
      .option("checkpointLocation", StreamingJob.uri(cfg.checkpointDir.resolve(WindowQuery)))
      .trigger(trigger)
      .foreachBatch(sink)
      .start()
  }

  def startStats(spark: SparkSession, cfg: ConsumerConfig, trigger: Trigger): StreamingQuery = {
    val stats = results(spark, cfg)
      .groupBy(coalesce(col("true_label"), lit("INCONNU")).as("true_label"), col("category"))
      .agg(count(lit(1)).as("images"),
        round(avg("confidence"), 4).as("avg_confidence"),
        round(avg("latency_ms"), 1).as("avg_latency_ms"),
        round(avg("preprocess_ms"), 3).as("avg_preprocess_ms"),
        round(avg("inference_ms"), 3).as("avg_inference_ms"))

    val file = cfg.aggregations.dir.resolve("stats_by_label.csv")
    val sink: (DataFrame, Long) => Unit = (batch, _) =>
      CsvLog.writeAtomically(file, StatsHeader, batch.collect().toSeq.sortBy(r => (r.getString(0), r.getString(1))).map(line))
    stats.writeStream
      .queryName(StatsQuery)
      .outputMode("complete")
      .option("checkpointLocation", StreamingJob.uri(cfg.checkpointDir.resolve(StatsQuery)))
      .trigger(trigger)
      .foreachBatch(sink)
      .start()
  }

  /** Mode "update" : les lignes reçues remplacent celles de même clé (fenêtre + catégorie) dans le CSV.
    * Côté driver : quelques dizaines de lignes par déclenchement, c'est négligeable. */
  private[consumer] def upsert(file: Path, header: String, keyColumns: Int, rows: Seq[Row]): Unit = {
    val existing: Seq[String] =
      if (Files.isRegularFile(file)) Files.readAllLines(file, StandardCharsets.UTF_8).asScala.drop(1).toSeq else Seq.empty
    def key(l: String) = l.split(",", -1).take(keyColumns).mkString(",")
    val merged = scala.collection.mutable.LinkedHashMap.empty[String, String]
    existing.foreach(l => merged(key(l)) = l)
    rows.map(line).foreach(l => merged(key(l)) = l)
    CsvLog.writeAtomically(file, header, merged.values.toSeq.sorted)
  }

  private def line(r: Row): String = r.toSeq.map {
    case null => ""
    case v    => v.toString
  }.mkString(",")
}
