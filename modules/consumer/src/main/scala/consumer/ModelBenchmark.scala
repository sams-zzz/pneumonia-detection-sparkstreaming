// =====================================================================================================
// FICHIER : ModelBenchmark.scala (module consumer) — programme "consumer.ModelBenchmark"
// RÔLE    : mesurer, SANS Spark, la vitesse de la préparation des images et du modèle ONNX seul
//           (différents nombres de threads et tailles de lot). Donne le plafond théorique à comparer au débit
//           du pipeline complet. Résultat : benchmark/results/.../model_bench.csv.
// LANCÉ PAR : python modules/benchmark/run_benchmark.py (ou --model-only).
// =====================================================================================================

package consumer

import common.{ConsoleLog, CsvLog, FileUtils, PipelineConfig}

import java.nio.file.{Files, Paths}
import scala.util.control.NonFatal

/** Benchmark ISOLÉ du prétraitement et du modèle (sans Spark, sans fichiers qui arrivent, sans écriture) :
  * donne le plafond théorique ("FPS du modèle") à comparer au débit du pipeline complet.
  *
  *  1. prétraitement : décodage + conversion RGB + redimensionnement 150x150, image par image (1 thread) ;
  *  2. inférence ONNX : pour chaque nombre de threads ONNX et chaque taille de lot, temps de prédiction des
  *     mêmes images (déjà prétraitées), répété plusieurs fois, après 2 appels de chauffe.
  *
  * Lancement (depuis la racine du projet) :
  *   sbt "consumer/runMain consumer.ModelBenchmark"
  *   sbt "consumer/runMain consumer.ModelBenchmark bench.images=100 bench.batch-sizes=1,8,32 bench.threads=1,0"
  * ou via le script de benchmark : python modules/benchmark/run_benchmark.py --model-only
  *
  * Paramètres (clé=valeur) : bench.images-dir (défaut : producer.source-dir), bench.images (200),
  * bench.batch-sizes (1,4,8,16,32), bench.threads (1,2,4,0 ; 0 = défaut ONNX Runtime), bench.repeats (3),
  * bench.output (benchmark/results/model_bench.csv).
  */
object ModelBenchmark {

  private val log = new ConsoleLog("model-bench")
  val Header = "kind,threads,batch_size,images,repeats,total_ms,ms_per_image,images_per_s"

  def main(args: Array[String]): Unit = {
    val c = PipelineConfig.load(args.toSeq)
    def opt(k: String, d: String) = c.optString(k).getOrElse(d)
    val dir = c.optPath("bench.images-dir").getOrElse(c.path("producer.source-dir"))
    val n = opt("bench.images", "200").toInt
    val batchSizes = opt("bench.batch-sizes", "1,4,8,16,32").split(",").map(_.trim.toInt).toSeq
    val threadsList = opt("bench.threads", "1,2,4,0").split(",").map(_.trim.toInt).toSeq
    val repeats = opt("bench.repeats", "3").toInt
    val output = c.optPath("bench.output").getOrElse(c.path("pipeline.benchmark-dir").resolve("results/model_bench.csv"))
    val modelPath = c.path("pipeline.onnx-model-path")
    val minSide = c.int("ml.min-image-side")

    val files = FileUtils.listImages(dir, FileUtils.DefaultImageExtensions, recursive = true).take(n)
    if (files.isEmpty) { log.error(s"Aucune image dans $dir"); sys.exit(2) }
    log.info(s"${files.size} image(s) de $dir, modèle $modelPath")

    // 1. Prétraitement (un seul thread : c'est le coût par image, à multiplier par le nombre de cœurs en Spark).
    val bytes = files.map(f => Files.readAllBytes(f))
    val size = OnnxModel.load(modelPath.toFile, 1).info.imageSize
    val t0 = System.nanoTime()
    val tensors = bytes.flatMap(b => ImagePreprocessing.decodePlane(b, minSide).toOption.map(ImagePreprocessing.tensor(_, size)))
    val preprocessMs = (System.nanoTime() - t0) / 1e6
    val rows = Seq.newBuilder[String]
    rows += row("preprocess", 1, 1, tensors.size, 1, preprocessMs)
    log.info(f"Prétraitement : ${preprocessMs / tensors.size}%.2f ms/image (${tensors.size * 1000 / preprocessMs}%.1f img/s sur 1 cœur)")

    // 2. Inférence ONNX seule.
    for (threads <- threadsList) {
      val model = OnnxModel.load(modelPath.toFile, threads)
      try {
        for (bs <- batchSizes) {
          val groups = tensors.grouped(bs).toSeq
          groups.take(2).foreach(model.predict) // chauffe (allocation, optimisation du graphe)
          val start = System.nanoTime()
          for (_ <- 1 to repeats; g <- groups) model.predict(g)
          val totalMs = (System.nanoTime() - start) / 1e6
          rows += row("inference", threads, bs, tensors.size, repeats, totalMs)
          val perImage = totalMs / (tensors.size * repeats)
          log.info(f"ONNX threads=${if (threads == 0) "défaut" else threads.toString}%-6s lot=$bs%-3d : $perImage%.2f ms/image, ${1000 / perImage}%.1f img/s")
        }
      } finally model.close()
    }

    try CsvLog.writeAtomically(output, Header, rows.result())
    catch { case NonFatal(e) => log.error(s"Écriture impossible de $output : ${e.getMessage}"); sys.exit(1) }
    log.info(s"Résultats : $output")
  }

  private def row(kind: String, threads: Int, bs: Int, images: Int, repeats: Int, totalMs: Double): String = {
    val perImage = totalMs / (images * repeats)
    // Locale.ROOT : point décimal quel que soit le système (une JVM en français écrirait "12,5").
    "%s,%d,%d,%d,%d,%.1f,%.3f,%.1f".formatLocal(java.util.Locale.ROOT, kind, threads, bs, images, repeats, totalMs, perImage, 1000 / perImage)
  }
}
