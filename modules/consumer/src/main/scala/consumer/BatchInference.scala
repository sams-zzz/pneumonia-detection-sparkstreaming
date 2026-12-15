// =====================================================================================================
// FICHIER : BatchInference.scala (module consumer)
// RÔLE    : le travail fait par chaque tâche Spark sur son groupe de fichiers (une partition) :
//           valider -> décoder + préparer l'image -> prédire avec ONNX par paquets -> fabriquer une ligne
//           PredictionRecord par fichier (OK, REJECTED ou FAILED).
// UTILISÉ PAR : StreamingJob.predictions (dans mapPartitions).
// =====================================================================================================

package consumer

import common.ImageNaming
import consumer.PredictionRecord.{StatusFailed, StatusOk, StatusRejected}
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.TaskContext

import java.sql.Timestamp
import scala.util.control.NonFatal

/** Logique exécutée par les tâches Spark (executors) pour une partition de fichiers d'un micro-batch :
  * validation -> décodage + prétraitement (Scala) -> prédiction ONNX par groupes -> une ligne par fichier.
  *
  * Chaque fichier produit exactement une ligne : OK (prédiction), REJECTED (fichier inexploitable) ou
  * FAILED (erreur du modèle sur cette image). Aucune image ne disparaît silencieusement.
  *
  * Les partitions d'un micro-batch sont traitées en parallèle (une tâche par cœur en local[*]) : il n'y a
  * pas de goulot d'étranglement unique.
  */
object BatchInference {

  /** Une image prête pour le modèle, ou la raison de son rejet. */
  private final case class Prepared(file: IncomingFile, name: String, preprocessMs: Double,
                                    image: Either[ImageValidation.Rejection, (Int, Int, Array[Float])])

  /** Numéro du micro-batch en cours : Spark le transmet aux tâches d'une requête de streaming
    * (propriété locale "streaming.sql.batchId"). -1 hors streaming (tests unitaires). */
  def currentBatchId(): Long =
    Option(TaskContext.get()).flatMap(tc => Option(tc.getLocalProperty("streaming.sql.batchId")))
      .flatMap(_.toLongOption).getOrElse(-1L)

  def processPartition(files: Iterator[IncomingFile], inference: InferenceSettings,
                       validation: ValidationSettings): Iterator[PredictionRecord] = {
    if (!files.hasNext) Iterator.empty
    else {
      // Une seule instance du modèle par JVM (voir OnnxModel.get), rechargée si le fichier a changé.
      val model = OnnxModel.get(inference.modelPath, inference.onnxThreads)
      val batchId = currentBatchId()
      files.grouped(inference.batchSize).flatMap { chunk =>
        processChunk(chunk, batchId, model.info, model.predict, validation, inference.minImageSide)
      }
    }
  }

  /** `predict` est passé en paramètre pour pouvoir tester cette logique sans fichier .onnx. */
  private[consumer] def processChunk(chunk: Seq[IncomingFile], batchId: Long, info: ModelInfo,
                                     predict: Seq[Array[Float]] => Array[Double],
                                     validation: ValidationSettings, minImageSide: Int): Seq[PredictionRecord] = {
    val startedAt = new Timestamp(System.currentTimeMillis())
    val prepared = chunk.map { f =>
      val t0 = System.nanoTime()
      val name = fileNameOf(f.path)
      val image = for {
        _   <- ImageValidation.validate(name, f.content, validation)
        img <- ImagePreprocessing.decodePlane(f.content, minImageSide).left.map(e => ImageValidation.Rejection(e.code, e.message))
      } yield (img.width, img.height, ImagePreprocessing.tensor(img, info.imageSize))
      Prepared(f, name, (System.nanoTime() - t0) / 1e6, image)
    }
    val validIdx = prepared.indices.filter(i => prepared(i).image.isRight)

    val t0 = System.nanoTime()
    val outcomes = predictSafely(validIdx.map(i => prepared(i).image.toOption.get._3), predict)
    val perImageMs = if (validIdx.isEmpty) None else Some((System.nanoTime() - t0) / 1e6 / validIdx.size)
    val processedAt = new Timestamp(System.currentTimeMillis())

    val outcomeOf = validIdx.zip(outcomes).toMap
    prepared.zipWithIndex.map { case (p, i) =>
      val base = baseRecord(p.file, p.name, batchId, startedAt, processedAt).copy(preprocess_ms = Some(p.preprocessMs))
      p.image match {
        case Left(rejection) =>
          base.copy(status = StatusRejected, error_code = Some(rejection.code), error_message = Some(rejection.message))
        case Right((width, height, _)) =>
          val withImage = base.copy(inference_ms = perImageMs, model_version = Some(info.version),
            image_width = Some(width), image_height = Some(height))
          outcomeOf(i) match {
            case Left(error) =>
              withImage.copy(status = StatusFailed, error_code = Some("INFERENCE_ERROR"), error_message = Some(error))
            case Right(prob) =>
              // Même règle que le notebook : PNEUMONIA si la probabilité est strictement supérieure au seuil.
              val positive = prob > info.threshold
              withImage.copy(
                status = StatusOk,
                predicted_label = Some(if (positive) info.classNames(1) else info.classNames(0)),
                pneumonia_probability = Some(prob),
                confidence = Some(if (positive) prob else 1.0 - prob),
                threshold = Some(info.threshold))
          }
      }
    }
  }

  /** Prédit le groupe en un seul appel. Si l'appel échoue, chaque image est réessayée seule : une image qui
    * fait échouer le modèle est marquée FAILED sans faire perdre les prédictions des autres. */
  private def predictSafely(tensors: Seq[Array[Float]], predict: Seq[Array[Float]] => Array[Double]): Seq[Either[String, Double]] = {
    def check(p: Double): Either[String, Double] =
      if (p.isNaN || p < 0 || p > 1) Left(s"sortie du modèle invalide : $p") else Right(p)
    if (tensors.isEmpty) Seq.empty
    else
      try {
        val probs = predict(tensors)
        require(probs.length == tensors.size, s"le modèle a renvoyé ${probs.length} résultats pour ${tensors.size} images")
        probs.toSeq.map(check)
      } catch {
        case NonFatal(_) if tensors.size > 1 =>
          tensors.map { t =>
            try predict(Seq(t)).headOption.map(check).getOrElse(Left("aucun résultat"))
            catch { case NonFatal(e) => Left(s"${e.getClass.getSimpleName}: ${e.getMessage}") }
          }
        case NonFatal(e) => Seq(Left(s"${e.getClass.getSimpleName}: ${e.getMessage}"))
      }
  }

  private def baseRecord(f: IncomingFile, name: String, batchId: Long, startedAt: Timestamp,
                         processedAt: Timestamp): PredictionRecord = {
    val origin = ImageNaming.decode(name)
    PredictionRecord(
      batch_id = batchId,
      file_name = name,
      file_path = f.path,
      file_size_bytes = f.length,
      received_at = f.modificationTime,
      processing_started_at = startedAt,
      processed_at = processedAt,
      latency_ms = math.max(0L, processedAt.getTime - f.modificationTime.getTime),
      preprocess_ms = None,
      inference_ms = None,
      status = StatusRejected,
      error_code = None,
      error_message = None,
      predicted_label = None,
      pneumonia_probability = None,
      confidence = None,
      threshold = None,
      true_label = origin.label,
      source_split = origin.split,
      image_width = None,
      image_height = None,
      model_version = None
    )
  }

  /** Nom du fichier à partir du chemin renvoyé par Spark (URI de type file:/C:/.../incoming/x.jpeg). */
  def fileNameOf(path: String): String = new HadoopPath(path).getName
}
