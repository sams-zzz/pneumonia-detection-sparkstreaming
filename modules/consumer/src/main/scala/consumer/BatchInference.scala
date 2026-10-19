package consumer

import common.ImageNaming
import consumer.InferenceClient.{ImagePayload, PredictResponse}
import consumer.PredictionRecord.{StatusOk, StatusRejected}
import org.apache.hadoop.fs.{Path => HadoopPath}

import java.sql.Timestamp

/** Logique exécutée sur les executors Spark pour une partition de fichiers :
  * validation locale -> appel du modèle par lots -> une ligne de résultat par fichier.
  *
  * Tous les fichiers produisent une ligne : soit OK avec la prédiction, soit REJECTED avec la raison.
  * Aucune image ne disparaît silencieusement.
  */
object BatchInference {

  def processPartition(files: Iterator[IncomingFile], batchId: Long, ml: MlServiceSettings,
                       validation: ValidationSettings): Iterator[PredictionRecord] = {
    if (!files.hasNext) Iterator.empty
    else {
      val client = new InferenceClient(ml)
      files.grouped(ml.requestBatchSize).flatMap(chunk => processChunk(chunk, batchId, client, validation))
    }
  }

  private[consumer] def processChunk(chunk: Seq[IncomingFile], batchId: Long, client: InferenceClient,
                                     validation: ValidationSettings): Seq[PredictionRecord] = {
    val checked = chunk.map { f =>
      val name = fileNameOf(f.path)
      (f, name, ImageValidation.validate(name, f.content, validation))
    }
    val toSend = checked.collect { case (f, name, Right(_)) => (f, name) }
    val ids: Map[String, String] = toSend.zipWithIndex.map { case ((f, _), i) => f.path -> i.toString }.toMap

    val started = System.nanoTime()
    val response: Option[PredictResponse] =
      if (toSend.isEmpty) None
      else Some(client.predict(toSend.map { case (f, name) => ImagePayload(ids(f.path), name, f.content) }))
    val perImageMs = if (toSend.isEmpty) None else Some((System.nanoTime() - started) / 1e6 / toSend.size)
    val processedAt = new Timestamp(System.currentTimeMillis())

    checked.map {
      case (f, name, Left(rejection)) =>
        baseRecord(f, name, batchId, processedAt).copy(
          status = StatusRejected,
          error_code = Some(rejection.code),
          error_message = Some(rejection.message))

      case (f, name, Right(_)) =>
        val resp = response.get
        val p = resp.predictions(ids(f.path))
        val base = baseRecord(f, name, batchId, processedAt).copy(
          inference_ms = perImageMs,
          threshold = Some(resp.threshold),
          model_version = Some(resp.modelVersion),
          image_width = p.width,
          image_height = p.height)
        if (p.status == StatusOk)
          base.copy(status = StatusOk, predicted_label = p.label, pneumonia_probability = p.probability,
            confidence = p.confidence)
        else
          base.copy(status = StatusRejected, error_code = p.errorCode.orElse(Some("REJECTED_BY_MODEL")),
            error_message = p.errorMessage)
    }
  }

  private def baseRecord(f: IncomingFile, name: String, batchId: Long, processedAt: Timestamp): PredictionRecord = {
    val origin = ImageNaming.decode(name)
    PredictionRecord(
      batch_id = batchId,
      file_name = name,
      file_path = f.path,
      file_size_bytes = f.length,
      received_at = f.modificationTime,
      processed_at = processedAt,
      latency_ms = math.max(0L, processedAt.getTime - f.modificationTime.getTime),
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
