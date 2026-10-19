package consumer

import java.sql.Timestamp

/** Une ligne lue par la source `binaryFile` (colonnes fixées par Spark). */
final case class IncomingFile(path: String, modificationTime: Timestamp, length: Long, content: Array[Byte])

/** Une ligne de résultat écrite dans output/predictions (schéma Parquet du projet).
  *
  * status :
  *   - OK       : image valide, prédiction disponible ;
  *   - REJECTED : fichier inexploitable (extension, vide, corrompu, trop petit…), voir error_code.
  */
final case class PredictionRecord(
  batch_id: Long,
  file_name: String,
  file_path: String,
  file_size_bytes: Long,
  received_at: Timestamp,              // arrivée du fichier dans le répertoire surveillé (date de modification)
  processed_at: Timestamp,             // fin du traitement par le Consumer
  latency_ms: Long,                    // processed_at - received_at : attente + traitement
  inference_ms: Option[Double],        // durée de l'appel au modèle, moyenne par image du lot HTTP
  status: String,
  error_code: Option[String],
  error_message: Option[String],
  predicted_label: Option[String],     // NORMAL ou PNEUMONIA
  pneumonia_probability: Option[Double], // sortie sigmoïde du modèle = P(PNEUMONIA)
  confidence: Option[Double],          // probabilité de la classe prédite
  threshold: Option[Double],
  true_label: Option[String],          // vérité terrain issue du nom de fichier (évaluation uniquement)
  source_split: Option[String],
  image_width: Option[Int],
  image_height: Option[Int],
  model_version: Option[String]
)

object PredictionRecord {
  val StatusOk       = "OK"
  val StatusRejected = "REJECTED"
}
