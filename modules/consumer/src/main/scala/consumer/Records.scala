// =====================================================================================================
// FICHIER : Records.scala (module consumer)
// RÔLE    : les deux "formes" de données du Consumer :
//           - IncomingFile     : ce que Spark lit pour chaque fichier arrivé (entrée) ;
//           - PredictionRecord : la ligne de résultat écrite dans le Parquet (sortie), lue par le dashboard.
// =====================================================================================================

package consumer

import java.sql.Timestamp

/** Une ligne lue par la source `binaryFile` (colonnes fixées par Spark). */
final case class IncomingFile(path: String, modificationTime: Timestamp, length: Long, content: Array[Byte])

/** Une ligne de résultat écrite dans output/predictions (schéma Parquet du projet). Une ligne par fichier reçu.
  *
  * status :
  *   - OK       : image valide, prédiction disponible ;
  *   - REJECTED : fichier inexploitable (extension, vide, corrompu, trop petit…), voir error_code ;
  *   - FAILED   : image valide mais le modèle n'a pas pu la prédire (erreur d'inférence), voir error_code.
  *
  * Horodatages (UTC dans le Parquet) :
  *   received_at           ≈ T1 : date de modification du fichier, c.-à-d. sa publication par le Producer
  *   processing_started_at = T3 : début du traitement de son groupe d'images par la tâche Spark
  *   processed_at          = T4 : fin de l'inférence
  * La fin de bout en bout (T5 : résultat écrit et micro-batch validé) est dans logs/consumer-batches.csv
  * (committed_at_ms du batch_id), car elle n'est connue qu'après l'écriture de ces lignes.
  */
final case class PredictionRecord(
  batch_id: Long,                        // numéro du micro-batch Spark
  file_name: String,                     // identifiant stable de l'image
  file_path: String,
  file_size_bytes: Long,
  received_at: Timestamp,
  processing_started_at: Timestamp,
  processed_at: Timestamp,
  latency_ms: Long,                      // processed_at - received_at (attente + traitement, hors écriture)
  preprocess_ms: Option[Double],         // décodage + redimensionnement de cette image
  inference_ms: Option[Double],          // durée de l'appel ONNX de son groupe, divisée par le nombre d'images
  status: String,
  error_code: Option[String],
  error_message: Option[String],
  predicted_label: Option[String],       // NORMAL ou PNEUMONIA
  pneumonia_probability: Option[Double], // sortie sigmoïde du modèle = P(PNEUMONIA)
  confidence: Option[Double],            // probabilité de la classe prédite
  threshold: Option[Double],
  true_label: Option[String],            // vérité terrain issue du nom de fichier (évaluation uniquement)
  source_split: Option[String],
  image_width: Option[Int],
  image_height: Option[Int],
  model_version: Option[String]
)

object PredictionRecord {
  val StatusOk       = "OK"
  val StatusRejected = "REJECTED"
  val StatusFailed   = "FAILED"
}
