// =====================================================================================================
// FICHIER : ImageValidation.scala (module consumer)
// RÔLE    : premier contrôle d'un fichier reçu, sans le décoder : bonne extension, pas vide, pas trop gros,
//           et vraie signature JPEG ou PNG dans les premiers octets. Sinon : REJECTED avec un code clair.
// UTILISÉ PAR : BatchInference.processPartition.
// =====================================================================================================

package consumer

import common.FileUtils

/** Validation rapide, faite AVANT de décoder l'image (extension, taille, signature binaire).
  *
  * Elle écarte tout de suite les fichiers manifestement inutilisables, et chaque rejet reçoit un code
  * explicite qui apparaît dans les résultats et dans Streamlit. Le décodage complet (fichier tronqué, image
  * trop petite, espace couleur inattendu…) est vérifié ensuite par ImagePreprocessing.decode.
  */
object ImageValidation {

  final case class Rejection(code: String, message: String)

  private val JpegMagic = Array[Byte](0xFF.toByte, 0xD8.toByte, 0xFF.toByte)
  private val PngMagic  = Array[Byte](0x89.toByte, 'P'.toByte, 'N'.toByte, 'G'.toByte, 0x0D, 0x0A, 0x1A, 0x0A)

  /** Right(format) si le fichier peut être décodé, Left(rejet) sinon. */
  def validate(fileName: String, content: Array[Byte], settings: ValidationSettings): Either[Rejection, String] = {
    val ext = FileUtils.extensionOf(fileName)
    if (!settings.extensions.contains(ext))
      Left(Rejection("UNSUPPORTED_EXTENSION", s"Extension '.$ext' non prise en charge (acceptées : ${settings.extensions.toSeq.sorted.mkString(", ")})"))
    else if (content == null || content.isEmpty)
      Left(Rejection("EMPTY_FILE", "Fichier vide (0 octet)"))
    else if (content.length > settings.maxFileBytes)
      Left(Rejection("FILE_TOO_LARGE", s"Fichier de ${content.length} octets, maximum ${settings.maxFileBytes}"))
    else
      detectFormat(content) match {
        case Some(format) => Right(format)
        case None         => Left(Rejection("NOT_AN_IMAGE", "Contenu non reconnu : ni JPEG ni PNG (signature binaire invalide)"))
      }
  }

  /** Reconnaît le format à partir des premiers octets du fichier (signature, ou "magic number"). */
  def detectFormat(bytes: Array[Byte]): Option[String] =
    if (startsWith(bytes, JpegMagic)) Some("JPEG")
    else if (startsWith(bytes, PngMagic)) Some("PNG")
    else None

  private def startsWith(bytes: Array[Byte], prefix: Array[Byte]): Boolean =
    bytes.length >= prefix.length && prefix.indices.forall(i => bytes(i) == prefix(i))
}
