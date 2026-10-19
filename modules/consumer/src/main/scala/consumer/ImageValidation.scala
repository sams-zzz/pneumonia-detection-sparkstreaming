package consumer

import common.FileUtils

/** Validation locale et peu coûteuse, faite par Spark AVANT d'appeler le modèle.
  *
  * Elle évite d'envoyer au service des fichiers manifestement inutilisables, et chaque rejet reçoit un code
  * explicite qui apparaît dans les résultats et dans Streamlit. Le décodage complet de l'image (fichier
  * tronqué, image trop petite…) est vérifié ensuite par le service ML, qui fait de toute façon ce décodage.
  */
object ImageValidation {

  final case class Rejection(code: String, message: String)

  private val JpegMagic = Array[Byte](0xFF.toByte, 0xD8.toByte, 0xFF.toByte)
  private val PngMagic  = Array[Byte](0x89.toByte, 'P'.toByte, 'N'.toByte, 'G'.toByte, 0x0D, 0x0A, 0x1A, 0x0A)

  /** Right(format) si le fichier peut être envoyé au modèle, Left(rejet) sinon. */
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
