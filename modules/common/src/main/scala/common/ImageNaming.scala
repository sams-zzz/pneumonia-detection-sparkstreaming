// =====================================================================================================
// FICHIER : ImageNaming.scala (module common)
// RÔLE    : définir le nom donné à chaque image déposée dans data/incoming, ex.
//           "test__PNEUMONIA__person1_virus_6.jpeg", pour garder la vraie classe (utile à l'évaluation)
//           et éviter que deux images de même nom s'écrasent.
// UTILISÉ PAR : le Producer (encode / inferOrigin) et le Consumer (decode pour remplir true_label).
// =====================================================================================================

package common

import java.nio.file.Path

/** Convention de nommage des fichiers déposés dans le répertoire surveillé :
  *
  *   <split>__<LABEL>__<nom d'origine>      ex. test__PNEUMONIA__person1_virus_6.jpeg
  *
  * Pourquoi : le Producer aplatit les sous-dossiers NORMAL/ et PNEUMONIA/ dans un seul répertoire.
  * Sans cette convention, on perdrait la vérité terrain (impossible de mesurer la justesse en streaming)
  * et deux images de même nom venant de dossiers différents s'écraseraient.
  * Le label n'est JAMAIS envoyé au modèle : il sert uniquement à l'évaluation dans Streamlit.
  */
object ImageNaming {

  val Separator = "__"
  val KnownLabels: Set[String] = Set("NORMAL", "PNEUMONIA")
  val UnknownLabel = "UNKNOWN"

  final case class Origin(split: Option[String], label: Option[String], originalName: String)

  def encode(split: String, label: String, originalName: String): String =
    s"${sanitize(split)}$Separator${sanitize(label)}$Separator$originalName"

  /** Décode un nom produit par `encode`. Un nom quelconque reste accepté (split et label inconnus). */
  def decode(fileName: String): Origin = fileName.split(Separator, 3) match {
    case Array(split, label, original) if split.nonEmpty && original.nonEmpty =>
      Origin(Some(split), Some(label.toUpperCase).filter(KnownLabels.contains), original)
    case _ =>
      Origin(None, None, fileName)
  }

  /** Déduit (split, label) des dossiers parents d'une image du dataset,
    * ex. .../chest_xray/test/NORMAL/IM-0001.jpeg -> ("test", "NORMAL"). */
  def inferOrigin(file: Path): (String, String) = {
    val parent = file.toAbsolutePath.normalize().getParent
    val dirs = if (parent == null) Vector.empty[String]
               else (0 until parent.getNameCount).map(i => parent.getName(i).toString).toVector
    val label = dirs.lastOption.map(_.toUpperCase).filter(KnownLabels.contains)
    val split = label match {
      case Some(_) => dirs.dropRight(1).lastOption
      case None    => dirs.lastOption
    }
    (split.map(sanitize).filter(_.nonEmpty).getOrElse("unknown"), label.getOrElse(UnknownLabel))
  }

  private def sanitize(part: String): String = part.replaceAll("[^A-Za-z0-9-]", "-")
}
