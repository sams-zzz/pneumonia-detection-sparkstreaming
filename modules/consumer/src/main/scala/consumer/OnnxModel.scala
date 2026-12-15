// =====================================================================================================
// FICHIER : OnnxModel.scala (module consumer)
// RÔLE    : charger le modèle models/classifier.onnx dans la JVM avec ONNX Runtime, vérifier qu'il respecte
//           le contrat (entrée [n,150,150,3], sortie [n,1]), et prédire P(PNEUMONIA) pour un paquet d'images.
//           Un seul modèle partagé par toutes les tâches Spark, rechargé automatiquement si le fichier change.
// UTILISÉ PAR : StreamingJob (chargement au démarrage), BatchInference (prédiction), ModelBenchmark.
// =====================================================================================================

package consumer

import ai.onnxruntime.{OnnxTensor, OrtEnvironment, OrtSession}

import java.io.File
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.file.Files
import java.util.Collections
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** Informations lues dans les métadonnées du fichier .onnx (écrites par train_model.py export). */
final case class ModelInfo(version: String, threshold: Double, imageSize: Int, classNames: Seq[String])

/** Le modèle exporté par le service ML, exécuté DANS la JVM du Consumer grâce à ONNX Runtime.
  *
  * Pas d'API ni de service Python pendant le streaming : le Consumer lit le fichier .onnx et prédit lui-même.
  * Le modèle entraîné en Python (Keras) s'exécute ici à l'identique (vérifié à l'export : mêmes probabilités
  * que Keras à 1e-4 près).
  *
  * Contrat (voir modules/ml-service/pneumonia_ml/onnx_export.py) :
  *   entrée  float32 [n, taille, taille, 3]  (RGB, pixels / 255, préparés par ImagePreprocessing)
  *   sortie  float32 [n, 1]                  (P(PNEUMONIA), sortie sigmoïde)
  *
  * Une seule session par JVM, partagée par toutes les tâches Spark : ONNX Runtime autorise plusieurs appels
  * `run` simultanés sur une même session. Le nombre de threads utilisés par CHAQUE appel est réglable
  * (consumer.onnx-threads) : avec local[*], plusieurs tâches Spark prédisent en même temps, donc 1 thread par
  * appel évite que N tâches x N threads se disputent les mêmes cœurs.
  */
final class OnnxModel private (session: OrtSession, options: OrtSession.SessionOptions, val info: ModelInfo) {

  private val env = OrtEnvironment.getEnvironment()
  private val inputName = session.getInputNames.iterator.next
  private val valuesPerImage = info.imageSize * info.imageSize * 3

  /** Une probabilité P(PNEUMONIA) par image. Toutes les images sont prédites en un seul appel.
    * Chaque image est un tableau plat de taille x taille x 3 valeurs (ImagePreprocessing.toTensor). */
  def predict(images: Seq[Array[Float]]): Array[Double] =
    if (images.isEmpty) Array.empty
    else {
      // Tampon "direct" (hors tas Java) : ONNX Runtime le lit sans copie supplémentaire.
      val buffer = ByteBuffer.allocateDirect(images.size * valuesPerImage * 4).order(ByteOrder.nativeOrder()).asFloatBuffer()
      images.foreach { img =>
        require(img.length == valuesPerImage, s"image de ${img.length} valeurs, attendu $valuesPerImage")
        buffer.put(img)
      }
      buffer.rewind()
      val shape = Array(images.size.toLong, info.imageSize.toLong, info.imageSize.toLong, 3L)
      // Les tenseurs ONNX Runtime vivent hors de la JVM : on les libère explicitement (try/finally).
      val tensor = OnnxTensor.createTensor(env, buffer, shape)
      try {
        val result = session.run(Collections.singletonMap(inputName, tensor))
        try {
          val out = result.get(0).getValue.asInstanceOf[Array[Array[Float]]]
          require(out.length == images.size, s"le modèle a renvoyé ${out.length} résultats pour ${images.size} images")
          out.map(_(0).toDouble)
        } finally result.close()
      } finally tensor.close()
    }

  private[consumer] def close(): Unit = {
    session.close()
    options.close()
  }
}

object OnnxModel {

  /** Le modèle n'a pas pu être chargé (fichier absent, illisible ou ne respectant pas le contrat). */
  final class ModelUnavailableException(msg: String, cause: Throwable = null) extends RuntimeException(msg, cause)

  /** Modèle courant, partagé par toutes les tâches Spark de la JVM (en local[*] : driver et executors).
    * Il est chargé une fois, puis rechargé automatiquement si le service ML exporte un nouveau fichier. */
  private final case class Loaded(path: String, lastModified: Long, length: Long, threads: Int, model: OnnxModel)
  private var current: Option[Loaded] = None
  // L'ancien modèle n'est fermé qu'au rechargement suivant : une tâche peut encore être en train de l'utiliser.
  private var retired: Option[OnnxModel] = None

  /** Modèle à utiliser. Vérifie (un simple `stat` du fichier) s'il a changé depuis le dernier chargement.
    * Si le nouveau fichier est invalide, on garde l'ancien modèle (et on réessaiera au prochain appel). */
  def get(path: String, threads: Int = 1, onReload: ModelInfo => Unit = _ => ()): OnnxModel = synchronized {
    val file = new File(path)
    val upToDate = current.exists(c => c.path == path && c.threads == threads &&
      c.lastModified == file.lastModified && c.length == file.length)
    if (!upToDate) {
      if (!file.isFile) {
        current match {
          case Some(c) if c.path == path => // fichier supprimé : on continue avec le modèle déjà chargé
          case _ => throw new ModelUnavailableException(
            s"Modèle ONNX introuvable : $path. Exportez-le : python modules/ml-service/train_model.py export")
        }
      } else {
        try {
          val (lastModified, length) = (file.lastModified, file.length)
          val model = load(file, threads)
          retired.foreach(_.close())
          retired = current.map(_.model)
          current = Some(Loaded(path, lastModified, length, threads, model))
          onReload(model.info)
        } catch {
          case NonFatal(e) if current.exists(_.path == path) =>
            Console.err.println(s"[consumer] nouveau modèle illisible (${e.getMessage}) : l'ancien est conservé")
          case NonFatal(e) =>
            throw new ModelUnavailableException(s"Impossible de charger le modèle ONNX $path : ${e.getMessage}", e)
        }
      }
    }
    current.get.model
  }

  /** Charge un fichier .onnx et vérifie qu'il respecte le contrat du pipeline. */
  def load(file: File, threads: Int = 1): OnnxModel = {
    val options = new OrtSession.SessionOptions()
    if (threads > 0) options.setIntraOpNumThreads(threads)
    options.setInterOpNumThreads(1)
    // Lecture des octets (et non du chemin) : le fichier n'est pas verrouillé, le service ML peut le remplacer.
    val s = try OrtEnvironment.getEnvironment().createSession(Files.readAllBytes(file.toPath), options)
            catch { case NonFatal(e) => options.close(); throw e }
    try {
      val meta = s.getMetadata.getCustomMetadata.asScala
      def required(key: String): String = meta.getOrElse(key,
        throw new ModelUnavailableException(s"Métadonnée '$key' absente du modèle : exportez-le avec train_model.py export"))
      val info = ModelInfo(
        version    = required("version"),
        threshold  = required("threshold").toDouble,
        imageSize  = required("image_size").toInt,
        classNames = required("class_names").split(",").map(_.trim).toSeq)
      require(info.classNames.size == 2, s"2 classes attendues, reçu ${info.classNames.mkString(",")}")
      require(info.threshold > 0 && info.threshold < 1, s"seuil invalide ${info.threshold}")
      val model = new OnnxModel(s, options, info)
      // Prédiction "à vide" : vérifie la forme d'entrée/sortie dès le chargement plutôt qu'au premier micro-batch.
      val probe = model.predict(Seq(new Array[Float](info.imageSize * info.imageSize * 3)))
      require(probe.length == 1 && probe(0) >= 0 && probe(0) <= 1, "la sortie du modèle doit être une probabilité [n, 1]")
      model
    } catch {
      case NonFatal(e) => s.close(); options.close(); throw e
    }
  }
}
