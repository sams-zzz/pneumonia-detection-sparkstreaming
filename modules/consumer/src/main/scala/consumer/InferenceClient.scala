package consumer

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

import java.io.IOException
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.Base64
import scala.jdk.CollectionConverters._

/** Client HTTP de l'API d'inférence Python (modules/ml-service/app.py).
  *
  * Contrat :
  *   GET  /health  -> 200 si le modèle est chargé, 503 sinon
  *   POST /predict -> {"images":[{"id","filename","content_base64"}]}
  *                 <- {"model_version","threshold","results":[{"id","status","label","probability_pneumonia",
  *                     "confidence","width","height","error_code","error_message"}]}
  *
  * Une instance est créée par partition Spark (HttpClient n'est pas sérialisable).
  */
final class InferenceClient(settings: MlServiceSettings) {

  import InferenceClient._

  private val http = HttpClient.newBuilder()
    .version(HttpClient.Version.HTTP_1_1)
    .connectTimeout(Duration.ofSeconds(10))
    .build()
  private val mapper = new ObjectMapper()

  /** Right(description) si le service répond et que le modèle est chargé. */
  def health(): Either[String, String] =
    try {
      val req = HttpRequest.newBuilder(URI.create(s"${settings.baseUrl}/health"))
        .timeout(Duration.ofSeconds(5)).GET().build()
      val resp = http.send(req, HttpResponse.BodyHandlers.ofString())
      if (resp.statusCode() == 200) {
        val json = mapper.readTree(resp.body())
        Right(s"modèle ${text(json, "model_version").getOrElse("?")}, seuil ${json.path("threshold").asDouble()}")
      } else Left(s"HTTP ${resp.statusCode()} : ${resp.body().take(300)}")
    } catch {
      case e: IOException          => Left(s"${e.getClass.getSimpleName}: ${e.getMessage}")
      case e: InterruptedException => Thread.currentThread().interrupt(); Left("interrompu")
    }

  /** Attend que le service soit prêt. Retourne false si le délai est dépassé. */
  def waitUntilReady(maxWaitSeconds: Int, onRetry: String => Unit): Boolean = {
    val deadline = System.currentTimeMillis() + maxWaitSeconds * 1000L
    var status = health()
    while (status.isLeft && System.currentTimeMillis() < deadline) {
      onRetry(status.left.getOrElse(""))
      Thread.sleep(5000)
      status = health()
    }
    status.isRight
  }

  /** Envoie un lot d'images et retourne une prédiction par id. Relance en cas d'indisponibilité temporaire. */
  def predict(images: Seq[ImagePayload]): PredictResponse = {
    val body = buildRequestBody(images)
    withRetries {
      val req = HttpRequest.newBuilder(URI.create(s"${settings.baseUrl}/predict"))
        .timeout(Duration.ofMillis(settings.requestTimeoutMs))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build()
      val resp = http.send(req, HttpResponse.BodyHandlers.ofString())
      resp.statusCode() match {
        case 200                    => parseResponse(resp.body(), images.map(_.id))
        case c if c >= 500          => throw new RetryableServiceException(s"HTTP $c : ${resp.body().take(300)}")
        case c                      => throw new IllegalStateException(s"Requête refusée par le service ML (HTTP $c) : ${resp.body().take(500)}")
      }
    }
  }

  private def withRetries[T](op: => T): T = {
    var attempt = 0
    var lastError: Throwable = null
    while (attempt <= settings.maxRetries) {
      try return op
      catch {
        case e @ (_: IOException | _: RetryableServiceException) =>
          lastError = e
          attempt += 1
          if (attempt <= settings.maxRetries) Thread.sleep(settings.retryBackoffMs * (1L << (attempt - 1)))
      }
    }
    throw new ServiceUnavailableException(
      s"Service ML injoignable à ${settings.baseUrl} après ${settings.maxRetries + 1} tentative(s) : ${lastError.getMessage}",
      lastError)
  }

  private[consumer] def buildRequestBody(images: Seq[ImagePayload]): String = {
    val root = mapper.createObjectNode()
    val arr = root.putArray("images")
    images.foreach { img =>
      arr.addObject()
        .put("id", img.id)
        .put("filename", img.fileName)
        .put("content_base64", Base64.getEncoder.encodeToString(img.content))
    }
    mapper.writeValueAsString(root)
  }

  private[consumer] def parseResponse(body: String, expectedIds: Seq[String]): PredictResponse = {
    val json = mapper.readTree(body)
    val results = json.path("results").elements().asScala.map { r =>
      val p = ServicePrediction(
        id           = r.path("id").asText(),
        status       = r.path("status").asText(),
        label        = text(r, "label"),
        probability  = number(r, "probability_pneumonia"),
        confidence   = number(r, "confidence"),
        width        = number(r, "width").map(_.toInt),
        height       = number(r, "height").map(_.toInt),
        errorCode    = text(r, "error_code"),
        errorMessage = text(r, "error_message")
      )
      p.id -> p
    }.toMap
    val missing = expectedIds.filterNot(results.contains)
    if (missing.nonEmpty)
      throw new IllegalStateException(s"Réponse du service ML incomplète : aucun résultat pour les ids ${missing.mkString(", ")}")
    PredictResponse(text(json, "model_version").getOrElse("inconnu"), json.path("threshold").asDouble(), results)
  }
}

object InferenceClient {

  final case class ImagePayload(id: String, fileName: String, content: Array[Byte])

  final case class ServicePrediction(id: String, status: String, label: Option[String], probability: Option[Double],
                                     confidence: Option[Double], width: Option[Int], height: Option[Int],
                                     errorCode: Option[String], errorMessage: Option[String])

  final case class PredictResponse(modelVersion: String, threshold: Double, predictions: Map[String, ServicePrediction])

  /** Erreur temporaire (5xx) : on peut réessayer. */
  final class RetryableServiceException(msg: String) extends RuntimeException(msg)

  /** Le service reste indisponible après toutes les tentatives : le micro-batch échoue et sera rejoué. */
  final class ServiceUnavailableException(msg: String, cause: Throwable) extends RuntimeException(msg, cause)

  private def text(node: JsonNode, field: String): Option[String] =
    Option(node.get(field)).filterNot(_.isNull).map(_.asText()).filter(_.nonEmpty)

  private def number(node: JsonNode, field: String): Option[Double] =
    Option(node.get(field)).filter(_.isNumber).map(_.asDouble())
}
