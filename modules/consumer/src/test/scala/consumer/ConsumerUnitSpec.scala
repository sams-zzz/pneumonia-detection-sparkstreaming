package consumer

import org.scalatest.funsuite.AnyFunSuite

class ConsumerUnitSpec extends AnyFunSuite {

  private val validation = ValidationSettings(maxFileBytes = 1000, extensions = Set("jpg", "jpeg", "png"))
  private val jpeg = Array[Byte](0xFF.toByte, 0xD8.toByte, 0xFF.toByte, 0xE0.toByte, 1, 2, 3)
  private val png = Array[Byte](0x89.toByte, 'P'.toByte, 'N'.toByte, 'G'.toByte, 0x0D, 0x0A, 0x1A, 0x0A, 0)

  test("validation : JPEG et PNG reconnus par leur signature") {
    assert(ImageValidation.validate("a.jpeg", jpeg, validation) == Right("JPEG"))
    assert(ImageValidation.validate("a.PNG", png, validation) == Right("PNG"))
  }

  test("validation : chaque cas de rejet a son code") {
    def code(name: String, bytes: Array[Byte]) = ImageValidation.validate(name, bytes, validation).left.map(_.code)
    assert(code("a.txt", jpeg) == Left("UNSUPPORTED_EXTENSION"))
    assert(code("a.jpeg", Array.emptyByteArray) == Left("EMPTY_FILE"))
    assert(code("a.jpeg", jpeg ++ Array.fill[Byte](2000)(0)) == Left("FILE_TOO_LARGE"))
    assert(code("a.jpeg", "pas une image".getBytes) == Left("NOT_AN_IMAGE"))
    assert(code("faux.jpeg", png) == Right("PNG"), "c'est le contenu qui compte, pas l'extension")
  }

  test("nom de fichier extrait d'un chemin Spark (URI)") {
    assert(BatchInference.fileNameOf("file:/C:/projet/data/incoming/test__NORMAL__a.jpeg") == "test__NORMAL__a.jpeg")
    assert(BatchInference.fileNameOf("file:///home/u/data/incoming/b.png") == "b.png")
  }

  test("client : requête JSON et lecture de la réponse") {
    val client = new InferenceClient(MlServiceSettings("http://127.0.0.1:1", 16, 1000, 0, 10, 0))
    val body = client.buildRequestBody(Seq(InferenceClient.ImagePayload("0", "a.jpeg", Array[Byte](1, 2, 3))))
    assert(body.contains("\"content_base64\":\"AQID\""))
    val resp = client.parseResponse(
      """{"model_version":"abc","threshold":0.5,"results":[
        |{"id":"0","status":"OK","label":"PNEUMONIA","probability_pneumonia":0.91,"confidence":0.91,"width":800,"height":600},
        |{"id":"1","status":"REJECTED","error_code":"DECODE_ERROR","error_message":"tronqué"}]}""".stripMargin,
      Seq("0", "1"))
    assert(resp.modelVersion == "abc" && resp.threshold == 0.5)
    assert(resp.predictions("0").label.contains("PNEUMONIA") && resp.predictions("0").probability.contains(0.91))
    assert(resp.predictions("1").errorCode.contains("DECODE_ERROR") && resp.predictions("1").probability.isEmpty)
    intercept[IllegalStateException](client.parseResponse("""{"results":[]}""", Seq("0")))
  }

  test("client : service injoignable => ServiceUnavailableException après les tentatives") {
    val client = new InferenceClient(MlServiceSettings("http://127.0.0.1:1", 16, 1000, 1, 10, 0))
    assert(client.health().isLeft)
    intercept[InferenceClient.ServiceUnavailableException](
      client.predict(Seq(InferenceClient.ImagePayload("0", "a.jpeg", jpeg))))
  }
}
