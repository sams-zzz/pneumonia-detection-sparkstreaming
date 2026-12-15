// =====================================================================================================
// FICHIER : ImagePreprocessing.scala (module consumer)
// RÔLE    : transformer les octets d'un fichier JPEG/PNG en "tenseur" pour le modèle : décoder l'image,
//           la convertir en RGB, la redimensionner en 150x150 (bicubique, exactement comme Pillow en Python),
//           puis diviser chaque pixel par 255. Refuse les images illisibles, tronquées, trop petites, CMYK...
// UTILISÉ PAR : BatchInference (en streaming) et ModelBenchmark ; vérifié par PreprocessingParitySpec.
// =====================================================================================================

package consumer

import java.awt.image.{BufferedImage, ComponentColorModel, IndexColorModel}
import java.io.ByteArrayInputStream
import javax.imageio.event.IIOReadWarningListener
import javax.imageio.{ImageIO, ImageReader}
import scala.util.control.NonFatal

/** Prétraitement des images en Scala, IDENTIQUE à celui de l'entraînement (Python / Pillow) :
  *
  *   img = Image.open(fichier).convert("RGB").resize((150, 150), Image.BICUBIC)
  *   x   = np.asarray(img).astype("float32") / 255.0
  *
  * Pourquoi c'est important : le modèle a appris sur des images préparées par Pillow. Si le Consumer les
  * préparait autrement (autre redimensionnement, autre conversion des gris), le modèle verrait en production
  * des données légèrement différentes de celles de l'entraînement (« training/serving skew »).
  *
  * Les points délicats, et ce qu'on fait :
  *   1. Conversion en RGB : on lit directement les valeurs des pixels (raster), sans passer par getRGB().
  *      Pour une image en niveaux de gris, getRGB() appliquerait une correction de couleur (le gris 128
  *      deviendrait ~186), alors que Pillow recopie simplement le gris dans R, G et B.
  *   2. Redimensionnement bicubique : on reproduit l'algorithme de Pillow (Resample.c) à l'identique :
  *      filtre cubique a = -0.5, filtre élargi quand on réduit l'image (anti-crénelage), une passe
  *      horizontale puis une passe verticale, coefficients en virgule fixe (22 bits) et arrondi à l'entier
  *      entre les deux passes. Le test PreprocessingParitySpec compare le résultat à Pillow, pixel par pixel.
  *   3. Performance (sans changer le résultat) : Pillow redimensionne chaque canal indépendamment. Pour une
  *      radiographie en niveaux de gris, les canaux R, G et B sont identiques : on redimensionne donc UN seul
  *      canal et on le recopie trois fois dans le tenseur. Même résultat au bit près, 3 fois moins de calcul.
  */
object ImagePreprocessing {

  /** Image décodée : pixels RGB entrelacés (r, g, b, r, g, b, ...), valeurs 0..255. */
  final case class RgbImage(width: Int, height: Int, pixels: Array[Int])

  /** Image décodée en 1 canal (niveaux de gris) ou 3 canaux (RGB entrelacés), valeurs 0..255.
    * Un plan à 1 canal représente l'image RGB dont les trois canaux valent ce gris (ce que fait Pillow). */
  final case class Plane(width: Int, height: Int, channels: Int, pixels: Array[Int]) {
    def toRgb: RgbImage =
      if (channels == 3) RgbImage(width, height, pixels)
      else {
        val out = new Array[Int](width * height * 3)
        var i = 0
        while (i < width * height) { val g = pixels(i); out(3 * i) = g; out(3 * i + 1) = g; out(3 * i + 2) = g; i += 1 }
        RgbImage(width, height, out)
      }
  }

  /** Image refusée, avec un code repris tel quel dans les résultats (status = REJECTED). */
  final case class InvalidImage(code: String, message: String)

  private val PrecisionBits = 32 - 8 - 2

  /** Octets d'un fichier JPEG/PNG -> image RGB, ou la raison du refus. */
  def decode(bytes: Array[Byte], minSide: Int): Either[InvalidImage, RgbImage] = decodePlane(bytes, minSide).map(_.toRgb)

  /** Comme `decode`, mais une image en niveaux de gris reste sur un seul canal (plus rapide à redimensionner). */
  def decodePlane(bytes: Array[Byte], minSide: Int): Either[InvalidImage, Plane] = {
    if (bytes == null || bytes.isEmpty) return Left(InvalidImage("EMPTY_FILE", "Fichier vide (0 octet)"))
    val stream = ImageIO.createImageInputStream(new ByteArrayInputStream(bytes))
    try {
      val readers = ImageIO.getImageReaders(stream)
      if (!readers.hasNext) return Left(InvalidImage("DECODE_ERROR", "Image illisible : format non reconnu"))
      val reader: ImageReader = readers.next()
      val format = reader.getFormatName.toUpperCase
      if (format != "JPEG" && format != "PNG") {
        reader.dispose()
        return Left(InvalidImage("UNSUPPORTED_FORMAT", s"Format $format non pris en charge (JPEG ou PNG)"))
      }
      // Un JPEG tronqué est souvent décodé "quand même" (fin de l'image en gris) avec un simple avertissement
      // "Premature end of JPEG file". Pillow, lui, refuse ce fichier : on fait pareil. Les autres
      // avertissements (octets superflus entre deux marqueurs...) sont ignorés, comme le fait Pillow.
      val warnings = new StringBuilder
      reader.addIIOReadWarningListener(new IIOReadWarningListener {
        override def warningOccurred(source: ImageReader, warning: String): Unit =
          if (warning.toLowerCase.contains("premature end")) warnings.append(warning).append(' ')
      })
      val image = try {
        reader.setInput(stream, true, true)
        reader.read(0)
      } finally reader.dispose()
      if (warnings.nonEmpty) Left(InvalidImage("DECODE_ERROR", s"Image corrompue ou tronquée : ${warnings.toString.trim}"))
      else if (!image.getColorModel.isInstanceOf[IndexColorModel] && !Set(1, 3).contains(image.getColorModel.getNumColorComponents))
        // ex. JPEG CMYK (imprimerie) : jamais une radiographie, et la conversion en RGB serait différente de Pillow
        Left(InvalidImage("UNSUPPORTED_COLOR_SPACE", s"Espace couleur à ${image.getColorModel.getNumColorComponents} composantes (attendu : gris ou RGB)"))
      else if (math.min(image.getWidth, image.getHeight) < minSide)
        Left(InvalidImage("IMAGE_TOO_SMALL", s"Image ${image.getWidth}x${image.getHeight} : moins de $minSide px de côté"))
      else Right(toPlane(image))
    } catch {
      case NonFatal(e) => Left(InvalidImage("DECODE_ERROR", s"Image illisible ou corrompue : ${e.getMessage}"))
    } finally stream.close()
  }

  /** Équivalent de `img.convert("RGB")` de Pillow. */
  def toRgb(image: BufferedImage): RgbImage = toPlane(image).toRgb

  /** Pixels de l'image : 1 canal pour une image en niveaux de gris, 3 canaux sinon (le canal alpha est ignoré,
    * comme dans convert("RGB")). */
  def toPlane(image: BufferedImage): Plane = {
    val w = image.getWidth
    val h = image.getHeight
    val raster = image.getRaster
    image.getColorModel match {
      case icm: IndexColorModel => // image à palette (PNG) : on remplace chaque index par sa couleur
        val idx = raster.getPixels(0, 0, w, h, null.asInstanceOf[Array[Int]])
        val out = new Array[Int](w * h * 3)
        var i = 0
        while (i < w * h) {
          val c = idx(i * raster.getNumBands)
          out(3 * i) = icm.getRed(c); out(3 * i + 1) = icm.getGreen(c); out(3 * i + 2) = icm.getBlue(c)
          i += 1
        }
        Plane(w, h, 3, out)
      case ccm: ComponentColorModel =>
        val colors = ccm.getNumColorComponents      // 1 = gris, 3 = couleur (un éventuel canal alpha est ignoré)
        val bits = ccm.getComponentSize(0)
        val nb = raster.getNumBands
        val all = raster.getPixels(0, 0, w, h, null.asInstanceOf[Array[Int]]) // une seule lecture, toutes lignes
        val out = new Array[Int](w * h * colors)
        var i = 0
        while (i < w * h) {
          var c = 0
          while (c < colors) {
            val v = all(i * nb + c)
            out(i * colors + c) =
              if (bits == 8) v
              else if (colors == 1) math.min(v, 255) // PNG gris 16 bits : Pillow ("I;16" -> "L") écrête à 255
              else v >> 8                            // PNG couleur 16 bits : Pillow garde l'octet de poids fort
            c += 1
          }
          i += 1
        }
        Plane(w, h, colors, out)
      case _ => // autres modèles de couleur (rares avec ImageIO) : getRGB est alors exact
        val argb = image.getRGB(0, 0, w, h, null, 0, w)
        val out = new Array[Int](w * h * 3)
        var i = 0
        while (i < w * h) {
          val p = argb(i)
          out(3 * i) = (p >> 16) & 0xff; out(3 * i + 1) = (p >> 8) & 0xff; out(3 * i + 2) = p & 0xff
          i += 1
        }
        Plane(w, h, 3, out)
    }
  }

  /** Redimensionnement bicubique, à l'identique de `Image.resize(size, Image.BICUBIC)` de Pillow. */
  def resizeBicubic(img: RgbImage, outW: Int, outH: Int): RgbImage = {
    val r = resize(Plane(img.width, img.height, 3, img.pixels), outW, outH)
    RgbImage(r.width, r.height, r.pixels)
  }

  /** Redimensionnement bicubique de Pillow, canal par canal (1 ou 3 canaux). Les boucles sont écrites deux
    * fois (1 canal, 3 canaux) : des accumulateurs dans des variables locales sont nettement plus rapides. */
  def resize(img: Plane, outW: Int, outH: Int): Plane = {
    if (img.width == outW && img.height == outH) return img
    val ch = img.channels
    require(ch == 1 || ch == 3, s"1 ou 3 canaux attendus, reçu $ch")
    val src = img.pixels
    val (boundsH, kH, ksizeH) = coefficients(img.width, outW)
    val (boundsV, kV, ksizeV) = coefficients(img.height, outH)
    // Lignes de l'image source réellement utilisées par la passe verticale (comme Pillow).
    val yFirst = boundsV(0)
    val yLast = boundsV((outH - 1) * 2) + boundsV((outH - 1) * 2 + 1)
    val half = 1 << (PrecisionBits - 1)

    // Passe horizontale : largeur -> outW, sur les lignes yFirst..yLast seulement.
    val (tmp, tmpW, tmpH, shift) =
      if (img.width != outW) {
        val rows = yLast - yFirst
        val t = new Array[Int](outW * rows * ch)
        var y = 0
        while (y < rows) {
          val rowBase = (y + yFirst) * img.width
          var xx = 0
          while (xx < outW) {
            val xmin = boundsH(xx * 2); val xmax = boundsH(xx * 2 + 1); val k = xx * ksizeH
            var s0 = half; var s1 = half; var s2 = half
            var x = 0
            if (ch == 1) {
              while (x < xmax) { s0 += src(rowBase + x + xmin) * kH(k + x); x += 1 }
              t(y * outW + xx) = clip8(s0)
            } else {
              while (x < xmax) {
                val i = (rowBase + x + xmin) * 3; val c = kH(k + x)
                s0 += src(i) * c; s1 += src(i + 1) * c; s2 += src(i + 2) * c
                x += 1
              }
              val o = (y * outW + xx) * 3
              t(o) = clip8(s0); t(o + 1) = clip8(s1); t(o + 2) = clip8(s2)
            }
            xx += 1
          }
          y += 1
        }
        (t, outW, rows, yFirst)
      } else (src, img.width, img.height, 0)

    if (img.height == outH) return Plane(tmpW, tmpH, ch, tmp)

    // Passe verticale : hauteur -> outH.
    val out = new Array[Int](tmpW * outH * ch)
    var yy = 0
    while (yy < outH) {
      val ymin = boundsV(yy * 2) - shift; val ymax = boundsV(yy * 2 + 1); val k = yy * ksizeV
      var xx = 0
      while (xx < tmpW) {
        var s0 = half; var s1 = half; var s2 = half
        var y = 0
        if (ch == 1) {
          while (y < ymax) { s0 += tmp((y + ymin) * tmpW + xx) * kV(k + y); y += 1 }
          out(yy * tmpW + xx) = clip8(s0)
        } else {
          while (y < ymax) {
            val i = ((y + ymin) * tmpW + xx) * 3; val c = kV(k + y)
            s0 += tmp(i) * c; s1 += tmp(i + 1) * c; s2 += tmp(i + 2) * c
            y += 1
          }
          val o = (yy * tmpW + xx) * 3
          out(o) = clip8(s0); out(o + 1) = clip8(s1); out(o + 2) = clip8(s2)
        }
        xx += 1
      }
      yy += 1
    }
    Plane(tmpW, outH, ch, out)
  }

  /** Tenseur du modèle pour une image, à plat : taille x taille x 3 valeurs dans l'ordre NHWC (ligne par ligne,
    * pixel par pixel, R G B), pixels / 255, comme à l'entraînement (np.asarray(img) / 255.0).
    * Un tableau plat se copie directement dans le tampon d'entrée d'ONNX Runtime (voir OnnxModel.predict). */
  def toTensor(img: RgbImage, size: Int): Array[Float] = tensor(Plane(img.width, img.height, 3, img.pixels), size)

  def tensor(img: Plane, size: Int): Array[Float] = {
    val r = resize(img, size, size)
    val out = new Array[Float](size * size * 3)
    if (r.channels == 3) {
      var i = 0
      while (i < out.length) { out(i) = r.pixels(i).toFloat / 255f; i += 1 }
    } else {
      var i = 0
      while (i < size * size) {
        val v = r.pixels(i).toFloat / 255f
        out(3 * i) = v; out(3 * i + 1) = v; out(3 * i + 2) = v
        i += 1
      }
    }
    out
  }

  /** Filtre bicubique de Pillow (a = -0.5). */
  private def bicubic(v: Double): Double = {
    val a = -0.5
    val x = math.abs(v)
    if (x < 1.0) ((a + 2.0) * x - (a + 3.0)) * x * x + 1
    else if (x < 2.0) (((x - 5) * x + 8) * x - 4) * a
    else 0.0
  }

  /** Coefficients d'une passe (Pillow : precompute_coeffs + normalize_coeffs_8bpc).
    * Retourne (bornes [xmin, nb] par pixel de sortie, coefficients en virgule fixe, nb max de coefficients). */
  private def coefficients(inSize: Int, outSize: Int): (Array[Int], Array[Int], Int) = {
    val scale = inSize.toDouble / outSize
    val filterScale = math.max(scale, 1.0)
    val support = 2.0 * filterScale
    val ksize = math.ceil(support).toInt * 2 + 1
    val bounds = new Array[Int](outSize * 2)
    val kk = new Array[Int](outSize * ksize)
    val w = new Array[Double](ksize)
    for (xx <- 0 until outSize) {
      val center = (xx + 0.5) * scale
      val ss = 1.0 / filterScale
      val xmin = math.max((center - support + 0.5).toInt, 0)
      val xmax = math.min((center + support + 0.5).toInt, inSize) - xmin
      var ww = 0.0
      java.util.Arrays.fill(w, 0.0)
      for (x <- 0 until xmax) { w(x) = bicubic((x + xmin - center + 0.5) * ss); ww += w(x) }
      for (x <- 0 until xmax) {
        val k = if (ww != 0.0) w(x) / ww else w(x)
        kk(xx * ksize + x) = if (k < 0) (-0.5 + k * (1 << PrecisionBits)).toInt else (0.5 + k * (1 << PrecisionBits)).toInt
      }
      bounds(xx * 2) = xmin
      bounds(xx * 2 + 1) = xmax
    }
    (bounds, kk, ksize)
  }

  private def clip8(v: Int): Int = {
    val s = v >> PrecisionBits
    if (s < 0) 0 else if (s > 255) 255 else s
  }
}
