// =====================================================================================================
// FICHIER : FileBatcher.scala (module producer)
// RÔLE    : découper la suite des images à envoyer en lots de batch-size images.
// UTILISÉ PAR : FileProducer.run.
// =====================================================================================================

package producer.helpers

/** Découpe une suite d'éléments en lots de taille fixe, dans l'ordre (le dernier lot peut être plus petit).
  * Fonctionne aussi sur une suite infinie (mode loop) : les lots sont produits au fur et à mesure. */
object FileBatcher {
  def batch[T](items: IterableOnce[T], size: Int): Iterator[Seq[T]] = {
    require(size > 0, s"batch size must be > 0, got $size")
    items.iterator.grouped(size)
  }
}
