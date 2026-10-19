package producer.helpers

/** Splits a sequence of items into fixed-size batches, in order. */
object FileBatcher {
  def batch[T](items: Seq[T], size: Int): Iterator[Seq[T]] = {
    require(size > 0, s"batch size must be > 0, got $size")
    items.grouped(size)
  }
}