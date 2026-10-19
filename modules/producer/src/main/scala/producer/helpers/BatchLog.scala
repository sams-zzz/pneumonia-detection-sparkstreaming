package producer.helpers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardCopyOption, StandardOpenOption}
import java.time.Instant
import scala.jdk.CollectionConverters._

/** Journal CSV des lots envoyés (logs/producer-batches.csv), affiché par Streamlit. */
final class BatchLog(val file: Path) {

  import BatchLog.Header

  Option(file.getParent).foreach(Files.createDirectories(_))
  if (Files.isRegularFile(file) && Files.size(file) > 0) {
    val firstLine = Files.readAllLines(file, StandardCharsets.UTF_8).asScala.headOption.getOrElse("")
    // Ancien format : on le met de côté au lieu de mélanger deux schémas dans le même fichier.
    if (firstLine != Header)
      Files.move(file, file.resolveSibling(file.getFileName.toString + ".old"), StandardCopyOption.REPLACE_EXISTING)
  }
  if (!Files.isRegularFile(file) || Files.size(file) == 0)
    Files.write(file, java.util.List.of(Header), StandardCharsets.UTF_8)

  private var lastId: Long =
    Files.readAllLines(file, StandardCharsets.UTF_8).asScala.drop(1)
      .flatMap(_.split(",").headOption.flatMap(_.toLongOption)).maxOption.getOrElse(0L)

  def nextBatchId(): Long = { lastId += 1; lastId }

  def append(batchId: Long, size: Int, copied: Int, skipped: Int, failed: Int, elapsedMs: Long): Unit = {
    val now = Instant.now()
    val line = s"$batchId,$size,$copied,$skipped,$failed,$elapsedMs,${now.toEpochMilli},$now"
    Files.write(file, java.util.List.of(line), StandardCharsets.UTF_8, StandardOpenOption.APPEND)
  }
}

object BatchLog {
  val Header = "batch_id,batch_size,copied,skipped,failed,copy_elapsed_ms,sent_at_epoch_ms,sent_at_iso"
}
