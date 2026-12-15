// =====================================================================================================
// FICHIER : PipelineConfig.scala (module common)
// RÔLE    : lire config.properties et donner aux autres modules (Producer, Consumer) des valeurs typées
//           (texte, nombre, booléen, chemin), avec des messages d'erreur clairs si une valeur est fausse.
// UTILISÉ PAR : ProducerConfig.load (producer) et ConsumerConfig.load (consumer).
// =====================================================================================================

package common

import com.typesafe.config.{Config, ConfigException, ConfigFactory, ConfigParseOptions, ConfigSyntax}

import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters._

/** Accès typé à config.properties, partagé par le Producer et le Consumer.
  *
  * Ordre de priorité : arguments `clé=valeur` de la ligne de commande > fichier > valeurs par défaut.
  * Les chemins relatifs sont résolus par rapport au dossier du fichier de configuration (racine du projet),
  * ce qui rend le comportement identique quel que soit le répertoire courant.
  */
final class PipelineConfig private (val config: Config, val configFile: Path) {

  val projectRoot: Path = configFile.getParent

  def string(key: String): String =
    try config.getString(key).trim
    catch {
      case _: ConfigException.Missing =>
        throw new IllegalArgumentException(s"Paramètre manquant '$key' dans $configFile")
    }

  def optString(key: String): Option[String] =
    if (config.hasPath(key)) Option(config.getString(key).trim).filter(_.nonEmpty) else None

  def int(key: String): Int = number(key)(_.toInt)

  def long(key: String): Long = number(key)(_.toLong)

  def double(key: String): Double = number(key)(_.toDouble)

  def optLong(key: String): Option[Long] = optString(key).map(v => number(key)(_ => v.toLong))

  def boolean(key: String): Boolean = string(key).toLowerCase match {
    case "true" | "yes" | "1"  => true
    case "false" | "no" | "0"  => false
    case other                 => throw new IllegalArgumentException(s"Paramètre '$key' : '$other' n'est pas un booléen (true/false)")
  }

  /** Liste séparée par des virgules, ex. "jpg,jpeg,png". */
  def list(key: String): Seq[String] = string(key).split(",").map(_.trim).filter(_.nonEmpty).toSeq

  /** Chemin absolu et normalisé. */
  def path(key: String): Path = PipelineConfig.resolvePath(projectRoot, string(key), key)

  /** Chemin optionnel : None si la valeur est vide. */
  def optPath(key: String): Option[Path] = optString(key).map(v => PipelineConfig.resolvePath(projectRoot, v, key))

  private def number[T](key: String)(parse: String => T): T = {
    val raw = string(key)
    try parse(raw)
    catch {
      case _: NumberFormatException =>
        throw new IllegalArgumentException(s"Paramètre '$key' : '$raw' n'est pas un nombre valide")
    }
  }
}

object PipelineConfig {

  val DefaultFileName = "config.properties"

  /** Valeurs par défaut utilisées si une clé est absente du fichier. */
  private val Defaults: String =
    """pipeline.dataset-dir=data/chest_xray
      |pipeline.incoming-dir=data/incoming
      |pipeline.output-dir=output/predictions
      |pipeline.aggregates-dir=output/aggregates
      |pipeline.logs-dir=logs
      |pipeline.model-path=models/classifier.keras
      |pipeline.onnx-model-path=models/classifier.onnx
      |pipeline.artifacts-dir=artifacts
      |pipeline.benchmark-dir=benchmark
      |producer.app-name=PneumoniaImageProducer
      |producer.master=local[*]
      |producer.source-dir=data/chest_xray/test
      |producer.batch-size=5
      |producer.interval-ms=1000
      |producer.recursive=true
      |producer.loop=false
      |producer.max-images=-1
      |producer.extensions=jpg,jpeg,png
      |producer.shuffle=true
      |producer.shuffle-seed=42
      |producer.copy-parallelism=4
      |producer.state-file=checkpoint/producer/sent-files.txt
      |producer.batch-log-file=logs/producer-batches.csv
      |producer.manifest-file=logs/producer-manifest.csv
      |consumer.app-name=PneumoniaStreamingConsumer
      |consumer.master=local[*]
      |consumer.trigger-interval-ms=1000
      |consumer.max-files-per-trigger=50
      |consumer.max-file-bytes=20971520
      |consumer.extensions=jpg,jpeg,png
      |consumer.checkpoint-dir=checkpoint/consumer
      |consumer.batch-log-file=logs/consumer-batches.csv
      |consumer.inference-batch-size=16
      |consumer.onnx-threads=1
      |consumer.model-wait-seconds=180
      |consumer.shuffle-partitions=4
      |consumer.aggregations=true
      |consumer.window-duration=10 seconds
      |consumer.watermark=30 seconds
      |consumer.aggregates-trigger-ms=5000
      |consumer.ready-file=
      |ml.threshold=0.5
      |ml.image-size=150
      |ml.min-image-side=100
      |dashboard.refresh-seconds=5
      |""".stripMargin

  private val PropertiesSyntax = ConfigParseOptions.defaults().setSyntax(ConfigSyntax.PROPERTIES)

  /** Charge la configuration.
    *
    * @param args arguments du programme : `--config <fichier>` et/ou des surcharges `clé=valeur`.
    *             Les autres arguments (ex. `--reset`) sont ignorés ici.
    */
  def load(args: Seq[String]): PipelineConfig = {
    val (fileArg, overrides) = parseArgs(args)
    val file = fileArg
      .orElse(sys.props.get("pipeline.config"))
      .orElse(sys.env.get("PIPELINE_CONFIG"))
      .map(Paths.get(_))
      .getOrElse(Paths.get(DefaultFileName))
      .toAbsolutePath
      .normalize()

    if (!Files.isRegularFile(file))
      throw new IllegalArgumentException(
        s"Fichier de configuration introuvable : $file. Lancez la commande depuis la racine du projet " +
          "ou indiquez le fichier avec --config <chemin> (ou la variable PIPELINE_CONFIG).")

    fromConfig(ConfigFactory.parseFile(file.toFile, PropertiesSyntax), file, overrides)
  }

  /** Construit une configuration à partir d'un texte .properties (utilisé par les tests). */
  def fromString(properties: String, configFile: Path, overrides: Map[String, String] = Map.empty): PipelineConfig =
    fromConfig(ConfigFactory.parseString(properties, PropertiesSyntax), configFile.toAbsolutePath.normalize(), overrides)

  private def fromConfig(fromFile: Config, file: Path, overrides: Map[String, String]): PipelineConfig = {
    val merged = ConfigFactory.parseMap(overrides.asJava)
      .withFallback(fromFile)
      .withFallback(ConfigFactory.parseString(Defaults, PropertiesSyntax))
      .resolve()
    new PipelineConfig(merged, file)
  }

  private[common] def parseArgs(args: Seq[String]): (Option[String], Map[String, String]) = {
    var configFile = Option.empty[String]
    val overrides = Map.newBuilder[String, String]
    var i = 0
    while (i < args.length) {
      val arg = args(i)
      if (arg == "--config" && i + 1 < args.length) {
        configFile = Some(args(i + 1)); i += 1
      } else if (arg.startsWith("--config=")) {
        configFile = Some(arg.stripPrefix("--config="))
      } else if (!arg.startsWith("-") && arg.contains("=")) {
        val idx = arg.indexOf('=')
        overrides += arg.substring(0, idx).trim -> arg.substring(idx + 1).trim
      }
      i += 1
    }
    (configFile, overrides.result())
  }

  /** Un chemin Windows comme "C:Users\..." (antislash perdu par le format .properties) est refusé avec un
    * message explicite plutôt que d'être résolu silencieusement vers un mauvais dossier. */
  private[common] def resolvePath(root: Path, raw: String, key: String): Path = {
    if (raw.isEmpty) throw new IllegalArgumentException(s"Paramètre '$key' : chemin vide")
    if (raw.matches("^[A-Za-z]:[^/\\\\].*"))
      throw new IllegalArgumentException(
        s"Paramètre '$key' : le chemin '$raw' semble avoir perdu ses antislashs. " +
          "Dans config.properties, écrivez C:/dossier/sous-dossier ou C:\\\\dossier\\\\sous-dossier.")
    val p = Paths.get(raw)
    (if (p.isAbsolute) p else root.resolve(p)).normalize()
  }
}
