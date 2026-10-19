#!/bin/bash

ROOT="SPARK-STREAMING-PNEUMONIA"
echo "Creating project: $ROOT"
mkdir -p $ROOT

########################################
# Root files
########################################
cat << 'EOF' > $ROOT/build.sbt
lazy val common    = project.in(file("modules/common"))
lazy val producer  = project.in(file("modules/producer")).dependsOn(common)
lazy val consumer  = project.in(file("modules/consumer")).dependsOn(common)
EOF

mkdir -p $ROOT/project
cat << 'EOF' > $ROOT/project/plugins.sbt
logLevel := Level.Warn
EOF

########################################
# Common module
########################################
mkdir -p $ROOT/modules/common/src/main/scala/common

cat << 'EOF' > $ROOT/modules/common/build.sbt
name := "common"
version := "0.1"
scalaVersion := "2.13.12"
EOF

cat << 'EOF' > $ROOT/modules/common/src/main/scala/common/FileUtils.scala
package common

object FileUtils {
  def listFiles(path: String) = {
    new java.io.File(path).listFiles().filter(_.isFile).toList
  }
}
EOF

########################################
# Producer module
########################################
mkdir -p $ROOT/modules/producer/src/main/resources
mkdir -p $ROOT/modules/producer/src/main/scala/producer/config
mkdir -p $ROOT/modules/producer/src/main/scala/producer/helpers
mkdir -p $ROOT/modules/producer/src/main/scala/producer
mkdir -p $ROOT/modules/producer/src/test/scala

cat << 'EOF' > $ROOT/modules/producer/build.sbt
name := "producer"
version := "0.1"
scalaVersion := "2.13.12"

libraryDependencies ++= Seq(
  "com.typesafe" % "config" % "1.4.3"
)
EOF

cat << 'EOF' > $ROOT/modules/producer/src/main/resources/application.conf
producer {
  source-dir = "data/source"
  destination-dir = "data/destination"
  batch-size = 1
  interval = 2 seconds
  mode = "copy"
  recursive = true
}
EOF

cat << 'EOF' > $ROOT/modules/producer/src/main/scala/producer/config/ProducerConfig.scala
package producer.config

import com.typesafe.config.ConfigFactory

case class ProducerConfig(
  sourceDir: String,
  destinationDir: String,
  batchSize: Int,
  intervalMs: Long,
  mode: String,
  recursive: Boolean
)

object ProducerConfig {
  def load(): ProducerConfig = {
    val c = ConfigFactory.load().getConfig("producer")
    ProducerConfig(
      c.getString("source-dir"),
      c.getString("destination-dir"),
      c.getInt("batch-size"),
      c.getDuration("interval").toMillis,
      c.getString("mode"),
      c.getBoolean("recursive")
    )
  }
}
EOF

cat << 'EOF' > $ROOT/modules/producer/src/main/scala/producer/helpers/FileBatcher.scala
package producer.helpers

import java.io.File

object FileBatcher {
  def batch(files: List[File], size: Int): Iterator[List[File]] =
    files.grouped(size)
}
EOF

cat << 'EOF' > $ROOT/modules/producer/src/main/scala/producer/FileProducer.scala
package producer

import producer.config.ProducerConfig
import producer.helpers.FileBatcher
import common.FileUtils
import java.nio.file.{Files, Paths, StandardCopyOption}

object FileProducer {
  def main(args: Array[String]): Unit = {
    val cfg = ProducerConfig.load()

    println(s"Producer starting with config: $cfg")

    val files = FileUtils.listFiles(cfg.sourceDir)

    FileBatcher.batch(files, cfg.batchSize).foreach { batch =>
      println(s"Dropping batch of ${batch.size} files...")

      batch.foreach { file =>
        val dest = Paths.get(cfg.destinationDir, file.getName)
        Files.copy(file.toPath, dest, StandardCopyOption.REPLACE_EXISTING)
      }

      Thread.sleep(cfg.intervalMs)
    }

    println("Producer finished.")
  }
}
EOF

########################################
# Consumer module
########################################
mkdir -p $ROOT/modules/consumer/src/main/scala/consumer

cat << 'EOF' > $ROOT/modules/consumer/build.sbt
name := "consumer"
version := "0.1"
scalaVersion := "2.13.12"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.5.0",
  "org.apache.spark" %% "spark-sql" % "3.5.0"
)
EOF

cat << 'EOF' > $ROOT/modules/consumer/src/main/scala/consumer/StreamingJob.scala
package consumer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object StreamingJob {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("PneumoniaStreaming")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val df = spark.readStream
      .format("image")
      .load("data/destination")

    val processed = df.withColumn("timestamp", current_timestamp())

    processed.writeStream
      .format("parquet")
      .option("path", "output")
      .option("checkpointLocation", "checkpoint")
      .outputMode("append")
      .start()
      .awaitTermination()
  }
}
EOF

########################################
# ML service
########################################
mkdir -p $ROOT/modules/ml-service

cat << 'EOF' > $ROOT/modules/ml-service/train_model.py
print("Training model placeholder")
EOF

cat << 'EOF' > $ROOT/modules/ml-service/app.py
from fastapi import FastAPI
app = FastAPI()

@app.get("/")
def root():
    return {"status": "ML service running"}
EOF

cat << 'EOF' > $ROOT/modules/ml-service/requirements.txt
fastapi
uvicorn
torch
torchvision
pillow
EOF

########################################
# Data folders
########################################
mkdir -p $ROOT/data/source
mkdir -p $ROOT/data/destination
mkdir -p $ROOT/checkpoint
mkdir -p $ROOT/output

########################################
# Scripts
########################################
mkdir -p $ROOT/scripts

cat << 'EOF' > $ROOT/scripts/run-producer.sh
#!/bin/bash
sbt "project producer" run
EOF

cat << 'EOF' > $ROOT/scripts/run-streaming.sh
#!/bin/bash
sbt "project consumer" run
EOF

cat << 'EOF' > $ROOT/scripts/load-test.sh
#!/bin/bash
echo "Load test placeholder"
EOF

chmod +x $ROOT/scripts/*.sh

########################################
# README
########################################
cat << 'EOF' > $ROOT/README.md
# Spark Streaming Pneumonia Detection Project
EOF

echo "Project structure created successfully!"
