package com.linkedin.recommender.kafkaProducer

import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.json.JSONObject

import java.io.RandomAccessFile
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.{Properties, UUID}
import java.util.concurrent.TimeUnit
import scala.util.Try

/**
 * Sends every line of scraper/data/events.jsonl, unchanged, to the raw-jobs topic.
 *
 * Usage: SimpleKafkaProducer [events.jsonl] [limit] [delayMs] [--follow] [--checkpoint file]
 *   limit 0 = no limit, --follow = keep waiting for new lines, --checkpoint = where to save progress.
 *
 * Progress (a byte offset) is saved only after Kafka acknowledges a batch, so no event is skipped.
 * If an event is ever sent twice, Stream 1 skips it because the event keeps its _event_id.
 */
object SimpleKafkaProducer {
  private val BatchLines = 100
  private val MaxReadBytes = 16 * 1024 * 1024

  private def setting(names: String*)(default: String): String =
    names.flatMap(sys.env.get).find(_.nonEmpty).getOrElse(default)

  // Only non-default settings are listed; retries, delivery timeout and batch size use Kafka defaults.
  private def properties(): Properties = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, setting("KAFKA_BOOTSTRAP_SERVERS")("localhost:9092"))
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
    props.put(ProducerConfig.LINGER_MS_CONFIG, "5")
    props
  }

  /** Kafka key = job id (or job_url), so all events of one job land in the same partition. */
  private def keyOf(line: String): String = {
    val job = new JSONObject(line)
    Seq(job.optString("id"), job.optString("job_url")).find(_.nonEmpty)
      .getOrElse(UUID.randomUUID().toString)
  }

  /** Up to `max` complete lines from byte `offset`, plus the offset after them. A line without '\n' is still being written, so it waits. */
  private def readLines(path: Path, offset: Long, max: Int): (Vector[String], Long) = {
    val file = new RandomAccessFile(path.toFile, "r")
    try {
      val bytes = new Array[Byte](math.min(file.length - offset, MaxReadBytes.toLong).toInt)
      file.seek(offset)
      file.readFully(bytes)
      val lines = Vector.newBuilder[String]
      var start = 0
      var count = 0
      for (i <- bytes.indices if count < max && bytes(i) == '\n') {
        lines += new String(bytes, start, i - start, UTF_8)
        start = i + 1
        count += 1
      }
      require(count > 0 || bytes.length < MaxReadBytes, "A JSONL line is larger than 16 MiB")
      (lines.result(), offset + start)
    } finally file.close()
  }

  private def loadOffset(cursor: Path): Long =
    Try(new JSONObject(new String(Files.readAllBytes(cursor), UTF_8)).getLong("offset")).getOrElse(0L)

  private def saveOffset(cursor: Path, offset: Long): Unit = {
    Files.createDirectories(cursor.toAbsolutePath.getParent)
    Files.write(cursor, new JSONObject().put("offset", offset).toString.getBytes(UTF_8))
  }

  def main(args: Array[String]): Unit = {
    val positional = args.takeWhile(!_.startsWith("--"))
    val source = Paths.get(positional.lift(0).getOrElse("scraper/data/events.jsonl")).toAbsolutePath.normalize()
    val limit = positional.lift(1).map(_.toLong).getOrElse(0L)
    val delayMs = positional.lift(2).map(_.toLong).getOrElse(50L)
    val follow = args.contains("--follow")
    val cursor = args.indexOf("--checkpoint") match {
      case -1 => if (follow) Some(Paths.get("checkpoints/producer-cursor.json")) else None
      case i => Some(Paths.get(args(i + 1)))
    }
    val topic = setting("KAFKA_RAW_TOPIC", "KAFKA_TOPIC")("raw-jobs")
    val producer = new KafkaProducer[String, String](properties())
    var offset = cursor.map(loadOffset).getOrElse(0L)
    var sent = 0L
    var finished = false
    println(s"[Producer] $source -> $topic; follow=$follow; start byte=$offset")
    try {
      while (!finished && (limit <= 0 || sent < limit)) {
        if (!Files.exists(source)) {
          require(follow, s"File not found: $source")
          Thread.sleep(1000)
        } else {
          if (Files.size(source) < offset) {
            System.err.println("[Producer] File is smaller than the saved offset; starting again from byte 0.")
            offset = 0L
          }
          val max = if (limit > 0) math.min(BatchLines.toLong, limit - sent).toInt else BatchLines
          val (lines, nextOffset) = readLines(source, offset, max)
          if (lines.isEmpty) {
            if (follow) Thread.sleep(1000) else finished = true
          } else {
            val records = lines.filter(_.trim.nonEmpty)
            val acks = records.map { line =>
              val ack = producer.send(new ProducerRecord[String, String](topic, keyOf(line), line))
              if (delayMs > 0) Thread.sleep(delayMs)
              ack
            }
            acks.foreach(_.get(120, TimeUnit.SECONDS)) // Wait for Kafka before saving progress.
            offset = nextOffset
            cursor.foreach(saveOffset(_, offset))
            sent += records.size
            println(s"[Producer] acknowledged=${records.size} total=$sent committed_byte=$offset")
          }
        }
      }
      println(s"[Producer] Completed: $sent acknowledged records.")
    } finally producer.close()
  }
}
