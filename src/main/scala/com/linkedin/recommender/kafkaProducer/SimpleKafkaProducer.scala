package com.linkedin.recommender.kafkaProducer

import org.apache.kafka.clients.producer._
import org.json.JSONObject

import java.util.Properties
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

/**
 * Kafka producer that streams raw job events from the scraper JSONL outbox
 * (`scraper/data/events.jsonl`) unchanged into the `raw-jobs` topic.
 *
 * Downstream Stream 1 uses exact processing receipts, with a Bloom cache,
 * before forwarding accepted observations to `clean-jobs` and MongoDB.
 */
class SimpleKafkaProducer(bootstrapServers: String = null) extends AutoCloseable {
  private val producer: KafkaProducer[String, String] =
    new KafkaProducer[String, String](SimpleKafkaProducer.getProducerProperties(bootstrapServers))

  /** Publishes a raw JSON payload to `topic` keyed by `key` for partition affinity. */
  def sendRawMessage(
      topic: String,
      key: String,
      payload: String,
      onSuccess: () => Unit = () => (),
      onError: Throwable => Unit = _ => ()
  ): Unit = {
    val record = new ProducerRecord[String, String](topic, key, payload)
    producer.send(
      record,
      (metadata: RecordMetadata, e: Exception) => {
        if (e != null) {
          System.err.println(s"[KAFKA PRODUCER ERROR] Failed to send '$key' to $topic: ${e.getMessage}")
          onError(e)
        } else {
          println(
            s"[KAFKA PRODUCER] Published job '$key' -> '$topic' " +
              s"[partition ${metadata.partition()} @ offset ${metadata.offset()}]"
          )
          onSuccess()
        }
      }
    )
  }

  /** Convenience overload for publishing a `JSONObject` to a topic. */
  def sendMessage(topic: String, key: String, message: JSONObject): Unit =
    sendRawMessage(topic, key, message.toString)

  /** Extracts a stable partition key (`id`, then `job_url`) and publishes `job` unchanged. */
  def sendJob(job: JSONObject, topic: String = SimpleKafkaProducer.getJobsTopic()): Unit = {
    val key = SimpleKafkaProducer.extractKey(job)
    sendRawMessage(topic, key, job.toString)
  }

  def sendConfirmedBatch(topic: String, records: Vector[(String, String)], delayMs: Long): Unit = {
    val pending = records.map { case (key, payload) =>
      val sent = producer.send(new ProducerRecord[String, String](topic, key, payload))
      if (delayMs > 0) Thread.sleep(delayMs)
      sent
    }
    pending.foreach(_.get(120, TimeUnit.SECONDS))
  }

  def flush(): Unit = producer.flush()

  override def close(): Unit = producer.close()
}

object SimpleKafkaProducer {

  val DefaultTopic: String = "raw-jobs"
  val DefaultEventsPath: String = "scraper/data/events.jsonl"

  def getJobsTopic(): String =
    Option(System.getenv("KAFKA_RAW_TOPIC")).filter(_.nonEmpty)
      .orElse(Option(System.getenv("KAFKA_TOPIC")).filter(_.nonEmpty)).getOrElse(DefaultTopic)

  def getBootstrapServers(overrideServers: String = null): String =
    Option(overrideServers)
      .filter(_.nonEmpty)
      .orElse(Option(System.getenv("KAFKA_BOOTSTRAP_SERVERS")).filter(_.nonEmpty))
      .getOrElse("localhost:9092")

  def getProducerProperties(bootstrapServers: String = null): Properties = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, getBootstrapServers(bootstrapServers))
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5")
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
    props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000")
    props.put(ProducerConfig.RETRIES_CONFIG, Int.MaxValue.toString)
    props.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384")
    props.put(ProducerConfig.LINGER_MS_CONFIG, "5")
    props
  }

  def extractKey(job: JSONObject): String =
    Option(job.optString("id")).filter(_.nonEmpty)
      .orElse(Option(job.optString("job_url")).filter(_.nonEmpty))
      .getOrElse(java.util.UUID.randomUUID().toString)

  /** Legacy positional arguments remain valid; --follow adds durable tailing. */
  def main(args: Array[String]): Unit = {
    val positionals = args.takeWhile(!_.startsWith("--"))
    val source = Paths.get(positionals.lift(0).getOrElse(DefaultEventsPath)).toAbsolutePath.normalize()
    val limit = positionals.lift(1).map(_.toLong).getOrElse(0L)
    val delay = positionals.lift(2).map(_.toLong).getOrElse(50L)
    val follow = args.contains("--follow")
    val checkpointIndex = args.indexOf("--checkpoint")
    require(checkpointIndex < 0 || args.length > checkpointIndex + 1, "--checkpoint needs a filename")
    val cursor = if (checkpointIndex >= 0) Some(Paths.get(args(checkpointIndex + 1)))
      else if (follow) Some(Paths.get("checkpoints/producer-cursor.json")) else None
    require(delay >= 0, "Pacing delay must be non-negative")
    val topic = getJobsTopic()
    val bootstrap = getBootstrapServers()
    val context = bootstrap + "|" + topic
    val producer = new SimpleKafkaProducer(bootstrap)
    var sent = 0L
    var offset = 0L
    var initialized = false
    var position: OutboxCursor.Position = null
    println(s"[Producer] ${source.toString} -> $topic; follow=$follow; checkpoint=${cursor.map(_.toString).getOrElse("none")}")
    try {
      var running = true
      while (running && (limit <= 0 || sent < limit)) {
        if (!Files.exists(source)) {
          if (!follow) throw new java.io.FileNotFoundException(source.toString)
          Thread.sleep(1000)
        } else {
          if (!initialized) {
            position = cursor.map(OutboxCursor.load(_, source, context))
              .getOrElse(OutboxCursor.Position(0, OutboxCursor.fileKey(source), OutboxCursor.anchor(source, 0)))
            offset = position.offset
            initialized = true
          }
          if (OutboxCursor.fileKey(source) != position.fileKey || Files.size(source) < offset || OutboxCursor.anchor(source, offset) != position.anchor) {
            offset = 0L
            position = OutboxCursor.Position(0, OutboxCursor.fileKey(source), OutboxCursor.anchor(source, 0))
            System.err.println("[Producer] Detected outbox rotation/truncation; replaying from byte zero.")
          }
          val remaining = if (limit > 0) math.min(100L, limit - sent).toInt else 100
          val lines = OutboxCursor.read(source, offset, remaining, completeOnly = follow)
          if (lines.nonEmpty) {
            val nextOffset = lines.last.nextOffset
            val batchKey = position.fileKey
            require(OutboxCursor.fileKey(source) == batchKey && Files.size(source) >= nextOffset &&
              OutboxCursor.anchor(source, offset) == position.anchor,
              "Outbox changed while reading. Restart the producer with the same checkpoint.")
            val batchAnchor = OutboxCursor.anchor(source, nextOffset)
            val records = lines.filter(_.payload.trim.nonEmpty).map { line =>
              val json = new JSONObject(line.payload)
              (extractKey(json), line.payload)
            }
            producer.sendConfirmedBatch(topic, records, delay)
            require(OutboxCursor.fileKey(source) == batchKey && Files.size(source) >= nextOffset &&
              OutboxCursor.anchor(source, nextOffset) == batchAnchor,
              "Outbox changed before cursor commit. Restart with the same checkpoint; event IDs make replay detectable.")
            offset = nextOffset
            position = OutboxCursor.Position(offset, batchKey, batchAnchor)
            cursor.foreach(OutboxCursor.save(_, source, context, position))
            sent += records.size
            println(s"[Producer] acknowledged=${records.size} total=$sent committed_byte=$offset")
          } else if (follow) Thread.sleep(1000) else running = false
        }
      }
      producer.flush()
      println(s"[Producer] Completed: $sent acknowledged records. No cursor is advanced past failed sends.")
    } finally producer.close()
  }
}
