package com.linkedin.recommender.kafkaProducer

import org.apache.kafka.clients.producer._
import org.json.JSONObject

import java.io.File
import java.nio.charset.StandardCharsets
import java.util.Properties
import java.util.concurrent.atomic.AtomicInteger
import scala.io.Source

/**
 * Kafka producer that streams raw job events from the scraper JSONL outbox
 * (`scraper/data/events.jsonl`) unchanged into the `raw-jobs` topic.
 *
 * Downstream Spark Streaming 1 handles Bloom-filter deduplication before
 * forwarding unique records to `clean-jobs` and MongoDB.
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
          System.err.println(s"✗ [KAFKA PRODUCER ERROR] Failed to send '$key' to $topic: ${e.getMessage}")
          onError(e)
        } else {
          println(
            s"✓ [KAFKA PRODUCER] Published job '$key' -> '$topic' " +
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

  def flush(): Unit = producer.flush()

  override def close(): Unit = producer.close()
}

object SimpleKafkaProducer {

  val DefaultTopic: String = "raw-jobs"
  val DefaultEventsPath: String = "scraper/data/events.jsonl"

  def getJobsTopic(): String =
    Option(System.getenv("KAFKA_TOPIC")).filter(_.nonEmpty).getOrElse(DefaultTopic)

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
    props.put(ProducerConfig.ACKS_CONFIG, "1")
    props.put(ProducerConfig.RETRIES_CONFIG, "3")
    props.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384")
    props.put(ProducerConfig.LINGER_MS_CONFIG, "5")
    props
  }

  def extractKey(job: JSONObject): String =
    Option(job.optString("id")).filter(_.nonEmpty)
      .orElse(Option(job.optString("job_url")).filter(_.nonEmpty))
      .getOrElse(java.util.UUID.randomUUID().toString)

  /**
   * Usage: SimpleKafkaProducer [eventsPath] [limit] [delayMs]
   *   eventsPath: path to JSONL outbox (default: scraper/data/events.jsonl)
   *   limit:      max records to publish, <= 0 means all (default: 0)
   *   delayMs:    pacing delay between records in ms (default: 50)
   */
  def main(args: Array[String]): Unit = {
    val eventsPath = args.lift(0).filter(_.nonEmpty).getOrElse(DefaultEventsPath)
    val limit = args.lift(1).flatMap(s => scala.util.Try(s.toInt).toOption).getOrElse(0)
    val delayMs = args.lift(2).flatMap(s => scala.util.Try(s.toLong).toOption).getOrElse(50L)

    val topic = getJobsTopic()
    val bootstrap = getBootstrapServers()
    val file = new File(eventsPath)

    println("=" * 70)
    println("        LINKEDIN RECOMMENDER - KAFKA RAW-JOBS PRODUCER")
    println("=" * 70)
    println(s"[*] Bootstrap servers : $bootstrap")
    println(s"[*] Target topic      : $topic")
    println(s"[*] Source file       : ${file.getPath}")
    println(s"[*] Limit             : ${if (limit > 0) limit.toString else "all"}")
    println(s"[*] Pacing delay      : ${delayMs}ms\n")

    if (!file.exists()) {
      System.err.println(s"✗ Source file not found: ${file.getPath}")
      System.exit(1)
    }

    val sentCount = new AtomicInteger(0)
    val errorCount = new AtomicInteger(0)
    val producer = new SimpleKafkaProducer(bootstrap)
    val source = Source.fromFile(file, StandardCharsets.UTF_8.name())

    try {
      val lines = source.getLines().map(_.trim).filter(_.nonEmpty)
      val selected = if (limit > 0) lines.take(limit) else lines

      selected.foreach { line =>
        val json = new JSONObject(line)
        val key = extractKey(json)
        // Publish raw JSONL line unchanged so JobSchema.rawJobSchema matches 1:1.
        producer.sendRawMessage(
          topic,
          key,
          line,
          onSuccess = () => { val _ = sentCount.incrementAndGet() },
          onError = _ => { val _ = errorCount.incrementAndGet() }
        )
        if (delayMs > 0) Thread.sleep(delayMs)
      }

      producer.flush()
      println("\n" + "=" * 70)
      println(s"✓ Finished publishing to '$topic': ${sentCount.get()} succeeded, ${errorCount.get()} failed.")
      println("=" * 70)
    } finally {
      source.close()
      producer.close()
    }
  }
}