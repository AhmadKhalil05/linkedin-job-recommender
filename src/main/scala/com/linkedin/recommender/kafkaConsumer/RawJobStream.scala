package com.linkedin.recommender.kafkaConsumer

import com.linkedin.recommender.common.{Keys, Settings, Spark}
import com.linkedin.recommender.mongo.MongoStorage
import com.linkedin.recommender.monitoring.StreamProgress
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.storage.StorageLevel
import org.bson.{Document => MongoDocument}
import org.mongodb.scala.MongoClient

import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.concurrent.Await
import scala.concurrent.duration._

/** Stream 1: raw-jobs -> validate -> MongoDB jobs -> clean-jobs. */
object RawJobStream {
  private val Timeout = 60.seconds

  private final case class Pending(key: String, jobId: String, payload: String)

  // Only non-default settings are listed; retries and timeouts use Kafka defaults.
  private def producerProperties(settings: Settings): Properties = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    props.put(ProducerConfig.LINGER_MS_CONFIG, "10")
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
    props
  }

  private def processPartition(settings: Settings, rows: Iterator[Row]): Unit = {
    if (!rows.hasNext) return
    val client = MongoClient(settings.mongoUri)
    val database = client.getDatabase(settings.database)
    val jobs = database.getCollection[MongoDocument]("jobs")
    val ledger = new EventLedger(database.getCollection[MongoDocument]("stream_events"))
    val producer = new KafkaProducer[String, String](producerProperties(settings))
    var sent, skipped = 0L
    try {
      rows.grouped(settings.writeBatchSize).foreach { chunk =>
        val pending = mutable.LinkedHashMap.empty[String, Pending]
        chunk.foreach { row =>
          val jobId = row.getAs[String]("id")
          val key = Keys.of(settings.cleanTopic, row.getAs[String]("_ingestion_mode"), row.getAs[String]("_event_id"))
          if (pending.contains(key)) skipped += 1 // Same event twice in this chunk.
          else {
            val stored = ledger.receipt(key, jobId, row.getAs[String]("payload"))
            if (stored.getBoolean("published")) skipped += 1 // Re-delivered event.
            else pending.put(key, Pending(key, jobId, stored.getString("payload")))
          }
        }
        if (pending.nonEmpty) {
          val events = pending.values.toVector
          // Order: save jobs -> publish to clean-jobs -> mark receipts published.
          // A crash between steps can publish an event again; it is never lost.
          Await.result(jobs.bulkWrite(events.map(e => JobStore.upsert(e.jobId, e.payload))).toFuture(), Timeout)
          events.map(e => producer.send(new ProducerRecord[String, String](settings.cleanTopic, e.jobId, e.payload)))
            .foreach(_.get(Timeout.toSeconds, TimeUnit.SECONDS))
          ledger.markPublished(events.map(_.key))
          sent += events.size
        }
      }
      println(s"[RawJobStream] published=$sent duplicate_deliveries_skipped=$skipped")
    } finally {
      producer.close(Duration.ofSeconds(5))
      client.close()
    }
  }

  def start(spark: SparkSession, settings: Settings): StreamingQuery = {
    val kafka = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", settings.bootstrapServers)
      .option("subscribe", settings.rawTopic)
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "true")
      .option("maxOffsetsPerTrigger", settings.maxOffsets)
      .load()
    EventNormalizer.normalize(kafka).writeStream.queryName("raw-job-stream")
      .trigger(Trigger.ProcessingTime("3 seconds"))
      .option("checkpointLocation", s"${settings.checkpointRoot}/raw-job-stream-v1")
      .foreachBatch { (batch: DataFrame, _: Long) =>
        batch.persist(StorageLevel.MEMORY_AND_DISK) // Read Kafka once; the batch is used twice below.
        try {
          batch.filter(!col("valid")).foreachPartition { rows: Iterator[Row] => RejectedEvents.save(settings, rows) }
          batch.filter(col("valid")).foreachPartition { rows: Iterator[Row] => processPartition(settings, rows) }
        } finally batch.unpersist()
      }.start()
  }

  def main(args: Array[String]): Unit = {
    val settings = Settings()
    val spark = Spark.session("LinkedIn Raw Job Stream")
    val monitor = new StreamProgress(spark, settings)
    try {
      Await.result(MongoStorage.ensureIndexes(), Timeout)
      println(s"[RawJobStream] ${settings.rawTopic} -> jobs + ${settings.cleanTopic}")
      start(spark, settings).awaitTermination()
    } finally {
      spark.stop()
      monitor.close()
      MongoStorage.close()
    }
  }
}
