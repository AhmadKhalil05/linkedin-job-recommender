package com.linkedin.recommender.kafkaConsumer

import com.linkedin.recommender.kafkaFilter.JobBloomFilter
import com.linkedin.recommender.models.JobSchema
import com.linkedin.recommender.mongo.MongoStorage
import com.linkedin.recommender.monitoring.StreamProgress
import com.mongodb.client.model.{BulkWriteOptions, Filters, UpdateOneModel, UpdateOptions, WriteModel}
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.spark.SparkConf
import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.storage.StorageLevel
import org.bson.{Document => MongoDocument}
import org.bson.conversions.Bson
import org.json.JSONArray
import org.mongodb.scala.MongoClient

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{Duration => JavaDuration, Instant}
import java.util.{Date, Properties}
import java.util.concurrent.TimeUnit
import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.concurrent.Await
import scala.concurrent.duration._

/** raw-jobs -> validated events -> jobs + clean-jobs. */
object RawJobStream {
  final case class Settings(
      bootstrapServers: String,
      rawTopic: String,
      cleanTopic: String,
      mongoUri: String,
      database: String,
      checkpointRoot: String,
      maxOffsets: Long,
      writeBatchSize: Int
  ) extends Serializable

  def env(name: String, default: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty).getOrElse(default)

  def settingsFromEnv(): Settings = {
    val settings = Settings(
      env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
      env("KAFKA_RAW_TOPIC", "raw-jobs"),
      env("KAFKA_CLEAN_TOPIC", "clean-jobs"),
      MongoStorage.uri,
      MongoStorage.databaseName,
      env("STREAM_CHECKPOINT_ROOT", "checkpoints"),
      env("STREAM_MAX_OFFSETS", "2000").toLong,
      env("STREAM_WRITE_BATCH_SIZE", "500").toInt
    )
    require(settings.rawTopic != settings.cleanTopic, "Raw and clean topics must differ")
    require(settings.maxOffsets > 0 && settings.writeBatchSize > 0, "Batch limits must be positive")
    settings
  }

  def createSpark(name: String): SparkSession = {
    val conf = new SparkConf().setAppName(name)
    if (!conf.contains("spark.master")) conf.setMaster(env("SPARK_MASTER", "local[2]"))
    conf.setIfMissing("spark.sql.shuffle.partitions", "8")
    if (conf.get("spark.master").startsWith("local")) {
      conf.setIfMissing("spark.driver.bindAddress", "127.0.0.1")
      conf.setIfMissing("spark.driver.host", "127.0.0.1")
    }
    val spark = SparkSession.builder().config(conf)
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }

  def identity(parts: String*): String = {
    val bytes = new JSONArray(parts.asJava).toString.getBytes(StandardCharsets.UTF_8)
    MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"${b & 0xff}%02x").mkString
  }

  private def nonBlank(column: Column): Column =
    when(length(trim(column)) > 0, trim(column))

  /** Kafka metadata supplies a deterministic fallback for legacy events without IDs or time. */
  def normalize(kafka: DataFrame): DataFrame = {
    val fields = JobSchema.rawJobSchema.fieldNames.map(col)
    kafka.select(
      col("value").cast("string").as("raw_json"),
      col("timestamp").as("kafka_time"),
      col("topic").as("kafka_topic"),
      col("partition").as("kafka_partition"),
      col("offset").as("kafka_offset")
    ).withColumn("data", from_json(col("raw_json"), JobSchema.rawJobSchema))
      .select("data.*", "raw_json", "kafka_time", "kafka_topic", "kafka_partition", "kafka_offset")
      .withColumn("id", coalesce(nonBlank(col("id")), nonBlank(col("job_url"))))
      .withColumn("title", nonBlank(col("title")))
      .withColumn("location", coalesce(nonBlank(col("location")), lit("Undisclosed")))
      .withColumn("_ingestion_mode", lower(coalesce(nonBlank(col("_ingestion_mode")), lit("unknown"))))
      .withColumn("timestamp", coalesce(col("timestamp"), col("kafka_time")))
      .withColumn("_event_id", coalesce(nonBlank(col("_event_id")),
        sha2(to_json(struct(col("kafka_topic"), col("kafka_partition"), col("kafka_offset"))), 256)))
      .withColumn("valid", col("id").isNotNull && col("title").isNotNull && col("timestamp").isNotNull)
      .withColumn("rejection_reason", concat_ws(", ",
        when(col("id").isNull, lit("Missing job identity")),
        when(col("title").isNull, lit("Missing job title")),
        when(col("timestamp").isNull, lit("Invalid event timestamp"))))
      .withColumn("payload", to_json(struct(fields: _*),
        Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")))
      .select("id", "_event_id", "_ingestion_mode", "timestamp", "payload", "valid", "rejection_reason", "raw_json", "kafka_topic", "kafka_partition", "kafka_offset")
  }

  // Executor-local optimization only. MongoDB is the durable authority on event delivery.
  // Losing or rotating this cache cannot cause records to be dropped.
  @volatile private var cachedBloom: JobBloomFilter = _
  private def bloom(): JobBloomFilter = synchronized {
    if (cachedBloom == null || cachedBloom.size() >= 100000L)
      cachedBloom = new JobBloomFilter(100000, 0.01)
    cachedBloom
  }

  private final case class Pending(key: String, jobId: String, payload: String)

  private def producerProperties(settings: Settings): Properties = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5")
    props.put(ProducerConfig.RETRIES_CONFIG, Int.MaxValue.toString)
    props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000")
    props.put(ProducerConfig.LINGER_MS_CONFIG, "10")
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
    props
  }

  /** Ordered merge: older observations cannot overwrite newer data; missing fields preserve prior values. */
  private def jobUpdate(event: Pending): WriteModel[MongoDocument] = {
    val patch = MongoDocument.parse(event.payload)
    patch.keySet().asScala.toVector.foreach { key =>
      val value = patch.get(key)
      if (value == null || (value.isInstanceOf[String] && value.toString.trim.isEmpty)) patch.remove(key)
    }
    Seq("timestamp", "source_timestamp", "date_posted").foreach { field =>
      Option(patch.getString(field)).foreach { value =>
        patch.put(field, Date.from(Instant.parse(value)))
      }
    }
    val eventTime = patch.getDate("timestamp")
    val eventId = patch.getString("_event_id")
    patch.put("_id", event.jobId)
    patch.put("processed_at", new Date())
    val oldTime = new MongoDocument("$convert", new MongoDocument("input", "$timestamp")
      .append("to", "date").append("onError", new Date(0)).append("onNull", new Date(0)))
    val oldEvent = new MongoDocument("$ifNull", Seq("$_event_id", "").asJava)
    val newer = new MongoDocument("$or", Seq(
      new MongoDocument("$eq", Seq[AnyRef](new MongoDocument("$type", "$timestamp"), "missing").asJava),
      new MongoDocument("$lt", Seq[AnyRef](oldTime, eventTime).asJava),
      new MongoDocument("$and", Seq(
        new MongoDocument("$eq", Seq[AnyRef](oldTime, eventTime).asJava),
        new MongoDocument("$lte", Seq[AnyRef](oldEvent, eventId).asJava)
      ).asJava)
    ).asJava)
    val merged = new MongoDocument("$mergeObjects", Seq[AnyRef](
      "$$ROOT", new MongoDocument("$literal", patch)).asJava)
    val stage: Bson = new MongoDocument("$replaceWith",
      new MongoDocument("$cond", Seq[AnyRef](newer, merged, "$$ROOT").asJava))
    new UpdateOneModel[MongoDocument](Filters.eq("_id", event.jobId),
      Seq(stage).asJava, new UpdateOptions().upsert(true))
  }

  private def processPartition(settings: Settings, rows: Iterator[Row]): Unit = {
    if (!rows.hasNext) return
    val client = MongoClient(settings.mongoUri)
    val database = client.getDatabase(settings.database)
    val jobs = database.getCollection[MongoDocument]("jobs")
    val ledger = database.getCollection[MongoDocument]("stream_events")
    val filter = bloom()
    val producer = new KafkaProducer[String, String](producerProperties(settings))
    var sent = 0L
    var skipped = 0L
    try {
      rows.grouped(settings.writeBatchSize).foreach { chunk =>
        val pending = mutable.LinkedHashMap.empty[String, Pending]
        chunk.foreach { row =>
          val jobId = row.getAs[String]("id")
          val key = identity(settings.cleanTopic, row.getAs[String]("_ingestion_mode"),
            row.getAs[String]("_event_id"))
          if (pending.contains(key)) skipped += 1
          else {
            var stored = if (filter.mightContain(key))
              Await.result(ledger.find(Filters.eq("_id", key)).headOption(), 30.seconds)
            else None
            if (stored.isEmpty) {
              val initial = new MongoDocument("payload", row.getAs[String]("payload"))
                .append("job_id", jobId).append("published", false).append("created_at", new Date())
              val result = Await.result(ledger.updateOne(Filters.eq("_id", key),
                new MongoDocument("$setOnInsert", initial), new UpdateOptions().upsert(true)).head(), 30.seconds)
              stored = if (result.getUpsertedId != null) Some(initial)
              else Await.result(ledger.find(Filters.eq("_id", key)).headOption(), 30.seconds)
            }
            val record = stored.getOrElse(throw new IllegalStateException(s"Missing event receipt: $key"))
            require(record.getString("job_id") == jobId, "An event ID was reused for a different job")
            if (java.lang.Boolean.TRUE == record.get("published")) {
              filter.add(key)
              skipped += 1
            } else pending.put(key, Pending(key, jobId, record.getString("payload")))
          }
        }
        if (pending.nonEmpty) {
          val events = pending.values.toVector
          // Finish the jobs write before publication. Failures propagate to Spark for retry.
          Await.result(jobs.bulkWrite(events.map(jobUpdate), new BulkWriteOptions().ordered(true)).toFuture(), 60.seconds)
          val acknowledgements = events.map { event =>
            producer.send(new ProducerRecord[String, String](settings.cleanTopic, event.jobId, event.payload))
          }
          acknowledgements.foreach(_.get(60, TimeUnit.SECONDS))
          val receipts: Seq[WriteModel[MongoDocument]] = events.map { event =>
            new UpdateOneModel[MongoDocument](Filters.eq("_id", event.key),
              new MongoDocument("$set", new MongoDocument("published", true).append("published_at", new Date())))
          }
          Await.result(ledger.bulkWrite(receipts).toFuture(), 30.seconds)
          events.foreach(event => filter.add(event.key))
          sent += events.size
        }
      }
      println(s"[RawJobStream] published=$sent duplicate_deliveries_skipped=$skipped")
    } finally {
      try producer.close(JavaDuration.ofSeconds(5)) finally client.close()
    }
  }

  def start(spark: SparkSession, settings: Settings): StreamingQuery = {
    val kafka = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", settings.bootstrapServers)
      .option("subscribe", settings.rawTopic).option("startingOffsets", "earliest")
      .option("failOnDataLoss", "true").option("maxOffsetsPerTrigger", settings.maxOffsets).load()
    normalize(kafka).writeStream.queryName("raw-job-stream")
      .trigger(Trigger.ProcessingTime("3 seconds"))
      .option("checkpointLocation", s"${settings.checkpointRoot}/raw-job-stream-v1")
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        batch.persist(StorageLevel.MEMORY_AND_DISK)
        try {
          val rejected = batch.filter(!col("valid")).count()
          if (rejected > 0) {
            batch.filter(!col("valid")).foreachPartition { rows: Iterator[Row] =>
              val client = MongoClient(settings.mongoUri)
              try {
                val collection = client.getDatabase(settings.database).getCollection[MongoDocument]("rejected_events")
                rows.grouped(settings.writeBatchSize).foreach { group =>
                  val writes: Seq[WriteModel[MongoDocument]] = group.map { row =>
                    val key = identity("rejected", row.getAs[String]("kafka_topic"), row.getAs[Int]("kafka_partition").toString, row.getAs[Long]("kafka_offset").toString)
                    val record = new MongoDocument("reason", row.getAs[String]("rejection_reason"))
                      .append("raw_json", row.getAs[String]("raw_json")).append("topic", row.getAs[String]("kafka_topic"))
                      .append("partition", row.getAs[Int]("kafka_partition")).append("offset", row.getAs[Long]("kafka_offset"))
                      .append("rejected_at", new Date())
                    new UpdateOneModel[MongoDocument](Filters.eq("_id", key), new MongoDocument("$setOnInsert", record), new UpdateOptions().upsert(true))
                  }
                  Await.result(collection.bulkWrite(writes).toFuture(), 30.seconds)
                }
              } finally client.close()
            }
            System.err.println(s"[RawJobStream batch=$batchId] rejected=$rejected; stored in rejected_events")
          }
          batch.filter(col("valid")).foreachPartition { rows: Iterator[Row] =>
            processPartition(settings, rows)
          }
        } finally batch.unpersist()
      }.start()
  }

  def main(args: Array[String]): Unit = {
    val settings = settingsFromEnv()
    val spark = createSpark("LinkedIn Raw Job Stream")
    val monitor = new StreamProgress(spark, settings)
    var query: StreamingQuery = null
    try {
      Await.result(MongoStorage.ping(), 30.seconds)
      Await.result(MongoStorage.ensureCollectionsAndIndexes(), 30.seconds)
      val props = new Properties()
      props.put("bootstrap.servers", settings.bootstrapServers)
      val admin = AdminClient.create(props)
      try admin.describeTopics(Seq(settings.rawTopic, settings.cleanTopic).asJava)
        .all().get(30, TimeUnit.SECONDS)
      finally admin.close(JavaDuration.ofSeconds(5))
      query = start(spark, settings)
      println(s"[RawJobStream] ${settings.rawTopic} -> jobs + ${settings.cleanTopic}")
      query.awaitTermination()
    } finally {
      try { if (query != null && query.isActive) query.stop() }
      finally { spark.stop(); monitor.close(); MongoStorage.close() }
    }
  }
}
