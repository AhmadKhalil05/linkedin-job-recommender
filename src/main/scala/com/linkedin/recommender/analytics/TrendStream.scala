package com.linkedin.recommender.analytics

import com.linkedin.recommender.kafkaConsumer.RawJobStream
import com.linkedin.recommender.models.JobSchema
import com.linkedin.recommender.mongo.MongoStorage
import com.linkedin.recommender.monitoring.StreamProgress
import com.mongodb.client.model.{BulkWriteOptions, Filters, ReplaceOneModel, ReplaceOptions, WriteModel}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.bson.{Document => MongoDocument}
import org.mongodb.scala.MongoClient

import java.sql.Timestamp
import java.util.Date
import scala.concurrent.Await
import scala.concurrent.duration._

/** clean-jobs -> distinct jobs observed per location/window -> market_trends. */
object TrendStream {
  final case class WindowSettings(
      duration: String = "10 minutes",
      slide: String = "5 minutes",
      watermark: String = "10 minutes"
  ) extends Serializable

  def parseClean(kafka: DataFrame): DataFrame =
    kafka.select(from_json(col("value").cast("string"), JobSchema.rawJobSchema).as("data"))
      .select("data.*")
      .withColumn("id", when(length(trim(col("id"))) > 0, trim(col("id"))))
      .withColumn("location", when(length(trim(col("location"))) > 0, trim(col("location")))
        .otherwise("Undisclosed"))
      .withColumn("_ingestion_mode", lower(when(length(trim(col("_ingestion_mode"))) > 0,
        trim(col("_ingestion_mode"))).otherwise("unknown")))
      .filter(col("id").isNotNull && col("timestamp").isNotNull)

  /** Exact distinct-job sets prevent retries and description updates inflating the same window. */
  def aggregate(events: DataFrame, windows: WindowSettings): DataFrame =
    events.withWatermark("timestamp", windows.watermark)
      .groupBy(window(col("timestamp"), windows.duration, windows.slide),
        col("location"), col("_ingestion_mode"))
      .agg(collect_set(col("id")).as("job_ids"))
      .select(col("window"), col("location"), col("_ingestion_mode"),
        size(col("job_ids")).cast("long").as("job_count"))

  private[analytics] def writePartition(
      settings: RawJobStream.Settings,
      windows: WindowSettings,
      rows: Iterator[Row]
  ): Unit = {
    if (!rows.hasNext) return
    val client = MongoClient(settings.mongoUri)
    val collection = client.getDatabase(settings.database)
      .getCollection[MongoDocument]("market_trends")
    try {
      rows.grouped(settings.writeBatchSize).foreach { chunk =>
        val writes: Seq[WriteModel[MongoDocument]] = chunk.map { row =>
          val bounds = row.getAs[Row]("window")
          val start = bounds.getAs[Timestamp]("start")
          val end = bounds.getAs[Timestamp]("end")
          val location = row.getAs[String]("location")
          val mode = row.getAs[String]("_ingestion_mode")
          val key = RawJobStream.identity("unique_jobs_observed", settings.cleanTopic,
            windows.duration, windows.slide, windows.watermark, mode, location,
            start.toInstant.toString, end.toInstant.toString)
          val document = new MongoDocument("_id", key)
            .append("schema_version", 1)
            .append("metric", "unique_jobs_observed")
            .append("location", location)
            .append("_ingestion_mode", mode)
            .append("window_start", new Date(start.getTime))
            .append("window_end", new Date(end.getTime))
            .append("window_duration", windows.duration)
            .append("window_slide", windows.slide)
            .append("watermark_delay", windows.watermark)
            .append("job_count", java.lang.Long.valueOf(row.getAs[Long]("job_count")))
            .append("source_stream", settings.cleanTopic)
            .append("updated_at", new Date())
          new ReplaceOneModel[MongoDocument](Filters.eq("_id", key), document,
            new ReplaceOptions().upsert(true))
        }.toVector
        Await.result(collection.bulkWrite(writes, new BulkWriteOptions().ordered(false)).toFuture(), 60.seconds)
      }
    } finally client.close()
  }

  def start(
      spark: SparkSession,
      settings: RawJobStream.Settings,
      windows: WindowSettings
  ): StreamingQuery = {
    val kafka = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", settings.bootstrapServers)
      .option("subscribe", settings.cleanTopic).option("startingOffsets", "earliest")
      .option("failOnDataLoss", "true").option("maxOffsetsPerTrigger", settings.maxOffsets).load()
    aggregate(parseClean(kafka), windows).writeStream.queryName("trend-stream")
      .outputMode("update").trigger(Trigger.ProcessingTime("10 seconds"))
      .option("checkpointLocation", s"${settings.checkpointRoot}/trend-stream-v1")
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        batch.foreachPartition { rows: Iterator[Row] =>
          writePartition(settings, windows, rows)
        }
        println(s"[TrendStream] batch=$batchId window results acknowledged by MongoDB")
      }.start()
  }

  def main(args: Array[String]): Unit = {
    val settings = RawJobStream.settingsFromEnv()
    val windows = WindowSettings(
      RawJobStream.env("TREND_WINDOW", "10 minutes"),
      RawJobStream.env("TREND_SLIDE", "5 minutes"),
      RawJobStream.env("TREND_WATERMARK", "10 minutes")
    )
    val spark = RawJobStream.createSpark("LinkedIn Trend Stream")
    val monitor = new StreamProgress(spark, settings)
    var query: StreamingQuery = null
    try {
      Await.result(MongoStorage.ping(), 30.seconds)
      Await.result(MongoStorage.ensureCollectionsAndIndexes(), 30.seconds)
      query = start(spark, settings, windows)
      println(s"[TrendStream] ${settings.cleanTopic} -> market_trends")
      query.awaitTermination()
    } finally {
      try { if (query != null && query.isActive) query.stop() }
      finally { spark.stop(); monitor.close(); MongoStorage.close() }
    }
  }
}
