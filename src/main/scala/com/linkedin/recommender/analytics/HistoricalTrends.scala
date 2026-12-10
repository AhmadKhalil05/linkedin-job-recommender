package com.linkedin.recommender.analytics

import com.linkedin.recommender.kafkaConsumer.RawJobStream
import com.linkedin.recommender.models.JobSchema
import com.linkedin.recommender.mongo.MongoStorage
import com.mongodb.client.model.Filters

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.bson.{Document => MongoDocument}

import java.sql.Timestamp
import java.time.Instant

import scala.concurrent.Await
import scala.concurrent.duration._

/**
 * Recomputes closed historical windows from published event receipts.
 *
 * Default: preview only.
 * Add --write to upsert results into market_trends.
 */
object HistoricalTrends {

  private def savedWatermark(): Instant = {
    val reports = MongoStorage.database
      .getCollection[MongoDocument]("pipeline_status")

    val report = Await.result(
      reports.find(Filters.eq("_id", "trend-stream")).headOption(),
      30.seconds
    ).getOrElse {
      throw new IllegalStateException("No saved trend-stream report")
    }

    val progress =
      Option(report.get("progress", classOf[MongoDocument]))

    val eventTime = progress.flatMap { value =>
      Option(value.get("eventTime", classOf[MongoDocument]))
    }

    val watermark = eventTime
      .flatMap(value => Option(value.getString("watermark")))
      .getOrElse {
        throw new IllegalStateException(
          "No saved event-time watermark"
        )
      }

    Instant.parse(watermark)
  }

  private def readReceipts(spark: SparkSession) = {
    val schema = new StructType()
      .add("receipt_id", StringType)
      .add("payload", StringType)

    spark.read
      .format("mongodb")
      .schema(schema)
      .option("connection.uri", MongoStorage.uri)
      .option("database", MongoStorage.databaseName)
      .option("collection", "stream_events")
      .option(
        "aggregation.pipeline",
        """[
          |  {"$match": {"published": true}},
          |  {"$project": {
          |    "_id": 0,
          |    "receipt_id": "$_id",
          |    "payload": 1
          |  }}
          |]""".stripMargin
      )
      .option("mode", "FAILFAST")
      .load()
  }

  def main(args: Array[String]): Unit = {
    require(
      args.length == 1 ||
        (args.length == 2 && args(1) == "--write"),
      "Usage: HistoricalTrends <UTC cutoff> [--write]"
    )

    val cutoff = Instant.parse(args(0))
    val write = args.contains("--write")
    val settings = RawJobStream.settingsFromEnv()

    val windows = TrendStream.WindowSettings(
      RawJobStream.env("TREND_WINDOW", "10 minutes"),
      RawJobStream.env("TREND_SLIDE", "5 minutes"),
      RawJobStream.env("TREND_WATERMARK", "10 minutes")
    )

    val spark =
      RawJobStream.createSpark("Historical Trend Backfill")

    try {
      Await.result(MongoStorage.ping(), 30.seconds)

      val watermark = savedWatermark()

      require(
        !cutoff.isAfter(watermark),
        s"Cutoff $cutoff exceeds saved watermark $watermark; " +
          "choose an earlier cutoff"
      )

      val cleanTopic = settings.cleanTopic

      val receiptKey = udf {
        (mode: String, eventId: String) =>
          if (mode == null || eventId == null) null
          else RawJobStream.identity(cleanTopic, mode, eventId)
      }

      val scoped = readReceipts(spark)
        .withColumn(
          "data",
          from_json(col("payload"), JobSchema.rawJobSchema)
        )
        .filter(
          col("receipt_id") === receiptKey(
            col("data._ingestion_mode"),
            col("data._event_id")
          )
        )

      val parsed = TrendStream.parseClean(
        scoped.select(col("payload").as("value"))
      )

      val events = parsed
        .filter(col("timestamp") < lit(Timestamp.from(cutoff)))
        .persist(StorageLevel.MEMORY_AND_DISK)

      try {
        val eventCount = events.count()

        require(
          eventCount > 0,
          "No acknowledged events before the cutoff " +
            "in this topic context"
        )

        // This is a static batch DataFrame.
        // Historical records are not dropped by a streaming watermark.
        val result = TrendStream
          .aggregate(events, windows)
          .filter(
            col("window.end") <= lit(Timestamp.from(cutoff))
          )
          .persist(StorageLevel.MEMORY_AND_DISK)

        try {
          val windowCount = result.count()

          println(
            s"[HistoricalTrends] database=${settings.database}; " +
              s"topic=$cleanTopic"
          )

          println(
            s"[HistoricalTrends] cutoff=$cutoff; " +
              s"saved watermark=$watermark"
          )

          println(
            s"[HistoricalTrends] historical events=$eventCount; " +
              s"closed window groups=$windowCount"
          )

          result
            .groupBy(
              date_format(
                col("window.start"),
                "yyyy-MM-dd"
              ).as("day"),
              col("_ingestion_mode")
            )
            .count()
            .orderBy("day", "_ingestion_mode")
            .show(30, truncate = false)

          if (write) {
            result.foreachPartition {
              rows: Iterator[Row] =>
                TrendStream.writePartition(
                  settings,
                  windows,
                  rows
                )
            }

            println(
              "[HistoricalTrends] Historical windows upserted; " +
                "checkpoints and newer windows preserved"
            )
          } else {
            println(
              "[HistoricalTrends] Preview only. " +
                "Add --write to persist these results"
            )
          }
        } finally {
          result.unpersist()
        }
      } finally {
        events.unpersist()
      }
    } finally {
      spark.stop()
      MongoStorage.close()
    }
  }
}