package com.linkedin.recommender.analytics.trends

import com.linkedin.recommender.common.{Keys, Settings}
import com.mongodb.client.model.{BulkWriteOptions, Filters, ReplaceOneModel, ReplaceOptions, WriteModel}
import org.apache.spark.sql.Row
import org.bson.{Document => MongoDocument}
import org.mongodb.scala.MongoClient

import java.sql.Timestamp
import java.util.Date
import scala.concurrent.Await
import scala.concurrent.duration._

/** Writes window results to market_trends: one document per window, location and mode, replaced on update. */
object TrendStore {
  def write(settings: Settings, rows: Iterator[Row]): Unit = {
    if (!rows.hasNext) return
    val client = MongoClient(settings.mongoUri)
    try {
      val trends = client.getDatabase(settings.database).getCollection[MongoDocument]("market_trends")
      rows.grouped(settings.writeBatchSize).foreach { chunk =>
        val writes: Seq[WriteModel[MongoDocument]] = chunk.map { row =>
          val start = row.getAs[Row]("window").getAs[Timestamp]("start")
          val end = row.getAs[Row]("window").getAs[Timestamp]("end")
          val location = row.getAs[String]("location")
          val mode = row.getAs[String]("_ingestion_mode")
          val key = Keys.of("unique_jobs_observed", settings.cleanTopic, TrendWindows.Duration, TrendWindows.Slide,
            TrendWindows.Watermark, mode, location, start.toInstant.toString, end.toInstant.toString)
          val document = new MongoDocument("_id", key)
            .append("schema_version", 1)
            .append("metric", "unique_jobs_observed")
            .append("location", location)
            .append("_ingestion_mode", mode)
            .append("window_start", new Date(start.getTime))
            .append("window_end", new Date(end.getTime))
            .append("window_duration", TrendWindows.Duration)
            .append("window_slide", TrendWindows.Slide)
            .append("watermark_delay", TrendWindows.Watermark)
            .append("job_count", java.lang.Long.valueOf(row.getAs[Long]("job_count")))
            .append("source_stream", settings.cleanTopic)
            .append("updated_at", new Date())
          new ReplaceOneModel[MongoDocument](Filters.eq("_id", key), document, new ReplaceOptions().upsert(true))
        }
        Await.result(trends.bulkWrite(writes, new BulkWriteOptions().ordered(false)).toFuture(), 60.seconds)
      }
    } finally client.close()
  }
}
