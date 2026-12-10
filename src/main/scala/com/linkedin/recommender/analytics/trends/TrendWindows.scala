package com.linkedin.recommender.analytics.trends

import com.linkedin.recommender.models.JobSchema
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * Counts distinct jobs per location and mode in sliding event-time windows.
 * Do not change these values or the grouping: Spark's saved state in the checkpoint depends on them.
 */
object TrendWindows {
  val Duration = "10 minutes"
  val Slide = "5 minutes"
  val Watermark = "10 minutes"

  /** clean-jobs messages are already validated by Stream 1; only a missing location needs a label. */
  def parse(kafka: DataFrame): DataFrame =
    kafka.select(from_json(col("value").cast("string"), JobSchema.rawJobSchema).as("data"))
      .select("data.*")
      .withColumn("location", coalesce(col("location"), lit("Undisclosed")))

  /** collect_set counts each job once per window, even if it was observed several times. */
  def aggregate(events: DataFrame): DataFrame =
    events.withWatermark("timestamp", Watermark)
      .groupBy(window(col("timestamp"), Duration, Slide), col("location"), col("_ingestion_mode"))
      .agg(collect_set(col("id")).as("job_ids"))
      .select(col("window"), col("location"), col("_ingestion_mode"), size(col("job_ids")).cast("long").as("job_count"))
}
