package com.linkedin.recommender.kafkaConsumer

import com.linkedin.recommender.models.JobSchema
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

/** Parses raw Kafka records and marks those missing a required field as invalid. */
object EventNormalizer {
  private val RequiredFields = Seq("id", "title", "timestamp", "_event_id", "_ingestion_mode")

  private def nonBlank(column: Column): Column = when(length(trim(column)) > 0, trim(column))

  def normalize(kafka: DataFrame): DataFrame = {
    val fields = JobSchema.rawJobSchema.fieldNames.map(col)
    kafka.select(
      col("value").cast("string").as("raw_json"),
      col("topic").as("kafka_topic"),
      col("partition").as("kafka_partition"),
      col("offset").as("kafka_offset")
    ).withColumn("data", from_json(col("raw_json"), JobSchema.rawJobSchema))
      .select("data.*", "raw_json", "kafka_topic", "kafka_partition", "kafka_offset")
      .withColumn("id", nonBlank(col("id")))
      .withColumn("title", nonBlank(col("title")))
      .withColumn("location", nonBlank(col("location")))
      .withColumn("_event_id", nonBlank(col("_event_id")))
      .withColumn("_ingestion_mode", lower(nonBlank(col("_ingestion_mode"))))
      .withColumn("rejection_reason",
        concat_ws(", ", RequiredFields.map(f => when(col(f).isNull, lit(s"Missing $f"))): _*))
      .withColumn("valid", col("rejection_reason") === "")
      .withColumn("payload", to_json(struct(fields: _*), Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")))
      .select("id", "_event_id", "_ingestion_mode", "payload", "valid", "rejection_reason",
        "raw_json", "kafka_topic", "kafka_partition", "kafka_offset")
  }
}
