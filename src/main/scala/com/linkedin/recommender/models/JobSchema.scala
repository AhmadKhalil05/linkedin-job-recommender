package com.linkedin.recommender.models

import org.apache.spark.sql.types._

/** Spark SQL schemas for the JSONL outbox and downstream stream processing. */
object JobSchema {

  /**
   * Complete schema emitted by scraper/storage.py into events.jsonl and published
   * unchanged to the Kafka raw-jobs topic.
   *
   * JobSpy serializes list-valued fields such as job_type, emails, and skills as
   * comma-separated strings. Nullable integer columns can be emitted by pandas as
   * JSON decimals, so review/vacancy counts intentionally use DoubleType here and
   * can be cast after validation in the clean stream.
   */
  val rawJobSchema: StructType = new StructType()
    .add("id", StringType, nullable = true)
    .add("site", StringType, nullable = true)
    .add("job_url", StringType, nullable = true)
    .add("job_url_direct", StringType, nullable = true)
    .add("title", StringType, nullable = true)
    .add("company", StringType, nullable = true)
    .add("location", StringType, nullable = true)
    .add("date_posted", TimestampType, nullable = true)
    .add("job_type", StringType, nullable = true)
    .add("salary_source", StringType, nullable = true)
    .add("interval", StringType, nullable = true)
    .add("min_amount", DoubleType, nullable = true)
    .add("max_amount", DoubleType, nullable = true)
    .add("currency", StringType, nullable = true)
    .add("is_remote", BooleanType, nullable = true)
    .add("job_level", StringType, nullable = true)
    .add("job_function", StringType, nullable = true)
    .add("listing_type", StringType, nullable = true)
    .add("emails", StringType, nullable = true)
    .add("description", StringType, nullable = true)
    .add("company_industry", StringType, nullable = true)
    .add("company_url", StringType, nullable = true)
    .add("company_logo", StringType, nullable = true)
    .add("company_url_direct", StringType, nullable = true)
    .add("company_addresses", StringType, nullable = true)
    .add("company_num_employees", StringType, nullable = true)
    .add("company_revenue", StringType, nullable = true)
    .add("company_description", StringType, nullable = true)
    .add("skills", StringType, nullable = true)
    .add("experience_range", StringType, nullable = true)
    .add("company_rating", DoubleType, nullable = true)
    .add("company_reviews_count", DoubleType, nullable = true)
    .add("vacancy_count", DoubleType, nullable = true)
    .add("work_from_home_type", StringType, nullable = true)
    .add("search_keyword", StringType, nullable = true)
    .add("target_location", StringType, nullable = true)
    .add("timestamp", TimestampType, nullable = true)
    // Added by storage.py only when replaying a record that already has a timestamp.
    .add("source_timestamp", TimestampType, nullable = true)
    .add("_ingestion_mode", StringType, nullable = true)
    .add("_run_id", StringType, nullable = true)
    .add("_event_id", StringType, nullable = true)
    .add("_sequence", LongType, nullable = true)

  /**
   * Stream parsing schema used for watermarking and sliding window aggregations.
   */
  val streamProcessingSchema: StructType = new StructType()
    .add("id", StringType, nullable = true)
    .add("job_url", StringType, nullable = true)
    .add("title", StringType, nullable = true)
    .add("company", StringType, nullable = true)
    .add("location", StringType, nullable = true)
    .add("date_posted", TimestampType, nullable = true)
    .add("search_keyword", StringType, nullable = true)
    .add("timestamp", TimestampType, nullable = true)
    .add("source_timestamp", TimestampType, nullable = true)
    .add("_event_id", StringType, nullable = true)
    .add("_sequence", LongType, nullable = true)
}
