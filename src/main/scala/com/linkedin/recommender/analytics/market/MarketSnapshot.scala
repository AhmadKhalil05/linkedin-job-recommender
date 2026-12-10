package com.linkedin.recommender.analytics.market

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col
import org.bson.{Document => MongoDocument}

import java.util.Date
import scala.collection.JavaConverters._

/** Runs the Spark SQL queries for one source mode (or all) and returns one document for the Market insights page. */
object MarketSnapshot {
  def build(spark: SparkSession, jobs: DataFrame, mode: Option[String], generated: Date): MongoDocument = {
    val scope = mode.map(m => jobs.filter(col("_ingestion_mode") === m)).getOrElse(jobs)
    scope.createOrReplaceTempView("jobs")
    def rows(sql: String): java.util.List[MongoDocument] =
      spark.sql(sql).toJSON.collect().toSeq.map(MongoDocument.parse).asJava
    def topValues(field: String): java.util.List[MongoDocument] =
      rows(s"""SELECT LOWER(TRIM($field)) label, COUNT(*) job_count FROM jobs WHERE LENGTH(TRIM($field)) > 0
               GROUP BY LOWER(TRIM($field)) ORDER BY job_count DESC, label LIMIT 20""")
    def counts(field: String): java.util.List[MongoDocument] =
      rows(s"SELECT $field label, COUNT(*) job_count FROM jobs GROUP BY $field ORDER BY job_count DESC, label")

    new MongoDocument("_id", "market:" + mode.getOrElse("all"))
      .append("schema_version", 1)
      .append("metric", "stored_job_snapshot")
      .append("scope", mode.getOrElse("all"))
      .append("generated_at", generated)
      .append("source_jobs", scope.count())
      .append("top_titles", topValues("title"))
      .append("top_companies", topValues("company"))
      .append("top_locations", topValues("location"))
      .append("top_skills", rows("""SELECT skill label, COUNT(DISTINCT id) job_count
        FROM jobs LATERAL VIEW EXPLODE(skills_array) t AS skill GROUP BY skill ORDER BY job_count DESC, label LIMIT 30"""))
      .append("job_types", rows("""SELECT kind label, COUNT(DISTINCT id) job_count
        FROM jobs LATERAL VIEW EXPLODE(types_array) t AS kind GROUP BY kind ORDER BY job_count DESC, label"""))
      .append("experience_levels", counts("experience_level"))
      .append("work_arrangements", counts("work_arrangement"))
      .append("daily_postings", rows("""SELECT DATE_FORMAT(posted_at, 'yyyy-MM-dd') label, COUNT(*) job_count
        FROM jobs WHERE posted_at IS NOT NULL GROUP BY DATE_FORMAT(posted_at, 'yyyy-MM-dd') ORDER BY label DESC LIMIT 90"""))
      .append("salary_groups", rows("""SELECT currency, pay_period, COUNT(*) jobs_with_salary,
          ROUND(AVG(min_amount), 2) average_lower_bound, ROUND(AVG(max_amount), 2) average_upper_bound
        FROM jobs WHERE (min_amount IS NOT NULL OR max_amount IS NOT NULL)
          AND (min_amount IS NULL OR max_amount IS NULL OR min_amount <= max_amount)
        GROUP BY currency, pay_period ORDER BY jobs_with_salary DESC, currency, pay_period"""))
  }
}
