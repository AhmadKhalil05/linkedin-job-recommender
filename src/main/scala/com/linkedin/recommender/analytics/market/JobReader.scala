package com.linkedin.recommender.analytics.market

import com.linkedin.recommender.mongo.MongoStorage
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types._
import org.json.{JSONArray, JSONObject}

/** Reads the jobs collection into Spark with a fixed schema; MongoDB converts dates and numbers first. */
object JobReader {
  private val TextFields = Seq("id", "title", "company", "location", "skills", "description", "job_type", "job_level",
    "work_from_home_type", "date_posted", "timestamp", "processed_at", "currency", "interval", "_ingestion_mode", "job_url")
  private val NumberFields = Seq("min_amount", "max_amount")

  private val schema = StructType(
    TextFields.map(StructField(_, StringType)) ++ NumberFields.map(StructField(_, DoubleType)) :+
      StructField("is_remote", BooleanType))

  private def convert(field: String, to: String, missing: AnyRef): JSONObject =
    new JSONObject().put("$convert", new JSONObject()
      .put("input", "$" + field).put("to", to).put("onError", missing).put("onNull", missing))

  def read(spark: SparkSession): DataFrame = {
    val projection = new JSONObject().put("_id", 0).put("is_remote", "$is_remote")
    TextFields.foreach(field => projection.put(field, convert(field, "string", "")))
    NumberFields.foreach(field => projection.put(field, convert(field, "double", JSONObject.NULL)))
    spark.read.format("mongodb").schema(schema)
      .option("connection.uri", MongoStorage.uri)
      .option("database", MongoStorage.databaseName)
      .option("collection", "jobs")
      .option("aggregation.pipeline", new JSONArray().put(new JSONObject().put("$project", projection)).toString)
      .option("mode", "FAILFAST")
      .load()
  }
}
