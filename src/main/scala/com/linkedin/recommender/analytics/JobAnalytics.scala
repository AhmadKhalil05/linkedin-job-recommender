package com.linkedin.recommender.analytics

import com.linkedin.recommender.kafkaConsumer.RawJobStream
import com.linkedin.recommender.mongo.MongoStorage
import com.mongodb.client.model.{Filters, ReplaceOptions, UpdateOptions}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.bson.{Document => MongoDocument}
import org.json.{JSONArray, JSONObject}
import org.mongodb.scala.bson.collection.immutable.Document
import org.mongodb.scala.model.Sorts

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.Date
import java.util.regex.Pattern
import scala.collection.JavaConverters._
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.control.NonFatal

/** Distributed MongoDB read -> Spark SQL analyses -> atomic per-scope snapshots for the UI. */
object JobAnalytics {
  private val stringFields = Seq("id", "title", "company", "location", "skills", "description", "job_type", "job_level",
    "work_from_home_type", "date_posted", "timestamp", "processed_at", "currency", "interval", "_ingestion_mode", "job_url")
  val inputSchema: StructType = StructType(stringFields.map(StructField(_, StringType, nullable = true)) ++
    Seq(StructField("is_remote", BooleanType, true), StructField("min_amount", DoubleType, true), StructField("max_amount", DoubleType, true)))

  def readMongo(spark: SparkSession): DataFrame = {
    val projection = new JSONObject().put("_id", 0)
    stringFields.foreach { field =>
      val input: AnyRef = if (field == "id") new JSONObject().put("$ifNull", new JSONArray().put("$id").put("$_id")) else "$" + field
      projection.put(field, new JSONObject().put("$convert", new JSONObject().put("input", input)
        .put("to", "string").put("onError", "").put("onNull", "")))
    }
    val joinedSkills = new JSONObject("""{"$reduce":{"input":"$skills","initialValue":"","in":{"$concat":["$$value",{"$cond":[{"$eq":["$$value",""]},"",","]},{"$convert":{"input":"$$this","to":"string","onError":"","onNull":""}}]}}}""")
    projection.put("skills", new JSONObject().put("$cond", new JSONArray()
      .put(new JSONObject().put("$isArray", "$skills")).put(joinedSkills).put(projection.get("skills"))))
    Seq("min_amount", "max_amount").foreach { field =>
      projection.put(field, new JSONObject().put("$convert", new JSONObject().put("input", "$" + field)
        .put("to", "double").put("onError", JSONObject.NULL).put("onNull", JSONObject.NULL)))
    }
    projection.put("is_remote", new JSONObject().put("$cond", new JSONArray()
      .put(new JSONObject().put("$eq", new JSONArray().put(new JSONObject().put("$type", "$is_remote")).put("bool")))
      .put("$is_remote").put(JSONObject.NULL)))
    val pipeline = new JSONArray().put(new JSONObject().put("$project", projection)).toString
    spark.read.format("mongodb").schema(inputSchema)
      .option("connection.uri", MongoStorage.uri).option("database", MongoStorage.databaseName)
      .option("collection", "jobs").option("aggregation.pipeline", pipeline).option("mode", "FAILFAST").load()
  }

  def prepare(raw: DataFrame, catalog: Map[String, Seq[String]]): DataFrame = {
    val aliases = catalog.toSeq.flatMap { case (name, values) => (name +: values).map(_.toLowerCase -> name) }.toMap
    val skillTerms = udf { (declared: String, title: String, description: String) =>
      val explicit = Option(declared).getOrElse("").split("[,;|]").map(_.trim).filter(_.nonEmpty).toSeq
      if (explicit.nonEmpty) explicit.map(value => aliases.getOrElse(value.toLowerCase, value)).distinct.sorted
      else {
        val text = (Option(title).getOrElse("") + " " + Option(description).getOrElse("")).replaceAll("<[^>]*>", " ")
        catalog.toSeq.collect { case (name, values) if values.exists { value =>
          Pattern.compile("(?<![A-Za-z0-9])" + Pattern.quote(value) + "(?![A-Za-z0-9])", Pattern.CASE_INSENSITIVE).matcher(text).find()
        } => name }.sorted
      }
    }
    val employmentTypes = udf { value: String =>
      val mapping = Map("fulltime" -> "Full-time", "parttime" -> "Part-time", "contract" -> "Contract", "internship" -> "Internship",
        "intern" -> "Internship", "temporary" -> "Temporary", "perdiem" -> "Per diem")
      val values = Option(value).getOrElse("").split("[,;|]").map(_.trim).filter(_.nonEmpty)
      if (values.isEmpty) Seq("Not specified")
      else values.map(v => mapping.getOrElse(v.toLowerCase.replaceAll("[\\s_-]", ""), v)).distinct.toSeq
    }
    val experience = udf { (level: String, title: String) =>
      val text = Option(level).getOrElse("") + " " + Option(title).getOrElse("")
      val patterns = Seq(
        "\\b(intern(?:ship)?|student|trainee)\\b" -> "Student / No professional experience",
        "\\b(senior|sr\\.?|staff|principal|lead|director|manager|iii|iv)\\b" -> "Senior",
        "\\b(mid[\\s-]?level|intermediate|ii)\\b" -> "Mid-level",
        "\\b(entry[\\s-]?level|junior|jr\\.?|early career|associate|graduate)\\b" -> "Entry level")
      patterns.collectFirst { case (pattern, label) if Pattern.compile(pattern, Pattern.CASE_INSENSITIVE).matcher(text).find() => label }.getOrElse("Not specified")
    }
    val arrangement = lower(concat_ws(" ", col("work_from_home_type"), col("title"), col("location")))
    var jobs = raw.filter(length(trim(col("id"))) > 0)
      .withColumn("source_mode", when(length(trim(col("_ingestion_mode"))) > 0, lower(trim(col("_ingestion_mode")))).otherwise("unknown"))
      .withColumn("skills_array", skillTerms(col("skills"), col("title"), col("description")))
      .withColumn("types_array", employmentTypes(col("job_type")))
      .withColumn("experience_level", experience(col("job_level"), col("title")))
      .withColumn("work_arrangement", when(arrangement.rlike("\\bhybrid\\b"), "Hybrid")
        .when(arrangement.rlike("\\bremote\\b") || col("is_remote") === true, "Remote")
        .when(arrangement.rlike("\\bon[\\s-]?site\\b") || col("is_remote") === false, "On-site").otherwise("Not specified"))
      .withColumn("posted_at", to_timestamp(col("date_posted")))
      .withColumn("currency", when(length(trim(col("currency"))) > 0, upper(trim(col("currency")))).otherwise("Not specified"))
      .withColumn("pay_period", when(lower(col("interval")).isin("year", "yearly", "annual", "annually"), "year")
        .when(lower(col("interval")).isin("hour", "hourly"), "hour")
        .when(lower(col("interval")).isin("month", "monthly"), "month")
        .when(length(trim(col("interval"))) > 0, lower(trim(col("interval")))).otherwise("Not specified"))
    Seq("min_amount", "max_amount").foreach { field =>
      jobs = jobs.withColumn(field, when(!isnan(col(field)) && col(field) >= 0, col(field)))
    }
    jobs
  }

  private def rows(frame: DataFrame): java.util.List[MongoDocument] =
    frame.toJSON.collect().toSeq.map(MongoDocument.parse).asJava

  def snapshot(spark: SparkSession, jobs: DataFrame, mode: Option[String], generated: Date, duration: Double): MongoDocument = {
    val scope = mode.map(value => jobs.filter(col("source_mode") === value)).getOrElse(jobs)
    scope.createOrReplaceTempView("jobs")
    val statistics = MongoDocument.parse(spark.sql("""
      SELECT COUNT(*) total_jobs, COUNT(DISTINCT NULLIF(LOWER(TRIM(company)), '')) total_companies,
        COALESCE(SUM(CASE WHEN LENGTH(TRIM(description)) > 0 THEN 1 ELSE 0 END), 0) with_description,
        COALESCE(SUM(CASE WHEN LENGTH(TRIM(skills)) > 0 THEN 1 ELSE 0 END), 0) with_source_skills,
        COALESCE(SUM(CASE WHEN SIZE(skills_array) > 0 THEN 1 ELSE 0 END), 0) with_skill_evidence,
        COALESCE(SUM(CASE WHEN posted_at IS NOT NULL THEN 1 ELSE 0 END), 0) with_posted_date,
        COALESCE(SUM(CASE WHEN min_amount IS NOT NULL OR max_amount IS NOT NULL THEN 1 ELSE 0 END), 0) with_salary
      FROM jobs
    """).toJSON.head())
    val result = new MongoDocument("_id", "market:" + mode.getOrElse("all"))
      .append("schema_version", 1).append("metric", "stored_job_snapshot").append("scope", mode.getOrElse("all"))
      .append("generated_at", generated).append("duration_seconds", duration)
      .append("source_jobs", statistics.get("total_jobs").asInstanceOf[Number].longValue()).append("overview", statistics)
    Seq("title" -> "top_titles", "company" -> "top_companies", "location" -> "top_locations").foreach { case (field, name) =>
      result.put(name, rows(spark.sql(s"SELECT LOWER(TRIM($field)) label, COUNT(*) job_count FROM jobs WHERE LENGTH(TRIM($field)) > 0 GROUP BY LOWER(TRIM($field)) ORDER BY job_count DESC, label LIMIT 20")))
    }
    result.put("top_skills", rows(spark.sql("""SELECT skill label, COUNT(DISTINCT id) job_count FROM jobs LATERAL VIEW EXPLODE(skills_array) t AS skill GROUP BY skill ORDER BY job_count DESC, label LIMIT 30""")))
    result.put("job_types", rows(spark.sql("""SELECT kind label, COUNT(DISTINCT id) job_count FROM jobs LATERAL VIEW EXPLODE(types_array) t AS kind GROUP BY kind ORDER BY job_count DESC, label""")))
    Seq("experience_level" -> "experience_levels", "work_arrangement" -> "work_arrangements").foreach { case (field, name) =>
      result.put(name, rows(spark.sql(s"SELECT $field label, COUNT(*) job_count FROM jobs GROUP BY $field ORDER BY job_count DESC, label")))
    }
    result.put("daily_postings", rows(spark.sql("""SELECT DATE_FORMAT(posted_at, 'yyyy-MM-dd') label, COUNT(*) job_count FROM jobs WHERE posted_at IS NOT NULL GROUP BY DATE_FORMAT(posted_at, 'yyyy-MM-dd') ORDER BY label DESC LIMIT 90""")))
    result.put("salary_groups", rows(spark.sql("""
      SELECT currency, pay_period, COUNT(*) jobs_with_salary,
        ROUND(AVG(min_amount), 2) average_lower_bound, ROUND(AVG(max_amount), 2) average_upper_bound
      FROM jobs WHERE (min_amount IS NOT NULL OR max_amount IS NOT NULL)
        AND (min_amount IS NULL OR max_amount IS NULL OR min_amount <= max_amount)
      GROUP BY currency, pay_period ORDER BY jobs_with_salary DESC, currency, pay_period
    """)))
    result
  }

  private def catalog(): Map[String, Seq[String]] = {
    val path = Paths.get(RawJobStream.env("SKILL_CATALOG_PATH", "resources/skill_catalog.json"))
    val json = new JSONObject(new String(Files.readAllBytes(path), UTF_8))
    json.keySet().asScala.map { key => key -> json.getJSONArray(key).toList.asScala.map(_.toString).toSeq }.toMap
  }

  private def report(status: String, fields: MongoDocument = new MongoDocument()): Unit = {
    fields.put("status", status); fields.put("kind", "batch"); fields.put("reported_at", new Date())
    val collection = MongoStorage.database.getCollection[MongoDocument]("pipeline_status")
    Await.result(collection.updateOne(Filters.eq("_id", "batch-analytics"), new MongoDocument("$set", fields), new UpdateOptions().upsert(true)).toFuture(), 10.seconds)
  }

  private def run(spark: SparkSession): Unit = {
    val started = System.nanoTime()
    report("running", new MongoDocument("error", null))
    val data = prepare(readMongo(spark), catalog()).persist(StorageLevel.MEMORY_AND_DISK)
    try {
      data.count() // Materialize one input before running the related aggregates.
      val inputSeconds = (System.nanoTime() - started) / 1e9
      val generated = new Date()
      val output = MongoStorage.database.getCollection[MongoDocument]("analytics_snapshots")
      (Seq(None) ++ Seq("live", "replay", "import", "unknown").map(Some(_))).foreach { mode =>
        val scopeStarted = System.nanoTime()
        val result = snapshot(spark, data, mode, generated, 0)
        result.put("duration_seconds", (System.nanoTime() - scopeStarted) / 1e9)
        result.put("input_seconds", inputSeconds)
        Await.result(output.replaceOne(Filters.eq("_id", result.getString("_id")), result, new ReplaceOptions().upsert(true)).toFuture(), 30.seconds)
        println(s"[JobAnalytics] Saved ${result.getString("_id")}: ${result.get("source_jobs")} jobs")
      }
      report("idle", new MongoDocument("generated_at", generated).append("error", null)
        .append("duration_seconds", (System.nanoTime() - started) / 1e9))
    } finally data.unpersist()
  }

  private def signature(): String = {
    val count = Await.result(MongoStorage.jobs.countDocuments().head(), 20.seconds)
    val latest = Await.result(MongoStorage.jobs.find().projection(Document("processed_at" -> 1))
      .sort(Sorts.descending("processed_at")).limit(1).toFuture(), 20.seconds)
    count.toString + ":" + latest.headOption.flatMap(_.get("processed_at")).map(_.toString).getOrElse("")
  }

  def main(args: Array[String]): Unit = {
    val spark = RawJobStream.createSpark("Job Market Analytics")
    val watch = args.contains("--watch")
    val interval = RawJobStream.env("ANALYTICS_INTERVAL_SECONDS", "300").toLong
    require(interval >= 5, "Analytics interval must be at least 5 seconds")
    val trigger = Paths.get(RawJobStream.env("ANALYTICS_TRIGGER_FILE", "runtime/analytics.request"))
    def requested(): String = if (Files.exists(trigger)) new String(Files.readAllBytes(trigger), UTF_8) else ""
    var previous = ""
    var request = ""
    var lastRun = 0L
    try {
      Await.result(MongoStorage.ping(), 30.seconds)
      Await.result(MongoStorage.ensureCollectionsAndIndexes(), 30.seconds)
      var active = true
      while (active) {
        val current = signature()
        val refresh = requested()
        if (lastRun == 0 || refresh != request || (current != previous && System.currentTimeMillis() - lastRun >= interval * 1000)) {
          try {
            run(spark)
            previous = current; request = refresh; lastRun = System.currentTimeMillis()
          } catch {
            case NonFatal(error) =>
              report("failed", new MongoDocument("error", error.getClass.getSimpleName + ": batch analytics failed; inspect process log"))
              if (!watch) throw error
              Thread.sleep(10000)
          }
        } else report("idle")
        active = watch
        if (active) Thread.sleep(5000)
      }
    } finally { spark.stop(); MongoStorage.close() }
  }
}
