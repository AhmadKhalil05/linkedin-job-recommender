package com.linkedin.recommender.analytics

import com.linkedin.recommender.analytics.market.{JobFeatures, JobReader, MarketSnapshot}
import com.linkedin.recommender.common.{Settings, Spark}
import com.linkedin.recommender.mongo.MongoStorage
import com.mongodb.client.model.{Filters, ReplaceOptions, UpdateOptions}
import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel
import org.bson.{Document => MongoDocument}
import org.mongodb.scala.bson.collection.immutable.Document
import org.mongodb.scala.model.Sorts

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.Date
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.control.NonFatal

/**
 * Spark SQL batch job: jobs -> one market snapshot per source mode -> analytics_snapshots.
 * With --watch it keeps running and refreshes when asked (pipeline.py analytics) or when jobs change.
 */
object JobAnalytics {
  private val Timeout = 30.seconds
  private val Modes = Seq(None, Some("live"), Some("replay"), Some("import"), Some("unknown"))
  private val MinIntervalMs = 300 * 1000L
  private lazy val RequestFile = Paths.get(Settings.requireEnv("ANALYTICS_TRIGGER_FILE"))

  /** Status shown on the Pipeline Monitor page. */
  private def report(status: String, fields: MongoDocument = new MongoDocument()): Unit = {
    fields.append("status", status).append("kind", "batch").append("reported_at", new Date())
    val statuses = MongoStorage.database.getCollection[MongoDocument]("pipeline_status")
    Await.result(statuses.updateOne(Filters.eq("_id", "batch-analytics"),
      new MongoDocument("$set", fields), new UpdateOptions().upsert(true)).toFuture(), Timeout)
  }

  private def run(spark: SparkSession): Unit = {
    val started = System.nanoTime()
    report("running", new MongoDocument("error", null))
    val jobs = JobFeatures.prepare(JobReader.read(spark), JobFeatures.loadCatalog()).persist(StorageLevel.MEMORY_AND_DISK)
    try {
      jobs.count() // Read MongoDB once; every mode below reuses this data.
      val generated = new Date()
      val snapshots = MongoStorage.database.getCollection[MongoDocument]("analytics_snapshots")
      Modes.foreach { mode =>
        val modeStarted = System.nanoTime()
        val snapshot = MarketSnapshot.build(spark, jobs, mode, generated)
        snapshot.append("duration_seconds", (System.nanoTime() - modeStarted) / 1e9)
        Await.result(snapshots.replaceOne(Filters.eq("_id", snapshot.getString("_id")), snapshot,
          new ReplaceOptions().upsert(true)).toFuture(), Timeout)
        println(s"[JobAnalytics] Saved ${snapshot.getString("_id")}: ${snapshot.get("source_jobs")} jobs")
      }
      report("idle", new MongoDocument("generated_at", generated).append("error", null)
        .append("duration_seconds", (System.nanoTime() - started) / 1e9))
    } finally jobs.unpersist()
  }

  /** Changes when a job is added or updated: job count + latest processed_at. */
  private def dataSignature(): String = {
    val count = Await.result(MongoStorage.jobs.countDocuments().head(), Timeout)
    val latest = Await.result(MongoStorage.jobs.find().projection(Document("processed_at" -> 1))
      .sort(Sorts.descending("processed_at")).limit(1).toFuture(), Timeout)
    count + ":" + latest.headOption.flatMap(_.get("processed_at")).map(_.toString).getOrElse("")
  }

  /** pipeline.py analytics writes a new value into this file to ask for a refresh. */
  private def refreshRequest(): String =
    if (Files.exists(RequestFile)) new String(Files.readAllBytes(RequestFile), UTF_8) else ""

  def main(args: Array[String]): Unit = {
    val watch = args.contains("--watch")
    val spark = Spark.session("Job Market Analytics")
    var lastSignature, lastRequest = ""
    var lastRun = 0L
    try {
      Await.result(MongoStorage.ensureIndexes(), Timeout)
      do {
        val signature = dataSignature()
        val request = refreshRequest()
        val dataChanged = signature != lastSignature && System.currentTimeMillis() - lastRun >= MinIntervalMs
        if (lastRun == 0 || request != lastRequest || dataChanged) {
          try {
            run(spark)
            lastSignature = signature
            lastRequest = request
            lastRun = System.currentTimeMillis()
          } catch {
            case NonFatal(error) =>
              report("failed", new MongoDocument("error", error.getClass.getSimpleName + ": batch analytics failed; inspect process log"))
              if (!watch) throw error
              Thread.sleep(10000)
          }
        } else report("idle")
        if (watch) Thread.sleep(5000)
      } while (watch)
    } finally {
      spark.stop()
      MongoStorage.close()
    }
  }
}
