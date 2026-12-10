package com.linkedin.recommender.monitoring

import com.linkedin.recommender.kafkaConsumer.RawJobStream.Settings
import com.mongodb.client.model.{Filters, UpdateOptions}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.bson.{Document => MongoDocument}
import org.mongodb.scala.MongoClient

import java.util.Date
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.control.NonFatal

/** Operational reports are best effort, never checkpoints or deduplication state. */
final class StreamProgress(spark: SparkSession, settings: Settings) extends StreamingQueryListener with AutoCloseable {
  private val client = MongoClient(settings.mongoUri)
  private val collection = client.getDatabase(settings.database).getCollection[MongoDocument]("pipeline_status")
  private val names = new ConcurrentHashMap[String, String]()

  private def report(name: String, fields: MongoDocument): Unit = {
    fields.put("reported_at", new Date())
    try Await.result(collection.updateOne(Filters.eq("_id", name), new MongoDocument("$set", fields),
      new UpdateOptions().upsert(true)).toFuture(), 5.seconds)
    catch { case NonFatal(error) => System.err.println(s"[Progress] Could not save report for $name: ${error.getClass.getSimpleName}") }
  }

  override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {
    names.put(event.id.toString, event.name)
    report(event.name, new MongoDocument("status", "starting").append("kind", "stream")
      .append("query_id", event.id.toString).append("run_id", event.runId.toString)
      .append("error", null).append("progress", new MongoDocument()))
  }

  override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {
    val progress = event.progress
    report(progress.name, new MongoDocument("status", "running").append("kind", "stream")
      .append("query_id", progress.id.toString).append("run_id", progress.runId.toString)
      .append("error", null).append("progress", MongoDocument.parse(progress.json)))
  }

  override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit = {
    val name = Option(names.remove(event.id.toString)).getOrElse(event.id.toString)
    val error = event.exception.map(_.replaceAll("mongodb(?:\\+srv)?://[^\\s]+", "mongodb://[redacted]")).orNull
    report(name, new MongoDocument("status", if (error == null) "stopped" else "failed").append("error", error))
  }

  spark.streams.addListener(this)
  override def close(): Unit = { spark.streams.removeListener(this); client.close() }
}
