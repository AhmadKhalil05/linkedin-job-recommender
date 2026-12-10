package com.linkedin.recommender.mongo

import com.linkedin.recommender.common.Settings
import org.bson.conversions.Bson
import org.mongodb.scala.{MongoClient, MongoCollection, MongoDatabase}
import org.mongodb.scala.bson.collection.immutable.Document
import org.mongodb.scala.model.IndexOptions
import org.mongodb.scala.model.Indexes.{ascending, compoundIndex, descending}

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

/** Shared MongoDB connection and the indexes that the app's queries use. */
object MongoStorage {
  lazy val uri: String = Settings.requireEnv("MONGODB_URI")
  lazy val databaseName: String = Settings.requireEnv("MONGODB_DATABASE")

  lazy val client: MongoClient = MongoClient(uri)
  lazy val database: MongoDatabase = client.getDatabase(databaseName)
  lazy val jobs: MongoCollection[Document] = database.getCollection[Document]("jobs")

  def ping(): Future[Document] = database.runCommand(Document("ping" -> 1)).head()

  /** Safe to run many times. MongoDB creates a collection on its first index or write. */
  def ensureIndexes(): Future[Unit] = {
    def index(collection: String, name: String, keys: Bson): Future[String] =
      database.getCollection[Document](collection).createIndex(keys, IndexOptions().name(name)).toFuture()

    Future.sequence(Seq(
      // Browse jobs: "Recently posted" sort.
      index("jobs", "jobs_date_posted_desc", descending("date_posted")),
      // Jobs filtered by source mode, newest observation first.
      index("jobs", "jobs_source_observed", compoundIndex(ascending("_ingestion_mode"), descending("timestamp"))),
      // Market trends filtered by mode, newest window first.
      index("market_trends", "trends_source_time_location",
        compoundIndex(ascending("_ingestion_mode"), descending("window_start"), ascending("location"))),
      // Market trends for all modes, newest window first.
      index("market_trends", "trends_time", descending("window_start")),
      // Pipeline Monitor: published / pending event counts.
      index("stream_events", "event_publication_state", ascending("published")),
      // Data Quality: newest rejected records first.
      index("rejected_events", "rejected_recent", descending("rejected_at"))
    )).map(_ => ())
  }

  def close(): Unit = client.close()
}
