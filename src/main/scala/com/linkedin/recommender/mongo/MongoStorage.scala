package com.linkedin.recommender.mongo

import org.mongodb.scala.{MongoClient, MongoCollection, MongoDatabase}
import org.mongodb.scala.bson.collection.immutable.Document
import org.mongodb.scala.model.{IndexOptions, Indexes}

import scala.concurrent.{ExecutionContext, Future}

/** Shared MongoDB connection and collection/index setup for the application. */
object MongoStorage {
  val DefaultUri: String = "mongodb://localhost:27017"
  val DefaultDatabase: String = "linkedin_job_recommender"

  private implicit val executionContext: ExecutionContext = ExecutionContext.global

  private def environmentValue(name: String, default: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty).getOrElse(default)

  val uri: String = environmentValue("MONGODB_URI", DefaultUri)
  val databaseName: String = environmentValue("MONGODB_DATABASE", DefaultDatabase)

  /** A single client is shared by both collections for the lifetime of the process. */
  lazy val client: MongoClient = MongoClient(uri)
  lazy val database: MongoDatabase = client.getDatabase(databaseName)
  lazy val jobs: MongoCollection[Document] = database.getCollection[Document]("jobs")
  lazy val marketTrends: MongoCollection[Document] = database.getCollection[Document]("market_trends")

  /** Verifies that the configured MongoDB server and database can answer commands. */
  def ping(): Future[Document] =
    database.runCommand(Document("ping" -> 1)).head()

  /**
   * Creates the two collections when absent, then ensures the jobs indexes exist.
   * Repeated calls are safe: collection creation is skipped when already present,
   * and createIndex is idempotent for an existing index with the same definition.
   *
   * market_trends currently has no project-defined fields, so only MongoDB's
   * automatic _id index is used there until Spark's output schema is agreed.
   */
  def ensureCollectionsAndIndexes(): Future[Unit] = {
    database.listCollectionNames().toFuture().flatMap { names =>
      val existing = names.toSet
      val required = Seq("jobs", "market_trends")
      val missing = required.filterNot(existing.contains)

      Future.sequence(
        missing.map(name => database.createCollection(name).toFuture().map(_ => ()))
      ).flatMap(_ => ensureJobsIndexes())
    }
  }

  private def ensureJobsIndexes(): Future[Unit] = {
    val indexes = Seq(
      jobs.createIndex(
        Indexes.compoundIndex(
          Indexes.text("title"),
          Indexes.text("company"),
          Indexes.text("location")
        ),
        IndexOptions().name("jobs_text_search")
      ),
      jobs.createIndex(
        Indexes.descending("date_posted"),
        IndexOptions().name("jobs_date_posted_desc")
      ),
      jobs.createIndex(
        Indexes.compoundIndex(
          Indexes.ascending("location"),
          Indexes.descending("date_posted")
        ),
        IndexOptions().name("jobs_location_date_posted")
      )
    )

    Future.sequence(indexes.map(_.toFuture())).map(_ => ())
  }

  /** Closes the shared client; call once when the application is shutting down. */
  def close(): Unit = client.close()
}
