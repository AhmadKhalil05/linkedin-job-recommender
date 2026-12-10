package com.linkedin.recommender.mongo

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.control.NonFatal

/** Manually initializes the MongoDB collections and indexes. */
object MongoInit {
  private val OperationTimeout = 30.seconds

  def main(args: Array[String]): Unit = {
    var failed = false

    try {
      Await.result(MongoStorage.ping(), OperationTimeout)
      println(s"MongoDB ping succeeded for database '${MongoStorage.databaseName}'.")

      Await.result(MongoStorage.ensureCollectionsAndIndexes(), OperationTimeout)
      println("Collections ready: jobs, market_trends, stream_events, analytics_snapshots, pipeline_status, rejected_events")
      println(
        "Indexes ensured: jobs_text_search, jobs_date_posted_desc, " +
          "jobs_location_date_posted, jobs_source_observed, trends_source_time_location, trends_time, event_publication_state, rejected_recent."
      )
    } catch {
      case NonFatal(error) =>
        failed = true
        val detail = Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.toString)
        System.err.println(s"MongoDB initialization failed: $detail")
    } finally {
      try {
        MongoStorage.close()
      } catch {
        case NonFatal(error) =>
          failed = true
          val detail = Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.toString)
          System.err.println(s"Failed to close the MongoDB client: $detail")
      }
    }

    if (failed) sys.exit(1)
  }
}
