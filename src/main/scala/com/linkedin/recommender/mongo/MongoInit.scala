package com.linkedin.recommender.mongo

import scala.concurrent.Await
import scala.concurrent.duration._

/** Checks the MongoDB connection and creates the indexes. Any failure exits with an error. */
object MongoInit {
  def main(args: Array[String]): Unit =
    try {
      Await.result(MongoStorage.ping(), 30.seconds)
      Await.result(MongoStorage.ensureIndexes(), 30.seconds)
      println(s"MongoDB ready: database '${MongoStorage.databaseName}', indexes ensured.")
    } finally MongoStorage.close()
}
