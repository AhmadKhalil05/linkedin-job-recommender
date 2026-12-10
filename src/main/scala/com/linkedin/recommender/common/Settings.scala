package com.linkedin.recommender.common

import com.linkedin.recommender.mongo.MongoStorage

/** Connection and batch settings shared by the Spark jobs. */
final case class Settings(
    bootstrapServers: String = "localhost:9092",
    rawTopic: String = "raw-jobs",
    cleanTopic: String = "clean-jobs",
    mongoUri: String = MongoStorage.uri,
    database: String = MongoStorage.databaseName,
    checkpointRoot: String = "checkpoints",
    maxOffsets: Long = 2000,
    writeBatchSize: Int = 500
)

object Settings {
  /** Optional environment value, used by the trend window and analytics settings. */
  def env(name: String, default: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty).getOrElse(default)
}
