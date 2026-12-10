package com.linkedin.recommender.common

import com.linkedin.recommender.mongo.MongoStorage

/** Connection and batch settings shared by the Spark jobs. */
final case class Settings(
    bootstrapServers: String = Settings.requireEnv("KAFKA_BOOTSTRAP_SERVERS"),
    rawTopic: String = Settings.requireEnv("KAFKA_RAW_TOPIC"),
    cleanTopic: String = Settings.requireEnv("KAFKA_CLEAN_TOPIC"),
    mongoUri: String = MongoStorage.uri,
    database: String = MongoStorage.databaseName,
    checkpointRoot: String = Settings.requireEnv("STREAM_CHECKPOINT_ROOT"),
    maxOffsets: Long = 2000,
    writeBatchSize: Int = 500
)

object Settings {
  def requireEnv(name: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty)
      .getOrElse(throw new IllegalStateException(s"Missing required environment variable: $name"))
}
