package com.linkedin.recommender.common

import com.linkedin.recommender.mongo.MongoStorage
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringSerializer

import java.util.Properties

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

  /** Shared idempotent Kafka producer settings; only non-default values are listed. */
  def kafkaProducerProperties(lingerMs: String, bootstrapServers: String = requireEnv("KAFKA_BOOTSTRAP_SERVERS")): Properties = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
    props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs)
    props
  }
}
