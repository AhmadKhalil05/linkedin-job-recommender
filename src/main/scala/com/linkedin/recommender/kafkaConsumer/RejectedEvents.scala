package com.linkedin.recommender.kafkaConsumer

import com.linkedin.recommender.common.{Keys, Settings}
import com.mongodb.client.model.{Filters, UpdateOneModel, UpdateOptions, WriteModel}
import org.apache.spark.sql.Row
import org.bson.{Document => MongoDocument}
import org.mongodb.scala.MongoClient

import java.util.Date
import scala.concurrent.Await
import scala.concurrent.duration._

/** Invalid records go to rejected_events (one document per Kafka offset) for the Data Quality page. */
object RejectedEvents {
  def save(settings: Settings, rows: Iterator[Row]): Unit = {
    if (!rows.hasNext) return
    val client = MongoClient(settings.mongoUri)
    try {
      val rejected = client.getDatabase(settings.database).getCollection[MongoDocument]("rejected_events")
      rows.grouped(settings.writeBatchSize).foreach { group =>
        val writes: Seq[WriteModel[MongoDocument]] = group.map { row =>
          val topic = row.getAs[String]("kafka_topic")
          val partition = row.getAs[Int]("kafka_partition")
          val offset = row.getAs[Long]("kafka_offset")
          val record = new MongoDocument("reason", row.getAs[String]("rejection_reason"))
            .append("raw_json", row.getAs[String]("raw_json")).append("topic", topic)
            .append("partition", partition).append("offset", offset).append("rejected_at", new Date())
          new UpdateOneModel[MongoDocument](Filters.eq("_id", Keys.of("rejected", topic, partition.toString, offset.toString)),
            new MongoDocument("$setOnInsert", record), new UpdateOptions().upsert(true))
        }
        Await.result(rejected.bulkWrite(writes).toFuture(), 60.seconds)
      }
    } finally client.close()
  }
}
