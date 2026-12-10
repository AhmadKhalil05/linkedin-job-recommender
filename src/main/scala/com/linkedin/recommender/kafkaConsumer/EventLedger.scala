package com.linkedin.recommender.kafkaConsumer

import com.linkedin.recommender.kafkaFilter.JobBloomFilter
import com.mongodb.client.model.{Filters, UpdateOneModel, UpdateOptions, WriteModel}
import org.bson.{Document => MongoDocument}
import org.mongodb.scala.MongoCollection

import java.util.Date
import scala.concurrent.Await
import scala.concurrent.duration._

/**
 * One receipt per event in stream_events, so a re-delivered event is never published twice.
 * The Bloom filter only skips lookups for events that are definitely new; MongoDB is the real record.
 */
final class EventLedger(receipts: MongoCollection[MongoDocument]) {
  private val Timeout = 60.seconds
  private val filter = EventLedger.bloom()

  /** The event's receipt, created as unpublished the first time it is seen. */
  def receipt(key: String, jobId: String, payload: String): MongoDocument = {
    val existing =
      if (filter.mightContain(key)) Await.result(receipts.find(Filters.eq("_id", key)).headOption(), Timeout)
      else None
    val stored = existing.getOrElse {
      val initial = new MongoDocument("payload", payload).append("job_id", jobId)
        .append("published", false).append("created_at", new Date())
      val result = Await.result(receipts.updateOne(Filters.eq("_id", key),
        new MongoDocument("$setOnInsert", initial), new UpdateOptions().upsert(true)).head(), Timeout)
      // Not inserted = the receipt already existed (e.g. the Bloom filter was reset after a restart).
      if (result.getUpsertedId != null) initial
      else Await.result(receipts.find(Filters.eq("_id", key)).head(), Timeout)
    }
    if (stored.getBoolean("published")) filter.add(key)
    stored
  }

  def markPublished(keys: Seq[String]): Unit = {
    val writes: Seq[WriteModel[MongoDocument]] = keys.map { key =>
      new UpdateOneModel[MongoDocument](Filters.eq("_id", key),
        new MongoDocument("$set", new MongoDocument("published", true).append("published_at", new Date())))
    }
    Await.result(receipts.bulkWrite(writes).toFuture(), Timeout)
    keys.foreach(filter.add)
  }
}

object EventLedger {
  // One filter per process, shared by all batches. It is replaced once it reaches capacity.
  @volatile private var cached: JobBloomFilter = _
  private def bloom(): JobBloomFilter = synchronized {
    if (cached == null || cached.size() >= 100000L) cached = new JobBloomFilter(100000, 0.01)
    cached
  }
}
