package com.linkedin.recommender.kafkaConsumer

import com.mongodb.client.model.{Filters, UpdateOneModel, UpdateOptions, WriteModel}
import org.bson.{Document => MongoDocument}

import java.time.Instant
import java.util.Date
import scala.collection.JavaConverters._

/** Saves one observation into the jobs collection: one document per job. */
object JobStore {
  /** Sets only non-empty fields, so a later observation without a description keeps the stored one. */
  def upsert(jobId: String, payload: String): WriteModel[MongoDocument] = {
    val fields = MongoDocument.parse(payload)
    fields.keySet().asScala.toVector.foreach { key =>
      val value = fields.get(key)
      if (value == null || (value.isInstanceOf[String] && value.toString.trim.isEmpty)) fields.remove(key)
    }
    Seq("timestamp", "source_timestamp", "date_posted").foreach { field =>
      Option(fields.getString(field)).foreach(value => fields.put(field, Date.from(Instant.parse(value))))
    }
    fields.put("processed_at", new Date())
    new UpdateOneModel[MongoDocument](Filters.eq("_id", jobId),
      new MongoDocument("$set", fields), new UpdateOptions().upsert(true))
  }
}
