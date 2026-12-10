package com.linkedin.recommender.analytics

import com.linkedin.recommender.analytics.trends.{TrendStore, TrendWindows}
import com.linkedin.recommender.common.{Settings, Spark}
import com.linkedin.recommender.mongo.MongoStorage
import com.linkedin.recommender.monitoring.StreamProgress
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.streaming.Trigger

import scala.concurrent.Await
import scala.concurrent.duration._

/** Stream 2: clean-jobs -> distinct jobs per location and window -> market_trends. */
object TrendStream {
  def main(args: Array[String]): Unit = {
    val settings = Settings()
    val spark = Spark.session("LinkedIn Trend Stream")
    val monitor = new StreamProgress(spark, settings)
    try {
      Await.result(MongoStorage.ensureIndexes(), 60.seconds)
      val kafka = spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrapServers)
        .option("subscribe", settings.cleanTopic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", settings.maxOffsets)
        .load()
      val query = TrendWindows.aggregate(TrendWindows.parse(kafka)).writeStream.queryName("trend-stream")
        .outputMode("update")
        .trigger(Trigger.ProcessingTime("10 seconds"))
        .option("checkpointLocation", s"${settings.checkpointRoot}/trend-stream-v1")
        .foreachBatch { (batch: DataFrame, batchId: Long) =>
          batch.foreachPartition { rows: Iterator[Row] => TrendStore.write(settings, rows) }
          println(s"[TrendStream] batch=$batchId window results saved to MongoDB")
        }.start()
      println(s"[TrendStream] ${settings.cleanTopic} -> market_trends")
      query.awaitTermination()
    } finally {
      spark.stop()
      monitor.close()
      MongoStorage.close()
    }
  }
}
