package com.linkedin.recommender.analytics

import com.linkedin.recommender.kafkaFilter.JobBloomFilter
import com.linkedin.recommender.mongo.MongoStorage
import com.mongodb.client.model.{Filters, ReplaceOptions}
import org.bson.{Document => MongoDocument}

import java.io.{ByteArrayOutputStream, ObjectOutputStream}
import java.util.{Date, HashSet}
import scala.concurrent.Await
import scala.concurrent.duration._

/** Reproducible membership benchmark, not a production ingestion throughput claim. */
object BloomBenchmark {
  private def bytes(value: AnyRef): Int = {
    val buffer = new ByteArrayOutputStream()
    val output = new ObjectOutputStream(buffer)
    try { output.writeObject(value); output.flush(); buffer.size() } finally output.close()
  }

  def measure(n: Int = 10000, probes: Int = 20000): MongoDocument = {
    require(n > 0 && probes > 0)
    val bloom = new JobBloomFilter(n, 0.01)
    val exact = new HashSet[String]()
    val inserted = (0 until n).map(i => s"seen-job-$i").toVector
    inserted.foreach { key => bloom.add(key); exact.add(key) }
    val unseen = (0 until probes).map(i => s"unseen-job-$i").toVector
    val mixed = unseen.zipWithIndex.map { case (key, i) => if (i % 2 == 0) inserted(i % n) else key }
    @volatile var sink = 0L
    def timed(test: String => Boolean): Double = {
      val start = System.nanoTime()
      mixed.foreach(key => if (test(key)) sink += 1)
      (System.nanoTime() - start) / 1e6
    }
    (0 until 5).foreach { _ => timed(exact.contains); timed(bloom.mightContain) }
    val exactTimes = (0 until 5).map(_ => timed(exact.contains))
    val bloomTimes = (0 until 5).map(_ => timed(bloom.mightContain))
    val guarded = timed(key => bloom.mightContain(key) && exact.contains(key))
    val falsePositives = unseen.count(bloom.mightContain)
    val falseNegatives = inserted.count(key => !bloom.mightContain(key))
    val exactSize = bytes(exact)
    val bloomSize = bytes(bloom)
    new MongoDocument("_id", "bloom-benchmark").append("schema_version", 1)
      .append("metric", "synthetic_membership_benchmark").append("generated_at", new Date())
      .append("expected_insertions", n).append("inserted_unique_keys", n).append("negative_probes", probes)
      .append("target_false_positive_rate", 0.01).append("false_positives", falsePositives)
      .append("observed_false_positive_rate", falsePositives.toDouble / probes).append("false_negatives", falseNegatives)
      .append("bloom_bits", bloom.bitSize()).append("hash_functions", bloom.hashFunctionsCount())
      .append("bloom_serialized_bytes", bloomSize).append("exact_set_serialized_bytes", exactSize)
      .append("combined_serialized_bytes", bloomSize + exactSize)
      .append("exact_membership_ms", exactTimes.sum / exactTimes.size)
      .append("bloom_membership_ms", bloomTimes.sum / bloomTimes.size)
      .append("bloom_with_exact_verification_ms", guarded)
      .append("java_version", System.getProperty("java.version"))
      .append("notes", "Generated keys; five warmups and five timed scans. Sizes are Java serialization sizes, not heap measurements. HashSet is an in-memory baseline, not a MongoDB latency simulation. Bloom alone is probabilistic; exact verification preserves correctness. Timings are machine-specific.")
  }

  def main(args: Array[String]): Unit = {
    val result = measure()
    println(result.toJson)
    if (!args.contains("--no-mongo")) {
      try {
        val output = MongoStorage.database.getCollection[MongoDocument]("analytics_snapshots")
        Await.result(output.replaceOne(Filters.eq("_id", "bloom-benchmark"), result, new ReplaceOptions().upsert(true)).toFuture(), 30.seconds)
      } finally MongoStorage.close()
    }
  }
}
