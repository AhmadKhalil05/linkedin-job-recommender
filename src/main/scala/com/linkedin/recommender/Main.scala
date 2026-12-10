package com.linkedin.recommender

import com.linkedin.recommender.analytics.{BloomBenchmark, JobAnalytics, TrendStream}
import com.linkedin.recommender.kafkaConsumer.RawJobStream
import com.linkedin.recommender.kafkaProducer.SimpleKafkaProducer
import com.linkedin.recommender.mongo.MongoInit

/** Single JAR entry point: `java -jar linkedin-srs.jar <command> [args...]`. */
object Main {
  private val commands: Seq[(String, String, Array[String] => Unit)] = Seq(
    ("init", "Check MongoDB and create indexes", MongoInit.main),
    ("producer", "Publish JSONL events to Kafka: [events.jsonl] [limit] [delayMs] [--follow] [--checkpoint <file>]", SimpleKafkaProducer.main),
    ("raw", "Stream 1: raw-jobs -> MongoDB jobs + clean-jobs", RawJobStream.main),
    ("trends", "Stream 2: clean-jobs -> MongoDB market_trends", TrendStream.main),
    ("analytics", "Batch market snapshots: [--watch]", JobAnalytics.main),
    ("benchmark", "Bloom filter benchmark: [--no-mongo]", BloomBenchmark.main)
  )

  def main(args: Array[String]): Unit =
    args.headOption.flatMap(name => commands.find(_._1 == name)) match {
      case Some((_, _, run)) => run(args.tail)
      case None =>
        args.headOption.filterNot(Set("-h", "--help", "help")).foreach(c => System.err.println(s"Unknown command: $c\n"))
        System.err.println("Usage: java -jar linkedin-srs.jar <command> [args...]\n\nCommands:")
        commands.foreach { case (name, help, _) => System.err.println(f"  $name%-10s $help") }
        if (args.isEmpty || !Set("-h", "--help", "help")(args.head)) sys.exit(1)
    }
}
