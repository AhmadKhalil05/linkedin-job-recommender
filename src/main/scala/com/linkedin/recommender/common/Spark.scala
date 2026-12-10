package com.linkedin.recommender.common

import org.apache.spark.sql.SparkSession

/** Local Spark session used by every job in the pipeline. */
object Spark {
  def session(name: String): SparkSession = {
    val spark = SparkSession.builder().appName(name).master("local[2]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.driver.host", "127.0.0.1")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }
}
