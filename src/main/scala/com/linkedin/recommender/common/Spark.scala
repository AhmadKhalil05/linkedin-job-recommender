package com.linkedin.recommender.common

import org.apache.spark.sql.SparkSession

/** Local Spark session used by every job in the pipeline. */
object Spark {
  def session(name: String): SparkSession = {
    val spark = SparkSession.builder().appName(name).master(Settings.requireEnv("SPARK_MASTER"))
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.driver.bindAddress", Settings.requireEnv("SPARK_DRIVER_BIND_ADDRESS"))
      .config("spark.driver.host", Settings.requireEnv("SPARK_DRIVER_HOST"))
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }
}
