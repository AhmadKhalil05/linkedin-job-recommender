name := "linkedin-srs"

organization := "com.linkedin.recommender"

version := "1.0-SNAPSHOT"

scalaVersion := "2.12.18"

val sparkVersion = "3.3.0"
// Spark 3.3.0's Kafka connector is compiled against kafka-clients 2.8.1.
// The local Kafka broker runs the protocol-compatible 3.7.x line via Docker (KRaft).
val kafkaClientVersion = "2.8.1"
val mongoVersion = "5.5.0"
val orgJsonVersion = "20240303"

javacOptions ++= Seq("--release", "17")

scalacOptions ++= Seq(
  "-release:17",
  "-deprecation",
  "-encoding", "UTF-8",
  "-feature",
  "-unchecked"
)

libraryDependencies ++= Seq(
  // Apache Spark
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql" % sparkVersion,
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
  "org.apache.spark" %% "spark-token-provider-kafka-0-10" % sparkVersion,

  // Apache Kafka
  "org.apache.kafka" % "kafka-clients" % kafkaClientVersion,

  // MongoDB Scala Driver
  "org.mongodb.scala" %% "mongo-scala-driver" % mongoVersion,
  // The Spark connector uses the synchronous driver. Keep all MongoDB driver
  // modules aligned; its older transitive sync driver is incompatible with 5.5 core.
  "org.mongodb" % "mongodb-driver-sync" % mongoVersion,
  "org.mongodb.spark" %% "mongo-spark-connector" % "10.7.0",

  // org.json
  "org.json" % "json" % orgJsonVersion,

  // Scala Reflect & Library
  "org.scala-lang" % "scala-reflect" % scalaVersion.value,
  "org.scala-lang" % "scala-library" % scalaVersion.value
)

Compile / fork := true
Compile / javaOptions ++= Seq("--add-exports=java.base/sun.nio.ch=ALL-UNNAMED")
Test / fork := true
Test / javaOptions ++= (Compile / javaOptions).value
