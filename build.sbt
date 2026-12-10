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

// Single runnable JAR: `sbt assembly` -> target/scala-2.12/linkedin-srs.jar
Compile / mainClass := Some("com.linkedin.recommender.Main")
assembly / mainClass := Some("com.linkedin.recommender.Main")
assembly / assemblyJarName := "linkedin-srs.jar"
assembly / test := {}
// log4j-api is a multi-release jar; without this it falls back to slow, warning-emitting code paths.
assembly / packageOptions += Package.ManifestAttributes("Multi-Release" -> "true")
// log4j-core and log4j-1.2-api both ship a plugin cache; only log4j-core's knows the pattern converters (%d, %msg...).
val keepLog4jCorePlugins = CustomMergeStrategy("keepLog4jCore") { conflicts =>
  val core = conflicts.collect { case lib: sbtassembly.Assembly.Library if lib.moduleCoord.name == "log4j-core" => lib }
  core.headOption
    .map(lib => Right(Vector(sbtassembly.Assembly.JarEntry(lib.target, lib.stream))))
    .getOrElse(Left("log4j-core Log4j2Plugins.dat not found"))
}
assembly / assemblyMergeStrategy := {
  // Spark discovers data sources (kafka, mongodb) and file systems via ServiceLoader: keep every entry.
  case PathList("META-INF", "services", _*) => MergeStrategy.concat
  case PathList("META-INF", "org", "apache", "logging", "log4j", "core", "config", "plugins", "Log4j2Plugins.dat") => keepLog4jCorePlugins
  case PathList("META-INF", xs @ _*) if xs.lastOption.exists(f => f.endsWith(".SF") || f.endsWith(".DSA") || f.endsWith(".RSA")) => MergeStrategy.discard
  case PathList("META-INF", "MANIFEST.MF") => MergeStrategy.discard
  case PathList("META-INF", "versions", _, "module-info.class") => MergeStrategy.discard
  case "module-info.class" => MergeStrategy.discard
  case "reference.conf" | "application.conf" => MergeStrategy.concat
  case _ => MergeStrategy.first
}
