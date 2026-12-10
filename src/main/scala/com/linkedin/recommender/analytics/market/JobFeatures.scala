package com.linkedin.recommender.analytics.market

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.json.JSONObject

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.regex.Pattern
import scala.collection.JavaConverters._

/** Derived columns for the market charts: skills, employment type, experience, work arrangement, salary. */
object JobFeatures {
  /** Skill name -> words that indicate it, e.g. "Apache Spark" -> ["spark", "pyspark"]. */
  def loadCatalog(): Map[String, Seq[String]] = {
    val json = new JSONObject(new String(Files.readAllBytes(Paths.get("resources/skill_catalog.json")), UTF_8))
    json.keySet().asScala.map(key => key -> json.getJSONArray(key).toList.asScala.map(_.toString).toSeq).toMap
  }

  private def matches(pattern: String, text: String): Boolean =
    Pattern.compile(pattern, Pattern.CASE_INSENSITIVE).matcher(text).find()

  def prepare(raw: DataFrame, catalog: Map[String, Seq[String]]): DataFrame = {
    val aliases = catalog.toSeq.flatMap { case (name, values) => (name +: values).map(_.toLowerCase -> name) }.toMap

    // Use the source skills field if present; otherwise look for catalog words in the title and description.
    val skills = udf { (declared: String, title: String, description: String) =>
      val listed = Option(declared).getOrElse("").split("[,;|]").map(_.trim).filter(_.nonEmpty).toSeq
      if (listed.nonEmpty) listed.map(value => aliases.getOrElse(value.toLowerCase, value)).distinct.sorted
      else {
        val text = (Option(title).getOrElse("") + " " + Option(description).getOrElse("")).replaceAll("<[^>]*>", " ")
        catalog.toSeq.collect {
          case (name, words) if words.exists(w => matches("(?<![A-Za-z0-9])" + Pattern.quote(w) + "(?![A-Za-z0-9])", text)) => name
        }.sorted
      }
    }

    val employmentTypes = udf { value: String =>
      val names = Map("fulltime" -> "Full-time", "parttime" -> "Part-time", "contract" -> "Contract",
        "internship" -> "Internship", "intern" -> "Internship", "temporary" -> "Temporary", "perdiem" -> "Per diem")
      val values = Option(value).getOrElse("").split("[,;|]").map(_.trim).filter(_.nonEmpty)
      if (values.isEmpty) Seq("Not specified")
      else values.map(v => names.getOrElse(v.toLowerCase.replaceAll("[\\s_-]", ""), v)).distinct.toSeq
    }

    // First matching rule wins, checked against the seniority level and the title.
    val experience = udf { (level: String, title: String) =>
      val text = Option(level).getOrElse("") + " " + Option(title).getOrElse("")
      Seq(
        "\\b(intern(?:ship)?|student|trainee)\\b" -> "Student / No professional experience",
        "\\b(senior|sr\\.?|staff|principal|lead|director|manager|iii|iv)\\b" -> "Senior",
        "\\b(mid[\\s-]?level|intermediate|ii)\\b" -> "Mid-level",
        "\\b(entry[\\s-]?level|junior|jr\\.?|early career|associate|graduate)\\b" -> "Entry level"
      ).collectFirst { case (pattern, label) if matches(pattern, text) => label }.getOrElse("Not specified")
    }

    val arrangement = lower(concat_ws(" ", col("work_from_home_type"), col("title"), col("location")))
    val interval = lower(trim(col("interval")))
    val validAmount = (field: String) => when(!isnan(col(field)) && col(field) >= 0, col(field))

    raw
      .withColumn("skills_array", skills(col("skills"), col("title"), col("description")))
      .withColumn("types_array", employmentTypes(col("job_type")))
      .withColumn("experience_level", experience(col("job_level"), col("title")))
      .withColumn("work_arrangement", when(arrangement.rlike("\\bhybrid\\b"), "Hybrid")
        .when(arrangement.rlike("\\bremote\\b") || col("is_remote") === true, "Remote")
        .when(arrangement.rlike("\\bon[\\s-]?site\\b") || col("is_remote") === false, "On-site")
        .otherwise("Not specified"))
      .withColumn("posted_at", to_timestamp(col("date_posted")))
      .withColumn("currency", when(length(trim(col("currency"))) > 0, upper(trim(col("currency")))).otherwise("Not specified"))
      .withColumn("pay_period", when(interval.isin("year", "yearly", "annual", "annually"), "year")
        .when(interval.isin("hour", "hourly"), "hour")
        .when(interval.isin("month", "monthly"), "month")
        .when(length(interval) > 0, interval)
        .otherwise("Not specified"))
      .withColumn("min_amount", validAmount("min_amount"))
      .withColumn("max_amount", validAmount("max_amount"))
  }
}
