package com.linkedin.recommender.analytics

import com.linkedin.recommender.mongo.MongoStorage
import com.linkedin.recommender.kafkaConsumer.RawJobStream

import scala.concurrent.Await
import scala.concurrent.duration._

object JobAnalytics {

  def main(args: Array[String]): Unit = {

    // Create Spark Session
    val spark = RawJobStream.createSpark("Job Market Analytics")

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    try {

      // Connect to MongoDB
      Await.result(MongoStorage.ping(), 30.seconds)

      println("MongoDB connection successful.")

      // Read processed jobs from MongoDB
      val documents = Await.result(
        MongoStorage.jobs.find().toFuture(),
        120.seconds
      )

      println(s"Loaded ${documents.size} jobs.")

      // Convert MongoDB documents to DataFrame
      val jobsDF = documents.map { doc =>

        (
          doc.get("id").map(_.asString().getValue).getOrElse(""),
          doc.get("title").map(_.asString().getValue).getOrElse(""),
          doc.get("company").map(_.asString().getValue).getOrElse(""),
          doc.get("location").map(_.asString().getValue).getOrElse(""),
          doc.get("skills").map(_.asString().getValue).getOrElse(""),
          doc.get("job_type").map(_.asString().getValue).getOrElse(""),
          doc.get("job_level").map(_.asString().getValue).getOrElse(""),
          doc.get("work_from_home_type")
            .map(_.asString().getValue).getOrElse(""),
          doc.get("is_remote")
            .filter(_.isBoolean)
            .map(_.asBoolean().getValue)
        )

      }.toDF(
        "id",
        "title",
        "company",
        "location",
        "skills",
        "job_type",
        "job_level",
        "work_from_home_type",
        "is_remote"
      )

      // Register temporary SQL table
      jobsDF.createOrReplaceTempView("jobs")

      // 1. Market Overview
      println("\n===== MARKET OVERVIEW =====")

      spark.sql("""
        SELECT
          COUNT(*) AS total_jobs,
          COUNT(DISTINCT NULLIF(
            LOWER(TRIM(company)), ''
          )) AS total_companies
        FROM jobs
      """).show(false)


      // 2. Most Demanded Job Titles
      println("\n===== TOP JOB TITLES =====")

      spark.sql("""
        SELECT
          LOWER(TRIM(title)) AS job_title,
          COUNT(*) AS job_count
        FROM jobs
        WHERE TRIM(title) != ''
        GROUP BY LOWER(TRIM(title))
        ORDER BY job_count DESC
        LIMIT 10
      """).show(false)


      // 3. Top Hiring Companies
      println("\n===== TOP HIRING COMPANIES =====")

      spark.sql("""
        SELECT
          LOWER(TRIM(company)) AS company_name,
          COUNT(*) AS job_count
        FROM jobs
        WHERE TRIM(company) != ''
        GROUP BY LOWER(TRIM(company))
        ORDER BY job_count DESC
        LIMIT 10
      """).show(false)


      // 4. Most Demanded Skills
      println("\n===== MOST DEMANDED SKILLS =====")

      spark.sql("""
        WITH extracted_skills AS (
          SELECT
            id,
            EXPLODE(SPLIT(skills, ',')) AS skill
          FROM jobs
          WHERE TRIM(skills) != ''
        )
        SELECT
          LOWER(TRIM(skill)) AS skill_name,
          COUNT(DISTINCT id) AS job_count
        FROM extracted_skills
        WHERE TRIM(skill) != ''
        GROUP BY LOWER(TRIM(skill))
        ORDER BY job_count DESC
        LIMIT 10
      """).show(false)


      // 5. Job Type Distribution
      println("\n===== JOB TYPE DISTRIBUTION =====")

      spark.sql("""
        WITH extracted_types AS (
          SELECT
            id,
            EXPLODE(
              SPLIT(
                COALESCE(
                  NULLIF(TRIM(job_type), ''),
                  'Not specified'
                ), ','
              )
            ) AS employment_type
          FROM jobs
        )
        SELECT
          LOWER(TRIM(employment_type)) AS job_type,
          COUNT(DISTINCT id) AS job_count
        FROM extracted_types
        WHERE TRIM(employment_type) != ''
        GROUP BY LOWER(TRIM(employment_type))
        ORDER BY job_count DESC
      """).show(false)


      // 6. Experience Level Analysis
      println("\n===== EXPERIENCE LEVELS =====")

      spark.sql("""
        SELECT
          COALESCE(
            NULLIF(LOWER(TRIM(job_level)), ''),
            'not specified'
          ) AS experience_level,
          COUNT(*) AS job_count
        FROM jobs
        GROUP BY COALESCE(
          NULLIF(LOWER(TRIM(job_level)), ''),
          'not specified'
        )
        ORDER BY job_count DESC
      """).show(false)


      // 7. Work Arrangement Analysis
      println("\n===== WORK ARRANGEMENT =====")

      spark.sql("""
        WITH arrangements AS (
          SELECT
            CASE
              WHEN LOWER(work_from_home_type)
                LIKE '%hybrid%' THEN 'Hybrid'
              WHEN LOWER(work_from_home_type)
                LIKE '%remote%' THEN 'Remote'
              WHEN LOWER(work_from_home_type)
                LIKE '%on-site%'
                OR LOWER(work_from_home_type)
                LIKE '%onsite%' THEN 'On-site'
              WHEN is_remote = true THEN 'Remote'
              WHEN is_remote = false THEN 'On-site'
              ELSE 'Not specified'
            END AS work_arrangement
          FROM jobs
        )
        SELECT
          work_arrangement,
          COUNT(*) AS job_count
        FROM arrangements
        GROUP BY work_arrangement
        ORDER BY job_count DESC
      """).show(false)

      println("\nJob Market Analytics completed successfully.")

    } finally {
      try {
        spark.stop()
      } finally {
        MongoStorage.close()
      }
    }
  }
}