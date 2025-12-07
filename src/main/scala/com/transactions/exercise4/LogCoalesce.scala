package com.transactions.exercise4

import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._

object LogCoalesce {

  def run(spark: SparkSession, logPath: String, outputPath: String): Unit = {

    val logs = spark.read.parquet(logPath)

    val filtered = logs.filter(col("level") === "ERROR")

    val coalesced = filtered.coalesce(1)

    coalesced.write.mode("overwrite").parquet(outputPath)

    println(s"[Exercise 4] Coalesced log written to: $outputPath")
  }
}
