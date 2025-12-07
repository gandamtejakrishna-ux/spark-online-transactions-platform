package com.transactions

import org.apache.spark.sql.SparkSession
import com.typesafe.config.ConfigFactory
import com.transactions.config.S3Config
import com.transactions.utils.MasterDataGenerator
import com.transactions.exercise1.BroadcastCurrencyConversion
import com.transactions.exercise2.SalesCaching
import com.transactions.exercise3.HighValueCounter
import com.transactions.exercise4.LogCoalesce

object MainApp {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("spark-online-transactions-platform")
      .master("local[*]")
      .getOrCreate()

    S3Config.configureS3(spark)

    val conf = ConfigFactory.load()
    val bucket = conf.getString("paths.bucket")

    // -----------------------------
    // Generate Sample Data
    // -----------------------------
    if (args.contains("--generateData")) {
      println("Running MASTER DATA generator...")
      MasterDataGenerator.generateAll(spark, bucket)
      println("MASTER DATASET created successfully.")
      spark.stop()
      return
    }

    // -----------------------------
    // Exercise 1 — Broadcasting
    // -----------------------------
    if (args.contains("--ex1")) {
      BroadcastCurrencyConversion.run(
        spark,
        s"${bucket}transactions/",
        s"${bucket}exchange-rates/",
        s"${bucket}output/ex1/"
      )
      spark.stop()
      return
    }

    // -----------------------------
    // Exercise 2 — Caching
    // -----------------------------
    if (args.contains("--ex2")) {
      SalesCaching.run(
        spark,
        s"${bucket}sales/",
        s"${bucket}output/ex2/"
      )
      spark.stop()
      return
    }

    // -----------------------------
    // Exercise 3 — Accumulators
    // -----------------------------
    if (args.contains("--ex3")) {
      HighValueCounter.run(
        spark,
        s"${bucket}transactions/",
        threshold = 500
      )
      spark.stop()
      return
    }

    // -----------------------------
    // Exercise 4 — Coalesce
    // -----------------------------
    if (args.contains("--ex4")) {
      LogCoalesce.run(
        spark,
        s"${bucket}logs/",
        s"${bucket}output/ex4/"
      )
      spark.stop()
      return
    }

    println("No valid option passed. Use:")
    println("--generateData, --ex1, --ex2, --ex3, --ex4, --ex5-produce, --ex5-consume")
  }
}
