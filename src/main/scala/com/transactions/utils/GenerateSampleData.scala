package com.transactions.utils

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import scala.util.Random

object GenerateSampleData {

  def run(spark: SparkSession, bucket: String): Unit = {
    import spark.implicits._

    println("=== Generating Sample Data ===")

    // -------------------------
    // 1) Generate Exchange Rates
    // -------------------------
    val rates = Seq(
      ("USD", 1.0),
      ("EUR", 1.10),
      ("INR", 0.012),
      ("JPY", 0.0065),
      ("GBP", 1.25),
      ("AUD", 0.67),
      ("CAD", 0.75),
      ("CNY", 0.14),
      ("SGD", 0.74),
      ("ZAR", 0.054)
    ).toDF("currency", "rateToUSD")

    rates.write
      .mode("overwrite")
      .option("header", "true")
      .csv(s"$bucket/exchange-rates/")

    println("✓ Exchange rates created.")


    // -------------------------
    // 2) Generate Transactions (50 rows)
    // -------------------------
    val currencies = rates.select("currency").as[String].collect().toSeq

    val transactions = (1 to 50).map { i =>
      val c = currencies(Random.nextInt(currencies.size))
      val amount = 10 + Random.nextInt(20000)
      (s"T$i", c, amount.toDouble)
    }.toDF("txId", "currency", "amount")

    transactions.write
      .mode("overwrite")
      .parquet(s"$bucket/transactions/")

    println("✓ Transactions created (Exercise 1 & 3).")


    // -------------------------
    // 3) Generate Sales (50 rows)
    // -------------------------
    val sales = (1 to 50).map { i =>
      val customer = "C" + (1 + Random.nextInt(10))
      val product = "P" + (1 + Random.nextInt(6))
      val quantity = 1 + Random.nextInt(5)
      val amount = quantity * (10 + Random.nextInt(200))
      (customer, product, quantity, amount.toDouble)
    }.toDF("customerId", "productId", "quantity", "amount")

    sales.write.mode("overwrite")
      .parquet(s"$bucket/sales/")

    println("✓ Sales dataset created (Exercise 2).")


    // -------------------------
    // 4) Generate Logs (100 rows)
    // -------------------------
    val levels = Seq("INFO", "WARN", "ERROR")
    val logs = (1 to 100).map { i =>
      val level = levels(Random.nextInt(levels.size))
      val message = s"Log message $i"
      val timestamp = s"2025-01-01T10:${"%02d".format(i % 60)}:00"
      (timestamp, level, message)
    }.toDF("timestamp", "level", "message")

    logs.write.mode("overwrite")
      .parquet(s"$bucket/logs/")

    println("✓ Logs dataset created (Exercise 4).")
    println("=== Sample Data Generation Complete ===")
  }
}
