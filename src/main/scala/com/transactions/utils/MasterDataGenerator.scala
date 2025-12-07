package com.transactions.utils

import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._
import scala.util.Random

object MasterDataGenerator {

  def generateAll(spark: SparkSession, bucket: String): Unit = {

    import spark.implicits._

    println("=== Generating MASTER DATA ===")

    // ----------------------------
    // 1️⃣ Exchange Rates (small)
    // ----------------------------
    val rates = Seq(
      ("USD", 1.0),
      ("EUR", 1.10),
      ("INR", 0.012),
      ("JPY", 0.0065),
      ("GBP", 1.25),
      ("AUD", 0.67),
      ("CAD", 0.75),
      ("CNY", 0.14)
    ).toDF("currency", "rateToUSD")

    rates.write.mode("overwrite")
      .option("header", "true")
      .csv(s"$bucket/exchange-rates/")

    println("✓ Exchange rates complete (Exercise 1)")


    // ----------------------------
    // 2️⃣ Transactions dataset (large)
    //    Used in:
    //    - Exercise 1 (broadcast)
    //    - Exercise 3 (accumulator)
    // ----------------------------
    val currencies = rates.select("currency").as[String].collect().toSeq

    val transactions = (1 to 200).map { i =>
      val c = currencies(Random.nextInt(currencies.size))
      val amount = 10 + Random.nextInt(20000)
      (s"T$i", c, amount.toDouble)
    }.toDF("txId", "currency", "amount")

    transactions.write.mode("overwrite")
      .parquet(s"$bucket/transactions/")

    println("✓ Transactions complete (Exercises 1 & 3)")


    // ----------------------------
    // 3️⃣ Sales dataset (large)
    //    Used in Exercise 2 (caching)
    // ----------------------------
    val sales = (1 to 300).map { i =>
      val customer = "C" + (1 + Random.nextInt(40))
      val product = "P" + (1 + Random.nextInt(10))
      val quantity = 1 + Random.nextInt(5)
      val amount = quantity * (10 + Random.nextInt(500))
      (customer, product, quantity, amount.toDouble)
    }.toDF("customerId", "productId", "quantity", "amount")

    sales.write.mode("overwrite")
      .parquet(s"$bucket/sales/")

    println("✓ Sales complete (Exercise 2)")


    // ----------------------------
    // 4️⃣ Logs dataset (medium)
    //    Used in Exercise 4 (coalesce)
    // ----------------------------
    val levels = Seq("INFO", "WARN", "ERROR")

    val logs = (1 to 300).map { i =>
      val level = levels(Random.nextInt(levels.size))
      val message = s"Log event number $i"
      val timestamp = s"2025-01-01T10:${"%02d".format(i % 60)}:00"
      (timestamp, level, message)
    }.toDF("timestamp", "level", "message")

    logs.write.mode("overwrite")
      .parquet(s"$bucket/logs/")

    println("✓ Logs complete (Exercise 4)")

    println("=== MASTER DATASET GENERATION COMPLETE ===")
  }
}
