package com.transactions.exercise1

import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._

object BroadcastCurrencyConversion {

  def run(spark: SparkSession, txPath: String, ratePath: String, outputPath: String): Unit = {

    val transactions = spark.read.parquet(txPath)
    val ratesDF = spark.read.option("header", "true").csv(ratePath)

    val ratesMap = ratesDF.collect().map(r => r.getString(0) -> r.getString(1).toDouble).toMap
    val broadcastRates = spark.sparkContext.broadcast(ratesMap)

    import spark.implicits._

    val converted = transactions.map { row =>
      val currency = row.getString(1)
      val amount = row.getDouble(2)
      val usd = amount * broadcastRates.value(currency)
      (currency, amount, usd)
    }.toDF("currency", "amount_original", "amount_usd")

    converted.groupBy("currency").count()
      .write.mode("overwrite").parquet(outputPath)

    println(s"[Exercise 1] Result written to: $outputPath")
  }
}
