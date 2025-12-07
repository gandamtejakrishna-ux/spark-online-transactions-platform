package com.transactions.exercise2

import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._

object SalesCaching {

  def run(spark: SparkSession, salesPath: String, outputPath: String): Unit = {

    val df = spark.read.parquet(salesPath).cache()

    val spent = df.groupBy("customerId")
      .agg(sum("amount").as("total_spent"))

    spent.write.mode("overwrite").parquet(outputPath + "spent/")

    val qty = df.groupBy("productId")
      .agg(sum("quantity").as("total_qty"))

    qty.write.mode("overwrite").parquet(outputPath + "qty/")

    println(s"[Exercise 2] Outputs written to: $outputPath")
  }
}
