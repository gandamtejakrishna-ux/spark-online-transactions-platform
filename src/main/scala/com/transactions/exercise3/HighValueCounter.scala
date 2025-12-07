package com.transactions.exercise3

import org.apache.spark.sql.SparkSession

object HighValueCounter {

  def run(spark: SparkSession, txPath: String, threshold: Double): Unit = {

    val acc = spark.sparkContext.longAccumulator("HighValueTx")
    val df = spark.read.parquet(txPath)

    df.foreach { row =>
      val amt = row.getDouble(row.fieldIndex("amount"))
      if (amt > threshold) acc.add(1)
    }

    println(s"[Exercise 3] Total transactions > $threshold = ${acc.value}")
  }
}
