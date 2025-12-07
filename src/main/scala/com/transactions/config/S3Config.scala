package com.transactions.config

import com.typesafe.config.ConfigFactory
import org.apache.spark.sql.SparkSession

object S3Config {

  def configureS3(spark: SparkSession): Unit = {
    val conf = ConfigFactory.load().getConfig("aws_s3")

    val endpoint = conf.getString("endpoint")
    val useInstanceProfile = conf.getBoolean("use_instance_profile")
    val pathStyle = conf.getBoolean("path_style_access")

    val hConf = spark.sparkContext.hadoopConfiguration

    hConf.set("fs.s3a.endpoint", endpoint)
    hConf.set("fs.s3a.path.style.access", pathStyle.toString)
    hConf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

    if (useInstanceProfile) {
      hConf.set(
        "fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.InstanceProfileCredentialsProvider"
      )
    } else {
      val accessKey = conf.getString("access_key")
      val secretKey = conf.getString("secret_key")

      hConf.set("fs.s3a.access.key", accessKey)
      hConf.set("fs.s3a.secret.key", secretKey)

      hConf.set(
        "fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
      )
    }
  }
}
