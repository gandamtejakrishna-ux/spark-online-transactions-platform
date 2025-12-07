ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / scalaVersion := "2.12.13"

// Spark Version (use 3.5.1 — latest stable with spark-protobuf support)
lazy val sparkVersion = "3.2.1"

lazy val root = (project in file("."))
  .settings(
    name := "spark-online-transactions-platform",

    libraryDependencies ++= Seq(

      // -------------------------------
      // Core Spark Dependencies
      // -------------------------------
      "org.apache.spark" %% "spark-core" % sparkVersion,
      "org.apache.spark" %% "spark-sql" % sparkVersion,
      "org.apache.spark" %% "spark-yarn" % sparkVersion,
      "org.apache.spark" %%"spark-protobuf"% "3.5.1",
      // Include SparkSQL Protobuf suppor
      // Spark Kafka Integration
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.1",
      "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.15.2",
      "com.thesamet.scalapb" %% "scalapb-runtime" % "0.11.6",
      "com.typesafe" % "config" % "1.4.3",

// -------------------------------
      // ScalaPB Runtime (if using ScalaPB-generated classes)
      // -------------------------------
      "com.thesamet.scalapb" %% "scalapb-runtime" % "0.11.6",

      // -------------------------------
      // JSON / Jackson
      // -------------------------------
      "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.15.2",

      // -------------------------------
      // Storage Connectors
      // -------------------------------
      // If using AWS S3
      "org.apache.hadoop" % "hadoop-aws" % "3.3.4",

      // If using GCS (from your first file)
      "com.google.cloud.bigdataoss" % "gcs-connector" % "hadoop3-2.2.5",

      // If MySQL needed for metadata or lookup tables
      "mysql" % "mysql-connector-java" % "8.0.19"
    ),
  )
