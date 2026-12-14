#!/usr/bin/env python3

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "velib-stations")

velib_schema = StructType(
    [
        StructField("station_id", LongType(), True),
        StructField("stationCode", StringType(), True),
        StructField("name", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True),
        StructField("capacity", IntegerType(), True),
        StructField("num_bikes_available", IntegerType(), True),
        StructField("num_docks_available", IntegerType(), True),
        StructField("mechanical_bikes_available", IntegerType(), True),
        StructField("ebike_bikes_available", IntegerType(), True),
        StructField("is_installed", IntegerType(), True),
        StructField("is_renting", IntegerType(), True),
        StructField("is_returning", IntegerType(), True),
        StructField("last_reported", IntegerType(), True),
        StructField("collected_at", StringType(), True),
    ]
)


def main():
    spark = (
        SparkSession.builder
        .appName("VelibKafkaConsumer")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6",
        )
        .getOrCreate()
    )

    kafka_messages = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    stations = (
        kafka_messages
        .select(
            col("key").cast("string").alias("kafka_key"),
            from_json(col("value").cast("string"), velib_schema).alias("station"),
        )
        .select("kafka_key", "station.*")
    )

    query = (
        stations.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
