import os

from pymongo import MongoClient
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "velib-stations")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DATABASE = "velib"
STATION_CHECKPOINT = os.path.join(
    os.getenv("SPARK_CHECKPOINT_LOCATION", "/opt/airflow/spark-checkpoints"),
    "velib-stations",
)

STATION_SCHEMA = StructType(
    [
        StructField("station_id", StringType(), True),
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
        StructField("last_reported", LongType(), True),
        StructField("collected_at", StringType(), True),
    ]
)

STATE_SCHEMA = StructType(
    [
        StructField("station_id", StringType(), True),
        StructField("state_hash", StringType(), True),
    ]
)

BUSINESS_FIELDS = [
    "station_id",
    "stationCode",
    "name",
    "lat",
    "lon",
    "capacity",
    "num_bikes_available",
    "num_docks_available",
    "mechanical_bikes_available",
    "ebike_bikes_available",
    "is_installed",
    "is_renting",
    "is_returning",
    "last_reported",
]


def _read_kafka(spark):
    kafka_messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    return (
        kafka_messages.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("partition").alias("source_partition"),
            F.col("offset").alias("source_offset"),
            F.from_json(F.col("value").cast("string"), STATION_SCHEMA).alias("station"),
        )
        .select(
            "kafka_key",
            "kafka_timestamp",
            "source_partition",
            "source_offset",
            "station.*",
        )
        .withColumn("event_time", F.to_timestamp("collected_at"))
    )


def _read_previous_state(spark):
    return (
        spark.read.schema(STATE_SCHEMA)
        .format("mongodb")
        .option("connection.uri", MONGO_URI)
        .option("database", MONGO_DATABASE)
        .option("collection", "station_state")
        .load()
        .select(
            F.col("station_id").alias("_state_station_id"),
            F.col("state_hash").alias("_persisted_state_hash"),
        )
    )


def _write_mongodb(dataframe, collection, id_fields, operation="replace"):
    (
        dataframe.write.format("mongodb")
        .mode("append")
        .option("connection.uri", MONGO_URI)
        .option("database", MONGO_DATABASE)
        .option("collection", collection)
        .option("operationType", operation)
        .option("idFieldList", id_fields)
        .option("upsertDocument", "true")
        .save()
    )


def _ensure_mongodb_collections():
    with MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000) as client:
        client.admin.command("ping")
        database = client[MONGO_DATABASE]
        for collection_name in ("stations", "station_history", "station_state"):
            if collection_name not in database.list_collection_names():
                database.create_collection(collection_name)
        database.stations.create_index("station_id", unique=True)
        database.station_state.create_index("station_id", unique=True)
        database.station_history.create_index("message_id", unique=True)


def _mark_station_changes(batch_df: DataFrame, previous_state: DataFrame):
    station_window = Window.partitionBy("station_id").orderBy(
        F.col("event_time").asc(),
        F.col("source_partition").asc(),
        F.col("source_offset").asc(),
    )
    state_json = F.to_json(
        F.struct(*[F.col(field) for field in BUSINESS_FIELDS]),
        {"ignoreNullFields": "false"},
    )
    with_hash = batch_df.withColumn("state_hash", F.sha2(state_json, 256)).withColumn(
        "_previous_hash_in_batch",
        F.lag("state_hash").over(station_window),
    )

    incoming = with_hash.alias("incoming")
    stored = previous_state.alias("stored")
    joined = incoming.join(
        stored,
        F.col("incoming.station_id") == F.col("stored._state_station_id"),
        "left",
    )
    previous_hash = F.coalesce(
        F.col("incoming._previous_hash_in_batch"),
        F.col("stored._persisted_state_hash"),
    )
    return (
        joined.filter(~F.col("incoming.state_hash").eqNullSafe(previous_hash))
        .select("incoming.*")
    )


def _process_station_batch(batch_df: DataFrame, batch_id: int, spark: SparkSession):
    if batch_df.limit(1).count() == 0:
        print(f"Micro-lot {batch_id} vide.")
        return

    invalid_count = batch_df.filter(
        F.col("station_id").isNull() | F.col("event_time").isNull()
    ).count()
    if invalid_count:
        raise ValueError(
            f"Micro-lot {batch_id}: {invalid_count} message(s) JSON ou horodatage invalide(s)"
        )

    changes = _mark_station_changes(batch_df, _read_previous_state(spark)).persist()

    changed_count = changes.count()
    if changed_count == 0:
        changes.unpersist()
        print(f"Micro-lot {batch_id}: aucun changement d'état.")
        return

    message_id = F.sha2(
        F.concat_ws(
            ":",
            F.col("source_partition").cast("string"),
            F.col("source_offset").cast("string"),
        ),
        256,
    )
    changed_documents = (
        changes.select(
            *BUSINESS_FIELDS,
            "collected_at",
            "event_time",
            "kafka_timestamp",
            "source_partition",
            "source_offset",
            "state_hash",
        )
        .withColumn("message_id", message_id)
    )
    _write_mongodb(
        changed_documents.drop("state_hash"),
        "station_history",
        "message_id",
    )

    latest_window = Window.partitionBy("station_id").orderBy(
        F.col("event_time").desc(),
        F.col("source_partition").desc(),
        F.col("source_offset").desc(),
    )
    latest_changes = (
        changed_documents.withColumn("_latest_rank", F.row_number().over(latest_window))
        .filter(F.col("_latest_rank") == 1)
        .drop("_latest_rank")
    )
    _write_mongodb(
        latest_changes.select(*BUSINESS_FIELDS, "collected_at", "event_time"),
        "stations",
        "station_id",
    )
    _write_mongodb(
        latest_changes.select(
            "station_id",
            "state_hash",
            "collected_at",
            "last_reported",
        ),
        "station_state",
        "station_id",
    )
    changes.unpersist()

    print(
        f"Micro-lot {batch_id}: {changed_count} changement(s) enregistrés "
        "dans MongoDB."
    )


def main():
    _ensure_mongodb_collections()
    spark = (
        SparkSession.builder.appName("Velib-Kafka-MongoDB")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    stations = _read_kafka(spark)
    query = (
        stations.writeStream.foreachBatch(
            lambda batch_df, batch_id: _process_station_batch(batch_df, batch_id, spark)
        )
        .outputMode("append")
        .option("checkpointLocation", STATION_CHECKPOINT)
        .trigger(availableNow=True)
        .start()
    )

    try:
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
