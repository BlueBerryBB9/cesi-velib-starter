#!/usr/bin/env python3

import os
import socket
import subprocess
import time

from pymongo import MongoClient
from pymongo.errors import PyMongoError

SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
SPARK_DRIVER_HOST = os.getenv("SPARK_DRIVER_HOST", "airflow")
SPARK_SCRIPT = "/opt/airflow/spark/velib_streaming.py"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
SPARK_PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,"
    "org.mongodb.spark:mongo-spark-connector_2.13:11.2.0"
)


def _submit_spark():
    deadline = time.monotonic() + 120
    while True:
        try:
            with socket.create_connection(("spark-master", 7077), timeout=5):
                break
        except OSError:
            if time.monotonic() >= deadline:
                raise TimeoutError("Le master Spark n'est pas joignable après 120 secondes")
            time.sleep(2)

    command = [
        "spark-submit",
        "--master",
        SPARK_MASTER_URL,
        "--deploy-mode",
        "client",
        "--conf",
        f"spark.driver.host={SPARK_DRIVER_HOST}",
        "--conf",
        "spark.driver.bindAddress=0.0.0.0",
        "--conf",
        "spark.jars.ivy=/opt/airflow/.ivy2",
        "--conf",
        "spark.sql.execution.pythonUDF.arrow.enabled=false",
        "--packages",
        SPARK_PACKAGES,
        SPARK_SCRIPT,
    ]
    subprocess.run(command, check=True)


def _verify_mongodb():
    deadline = time.monotonic() + 120
    while True:
        try:
            with MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000) as client:
                client.admin.command("ping")
                count = client["velib"]["stations"].count_documents({})
                print(f"Documents dans velib.stations: {count}")
                if count < 1:
                    raise RuntimeError(
                        "La collection velib.stations ne contient aucun document"
                    )
                return
        except PyMongoError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)


def main():
    _submit_spark()
    _verify_mongodb()


if __name__ == "__main__":
    main()
