import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))


@dag(
    dag_id="velib_realtime_pipeline",
    description="Orchestre les scripts de collecte, de traitement Spark et de vérification MongoDB.",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "cesi",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["velib", "kafka", "spark", "mongodb"],
)
def velib_realtime_pipeline():
    @task
    def collect_and_publish():
        from api_to_kafka import main

        main()

    @task
    def process_spark_and_verify_mongodb():
        from submit_spark_and_verify import main

        main()

    collect_task = collect_and_publish()
    verify_task = process_spark_and_verify_mongodb()
    _ = collect_task >> verify_task


dag = velib_realtime_pipeline()
