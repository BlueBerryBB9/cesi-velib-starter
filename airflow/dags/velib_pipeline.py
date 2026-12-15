from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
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
) as dag:
    collect_and_publish = BashOperator(
        task_id="collect_and_publish",
        bash_command="python /opt/airflow/scripts/api_to_kafka.py",
    )

    process_and_verify = BashOperator(
        task_id="process_spark_and_verify_mongodb",
        bash_command="python /opt/airflow/scripts/submit_spark_and_verify.py",
    )

    collect_and_publish >> process_and_verify
