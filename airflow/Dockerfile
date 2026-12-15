FROM apache/airflow:2.10.5-python3.11

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/airflow/spark-checkpoints \
    && chown airflow:root /opt/airflow/spark-checkpoints

COPY airflow/requirements.txt /requirements.txt

USER airflow

RUN pip install --no-cache-dir -r /requirements.txt
