FROM eclipse-temurin:21-jre AS java

FROM apache/airflow:3.4.1-python3.14

COPY --from=java /opt/java/openjdk /opt/java/openjdk

ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}"

USER root

RUN mkdir -p /opt/airflow/spark-checkpoints \
    && chown airflow:root /opt/airflow/spark-checkpoints

COPY airflow/requirements.txt /requirements.txt

USER airflow

RUN pip install --no-cache-dir \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.14.txt \
    -r /requirements.txt
