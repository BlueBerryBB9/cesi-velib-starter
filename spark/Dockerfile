FROM ghcr.io/astral-sh/uv:0.13.15 AS uv

FROM apache/spark:4.3.0-java21-python3

USER root

COPY --from=uv /uv /uvx /usr/local/bin/

RUN UV_PYTHON_INSTALL_DIR=/opt/uv/python uv python install 3.14.11 \
    && ln -s "$(find /opt/uv/python -path '*/bin/python3.14' -print -quit)" \
        /usr/local/bin/python3.14 \
    && ln -s /usr/local/bin/python3.14 /usr/local/bin/python3

ENV PYSPARK_PYTHON=/usr/local/bin/python3.14

USER spark
