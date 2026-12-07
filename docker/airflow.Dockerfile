# ==============================================================================
# Dockerfile cho Apache Airflow 3.x (Batch Orchestration, Bronze, Silver & Gold)
# Build context: thư mục gốc dự án (.)
# ==============================================================================
FROM apache/airflow:3.0.2-python3.11

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless ca-certificates gcc libc-dev libgomp1 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements/common.txt requirements/batch.txt requirements/gold.txt requirements/spark.txt /tmp/requirements/
COPY scripts/install_batch_spark_jars.py /tmp/install_batch_spark_jars.py

RUN mkdir -p /opt/airflow/app /opt/airflow/data/producer /opt/airflow/data/delta \
    && chown -R airflow:0 /opt/airflow/app /opt/airflow/data/producer /opt/airflow/data/delta

USER airflow

RUN pip install --no-cache-dir -r /tmp/requirements/batch.txt -r /tmp/requirements/spark.txt \
    && python /tmp/install_batch_spark_jars.py

USER root
RUN apt-get purge -y --auto-remove gcc libc-dev \
    && rm -rf /var/lib/apt/lists/* /tmp/requirements /tmp/install_batch_spark_jars.py
USER airflow

COPY --chown=airflow:0 common /opt/airflow/app/common
COPY --chown=airflow:0 batch /opt/airflow/app/batch
COPY --chown=airflow:0 stream /opt/airflow/app/stream
COPY --chown=airflow:0 dataset/users /opt/airflow/app/dataset/users

ENV PYTHONPATH=/opt/airflow/app \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python \
    BATCH_SPARK_BUNDLED_JARS=1
