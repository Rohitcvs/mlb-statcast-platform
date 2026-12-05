# Spark Structured Streaming job (pipeline/stream/velocity_monitor.py) in local mode: PySpark + a Java 21 runtime.
# Built from the repo root (docker-compose.yml: context ".") so the pipeline package can be copied in.
FROM python:3.12.16-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app

WORKDIR /app
COPY requirements.txt /tmp/requirements.txt
COPY pipeline/stream/requirements.txt /tmp/stream-requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt -r /tmp/stream-requirements.txt

# Resolve the Kafka connector and the JDBC driver now, into the image, so the job starts offline and fast.
COPY pipeline/stream/spark_deps.py /tmp/spark_deps.py
RUN cd /tmp && python -c "from pyspark.sql import SparkSession; import spark_deps as d; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', d.PACKAGES) \
.config('spark.jars.ivy', d.IVY_DIR).getOrCreate().stop()" \
    && ls "$(python -c 'import spark_deps as d; print(d.IVY_DIR)')/jars"

COPY pipeline pipeline
COPY sql sql

ENTRYPOINT ["python", "-m", "pipeline.stream.velocity_monitor"]
