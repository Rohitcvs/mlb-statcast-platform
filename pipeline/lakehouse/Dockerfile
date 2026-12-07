# Phase 5 lakehouse tools: Spark 4.1 + Iceberg 1.12 (writes are PyIceberg, maintenance and SQL are Spark), PyIceberg
# and DuckDB as the other read engines. Built from the repo root (docker-compose.yml: context ".").
FROM python:3.12.16-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app

WORKDIR /app
COPY requirements.txt /tmp/requirements.txt
COPY pipeline/lakehouse/requirements.txt /tmp/lakehouse-requirements.txt
COPY pipeline/lakehouse/spark-requirements.txt /tmp/spark-requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt -r /tmp/lakehouse-requirements.txt \
        -r /tmp/spark-requirements.txt

# Resolve the Iceberg jars into the image, and install DuckDB's Iceberg/S3 extensions, so nothing downloads at run time.
COPY pipeline/lakehouse/spark_deps.py /tmp/spark_deps.py
RUN cd /tmp && python -c "from pyspark.sql import SparkSession; import spark_deps as d; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', d.PACKAGES) \
.config('spark.jars.ivy', d.IVY_DIR).getOrCreate().stop()" \
    && ls /opt/ivy/jars \
    && python -c "import duckdb; c = duckdb.connect(); [c.install_extension(e) for e in ('iceberg', 'httpfs', 'avro')]"

COPY pipeline pipeline
COPY sql sql

ENTRYPOINT ["python", "-m"]
CMD ["pipeline.lakehouse.load_iceberg", "--help"]
