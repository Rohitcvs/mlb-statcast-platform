# dbt + the data-quality checks (pipeline/quality/run_checks.py runs `dbt source freshness`). Built from the repo root
# (docker-compose.yml: context ".") so the shared Python packages can be copied in.
FROM python:3.12.16-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DBT_PROFILES_DIR=/usr/app/dbt \
    PYTHONPATH=/app

COPY requirements.txt /tmp/requirements.txt
COPY dbt/requirements.txt /tmp/dbt-requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt -r /tmp/dbt-requirements.txt

WORKDIR /app
COPY pipeline pipeline
COPY sql sql

# The dbt project is baked in, so the image runs on its own (Airflow's DockerOperator starts it without
# mounts). docker-compose.yml still mounts ./dbt over it, so local edits don't need a rebuild and target/
# (compiled SQL, docs, run results) lands in the repo's dbt/target/ folder.
WORKDIR /usr/app/dbt
COPY dbt/dbt_project.yml dbt/profiles.yml ./
COPY dbt/macros macros
COPY dbt/models models
COPY dbt/tests tests
ENTRYPOINT ["dbt"]
CMD ["build"]
