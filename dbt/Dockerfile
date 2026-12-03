# dbt + the data-quality checks (quality/run_checks.py runs `dbt source freshness`). Built from the repo root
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
COPY common common
COPY load load
COPY sql sql
COPY quality quality
COPY contracts contracts

# The dbt project itself is mounted at runtime (docker-compose.yml), so edits don't need a rebuild
# and target/ (compiled SQL, docs, run results) lands in the repo's dbt/target/ folder.
WORKDIR /usr/app/dbt
ENTRYPOINT ["dbt"]
CMD ["build"]
