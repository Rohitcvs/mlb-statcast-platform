FROM python:3.12.16-slim

ENV PYTHONUNBUFFERED=1 \
    DBT_PROFILES_DIR=/usr/app/dbt

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# The project itself is mounted at runtime (docker-compose.yml), so edits don't need a rebuild
# and target/ (compiled SQL, docs, run results) lands in the repo's dbt/target/ folder.
WORKDIR /usr/app/dbt
ENTRYPOINT ["dbt"]
CMD ["build"]
