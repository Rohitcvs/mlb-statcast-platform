#!/usr/bin/env bash
# Data-quality failure demos, run for real on COPIES: demo-bronze / demo-silver buckets and a statcast_demo
# database. Real Bronze, Silver and Gold are never written. Everything demo-only is deleted at the end.
#
#   bash scripts/demos/dq_failure_demos.sh            # KEEP_DEMO=1 to keep the demo database and buckets afterwards
#
# 1-3. One pipeline run (transform -> load -> dq all) over three broken copies of real days:
#      a required column renamed (isolated: skipped, nothing loaded), a new column (WARN, loads), and 70% of a
#      day's rows removed (volume WARNs, completeness ERRORs). The good days load; the final gate exits 1.
# 4.   Freshness: today (offseason) -> skipped; simulated in-season dates with an old watermark -> stale ERROR
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1   # Git Bash on Windows: don't rewrite container paths such as /tmp/...
HERE="$(pwd -W 2>/dev/null || pwd)"

DEMO_ENV=(-e BRONZE_BUCKET=demo-bronze -e SILVER_BUCKET=demo-silver -e POSTGRES_DB=statcast_demo)
psql_demo() { docker compose exec -T postgres psql -U statcast -d statcast_demo "$@"; }
section() { printf '\n========== %s ==========\n' "$1"; }

section "Setup: fresh statcast_demo database and demo buckets"
docker compose exec -T postgres psql -U statcast -d statcast -q -c "DROP DATABASE IF EXISTS statcast_demo" \
  -c "CREATE DATABASE statcast_demo"
docker compose run --rm -T --entrypoint python -v "$HERE/scripts:/app/scripts" extract scripts/demos/prepare_dq_demos.py

section "Demos 1-3: one pipeline run, transform && load && dq all, over 2026-06-10..12"
docker compose run --rm -T "${DEMO_ENV[@]}" transform \
  && docker compose run --rm -T "${DEMO_ENV[@]}" load \
  && docker compose run --rm -T "${DEMO_ENV[@]}" dq all --start-date 2026-06-10 --end-date 2026-06-12
pipeline_exit=$?
echo "PIPELINE EXIT CODE: $pipeline_exit (transform and load exited 0; dq all, the final gate, decides)"
echo "Transform manifest and the isolation record:"
docker compose run --rm -T --entrypoint python "${DEMO_ENV[@]}" extract -c "
from pipeline.common import storage
c = storage.s3_client()
print(storage.get_json(c, 'demo-silver', '_state/last_transform_run.json'))
print(storage.get_json(c, 'demo-silver', '_quarantine/game_date=2026-06-10/contract_violation.json')['reason'])"
psql_demo -c "SELECT game_date, count(*) AS pitches, count(DISTINCT game_pk) AS games
              FROM gold.fact_pitch GROUP BY 1 ORDER BY 1"

# Rewind the load timestamps in the COPY database, as if nothing had been loaded since July 1.
psql_demo -q -c "UPDATE gold.fact_pitch SET loaded_at = '2026-07-01 12:00+00'" \
  -c "UPDATE gold.dim_game SET updated_at = '2026-07-01 12:00+00'"

section "Demo 4a: freshness today (offseason)"
docker compose run --rm -T "${DEMO_ENV[@]}" dq freshness
echo "dq exit code: $?"

section "Demo 4b: simulated 2026-07-15 (All-Star break), watermark 2026-07-01"
docker compose run --rm -T "${DEMO_ENV[@]}" -e DBT_TARGET_PATH=/tmp/dbt-demo-target dq freshness --as-of 2026-07-15
echo "dq exit code: $?"

section "Demo 4c: simulated 2026-07-25 (games yesterday), watermark 2026-07-01, loads rewound to 2026-07-01"
docker compose run --rm -T "${DEMO_ENV[@]}" -e DBT_TARGET_PATH=/tmp/dbt-demo-target dq freshness --as-of 2026-07-25
echo "dq exit code: $?"

section "Rows the demos wrote to dq.check_results (every warn/fail/skip, plus the drift checks)"
psql_demo -c "SELECT run_at::time(0) AS run_at, layer, check_name, subject, status, left(observed, 110) AS observed
              FROM dq.check_results
              WHERE status <> 'pass' OR check_name LIKE 'schema_drift.%'
              ORDER BY run_at, check_name, subject"
psql_demo -c "SELECT status, count(*) FROM dq.check_results GROUP BY 1 ORDER BY 1"

if [ "${KEEP_DEMO:-0}" != "1" ]; then
  section "Cleanup: drop statcast_demo, delete the demo buckets"
  docker compose exec -T postgres psql -U statcast -d statcast -q -c "DROP DATABASE statcast_demo"
  docker compose run --rm -T --entrypoint python extract -c "
from pipeline.common import storage
c = storage.s3_client()
for bucket in ('demo-bronze', 'demo-silver'):
    keys = [o['Key'] for page in c.get_paginator('list_objects_v2').paginate(Bucket=bucket) for o in page.get('Contents', [])]
    for key in keys:
        c.delete_object(Bucket=bucket, Key=key)
    c.delete_bucket(Bucket=bucket)
    print(f'deleted {bucket} ({len(keys)} objects)')"
fi
exit "$pipeline_exit"
