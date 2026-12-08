#!/usr/bin/env bash
# The LOCAL FALLBACK for the daily run. The primary path is the Airflow DAG statcast_daily (docs/orchestration.md),
# which adds scheduling, per-day data intervals, retries, backfills, alerts, run metrics and lineage. This script is
# for when Airflow isn't running: the same steps, one after another, with the same "gate always runs" rule.
#
#   extract -> transform -> wap (Iceberg Silver: audit branch, checks, publish) -> load (Gold from Iceberg main)
#   -> dbt build, then ALWAYS the data-quality gate.
#
#   scripts/run_daily.sh                                   # incremental: extract uses the watermark
#   scripts/run_daily.sh --start-date 2026-06-01 --end-date 2026-06-03    # arguments go to extract
#
# - The four work steps run in order. After the first failure the remaining work steps are SKIPPED (their input
#   would be missing or stale), like Airflow's default trigger_rule="all_success".
# - `dq all` runs at the end NO MATTER WHAT, like a final Airflow task with trigger_rule="all_done": when
#   extract fails, freshness and completeness still record that the data is now behind.
# - Exit code: 0 only if every step succeeded AND dq all found no ERROR; otherwise 1.
#   (Partition-level isolation: a day that breaks the data contract does not fail transform; it is reported by
#   dq all as pipeline.isolated_partition, so the good days still load and the run is still marked failed.)
set -uo pipefail
cd "$(dirname "$0")/.."

COMPOSE_RUN=(docker compose run --rm -T)
STEPS=(extract transform wap load "dbt build")

declare -A status
failed_step=""
log() { printf '%s run_daily: %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

for step in "${STEPS[@]}"; do
  if [ -n "$failed_step" ]; then
    status[$step]="skipped (upstream $failed_step failed)"
    log "skip $step: upstream step $failed_step failed"
    continue
  fi
  args=()
  [ "$step" = extract ] && args=("$@")
  log "start $step"
  # shellcheck disable=SC2086  # "dbt build" is service + command on purpose
  if "${COMPOSE_RUN[@]}" $step "${args[@]}"; then
    status[$step]="ok"
  else
    rc=$?
    status[$step]="FAILED (exit $rc)"
    failed_step="$step"
    log "$step failed with exit code $rc"
  fi
done

log "start dq all (always runs)"
if "${COMPOSE_RUN[@]}" dq all; then
  status[dq]="ok"
else
  status[dq]="FAILED (exit $?: an ERROR was recorded, see dq.latest)"
fi

log "summary:"
for step in "${STEPS[@]}" dq; do
  printf '  %-10s %s\n' "$step" "${status[$step]}"
done

if [ -n "$failed_step" ] || [ "${status[dq]}" != "ok" ]; then
  log "run FAILED"
  exit 1
fi
log "run succeeded"
