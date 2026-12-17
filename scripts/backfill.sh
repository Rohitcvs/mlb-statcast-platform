#!/usr/bin/env bash
# Backfill statcast_daily for a range of GAME DATES, the safe way.
#
#   scripts/backfill.sh 2026-09-21 2026-09-27            # reprocess those game dates, one at a time
#   scripts/backfill.sh 2026-09-21 2026-09-27 --dry-run  # show the runs it would create
#   scripts/backfill.sh 2026-09-26 2026-09-26 --dag-run-conf '{"inject_bad_load": true}'   # demo params
#
# Why a script instead of typing `airflow backfill create`:
# - --max-active-runs 1, always. A backfill has its own run limit (default 10) and ignores the DAG's
#   max_active_runs=1; days running at once collided on the Iceberg catalog (docs/orchestration.md).
# - A clean --dag-run-conf by default. A backfill that reuses an existing run keeps that run's old conf, so a
#   day once run with a demo fault would get the fault again. Pass --dag-run-conf yourself to override it.
# - The dates are game dates, checked before anything runs: YYYY-MM-DD, start <= end, not in the future
#   (a game date's run starts the next morning), and at most 400 days.
# - --to-date is extended to the end of END's day: Airflow compares it with each run's logical date, which is
#   10:00 UTC of the game date (the start of its data interval), so a bare date would miss END itself.
# - --reprocess-behavior completed: days that already succeeded are run again (every step is idempotent).
set -euo pipefail
cd "$(dirname "$0")/.."

usage() { sed -n '2,6p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
die() { echo "backfill: $*" >&2; exit 2; }

[ $# -ge 2 ] || usage
start=$1 end=$2
shift 2

valid_date() {  # YYYY-MM-DD that round-trips through date(1)
  [[ $1 =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] && [ "$(date -u -d "$1" +%F 2>/dev/null)" = "$1" ]
}
valid_date "$start" || die "start date '$start' is not a valid YYYY-MM-DD date"
valid_date "$end" || die "end date '$end' is not a valid YYYY-MM-DD date"
start_s=$(date -u -d "$start" +%s) end_s=$(date -u -d "$end" +%s) today_s=$(date -u -d "$(date -u +%F)" +%s)
[ "$start_s" -le "$end_s" ] || die "start $start is after end $end"
[ "$end_s" -lt "$today_s" ] || die "end $end is not in the past: a game date is processed the morning after"
[ $(((end_s - start_s) / 86400)) -lt 400 ] || die "range $start..$end is longer than 400 days; split it"

conf=(--dag-run-conf '{"fail_extract_attempts": 0, "inject_bad_load": false}')
for arg in "$@"; do
  [ "$arg" = --dag-run-conf ] && conf=()  # the caller's own conf replaces the clean default
done

echo "backfill: statcast_daily, game dates $start..$end, one run at a time" >&2
exec docker compose exec -T airflow-scheduler airflow backfill create --dag-id statcast_daily \
  --from-date "${start}T00:00:00+00:00" --to-date "${end}T23:59:59+00:00" \
  --reprocess-behavior completed --max-active-runs 1 "${conf[@]}" "$@"
