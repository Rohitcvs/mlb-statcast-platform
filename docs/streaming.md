# Streaming: live pitches through Kafka and Spark

Phase 4 replays finished games from MLB's live feed into Kafka as if they were live. A Spark Structured
Streaming job keeps per-pitcher velocity windows and raises a `velocity_drop` alert when a pitcher's velocity
falls well below his season average. Back to the [README](../README.md).

```mermaid
flowchart LR
    API[MLB live feed<br/>GUMBO JSON] --> C[(Bronze<br/>live_feed/game_pk=…)]
    C --> R[replay_games<br/>event-time order · speed ×60]
    R -->|key = game_pk| K[[Kafka topic pitches<br/>6 partitions]]
    R -->|invalid in feed| D[[pitches_dlq]]
    K --> S[Spark velocity_monitor<br/>watermark 5 min · 10-min windows / 2 min]
    M[(marts.mart_pitch_arsenal<br/>season baselines)] -->|stream-static join| S
    S -->|upsert| W[(stream.pitcher_velocity_windows<br/>stream.velocity_alerts)]
    S -->|upsert| P[(stream.pitcher_game_pitches<br/>per baseball day)]
    S -->|unparseable| D
```

## The pieces

| | |
|---|---|
| Live feed → events | [`pipeline/stream/events.py`](../pipeline/stream/events.py): one event per `isPitch` play event. Checked against Gold on game 822727: same 335 pitch keys, pitcher, pitch type and spin identical, speed identical on 334 (one differs by 0.1 mph). |
| Feed cache | A finished game's feed is downloaded once to `s3://bronze/live_feed/game_pk=…/feed.json` (politely: at most one request every 2.5 s). Replays read Bronze. |
| Replayer | [`replay_games.py`](../pipeline/stream/replay_games.py): merges several games into one event-time timeline. Idempotent producer (`acks=all`); key = `game_pk`, so a game's pitches stay ordered in one partition. |
| Kafka 4.3.2 | KRaft mode (no ZooKeeper), one broker, topics created explicitly. Kafka UI (kafbat) on http://localhost:8081 shows topics, messages and consumer lag. |
| Spark 4.2.1 | [`velocity_monitor.py`](../pipeline/stream/velocity_monitor.py), local mode (`local[2]`, 1 GB driver heap, RocksDB state store). Three queries, each with its own checkpoint: `velocity_windows`, `pitcher_day_counts` and `dead_letters`. A progress line per micro-batch logs input rows, state rows, rows dropped as late, and the watermark. |
| Rules | [`rules.py`](../pipeline/stream/rules.py): windows are 10 minutes long and start every 2 minutes; the watermark is 5 minutes. An alert needs ≥ 5 measured pitches averaging ≥ 2.0 mph below the pitcher's 2026 average for that pitch type. The tests use these functions to predict exactly what Spark should do. |
| Sink | `sql/006` and `sql/008`. `foreachBatch` upserts on natural keys, so re-running a micro-batch writes the same rows. |

**Exactly-once, in short:** Kafka keeps every message at an offset. Spark records the offsets of a micro-batch in
its checkpoint (`offsets/N`) before running it, and marks it committed (`commits/N`) once the sink has
finished. The aggregation state is versioned in the same checkpoint. After a crash, a batch with `offsets/N`
but no `commits/N` is re-run with the same offsets and the state of batch N−1, so it produces the same rows. The
upserts make writing them a second time harmless. The dead-letter sink is a plain Kafka write, so it is
at-least-once.

### The same pitch sent twice: deduplication

Exactly-once covers each Kafka *message*. A pitch sent twice (a second replay, or two replayers running at once)
is two messages, and both would be counted. So both aggregations first keep only the first copy of each pitch
key `(game_pk, at_bat_index, pitch_number)`, using `dropDuplicatesWithinWatermark`.

- **Bounded state.** A key is held until the watermark passes the first copy's event time plus 5 minutes, so the
  dedupe state is only a few minutes of pitches.
- **Copies that arrive later** than that are older than the watermark, so the aggregations drop them as late:
  nothing is counted twice either way.
- **Why not plain `dropDuplicates`.** Without a watermark it keeps every key forever, the unbounded state the
  day window avoided. With the event time added to the key, it would miss copies whose event time differs.
- **Why not dedupe in the sink.** The aggregation would already have counted the copy; the sink only writes totals.

Adding a stateful step changes the query plan, and Spark can't resume a changed stateful query from its old
checkpoint. The checkpoint folders are therefore versioned (`velocity_windows-v2`, `pitcher_day_counts-v2`;
`PLAN_VERSION` in the job), and a plan change starts a fresh folder instead of failing on the old one.

### Bounded state for the per-game pitch count

The first version counted pitches per game and pitcher with no watermark. That state was never dropped and
grew with every game for as long as the job ran. A watermark alone wouldn't help: Spark only drops aggregation
state when the grouping includes event time (a window), because otherwise no group can ever be known to be
complete.

So the count is grouped by **baseball day**, game and pitcher. The day is a 1-day event-time window starting
at 10:00 UTC (6 a.m. Eastern), and it shares the windows query's 5-minute watermark. Once the watermark passes
10:00 UTC, the previous day's state is dropped. The state then holds at most about one day of pitcher-games.

- **Why a day window, not per-game state with a timeout.** A timeout needs `transformWithState` and
  hand-written state handling. The built-in window gives the same bound and keeps the query declarative.
- **Why 10:00 UTC.** It was checked against the 2025–2026 schedules in Bronze. Every game played on its own date
  starts between 10:00 UTC and 02:15 UTC the next morning, so each game falls entirely inside one window,
  including night games past midnight UTC.
- **Suspended games.** 34 games in 2025 and 29 in 2026 started on one date and finished on another, or were
  moved. They get one row per day; the day is part of the table's key, so the second day doesn't overwrite
  the first. The reconciliation sums the days.
- **The cost.** A pitch arriving after its day has closed (more than 5 minutes past 10:00 UTC the next morning)
  is dropped from the count. That is the same rule the velocity windows follow.

The schema change is `sql/008_stream_day_counts.sql`.

### Scaling: more partitions and executors, not a bigger container

The job runs in local mode in a 2 GB container. In the runs below it peaked at 1.61, 1.72 and 1.86 GB; the dedupe
state accounts for the latest increase. To handle a full slate of games it would scale out rather than up:

- **More Kafka partitions.** A partition is the unit of parallelism; with key = game_pk, 15 concurrent games
  spread over the partitions. Raise `pitches` from 6 to, say, 12–24 (partitions can be added, not removed, and
  adding them moves keys, so do it before a season starts).
- **More executors.** Run Spark on a cluster (standalone, Kubernetes or YARN) instead of `local[2]`, with
  `spark.sql.shuffle.partitions` matched to the cores. The state store partitions by key, so state and work
  spread across executors, and RocksDB keeps state off the JVM heap.
- **Bounded state per executor.** Windows, day counts and the dedupe step all expire with the watermark, so
  memory grows with the number of games in flight, not with time.
- **Sinks.** `foreachBatch` collects to the driver, which is fine for a few hundred window rows per batch. At
  scale, write from the executors with `foreachPartition` (or the JDBC sink) using the same upserts.

## Verification

Three overlapping games on 2026-06-12 were replayed at 60× (one game-hour per minute): 823617 ATL @ NYM
(Strider), 822726 SEA @ WSH and 824425 DET @ CLE. Event time runs 23:11:49 → 03:35:21 UTC. Docker Desktop
had 7.6 GB.

There were three runs:
- **Run 1 (2026-12-05):** a SIGKILL that landed between batches.
- **Run 2 (2026-12-06):** a SIGKILL in the middle of a batch, plus the bounded counts. It ran on a new
  checkpoint directory reading only new messages, into emptied stream tables.
- **Run 3 (2026-12-07):** deduplication (section 7), on its own fresh checkpoint.

### 1. Concurrent replay

| | Run 1 | Run 2 |
|---|---|---|
| Events sent | **855** in 265 s, 0 delivery failures, 0 feed rejects | **855** in 265 s, 0 failures, 0 rejects |
| Partitions (key = game_pk) | 824425 → 0 (265), 822726 → 3 (267), 823617 → 5 (323) | identical |
| Spark output | 1,475 window rows, 22 alert windows | 1,475 window rows, 22 alert windows |
| Memory (peak seen) | spark 1.61 / 2 GB, kafka 466 MB / 1 GB, kafka-ui 292 / 512 MB | spark 1.72 / 2 GB, kafka 671 MB / 1 GB, kafka-ui 349 / 512 MB |

### 2. Reconciliation with Gold

Gold keeps automatic balls and strikes, as Savant does, because the plate appearance's event (e.g.
`intent_walk`) can live on those rows. Since `sql/009` they carry `is_automatic_pitch`. The live feed has no pitch
event for them (`isPitch = false`): nothing was thrown. So the stream is compared with Gold's thrown pitches,
`NOT is_automatic_pitch`. That's a column in Gold, not a special case in the check:
[`sql/analysis/stream_reconciliation.sql`](../sql/analysis/stream_reconciliation.sql).

| game_pk | Gold rows | of which automatic pitches | Gold thrown | Stream (run 2) | Pitchers differing |
|---|---:|---:|---:|---:|---:|
| 822726 | 267 | 0 | 267 | 267 | 0 |
| 823617 | 327 | 4 balls (an intentional walk, PA 39), 0 strikes | 323 | 323 | 0 |
| 824425 | 265 | 0 | 265 | 265 | 0 |
| **Total** | **859** | **4** | **855** | **855** | **0 of 21** |

All 21 pitcher rows landed on baseball day 2026-06-12, even though the games ran past midnight UTC.

Every window was also recomputed from the feeds in plain Python with `rules.py`, with no Spark and no Kafka:
[`scripts/validation/recompute_stream_windows.py`](../scripts/validation/recompute_stream_windows.py). Both
runs matched exactly: 1,475 windows on each side, 0 present on only one side, 0 differences in count,
tracked count or average speed, and the same 22 alert windows.

### 3. Fault tolerance: kill and restart

**Run 1, killed between batches.** `docker kill --signal KILL` after 262 of 855 events, with batch 20 planned
and committed. During the 30 s it was down the topic grew to 488 messages, and the `velocity-monitor` group
showed a lag of 256. It resumed at batch 21 (565 window rows, catching up). There was no loss and no double
count.

**Run 2, killed in the middle of a batch.** `STREAM_SINK_DELAY_S=25` is a fault-injection setting, off by
default. With it, each sink commits its first write to Postgres and then pauses before finishing, which
opens a window to kill the job with a batch half written.

| | |
|---|---|
| Killed | 2.8 s after `batch 2: windows partly written and committed` |
| Checkpoint at the kill | `velocity_windows` and `pitcher_day_counts`: `offsets/2` written, last commit `commits/1`, so batch 2 was planned but not committed |
| Postgres at the kill | batch 2 already written: 91 window rows (`batch_id = 2`) and 2 count rows; batch 2's alert step never ran |
| Restart (pause off, same checkpoint) | Spark re-ran **batch 2** with the same offsets and the state of batch 1. It wrote the same 91 window rows and 2 count rows, then went on to batch 3 |
| Result | stream = Gold on all 21 pitcher-games (855 = 855); windows and alerts identical to the independent recomputation. **The replayed batch counted nothing twice.** |

The re-run doesn't add to what the first attempt wrote. Each output row is the window's full current
aggregate (update mode), computed from the checkpointed state of batch 1, and the sink overwrites it on its key.

### 4. Late data, inside and outside the watermark

[`scripts/demos/inject_stream_events.py`](../scripts/demos/inject_stream_events.py) `late` sends three pitches
from the reserved test ids (game_pk = pitcher_id = −1). It waits for Spark, compares the result with
`rules.open_windows`, exits 1 on any difference, and then deletes its rows from `stream.*`. The newest event
time was 03:35:21, so the watermark was 03:30:21. Both runs gave the same result:

| Late by | Its 5 windows (start) | Predicted still open | Spark counted it in |
|---|---|---|---|
| 3 min (03:32:21) | 03:24 … 03:32 | all 5 | 03:24, 03:26, 03:28, 03:30, 03:32 ✅ |
| 10 min (03:25:21) | 03:16 … 03:24 | 03:22, 03:24 | 03:22, 03:24 ✅ |
| 16 min (03:19:21) | 03:10 … 03:18 | none | none ✅ |

Lateness is decided per window: a late event is counted in any of its windows that end after the watermark,
and only in those. The day count counted all three, because baseball day 2026-06-12 was still open.

**State is dropped when the day closes** (`inject_stream_events.py close-day`). One test pitch at 10:06 UTC on
June 13 moves the watermark past the June 12 window's end:

| `pitcher_day_counts` batch | Input rows | State rows | Watermark |
|---|---:|---:|---|
| 39 (after the late and bad test messages) | 5 | 22 (21 pitcher-games + the test row) | 03:30:21 |
| 40 (the 10:06 pitch) | 1 | 23 | 03:30:21 |
| 41 (no new data) | 0 | **1** (only June 13's row) | **10:01:00** |

The streaming test `test_day_counts_keep_a_night_game_in_one_day_and_drop_the_day_once_it_closes` checks the
same eviction, and that a pitch arriving for a closed day is dropped (`numRowsDroppedByWatermark = 1`).

### 5. The Strider velocity_drop alert

| Pitcher | Pitch | Alert windows | First → last (UTC) | Season avg | Lowest window avg | Max drop | Max pitches |
|---|---|---:|---|---:|---:|---:|---:|
| Spencer Strider | FF | 4 | 01:24 → 01:40 | 95.1 | 92.40 | **2.70 mph** | 7 |
| Riley Cornelio | SL | 15 | 01:38 → 02:48 | 84.9 | 82.00 | 2.90 mph | 16 |
| Riley Cornelio | FF | 3 | 02:30 → 02:44 | 96.5 | 94.26 | 2.24 mph | 5 |

Strider's alert fired as expected. Cornelio's two alerts weren't planned; the independent recomputation
confirms them. The 22 alert windows were identical in both runs.

### 6. Dead-letter topic

Five malformed messages were sent to `pitches` in each run. All of them reached `pitches_dlq` with a reason, the
stage, the source partition and offset, and the original payload. The job didn't crash, and good events kept
flowing.

| Payload | Reason |
|---|---|
| `{not json` | not valid JSON |
| `schema_version: 99` | unsupported schema_version 99 |
| `pitcher_id: null` | missing or wrongly typed: pitcher_id |
| `event_time: "half past seven"` | unparseable event_time: half past seven |
| `game_pk: "one"` | missing or wrongly typed: game_pk |

### 7. The same game replayed twice (run 3)

A fresh checkpoint was used, and only Spark-produced tables were compared: counts, windows and alerts, by checksum,
ignoring `batch_id` and timestamps.

| Step | Input rows | Duplicates dropped | Dropped as late | Result |
|---|---:|---:|---:|---|
| 823617 replayed once | 323 | 0 | 0 | 7 pitcher rows / 323 pitches, 575 windows, 4 alert windows (Strider) |
| 823617 replayed **again**, same checkpoint | 323 | 11 | 312 | counts, windows and alerts **identical** (same checksums) |
| 823616 (June 13) sent by **two replayers at once** | 516 | **258** | 0 | 258 pitches = Gold's 258; windows and alerts = independent recomputation |

Afterwards the reconciliation gave 823616: 258 = 258 and 823617: 323 = 323, with 0 pitchers differing. The
recomputation matched all 995 windows and 4 alert windows exactly.

The second sequential replay shows both mechanisms. Its first 312 pitches were older than the watermark, which
was set by the first replay's last pitch, so they were dropped as late. Its last 11 pitches were still inside
the watermark, and only the dedupe step stopped them from being counted twice. Without it those 11 would have
doubled. The concurrent replay is the pure dedupe case: every copy arrives within seconds of the original, and
all 258 were dropped. The streaming test `test_a_pitch_sent_twice_is_counted_once_in_the_counts_and_the_windows`
checks the same thing, including a copy repeated inside one micro-batch.

## Run it

```sh
docker compose --profile streaming build
docker compose --profile streaming up -d kafka kafka-ui spark        # Kafka UI: http://localhost:8081, Spark UI :4040
docker compose --profile streaming run --rm replay --game-pk 823617 822726 824425 --speed 60

# Check it
docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/stream_reconciliation.sql
docker compose --profile streaming run --rm -T --no-deps --entrypoint python -v "$PWD/scripts:/app/scripts" replay \
  scripts/validation/recompute_stream_windows.py --game-pk 823617 822726 824425

# Late data, dead letters, closing the day (test ids -1, cleaned up afterwards)
docker compose --profile streaming run --rm --no-deps -v "$PWD/scripts:/app/scripts" --entrypoint python replay \
  scripts/demos/inject_stream_events.py late --newest 2026-06-13T03:35:21.447Z

# Fresh start without deleting anything: a new checkpoint directory that reads only new messages
SPARK_CHECKPOINT_DIR=/checkpoints/run-2 SPARK_STARTING_OFFSETS=latest docker compose --profile streaming up -d spark
# Mid-batch kill test: every sink pauses 25 s after its first committed write
STREAM_SINK_DELAY_S=25 docker compose --profile streaming up -d spark
```

## Limitations

- **The stream is not a backfill tool.** Data older than the watermark (the newest event time seen, minus 5
  minutes) is dropped as late; copies of pitches already seen are dropped as duplicates. Replaying an old game
  into a running checkpoint therefore changes nothing, by design. A true backfill needs either a fresh
  checkpoint (`SPARK_CHECKPOINT_DIR`, `SPARK_STARTING_OFFSETS=latest`, then replay) or, better for history, the
  batch pipeline (Bronze -> Silver -> Gold), which is built to reload any range of dates.
- **Dead letters are at-least-once.** After a crash, a dead letter can appear twice in `pitches_dlq`. The topic is
  an append-only log, so the demos' dead letters stay in it.
- **Local mode, one broker.** No replication; this is a laptop setup that shows the semantics, not a cluster.
  Spark peaked at 1.86 of its 2 GB container limit (see Scaling above).
- **PySpark warns about pandas 3.** The image shares `requirements.txt` (pandas 3.1.2) with the batch jobs. The
  job never converts to pandas, so the warning doesn't affect it.
