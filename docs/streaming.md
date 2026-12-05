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
    S -->|upsert| P[(stream.pitcher_game_pitches)]
    S -->|unparseable| D
```

## The pieces

| | |
|---|---|
| Live feed → events | [`pipeline/stream/events.py`](../pipeline/stream/events.py): one event per `isPitch` play event. Checked against Gold on game 822727: same 335 pitch keys, pitcher, pitch type and spin identical, speed identical on 334 (one differs by 0.1 mph). |
| Feed cache | A finished game's feed is downloaded once to `s3://bronze/live_feed/game_pk=…/feed.json` (politely: at most one request every 2.5 s). Replays read Bronze. |
| Replayer | [`replay_games.py`](../pipeline/stream/replay_games.py): merges several games into one event-time timeline. Idempotent producer (`acks=all`); key = `game_pk`, so a game's pitches stay ordered in one partition. |
| Kafka 4.3.2 | KRaft mode (no ZooKeeper), one broker, topics created explicitly. Kafka UI (kafbat) on http://localhost:8081 shows topics, messages and consumer lag. |
| Spark 4.2.1 | [`velocity_monitor.py`](../pipeline/stream/velocity_monitor.py), local mode (`local[2]`, 1 GB driver heap, RocksDB state store). Three queries, each with its own checkpoint: velocity windows, per-game pitch counts and dead letters. |
| Rules | [`rules.py`](../pipeline/stream/rules.py): windows are 10 minutes long and start every 2 minutes; the watermark is 5 minutes. An alert needs ≥ 5 measured pitches averaging ≥ 2.0 mph below the pitcher's 2026 average for that pitch type. The tests use these functions to predict exactly what Spark should do. |
| Sink | `sql/006_create_stream.sql`. `foreachBatch` upserts on natural keys, so re-running a micro-batch writes the same rows. |

**Exactly-once, in short:** Kafka keeps every message at an offset. Spark records the offsets of a micro-batch in
its checkpoint before running it and marks it committed afterwards. The windowed state is versioned in the
same checkpoint. After a crash, an uncommitted batch is re-run with the same offsets and the same state, and
the upserts make writing it twice harmless. The dead-letter sink is a plain Kafka write, so it is at-least-once.

## Verification (2026-12-05)

Three overlapping games on 2026-06-12, replayed at 60× (one game-hour per minute). Docker Desktop had 7.6 GB.

### 1. Concurrent replay

| | |
|---|---|
| Games | 823617 ATL @ NYM (Strider), 822726 SEA @ WSH, 824425 DET @ CLE; event time 23:11:49 → 03:35:21 UTC |
| Events sent | **855** in 265 s, 0 delivery failures, 0 feed rejects |
| Partitions | one game per partition: 824425 → 0 (265), 822726 → 3 (267), 823617 → 5 (323) |
| Spark output | 1,475 window rows, 22 alert windows |
| Memory (peak seen) | spark 1.61 / 2 GB, kafka 466 MB / 1 GB, kafka-ui 292 / 512 MB |

### 2. Reconciliation with Gold

| game_pk | Gold rows | Gold excl. `automatic_ball` | Stream | Pitchers differing |
|---|---:|---:|---:|---:|
| 822726 | 267 | 267 | 267 | 0 |
| 823617 | 327 | 323 | 323 | 0 |
| 824425 | 265 | 265 | 265 | 0 |
| **Total** | **859** | **855** | **855** | **0 of 21** |

The 4 rows missing from the stream are an automatic intentional walk (823617, plate appearance 39). Savant
exports each automatic ball as a row with `description = 'automatic_ball'`. The live feed marks the same four
as `no_pitch` with `isPitch = false`, because nothing was thrown. So the reconciliation rule is: stream =
Gold minus automatic balls. That accounts for 2,217 rows in 656 games of 2026.

Every window was also recomputed independently, in plain Python from the feeds with `rules.py`. The result was
1,475 windows on both sides, 0 keys present on only one side, 0 differences in count, tracked count or average
speed, and an identical set of 22 alert windows.

### 3. Fault tolerance: kill and restart mid-replay

| | |
|---|---|
| Killed | `docker kill --signal KILL` at 100 s, after 262 of 855 events; checkpoint at batch 20 (planned and committed) |
| While down (30 s) | topic grew to 488 messages; `velocity-monitor` group lag 256 in Kafka UI |
| Restart | resumed at batch 21 (565 window rows, catching up), then kept pace with the replay |
| Result | the counts and windows above, produced across the crash: **no pitch lost or double-counted** (stream = Gold on all 21 pitcher-games; windows identical to the independent recomputation); final lag 0 |

The kill happened to land between batches. Re-running a batch that had been planned but not committed
(`offsets/N` without `commits/N`) was not exercised in this run.

### 4. Late data, inside and outside the watermark

Three pitches from a synthetic pitcher (id 1, game_pk 1) were sent after the replay. The newest event time was
03:35:21, so the watermark was 03:30:21.

| Late by | Its 5 windows (start) | Predicted still open | Spark counted it in |
|---|---|---|---|
| 3 min (03:32:21) | 03:24 … 03:32 | all 5 | 03:24, 03:26, 03:28, 03:30, 03:32 ✅ |
| 10 min (03:25:21) | 03:16 … 03:24 | 03:22, 03:24 | 03:22, 03:24 ✅ |
| 16 min (03:19:21) | 03:10 … 03:18 | none | none ✅ |

Lateness is decided per window: a late event is counted in any of its windows that end after the watermark,
and only in those. The per-game count query has no watermark and counted all three; see the limitations below.

### 5. The Strider velocity_drop alert

| Pitcher | Pitch | Alert windows | First → last (UTC) | Season avg | Lowest window avg | Max drop | Max pitches |
|---|---|---:|---|---:|---:|---:|---:|
| Spencer Strider | FF | 4 | 01:24 → 01:40 | 95.1 | 92.40 | **2.70 mph** | 7 |
| Riley Cornelio | SL | 15 | 01:38 → 02:48 | 84.9 | 82.00 | 2.90 mph | 16 |
| Riley Cornelio | FF | 3 | 02:30 → 02:44 | 96.5 | 94.26 | 2.24 mph | 5 |

Strider's alert fired as expected. Cornelio's two alerts weren't planned; the independent recomputation
confirms them.

### 6. Dead-letter topic

Five malformed messages were sent to `pitches`. All five reached `pitches_dlq` with a reason, the stage, the
source partition and offset, and the original payload. The job didn't crash, and good events kept flowing.

| Payload | Reason |
|---|---|
| `{not json` | not valid JSON |
| `schema_version: 99` | unsupported schema_version 99 |
| `pitcher_id: null` | missing or wrongly typed: pitcher_id |
| `event_time: "half past seven"` | unparseable event_time: half past seven |
| `game_pk: "one"` | missing or wrongly typed: game_pk |

## Run it

```sh
docker compose --profile streaming build
docker compose --profile streaming up -d kafka kafka-ui spark        # Kafka UI: http://localhost:8081, Spark UI :4040
docker compose --profile streaming run --rm replay --game-pk 823617 822726 824425 --speed 60

# late data and dead letters (scripts/demos/inject_stream_events.py)
docker compose --profile streaming run --rm --no-deps -v "$PWD/scripts:/app/scripts" --entrypoint python replay \
  scripts/demos/inject_stream_events.py late --newest 2026-06-13T03:35:21.447Z
docker compose exec -T postgres psql -U statcast -d statcast -c "SELECT * FROM stream.velocity_alerts"
```

## Limitations

- **The per-game count has no watermark.** Its state (one row per game and pitcher) is never evicted, and late
  events are always counted. That suits reconciliation with Gold and stays small for a replay, but a
  season-long stream would need a watermark or a TTL.
- **Dead letters are at-least-once.** After a crash, a dead letter can appear twice in `pitches_dlq`.
- **Local mode, one broker.** No replication; this is a laptop setup that shows the semantics, not a cluster.
- **PySpark warns about pandas 3.** The image shares `requirements.txt` (pandas 3.1.2) with the batch jobs. The
  job never converts to pandas, so the warning doesn't affect it.
