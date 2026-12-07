"""Spark Structured Streaming: per-pitcher velocity windows and velocity_drop alerts from the `pitches` topic.

    python -m pipeline.stream.velocity_monitor          (the `spark` Compose service, profile "streaming")

Three streaming queries read the same topic, each with its own checkpoint:
    velocity_windows  parse -> watermark -> drop duplicate pitches -> stream-static join with season baselines
                      -> 10-min sliding windows per pitcher + pitch type -> foreachBatch upsert into
                      stream.pitcher_velocity_windows and stream.velocity_alerts
    pitcher_day_counts parse -> watermark -> drop duplicate pitches -> pitch count per baseball day, game and pitcher ->
                      stream.pitcher_game_pitches (a second, independent stateful count, used to reconcile
                      with Gold; its state is dropped once the day's window closes)
    dead_letters      rows that fail parsing -> Kafka topic pitches_dlq with the reason

Why the results are effectively exactly-once:
    1. Kafka keeps every message at an offset (its position in the partition log) until retention expires.
    2. Before running a micro-batch, Spark writes the offset range it is about to read to the checkpoint
       (offsets/N); after the sink has finished, it writes commits/N. The aggregation state (counts, sums per
       window) is versioned in the checkpoint too.
    3. After a crash, Spark restarts from the checkpoint: a batch with offsets/N but no commits/N is run
       again with exactly the same offsets and the state as of batch N-1, so it produces the same rows.
    4. The sink upserts on a natural key, so writing those rows a second time changes nothing.
   Replay-able source + checkpoint + idempotent sink = each MESSAGE affects the results once, even though a
   batch may be *processed* twice. On top of that, both aggregations drop repeated pitches (the same game_pk,
   at_bat_index, pitch_number), so a pitch sent twice (a second replay, a producer re-sent by hand) is counted
   once too. (The Kafka sink for dead letters has no idempotent key, so it is
   at-least-once: after a crash a dead letter can appear twice.)

Spark does not use Kafka consumer groups to track progress; the checkpoint is the source of truth. So that
consumer lag is visible in Kafka tooling, a listener also commits each finished batch's end offsets to the
group `velocity-monitor` (monitoring only; restarts never read them).
"""

import argparse
import json
import logging
import os
import time

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQueryListener

from pipeline.common import config
from pipeline.load.migrate import migrate
from pipeline.stream import rules
from pipeline.stream.events import REQUIRED, SCHEMA_VERSION
from pipeline.stream.spark_deps import IVY_DIR, PACKAGES

log = logging.getLogger("velocity_monitor")

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("schema_version", T.IntegerType()),
        T.StructField("game_pk", T.IntegerType()),
        T.StructField("at_bat_index", T.IntegerType()),
        T.StructField("pitch_number", T.IntegerType()),
        T.StructField("event_time", T.StringType()),  # parsed below, so a bad value is reported, not a crash
        T.StructField("pitcher_id", T.IntegerType()),
        T.StructField("batter_id", T.IntegerType()),
        T.StructField("pitch_type", T.StringType()),
        T.StructField("start_speed", T.DoubleType()),
        T.StructField("spin_rate", T.DoubleType()),
        T.StructField("description", T.StringType()),
        T.StructField("inning", T.IntegerType()),
        T.StructField("half", T.StringType()),
    ]
)
CONSUMER_GROUP = "velocity-monitor"
PITCH_KEY = ["game_pk", "at_bat_index", "pitch_number"]  # one pitch, however many times it is sent

# Version of the stateful query plans, part of their checkpoint directory. Spark can't resume a stateful query
# whose plan changed from its old checkpoint, so a change (e.g. adding the dedupe step) bumps this and starts a
# new checkpoint instead of failing on the old one. v2: drop duplicate pitches before aggregating.
PLAN_VERSION = 2

# Fault-injection only (docs/streaming.md, "mid-batch kill"): after a sink has committed its first write, it waits
# this long before finishing, so the job can be killed while a micro-batch is half written. 0 = off.
SINK_DELAY_S = float(os.getenv("STREAM_SINK_DELAY_S", "0"))


def minutes(delta) -> str:
    return f"{int(delta.total_seconds() // 60)} minutes"


# ---------------------------------------------------------------- transformations (shared with the tests)


def parse(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Kafka rows -> (good events, bad rows with a `reason`). Parsing uses the explicit schema; anything that
    doesn't fit it is routed to the dead-letter sink instead of being dropped or crashing the query."""
    rows = raw.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("raw"),
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_timestamp"),
    )
    rows = rows.withColumn("e", F.from_json("raw", EVENT_SCHEMA)).withColumn(
        "event_ts", F.try_to_timestamp(F.col("e.event_time"))
    )
    missing = F.concat_ws(", ", *[F.when(F.col(f"e.{name}").isNull(), F.lit(name)) for name in REQUIRED])
    reason = (
        F.when(F.get_json_object("raw", "$").isNull(), F.lit("not valid JSON"))
        .when(
            F.coalesce(F.col("e.schema_version"), F.lit(-1)) != SCHEMA_VERSION,
            F.concat(
                F.lit("unsupported schema_version "),
                F.coalesce(F.col("e.schema_version").cast("string"), F.lit("null")),
            ),
        )
        .when(missing != "", F.concat(F.lit("missing or wrongly typed: "), missing))
        .when(F.col("event_ts").isNull(), F.concat(F.lit("unparseable event_time: "), F.col("e.event_time")))
    )
    rows = rows.withColumn("reason", reason)
    good = rows.where(F.col("reason").isNull()).select(
        "e.game_pk",
        "e.at_bat_index",
        "e.pitch_number",
        F.col("event_ts").alias("event_time"),
        "e.pitcher_id",
        "e.batter_id",
        F.coalesce(F.col("e.pitch_type"), F.lit("UN")).alias("pitch_type"),  # UN = unknown, as in the marts
        "e.start_speed",
        "e.spin_rate",
        "e.description",
        "e.inning",
        "e.half",
        "kafka_timestamp",
    )
    bad = rows.where(F.col("reason").isNotNull()).select(
        "key", "raw", "reason", "partition", "offset", "kafka_timestamp"
    )
    return good, bad


def dedupe(events: DataFrame) -> DataFrame:
    """Keep the first copy of each pitch. dropDuplicatesWithinWatermark keeps a key in state until the watermark
    passes the first copy's event_time + the watermark delay, so the state stays a few minutes of pitches; a copy
    arriving after that is older than the watermark and is dropped as late by the aggregations anyway.
    `events` must have a watermark."""
    return events.dropDuplicatesWithinWatermark(PITCH_KEY)


def day_counts(events: DataFrame) -> DataFrame:
    """Pitches per baseball day, game and pitcher. The day is a 1-day event-time window starting at
    rules.DAY_START_UTC (10:00 UTC = 6 a.m. Eastern), so a whole game falls in one window, and with a watermark
    on `events` the window's state is dropped once the day is over instead of growing forever."""
    day = F.window("event_time", "1 day", "1 day", minutes(rules.DAY_START_UTC))
    counts = events.groupBy(day.alias("day"), "game_pk", "pitcher_id").count()
    return counts.select(F.to_date("day.start").alias("baseball_day"), "game_pk", "pitcher_id", "count")


def window_stats(events: DataFrame) -> DataFrame:
    """10-minute event-time windows sliding every 2 minutes, per pitcher and pitch type, with the alert flag.
    `events` must carry baseline_speed (from the stream-static join)."""
    stats = events.groupBy(
        F.window("event_time", minutes(rules.WINDOW), minutes(rules.SLIDE)), "pitcher_id", "pitch_type"
    ).agg(
        F.max("game_pk").alias("game_pk"),
        F.count(F.lit(1)).alias("pitches"),
        F.count("start_speed").alias("tracked_pitches"),
        F.avg("start_speed").alias("avg_speed"),
        F.max("start_speed").alias("max_speed"),
        F.avg("spin_rate").alias("avg_spin"),
        F.max("baseline_speed").alias("baseline_speed"),
    )
    drop = F.col("baseline_speed") - F.col("avg_speed")
    return stats.select(
        "pitcher_id",
        "pitch_type",
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "game_pk",
        "pitches",
        "tracked_pitches",
        "avg_speed",
        "max_speed",
        "avg_spin",
        "baseline_speed",
        drop.alias("drop_mph"),
        F.coalesce((F.col("tracked_pitches") >= rules.MIN_PITCHES) & (drop >= rules.DROP_MPH), F.lit(False)).alias(
            "is_alert"
        ),
    )


def with_baseline(events: DataFrame, baselines: DataFrame) -> DataFrame:
    """Stream-static join: every event gets its pitcher's season average for that pitch type (NULL if none)."""
    return events.join(F.broadcast(baselines), ["pitcher_id", "pitch_type"], "left")


# ---------------------------------------------------------------- sinks (foreachBatch, idempotent upserts)

WINDOW_COLUMNS = (
    "pitcher_id",
    "pitch_type",
    "window_start",
    "window_end",
    "game_pk",
    "pitches",
    "tracked_pitches",
    "avg_speed",
    "max_speed",
    "avg_spin",
    "baseline_speed",
)
UPSERT_WINDOW = f"""
INSERT INTO stream.pitcher_velocity_windows AS t ({", ".join(WINDOW_COLUMNS)}, batch_id)
VALUES ({", ".join(["%s"] * (len(WINDOW_COLUMNS) + 1))})
ON CONFLICT (pitcher_id, pitch_type, window_start) DO UPDATE SET
    {", ".join(f"{c} = EXCLUDED.{c}" for c in WINDOW_COLUMNS[3:])}, batch_id = EXCLUDED.batch_id, updated_at = now()
WHERE ({", ".join(f"t.{c}" for c in WINDOW_COLUMNS[3:])})
      IS DISTINCT FROM ({", ".join(f"EXCLUDED.{c}" for c in WINDOW_COLUMNS[3:])})
"""
UPSERT_ALERT = """
INSERT INTO stream.velocity_alerts AS t
    (pitcher_id, pitch_type, window_start, window_end, game_pk, tracked_pitches, avg_speed, baseline_speed, drop_mph)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (pitcher_id, pitch_type, window_start) DO UPDATE SET
    tracked_pitches = EXCLUDED.tracked_pitches, avg_speed = EXCLUDED.avg_speed, drop_mph = EXCLUDED.drop_mph,
    updated_at = now()
WHERE (t.tracked_pitches, t.avg_speed) IS DISTINCT FROM (EXCLUDED.tracked_pitches, EXCLUDED.avg_speed)
"""
DELETE_ALERT = "DELETE FROM stream.velocity_alerts WHERE pitcher_id = %s AND pitch_type = %s AND window_start = %s"
UPSERT_COUNT = """
INSERT INTO stream.pitcher_game_pitches AS t (baseball_day, game_pk, pitcher_id, pitches, batch_id)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (baseball_day, game_pk, pitcher_id) DO UPDATE SET pitches = EXCLUDED.pitches,
    batch_id = EXCLUDED.batch_id, updated_at = now()
WHERE t.pitches IS DISTINCT FROM EXCLUDED.pitches
"""


def pause_mid_batch(conn, sink: str, batch_id: int) -> None:
    """With STREAM_SINK_DELAY_S set: make what is written so far durable, then wait (the kill window)."""
    if SINK_DELAY_S > 0:
        conn.commit()
        log.warning(
            "batch %d: %s partly written and committed; pausing %.0f s (STREAM_SINK_DELAY_S)",
            batch_id,
            sink,
            SINK_DELAY_S,
        )
        time.sleep(SINK_DELAY_S)


def write_windows(batch: DataFrame, batch_id: int) -> None:
    """Upsert the windows this micro-batch changed (update output mode: each row is the window's full current
    aggregate, so overwriting is correct and repeatable), and keep the alerts table in step."""
    rows = batch.collect()  # a batch holds the windows touched in a few seconds of replay: small
    if not rows:
        return
    alerts = [r for r in rows if r.is_alert]
    with psycopg.connect(config.postgres_conninfo()) as conn, conn.cursor() as cur:
        cur.executemany(UPSERT_WINDOW, [tuple(r[c] for c in WINDOW_COLUMNS) + (batch_id,) for r in rows])
        pause_mid_batch(conn, "windows", batch_id)
        cur.executemany(
            UPSERT_ALERT,
            [
                (
                    r.pitcher_id,
                    r.pitch_type,
                    r.window_start,
                    r.window_end,
                    r.game_pk,
                    r.tracked_pitches,
                    r.avg_speed,
                    r.baseline_speed,
                    r.drop_mph,
                )
                for r in alerts
            ],
        )
        cur.executemany(DELETE_ALERT, [(r.pitcher_id, r.pitch_type, r.window_start) for r in rows if not r.is_alert])
    log.info("batch %d: %d window rows, %d alert rows", batch_id, len(rows), len(alerts))


def write_counts(batch: DataFrame, batch_id: int) -> None:
    rows = batch.collect()
    if not rows:
        return
    with psycopg.connect(config.postgres_conninfo()) as conn, conn.cursor() as cur:
        cur.executemany(UPSERT_COUNT, [(r.baseball_day, r.game_pk, r.pitcher_id, r["count"], batch_id) for r in rows])
        pause_mid_batch(conn, "counts", batch_id)
    log.info("batch %d: %d pitcher-day count rows", batch_id, len(rows))


# ---------------------------------------------------------------- consumer lag for monitoring


class OffsetCommitter(StreamingQueryListener):
    """Commits each finished batch's end offsets to a Kafka consumer group, so lag shows up in Kafka UI."""

    def __init__(self, bootstrap: str, query_name: str):
        from confluent_kafka import Consumer

        self.query_name = query_name
        self.consumer = Consumer(
            {"bootstrap.servers": bootstrap, "group.id": CONSUMER_GROUP, "enable.auto.commit": False}
        )

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        from confluent_kafka import TopicPartition

        progress = event.progress
        if progress.name != self.query_name:
            return
        offsets = []
        for source in progress.sources:
            end = json.loads(source.endOffset) if source.endOffset else {}
            offsets += [TopicPartition(t, int(p), int(o)) for t, parts in end.items() for p, o in parts.items()]
        if offsets:
            try:
                self.consumer.commit(offsets=offsets, asynchronous=False)
            except Exception as exc:  # noqa: BLE001 - monitoring must never stop the job
                log.warning("could not commit offsets for monitoring: %s", exc)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


class ProgressLogger(StreamingQueryListener):
    """One line per micro-batch: rows read, rows held in aggregation state, and the watermark."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        progress = event.progress
        state = sum(op.numRowsTotal for op in progress.stateOperators)
        dropped = sum(op.numRowsDroppedByWatermark for op in progress.stateOperators)
        duplicates = sum(int(op.customMetrics.get("numDroppedDuplicateRows", 0)) for op in progress.stateOperators)
        if progress.stateOperators:
            log.info(
                "%s batch %d: %d input rows, %d duplicates dropped, %d dropped as late, %d state rows, watermark %s",
                progress.name,
                progress.batchId,
                progress.numInputRows,
                duplicates,
                dropped,
                state,
                (progress.eventTime or {}).get("watermark"),
            )

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


# ---------------------------------------------------------------- the job


def spark_session(app: str = "velocity-monitor") -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .master("local[2]")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.jars.ivy", IVY_DIR)
        .config("spark.sql.session.timeZone", "UTC")
        # One shuffle partition per Kafka partition instead of the default 200 tiny tasks per micro-batch.
        .config("spark.sql.shuffle.partitions", "6")
        # Aggregation state in RocksDB (off the JVM heap), so state doesn't compete with the 1 GB driver heap.
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def season_baselines(spark: SparkSession, season: int) -> DataFrame:
    query = (
        "(SELECT player_id::int AS pitcher_id, pitch_type, avg_velo::float8 AS baseline_speed "
        f"FROM marts.mart_pitch_arsenal WHERE season = {int(season)}) AS b"
    )
    baselines = (
        spark.read.format("jdbc")
        .option("url", f"jdbc:postgresql://{config.POSTGRES_HOST}:{config.POSTGRES_PORT}/{config.POSTGRES_DB}")
        .option("dbtable", query)
        .option("user", config.POSTGRES_USER)
        .option("password", config.POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
        .cache()  # static side of the join: read once, not re-queried every micro-batch
    )
    log.info("Loaded %d season baselines (pitcher + pitch type) for %d", baselines.count(), season)
    return baselines


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)  # one INFO line per JVM -> Python callback otherwise
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--checkpoint-dir",
        default=os.getenv("SPARK_CHECKPOINT_DIR", "/checkpoints"),
        help="a new directory = a fresh start (offsets and state); the old one is left as it is",
    )
    parser.add_argument(
        "--starting-offsets",
        choices=["earliest", "latest"],
        default=os.getenv("SPARK_STARTING_OFFSETS", "earliest"),
        help="where a NEW checkpoint starts reading the topic; ignored once the checkpoint exists",
    )
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--season", type=int, default=config.SEASON, help="season of the velocity baselines")
    args = parser.parse_args()

    with psycopg.connect(config.postgres_conninfo(), autocommit=True) as conn:
        migrate(conn)  # creates the stream schema (sql/006) if this database hasn't got it yet

    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(OffsetCommitter(config.KAFKA_BOOTSTRAP, "velocity_windows"))
    spark.streams.addListener(ProgressLogger())
    if SINK_DELAY_S > 0:
        log.warning("STREAM_SINK_DELAY_S=%s: fault-injection mode, every sink pauses mid-batch", SINK_DELAY_S)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.PITCHES_TOPIC)
        .option("startingOffsets", args.starting_offsets)  # only for a new checkpoint; afterwards the checkpoint
        .option("maxOffsetsPerTrigger", 5000)
        .load()
    )
    good, bad = parse(raw)
    trigger = {"processingTime": f"{args.trigger_seconds} seconds"}

    pitches = dedupe(good.withWatermark("event_time", minutes(rules.WATERMARK)))
    windows = window_stats(with_baseline(pitches, season_baselines(spark, args.season)))
    (
        windows.writeStream.queryName("velocity_windows")
        .outputMode("update")  # emit a window every time it changes (low latency); the upsert keeps it current
        .foreachBatch(write_windows)
        .option("checkpointLocation", f"{args.checkpoint_dir}/velocity_windows-v{PLAN_VERSION}")
        .trigger(**trigger)
        .start()
    )
    (
        day_counts(pitches)
        .writeStream.queryName("pitcher_day_counts")
        .outputMode("update")
        .foreachBatch(write_counts)
        .option("checkpointLocation", f"{args.checkpoint_dir}/pitcher_day_counts-v{PLAN_VERSION}")
        .trigger(**trigger)
        .start()
    )
    (
        bad.select(
            "key",
            F.to_json(
                F.struct(
                    "reason",
                    F.lit("spark_parse").alias("stage"),
                    F.col("raw").alias("payload"),
                    F.col("partition").alias("source_partition"),
                    F.col("offset").alias("source_offset"),
                    "kafka_timestamp",
                )
            ).alias("value"),
        )
        .writeStream.queryName("dead_letters")
        .format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("topic", config.DLQ_TOPIC)
        .option("checkpointLocation", f"{args.checkpoint_dir}/dead_letters")
        .trigger(**trigger)
        .start()
    )
    log.info(
        "Streaming from %s/%s; checkpoints in %s", config.KAFKA_BOOTSTRAP, config.PITCHES_TOPIC, args.checkpoint_dir
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
