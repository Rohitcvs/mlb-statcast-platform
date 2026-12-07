"""The Spark job's transformations in local mode: parsing and dead-letter routing, the alert flag, and the
watermark's per-window lateness checked in a real streaming query against the predictions of rules.py.

Needs PySpark and a Java runtime; skipped where PySpark isn't installed. Runs in CI and in the spark image:
    docker compose --profile streaming run --rm -v ./tests:/app/tests --entrypoint sh spark \
        -c "pip install -q pytest && python -m pytest -v tests/test_velocity_monitor_spark.py"
"""

import json
import os
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from pipeline.stream import rules  # noqa: E402
from pipeline.stream.velocity_monitor import day_counts, dedupe, parse, window_stats, with_baseline  # noqa: E402

PITCHER, OTHER = 675911, 999999
KAFKA_ROW = T.StructType(  # the columns the Kafka source gives the job
    [
        T.StructField("key", T.BinaryType()),
        T.StructField("value", T.BinaryType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("timestamp", T.TimestampType()),
    ]
)
FILE_ROW = T.StructType(  # the same, as JSON lines for the file source (value as text)
    [
        T.StructField("key", T.StringType()),
        T.StructField("value", T.StringType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("timestamp", T.TimestampType()),
    ]
)


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("TZ", "UTC")
    session = (
        SparkSession.builder.master("local[1]")
        .appName("velocity-monitor-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def t(hhmmss: str) -> datetime:
    return datetime.fromisoformat(f"2026-06-12T{hhmmss}+00:00")


def utc(value: datetime) -> datetime:
    """Spark hands timestamps back as naive datetimes in the session time zone (UTC here)."""
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


_pitch_number = iter(range(1, 10_000))


def event(at: datetime, speed: float | None = 92.0, pitcher: int = PITCHER, pitch_type: str | None = "FF", **extra):
    record = {
        "schema_version": 1,
        "game_pk": 823617,
        "at_bat_index": 0,
        "pitch_number": next(_pitch_number),
        "event_time": at.isoformat().replace("+00:00", "Z"),
        "pitcher_id": pitcher,
        "batter_id": 660271,
        "pitch_type": pitch_type,
        "start_speed": speed,
        "spin_rate": 2300.0,
        "description": "Ball",
        "inning": 1,
        "half": "top",
    }
    record.update(extra)
    return json.dumps(record)


def kafka_rows(spark, values: list[str]):
    now = datetime(2026, 6, 12, 23, 0, tzinfo=timezone.utc)
    return spark.createDataFrame([(b"k", v.encode(), 0, i, now) for i, v in enumerate(values)], KAFKA_ROW)


class FileStream:
    """A streaming source that looks like Kafka to parse(): each write() is a new file, read as one micro-batch."""

    def __init__(self, spark, tmp_path):
        self.dir = tmp_path / "in"
        self.dir.mkdir()
        self.files = 0
        self.raw = (
            spark.readStream.schema(FILE_ROW)
            .json(str(self.dir))
            .selectExpr(
                "cast(key as binary) as key", "cast(value as binary) as value", "partition", "offset", "timestamp"
            )
        )

    def write(self, *values: str) -> None:
        lines = [
            json.dumps({"key": "k", "value": v, "partition": 0, "offset": i, "timestamp": "2026-06-12T23:00:00Z"})
            for i, v in enumerate(values)
        ]
        self.files += 1
        (self.dir / f"{self.files:03d}.json").write_text("\n".join(lines) + "\n")


# ---------------------------------------------------------------- parsing


def test_parse_keeps_good_events_and_routes_bad_rows_with_a_reason(spark):
    values = [
        event(t("23:16:01")),
        event(t("23:16:20"), speed=None, pitch_type=None),  # untracked pitch: kept, pitch type UN
        "{not json",
        event(t("23:16:30"), schema_version=2),
        event(t("23:16:40"), pitcher_id=None),
        event(t("23:16:50"), event_time="yesterday-ish"),
        event(t("23:17:00"), game_pk="not-a-number"),
    ]
    good, bad = parse(kafka_rows(spark, values))
    good_rows = good.orderBy("event_time").collect()
    reasons = {r.offset: r.reason for r in bad.collect()}

    assert [r.pitch_type for r in good_rows] == ["FF", "UN"]
    assert good_rows[1].start_speed is None
    assert utc(good_rows[0].event_time) == t("23:16:01")
    assert reasons[2] == "not valid JSON"
    assert reasons[3] == "unsupported schema_version 2"
    assert reasons[4] == "missing or wrongly typed: pitcher_id"
    assert reasons[5] == "unparseable event_time: yesterday-ish"
    assert reasons[6] == "missing or wrongly typed: game_pk"
    assert len(good_rows) + len(reasons) == len(values)  # nothing is silently dropped


# ---------------------------------------------------------------- windows and the alert flag (batch mode)


def test_window_stats_flags_a_velocity_drop_only_with_enough_tracked_pitches(spark):
    baselines = spark.createDataFrame(
        [(PITCHER, "FF", 95.0), (OTHER, "FF", 95.0)], "pitcher_id int, pitch_type string, baseline_speed double"
    )
    values = (
        [event(t(f"23:16:{s:02d}"), speed=92.5) for s in (0, 10, 20, 30, 40)]  # 5 pitches, 2.5 mph down
        + [event(t(f"23:16:{s:02d}"), speed=90.0, pitcher=OTHER) for s in (0, 10, 20, 30)]  # 4: too few
        + [event(t("23:16:50"), speed=None, pitcher=OTHER)]  # untracked: counted, but not toward the minimum
        + [event(t("23:16:55"), speed=99.0, pitch_type="SL")]  # no baseline for SL: never an alert
    )
    good, _ = parse(kafka_rows(spark, values))
    rows = window_stats(with_baseline(good, baselines)).collect()
    by_key = {(r.pitcher_id, r.pitch_type, utc(r.window_start)): r for r in rows}

    starts = rules.window_starts(t("23:16:00"))
    assert len(rows) == 3 * len(starts)
    for start in starts:
        mine, other, slider = (
            by_key[(PITCHER, "FF", start)],
            by_key[(OTHER, "FF", start)],
            by_key[(PITCHER, "SL", start)],
        )
        assert mine.is_alert and mine.tracked_pitches == 5 and mine.drop_mph == pytest.approx(2.5)
        assert mine.is_alert == rules.is_velocity_drop(mine.avg_speed, mine.baseline_speed, mine.tracked_pitches)
        assert other.pitches == 5 and other.tracked_pitches == 4 and not other.is_alert
        assert slider.baseline_speed is None and not slider.is_alert
        assert utc(mine.window_end) - utc(mine.window_start) == rules.WINDOW


# ---------------------------------------------------------------- watermark: per-window lateness in a stream


def test_late_events_reach_exactly_the_windows_rules_py_predicts(spark, tmp_path):
    stream = FileStream(spark, tmp_path)
    baselines = spark.createDataFrame(
        [(PITCHER, "FF", 95.0)], "pitcher_id int, pitch_type string, baseline_speed double"
    )
    latest: dict[tuple, int] = {}  # what the upsert sink would hold: (window_start) -> pitches

    def sink(batch, _batch_id):
        for r in batch.collect():
            latest[utc(r.window_start)] = r.pitches

    good, _ = parse(stream.raw)
    query = (
        window_stats(with_baseline(good.withWatermark("event_time", "5 minutes"), baselines))
        .writeStream.outputMode("update")
        .foreachBatch(sink)
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )

    def send(name: str, *values: str) -> dict:
        stream.write(*values)
        query.processAllAvailable()
        return dict(latest)

    try:
        newest = t("23:40:00")
        on_time = newest - timedelta(minutes=10)  # 23:30
        send("1", event(on_time), event(newest))  # max event time 23:40 -> watermark 23:35 from the next batch
        before = send("2")  # an empty file: lets the watermark advance

        late = {name: newest - timedelta(minutes=m) for name, m in (("3_min", 3), ("10_min", 10), ("16_min", 16))}
        after = send("3", *(event(at) for at in late.values()))
    finally:
        query.stop()

    expected = dict(before)
    for at in late.values():
        for start in rules.open_windows(at, newest):  # computed with the same watermark the batch used
            expected[start] = expected.get(start, 0) + 1
    assert after == expected

    # The three cases spelled out (rules.py's docstring): all, some, or none of the late event's windows count it.
    changed = {start for start in after if after[start] != before.get(start)}
    assert set(rules.window_starts(late["3_min"])) <= changed
    assert set(rules.window_starts(late["10_min"])) & changed == {t("23:26:00"), t("23:28:00"), t("23:30:00")}
    assert not set(rules.window_starts(late["16_min"])) & changed


# ---------------------------------------------------------------- per-game counts: bounded state


def test_day_counts_keep_a_night_game_in_one_day_and_drop_the_day_once_it_closes(spark, tmp_path):
    stream = FileStream(spark, tmp_path)
    latest: dict[tuple, int] = {}  # what the upsert sink would hold

    def sink(batch, _batch_id):
        for r in batch.collect():
            latest[(r.baseball_day.isoformat(), r.game_pk, r.pitcher_id)] = r["count"]

    good, _ = parse(stream.raw)
    query = (
        day_counts(good.withWatermark("event_time", "5 minutes"))
        .writeStream.outputMode("update")
        .foreachBatch(sink)
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )

    def send(*values: str) -> dict:
        stream.write(*values)
        query.processAllAvailable()
        return query.lastProgress["stateOperators"][0]

    def at(value: str) -> datetime:
        return datetime.fromisoformat(value + "+00:00")

    try:
        # A June 12 night game: first pitch 23:10 UTC, last one past midnight UTC, at 03:35 on June 13.
        send(event(at("2026-06-12T23:10:00")), event(at("2026-06-12T23:10:30"), pitcher=OTHER))
        state = send(event(at("2026-06-13T03:35:00")))
        assert latest == {("2026-06-12", 823617, PITCHER): 2, ("2026-06-12", 823617, OTHER): 1}
        assert state["numRowsTotal"] == 2

        # June 13's first pitch, after 10:00 UTC + the 5-minute watermark: June 12 is over, its two rows leave the
        # state (this batch moves the watermark, the next one evicts).
        send(event(at("2026-06-13T16:05:00"), game_pk=823700))
        state = send()
        assert state["numRowsTotal"] == 1

        # A pitch for the closed day is now too late for its window: dropped, the stored count stays 2.
        state = send(event(at("2026-06-12T23:59:00")))
        assert state["numRowsDroppedByWatermark"] == 1
        assert latest[("2026-06-12", 823617, PITCHER)] == 2
    finally:
        query.stop()


# ---------------------------------------------------------------- the same pitch sent twice


def test_a_pitch_sent_twice_is_counted_once_in_the_counts_and_the_windows(spark, tmp_path):
    stream = FileStream(spark, tmp_path)
    baselines = spark.createDataFrame(
        [(PITCHER, "FF", 95.0)], "pitcher_id int, pitch_type string, baseline_speed double"
    )
    counts: dict[tuple, int] = {}
    windows: dict = {}

    def count_sink(batch, _batch_id):
        for r in batch.collect():
            counts[(r.game_pk, r.pitcher_id)] = r["count"]

    def window_sink(batch, _batch_id):
        for r in batch.collect():
            windows[utc(r.window_start)] = (r.pitches, r.tracked_pitches, r.avg_speed, r.is_alert)

    good, _ = parse(stream.raw)
    pitches = dedupe(good.withWatermark("event_time", "5 minutes"))
    queries = [
        day_counts(pitches)
        .writeStream.outputMode("update")
        .foreachBatch(count_sink)
        .option("checkpointLocation", str(tmp_path / "counts"))
        .start(),
        window_stats(with_baseline(pitches, baselines))
        .writeStream.outputMode("update")
        .foreachBatch(window_sink)
        .option("checkpointLocation", str(tmp_path / "windows"))
        .start(),
    ]

    def send(*values: str) -> int:
        stream.write(*values)
        for query in queries:
            query.processAllAvailable()
        ops = queries[0].lastProgress["stateOperators"]
        return sum(int(op["customMetrics"].get("numDroppedDuplicateRows", 0)) for op in ops)

    try:
        game = [event(t(f"23:16:{s:02d}"), speed=92.0) for s in (0, 10, 20, 30, 40)]  # 5 pitches, 3 mph down
        assert send(*game) == 0
        first_counts, first_windows = dict(counts), dict(windows)
        assert first_counts == {(823617, PITCHER): 5}
        assert all(w == (5, 5, pytest.approx(92.0), True) for w in first_windows.values())

        # The whole game again (a second replay) and one copy twice inside a single batch: nothing changes.
        assert send(*game, game[0]) == 6
        assert counts == first_counts and windows == first_windows

        # A genuinely new pitch still counts.
        send(event(t("23:16:50"), speed=92.0))
        assert counts == {(823617, PITCHER): 6}
    finally:
        for query in queries:
            query.stop()
