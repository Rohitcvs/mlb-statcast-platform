"""Hand-made events for the streaming demos, sent to the `pitches` topic next to a replay.

    python scripts/demos/inject_stream_events.py late --newest 2026-06-13T03:35:21.447Z
    python scripts/demos/inject_stream_events.py bad
    python scripts/demos/inject_stream_events.py close-day --newest 2026-06-13T03:35:21.447Z
    python scripts/demos/inject_stream_events.py cleanup

Every hand-made pitch uses the reserved ids game_pk = pitcher_id = batter_id = -1 (no MLB id is negative). The
script deletes the stream rows for those ids when it finishes (--keep to look at them), so the demo leaves no
trace in stream.*. Rows that reach the pitches_dlq topic stay there: a Kafka topic is an append-only log.

late       three pitches 3, 10 and 16 minutes of event time behind --newest (the newest event_time Spark has
           seen). Waits for Spark, then compares the windows that counted them with rules.open_windows and
           exits 1 on any difference.
bad        rows that must end up in pitches_dlq with a reason: not JSON, an unknown schema_version, a missing
           pitcher_id, an unparseable event_time, a string where an integer belongs.
close-day  one pitch just after the next baseball-day boundary (10:00 UTC) + the watermark, so the per-game
           count query can drop the finished day's state (watch "state rows" in the spark log).
cleanup    only delete the reserved-id rows.
"""

import argparse
import json
import time
from datetime import timedelta

import psycopg

from pipeline.common import config
from pipeline.stream import rules
from pipeline.stream.events import SCHEMA_VERSION, parse_event_time
from pipeline.stream.replay_games import producer

TEST_ID = -1  # reserved game_pk / pitcher_id / batter_id for hand-made events
LATE_MINUTES = (3, 10, 16)
CLEANUP = (
    "DELETE FROM stream.pitcher_velocity_windows WHERE pitcher_id = %(id)s OR game_pk = %(id)s",
    "DELETE FROM stream.velocity_alerts WHERE pitcher_id = %(id)s OR game_pk = %(id)s",
    "DELETE FROM stream.pitcher_game_pitches WHERE pitcher_id = %(id)s OR game_pk = %(id)s",
)


def pitch(event_time: str, pitch_number: int, **override) -> dict:
    record = {
        "schema_version": SCHEMA_VERSION,
        "game_pk": TEST_ID,
        "at_bat_index": 0,
        "pitch_number": pitch_number,
        "event_time": event_time,
        "pitcher_id": TEST_ID,
        "batter_id": TEST_ID,
        "pitch_type": "FF",
        "start_speed": 80.0,
        "spin_rate": 2000.0,
        "description": "Ball",
        "inning": 1,
        "half": "top",
    }
    record.update(override)
    return record


def iso(value) -> str:
    return value.isoformat().replace("+00:00", "Z")


def hhmm(values) -> list[str]:
    return [iso(v)[11:16] for v in values]


def send(bootstrap: str, messages: list[bytes]) -> None:
    kafka = producer(bootstrap)
    for value in messages:
        kafka.produce(config.PITCHES_TOPIC, key=str(TEST_ID), value=value)
    left = kafka.flush(30)
    print(f"sent {len(messages) - left} of {len(messages)} message(s) to {config.PITCHES_TOPIC}")
    if left:
        raise SystemExit(1)


def cleanup() -> None:
    with psycopg.connect(config.postgres_conninfo()) as conn:
        deleted = [conn.execute(statement, {"id": TEST_ID}).rowcount for statement in CLEANUP]
    print(f"cleanup: deleted {deleted[0]} window, {deleted[1]} alert and {deleted[2]} count rows (id {TEST_ID})")


def wait_for_count_row(seconds: float) -> None:
    """The count query writes separately from the windows query: wait for its row so cleanup catches it too."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        with psycopg.connect(config.postgres_conninfo()) as conn:
            if conn.execute("SELECT 1 FROM stream.pitcher_game_pitches WHERE game_pk = %s", (TEST_ID,)).fetchone():
                return
        time.sleep(2)
    print("note: no count row appeared for the reserved game (nothing to clean there)")


def windows_seen() -> dict:
    with psycopg.connect(config.postgres_conninfo()) as conn:
        rows = conn.execute(
            "SELECT window_start, pitches FROM stream.pitcher_velocity_windows WHERE pitcher_id = %s", (TEST_ID,)
        ).fetchall()
    return dict(rows)


def late(args) -> int:
    newest = parse_event_time(args.newest or "")
    if newest is None:
        raise SystemExit("late needs --newest as ISO-8601 UTC, e.g. 2026-06-13T03:35:21.447Z")
    print(f"watermark = newest - {rules.WATERMARK} = {iso(rules.watermark(newest))}")
    expected: dict = {}
    messages = []
    for n, minutes in enumerate(LATE_MINUTES, 1):
        at = newest - timedelta(minutes=minutes)
        messages.append(json.dumps(pitch(iso(at), n)).encode())
        reach = rules.open_windows(at, newest)
        for start in reach:
            expected[start] = expected.get(start, 0) + 1
        print(f"{minutes:>2} min late ({iso(at)}): windows {hhmm(rules.window_starts(at))}; open: {hhmm(reach)}")
    send(args.bootstrap, messages)

    deadline = time.monotonic() + args.wait
    seen = windows_seen()
    while seen != expected and time.monotonic() < deadline:
        time.sleep(2)
        seen = windows_seen()
    print("Spark counted them in:", {k: v for k, v in sorted((iso(s)[11:16], n) for s, n in seen.items())})
    print("rules.py predicted   :", {k: v for k, v in sorted((iso(s)[11:16], n) for s, n in expected.items())})
    print("MATCH" if seen == expected else "MISMATCH")
    return 0 if seen == expected else 1


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("kind", choices=["late", "bad", "close-day", "cleanup"])
    parser.add_argument("--newest", help="newest event_time in the stream (late, close-day)")
    parser.add_argument("--wait", type=float, default=90, help="seconds to wait for Spark (late)")
    parser.add_argument("--keep", action="store_true", help="leave the reserved-id rows in stream.*")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    args = parser.parse_args()

    status = 0
    if args.kind == "late":
        status = late(args)
    elif args.kind == "bad":
        send(
            args.bootstrap,
            [
                b"{not json",
                json.dumps(pitch("2026-06-12T23:00:00Z", 101, schema_version=99)).encode(),
                json.dumps(pitch("2026-06-12T23:00:00Z", 102, pitcher_id=None)).encode(),
                json.dumps(pitch("half past seven", 103)).encode(),
                json.dumps(pitch("2026-06-12T23:00:00Z", 104, game_pk="one")).encode(),
            ],
        )
    elif args.kind == "close-day":
        newest = parse_event_time(args.newest or "")
        if newest is None:
            raise SystemExit("close-day needs --newest")
        day_end = newest - (newest - rules.EPOCH - rules.DAY_START_UTC) % timedelta(days=1) + timedelta(days=1)
        at = day_end + rules.WATERMARK + timedelta(minutes=1)
        print(
            f"baseball day {rules.baseball_day(newest)} ends {iso(day_end)}; "
            f"a pitch at {iso(at)} moves the watermark past it"
        )
        send(args.bootstrap, [json.dumps(pitch(iso(at), 201)).encode()])
    if args.kind in ("late", "close-day") and not args.keep:
        wait_for_count_row(args.wait)
    if args.kind != "bad" and not args.keep:
        cleanup()
    raise SystemExit(status)


if __name__ == "__main__":
    main()
