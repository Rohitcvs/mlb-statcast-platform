"""Hand-made events for the streaming demos, sent to the `pitches` topic next to a replay.

    python scripts/demos/inject_stream_events.py late --newest 2026-06-13T02:41:07Z
    python scripts/demos/inject_stream_events.py bad

late  three pitches from a synthetic pitcher (id 1, game_pk 1, so they can't be confused with real ones),
      3, 10 and 16 minutes of event time behind --newest, the newest event_time Spark has seen. Prints the
      windows rules.py says each should still reach (watermark = newest - 5 min).
bad   rows that must end up in pitches_dlq with a reason: not JSON, an unknown schema_version, a missing
      pitcher_id, an unparseable event_time, a string where an integer belongs.
"""

import argparse
import json
from datetime import timedelta

from pipeline.common import config
from pipeline.stream import rules
from pipeline.stream.events import SCHEMA_VERSION, parse_event_time
from pipeline.stream.replay_games import producer

SYNTHETIC = 1  # game_pk and pitcher_id of the late-data pitches
LATE_MINUTES = (3, 10, 16)


def pitch(event_time: str, pitch_number: int, **override) -> dict:
    record = {
        "schema_version": SCHEMA_VERSION,
        "game_pk": SYNTHETIC,
        "at_bat_index": 0,
        "pitch_number": pitch_number,
        "event_time": event_time,
        "pitcher_id": SYNTHETIC,
        "batter_id": SYNTHETIC,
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("kind", choices=["late", "bad"])
    parser.add_argument("--newest", help="newest event_time in the stream (late)")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    args = parser.parse_args()

    messages: list[bytes] = []
    if args.kind == "late":
        newest = parse_event_time(args.newest or "")
        if newest is None:
            parser.error("late needs --newest as ISO-8601 UTC, e.g. 2026-06-13T02:41:07Z")
        print(f"watermark = {iso(rules.watermark(newest))}")
        for n, minutes in enumerate(LATE_MINUTES, 1):
            at = newest - timedelta(minutes=minutes)
            messages.append(json.dumps(pitch(iso(at), n)).encode())
            reach = [iso(s)[11:16] for s in rules.open_windows(at, newest)]
            every = [iso(s)[11:16] for s in rules.window_starts(at)]
            print(f"{minutes:>2} min late ({iso(at)}): windows {every}; still open: {reach or 'none'}")
    else:
        messages = [
            b"{not json",
            json.dumps(pitch("2026-06-12T23:00:00Z", 101, schema_version=99)).encode(),
            json.dumps(pitch("2026-06-12T23:00:00Z", 102, pitcher_id=None)).encode(),
            json.dumps(pitch("half past seven", 103)).encode(),
            json.dumps(pitch("2026-06-12T23:00:00Z", 104, game_pk="one")).encode(),
        ]

    kafka = producer(args.bootstrap)
    for value in messages:
        kafka.produce(config.PITCHES_TOPIC, key=str(SYNTHETIC), value=value)
    left = kafka.flush(30)
    print(f"sent {len(messages) - left} of {len(messages)} {args.kind} message(s) to {config.PITCHES_TOPIC}")
    if left:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
