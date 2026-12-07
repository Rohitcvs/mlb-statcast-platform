"""Recompute every velocity window and alert from the live feeds in plain Python, and compare with Spark's tables.

    docker compose --profile streaming run --rm -T --no-deps --entrypoint python -v ./scripts:/app/scripts \
        replay scripts/validation/recompute_stream_windows.py --game-pk 823617 822726 824425

An independent check of the streaming job: no Spark, no Kafka. The feeds come from the Bronze cache, the
windows and the alert rule from pipeline/stream/rules.py, the baselines from marts.mart_pitch_arsenal. Every
window must exist on both sides with the same pitch count, tracked count and average speed, and the alert
sets must be identical. Exits 1 on any difference.
"""

import argparse
from collections import defaultdict

import psycopg

from pipeline.common import config
from pipeline.stream import rules
from pipeline.stream.events import parse_event_time, pitch_events
from pipeline.stream.live_feed import FeedSource


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--game-pk", type=int, nargs="+", required=True)
    parser.add_argument("--season", type=int, default=config.SEASON)
    args = parser.parse_args()

    source = FeedSource()
    speeds = defaultdict(list)  # (pitcher, pitch type, window start) -> start_speed of every pitch (None = untracked)
    for game_pk in args.game_pk:
        for event in pitch_events(source.get(game_pk))[0]:
            for start in rules.window_starts(parse_event_time(event["event_time"])):
                speeds[(event["pitcher_id"], event["pitch_type"] or "UN", start)].append(event["start_speed"])

    with psycopg.connect(config.postgres_conninfo()) as conn:
        baselines = dict(
            ((p, t), b)
            for p, t, b in conn.execute(
                "SELECT player_id::int, pitch_type, avg_velo::float8 FROM marts.mart_pitch_arsenal WHERE season = %s",
                (args.season,),
            )
        )
        spark = {
            (p, t, s): (n, tracked, avg)
            for p, t, s, n, tracked, avg in conn.execute(
                "SELECT pitcher_id, pitch_type, window_start, pitches, tracked_pitches, avg_speed "
                "FROM stream.pitcher_velocity_windows WHERE game_pk = ANY(%s)",
                (args.game_pk,),
            )
        }
        spark_alerts = set(
            conn.execute(
                "SELECT pitcher_id, pitch_type, window_start FROM stream.velocity_alerts WHERE game_pk = ANY(%s)",
                (args.game_pk,),
            ).fetchall()
        )

    alerts, differences = set(), 0
    for key, values in speeds.items():
        tracked = [v for v in values if v is not None]
        avg = sum(tracked) / len(tracked) if tracked else None
        if rules.is_velocity_drop(avg, baselines.get(key[:2]), len(tracked)):
            alerts.add(key)
        n, n_tracked, spark_avg = spark.get(key, (None, None, None))
        same_avg = (avg is None and spark_avg is None) or (
            avg is not None and spark_avg is not None and abs(avg - spark_avg) < 1e-9
        )
        if n != len(values) or n_tracked != len(tracked) or not same_avg:
            differences += 1

    only_one_side = len(set(speeds) ^ set(spark))
    print(
        f"windows: python {len(speeds)}, spark {len(spark)}, on one side only {only_one_side}, "
        f"value differences {differences}"
    )
    print(f"alerts:  python {len(alerts)}, spark {len(spark_alerts)}, identical {alerts == spark_alerts}")
    ok = only_one_side == 0 and differences == 0 and alerts == spark_alerts
    print("MATCH" if ok else "MISMATCH")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
