"""Replay finished games into Kafka as if they were live: one JSON event per pitch, in event-time order.

    python -m pipeline.stream.replay_games --game-pk 823617 822726 824425 --speed 60
    python -m pipeline.stream.replay_games --team CHC --start-date 2026-06-08 --end-date 2026-06-14 --speed 600

--speed 60 means one game-hour per wall-clock minute. Several games are merged into ONE timeline (sorted by
event_time), so concurrent games interleave the way they did that evening. Long idle stretches (between
games on different days) are capped at --max-gap seconds of wall time so a week replays in minutes.

Kafka basics, as used here:
- topic `pitches`, 6 partitions. A partition is an ordered, append-only log; Kafka only orders messages
  WITHIN a partition. The message key decides the partition: key = game_pk, so all pitches of one game land
  in one partition, in order, while different games spread over partitions and can be processed in
  parallel.
- the producer is idempotent (enable.idempotence, acks=all): if a send is retried after a network error the
  broker discards the duplicate, so each pitch is written once per run.
- partitioner murmur2_random: the same key -> partition mapping as the Java clients (and Spark), instead of
  librdkafka's CRC32 default.
- events that fail validation go to `pitches_dlq` with the reason; nothing is dropped silently.
"""

import argparse
import logging
import time
from collections import Counter
from datetime import date

import psycopg

from pipeline.common import config
from pipeline.common.dates import parse_date
from pipeline.stream.events import encode, parse_event_time, pitch_events, replay_order
from pipeline.stream.live_feed import FeedSource

log = logging.getLogger("replay")


def producer(bootstrap: str):
    from confluent_kafka import Producer  # imported here so the parsing code and its tests need no Kafka client

    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "partitioner": "murmur2_random",
            "linger.ms": 5,
            "client.id": "pitch-replayer",
        }
    )


def team_games(team: str, start: date, end: date) -> list[int]:
    """Game ids for one team (Gold's abbreviation, e.g. CHC) between two dates."""
    with psycopg.connect(config.postgres_conninfo()) as conn:
        rows = conn.execute(
            "SELECT game_pk FROM gold.dim_game WHERE %s IN (home_team, away_team) "
            "AND game_date BETWEEN %s AND %s ORDER BY game_date, game_pk",
            (team, start, end),
        ).fetchall()
    return [r[0] for r in rows]


def wall_delays(events: list[dict], speed: float, max_gap: float) -> list[float]:
    """Seconds to wait before each event: the event-time gap to the previous one / speed, capped at max_gap."""
    delays, previous = [], None
    for event in events:
        t = parse_event_time(event["event_time"])
        gap = 0.0 if previous is None else (t - previous).total_seconds() / speed
        delays.append(min(max(gap, 0.0), max_gap))
        previous = t
    return delays


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--game-pk", type=int, nargs="+", default=[])
    parser.add_argument("--team", help="Gold team abbreviation, with --start-date / --end-date")
    parser.add_argument("--start-date", type=parse_date)
    parser.add_argument("--end-date", type=parse_date)
    parser.add_argument("--speed", type=float, default=60.0, help="game seconds per wall second (default 60)")
    parser.add_argument("--max-gap", type=float, default=5.0, help="cap on any single wait, in wall seconds")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=config.PITCHES_TOPIC)
    parser.add_argument("--dlq-topic", default=config.DLQ_TOPIC)
    parser.add_argument("--dry-run", action="store_true", help="parse and report, send nothing")
    args = parser.parse_args()

    games = list(args.game_pk)
    if args.team:
        if not (args.start_date and args.end_date):
            parser.error("--team needs --start-date and --end-date")
        games += team_games(args.team, args.start_date, args.end_date)
    if not games:
        parser.error("give --game-pk or --team")

    source = FeedSource()
    events, rejects = [], []
    for game_pk in games:
        good, bad = pitch_events(source.get(game_pk))
        log.info("Game %s: %d pitch events, %d rejected", game_pk, len(good), len(bad))
        events += good
        rejects += bad
    events.sort(key=replay_order)
    delays = wall_delays(events, args.speed, args.max_gap)
    log.info(
        "Replaying %d pitches from %d game(s) at %gx (%s -> %s), about %.0f s; %d feed(s) downloaded",
        len(events),
        len(games),
        args.speed,
        events[0]["event_time"],
        events[-1]["event_time"],
        sum(delays),
        source.downloaded,
    )
    if args.dry_run:
        return

    delivered: Counter = Counter()
    game_partition: dict[str, int] = {}
    failed: list[str] = []

    def on_delivery(err, msg):
        if err is not None:
            failed.append(str(err))
        else:
            delivered[(msg.topic(), msg.partition())] += 1
            if msg.topic() == args.topic:
                game_partition[msg.key().decode()] = msg.partition()

    kafka = producer(args.bootstrap)
    for record in rejects:
        kafka.produce(args.dlq_topic, key=str(record["game_pk"]), value=encode(record), on_delivery=on_delivery)
    started = time.monotonic()
    for i, (event, delay) in enumerate(zip(events, delays, strict=True), 1):
        if delay:
            time.sleep(delay)
        kafka.produce(args.topic, key=str(event["game_pk"]), value=encode(event), on_delivery=on_delivery)
        kafka.poll(0)
        if i % 250 == 0:
            log.info("%d / %d sent, event time %s", i, len(events), event["event_time"])
    kafka.flush(30)

    by_partition = {p: n for (topic, p), n in sorted(delivered.items()) if topic == args.topic}
    log.info(
        "Done in %.0f s: %d events to %s by partition %s; %d to %s; %d delivery failures",
        time.monotonic() - started,
        sum(by_partition.values()),
        args.topic,
        by_partition,
        sum(n for (topic, _), n in delivered.items() if topic == args.dlq_topic),
        args.dlq_topic,
        len(failed),
    )
    log.info("Partition of each game (key = game_pk): %s", dict(sorted(game_partition.items())))
    if failed:
        raise SystemExit(f"{len(failed)} events were not delivered: {failed[:3]}")


if __name__ == "__main__":
    main()
