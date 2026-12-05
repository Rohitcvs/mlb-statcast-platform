"""MLB live feed (GUMBO JSON) -> one pitch event per pitch, plus rejects for the dead-letter topic.

Structure verified on real 2026 feeds (https://statsapi.mlb.com/api/v1.1/game/{gamePk}/feed/live):
    liveData.plays.allPlays[]                  one entry per plate appearance
        about.atBatIndex / inning / halfInning 0-based PA index, inning, "top" | "bottom"
        matchup.pitcher.id / matchup.batter.id
        playEvents[]                           pitches AND non-pitch events (pickoffs, step-offs, mound visits,
                                               substitutions, game advisories: type "action" / "pickoff" / ...)
            isPitch, pitchNumber, startTime    only isPitch events are pitches
            details.type.code                  pitch type (FF, SL, ...), the same codes as Savant's pitch_type
            details.description                "Called Strike", "In play, out(s)", ...
            pitchData.startSpeed               release speed (mph); pitchData.breaks.spinRate (rpm)

Validated against Gold for game 822727: 335 pitches in both, identical keys (Gold's at_bat_number =
atBatIndex + 1); pitcher and pitch type equal on 335, spin on 335, speed on 334 (one differs by 0.1 mph).

What counts as a bad event (-> dead-letter topic with a reason) is settled by what the rest of the pipeline
needs: an event must have its identity (game_pk, at_bat_index, pitch_number), a parseable event_time (to
place it in a window), and pitcher_id / batter_id. A pitch WITHOUT pitchData (no tracking) is still a real
pitch: Gold counts it too. It is kept with NULL speed and spin, so pitch counts reconcile, and it is left out
of the velocity averages.
"""

import json
from datetime import datetime

SCHEMA_VERSION = 1
REQUIRED = ("game_pk", "at_bat_index", "pitch_number", "event_time", "pitcher_id", "batter_id")
INT_FIELDS = ("game_pk", "at_bat_index", "pitch_number", "pitcher_id", "batter_id", "inning")


def parse_event_time(value) -> datetime | None:
    """ISO-8601 UTC timestamp as the feed writes it ("2026-06-12T23:16:01.123Z"); None if missing/invalid."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def to_event(game_pk, play: dict, pitch: dict) -> dict:
    """One isPitch playEvent -> the flat event published to Kafka (no validation here)."""
    about = play.get("about") or {}
    matchup = play.get("matchup") or {}
    details = pitch.get("details") or {}
    pitch_data = pitch.get("pitchData") or {}
    return {
        "schema_version": SCHEMA_VERSION,
        "game_pk": game_pk,
        "at_bat_index": about.get("atBatIndex"),
        "pitch_number": pitch.get("pitchNumber"),
        "event_time": pitch.get("startTime"),
        "pitcher_id": (matchup.get("pitcher") or {}).get("id"),
        "batter_id": (matchup.get("batter") or {}).get("id"),
        "pitch_type": (details.get("type") or {}).get("code"),
        "start_speed": pitch_data.get("startSpeed"),
        "spin_rate": (pitch_data.get("breaks") or {}).get("spinRate"),
        "description": details.get("description"),
        "inning": about.get("inning"),
        "half": about.get("halfInning"),
    }


def problems(event: dict) -> list[str]:
    """Why an event can't be processed; empty when it is fine."""
    found = [f"missing {name}" for name in REQUIRED if event.get(name) is None]
    for name in INT_FIELDS:
        value = event.get(name)
        if value is not None and (not isinstance(value, int) or isinstance(value, bool)):
            found.append(f"{name} is not an integer: {value!r}")
    if event.get("event_time") is not None and parse_event_time(event["event_time"]) is None:
        found.append(f"unparseable event_time: {event['event_time']!r}")
    for name in ("start_speed", "spin_rate"):
        value = event.get(name)
        if value is not None and (not isinstance(value, int | float) or isinstance(value, bool)):
            found.append(f"{name} is not a number: {value!r}")
    if event.get("schema_version") != SCHEMA_VERSION:
        found.append(f"unsupported schema_version {event.get('schema_version')!r}")
    return found


def reject(reason: str, stage: str, game_pk=None, payload=None) -> dict:
    """A dead-letter record: the reason, where it was rejected, and the original payload (never dropped)."""
    return {"reason": reason, "stage": stage, "game_pk": game_pk, "payload": payload}


def pitch_events(feed: dict) -> tuple[list[dict], list[dict]]:
    """All pitch events of one game feed, in feed order, and the rejects (each with a reason)."""
    game_pk = feed.get("gamePk")
    plays = ((feed.get("liveData") or {}).get("plays") or {}).get("allPlays")
    if not isinstance(plays, list):
        return [], [reject("feed has no liveData.plays.allPlays", "replayer", game_pk)]
    events, rejects = [], []
    for play in plays:
        for pitch in play.get("playEvents") or []:
            if not pitch.get("isPitch"):
                continue
            event = to_event(game_pk, play, pitch)
            found = problems(event)
            if found:
                rejects.append(reject("; ".join(found), "replayer", game_pk, event))
            else:
                events.append(event)
    return events, rejects


def replay_order(event: dict) -> tuple:
    """Event-time order across games; ties broken by the pitch's position in its game."""
    return (parse_event_time(event["event_time"]), event["game_pk"], event["at_bat_index"], event["pitch_number"])


def encode(record: dict) -> bytes:
    return json.dumps(record, separators=(",", ":")).encode()
