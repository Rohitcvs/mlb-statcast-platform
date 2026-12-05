"""Live feed -> pitch events, on a trimmed real feed (game 822727, its first 3 plate appearances)."""

import copy
import json
from pathlib import Path

import pytest

from pipeline.stream.events import SCHEMA_VERSION, pitch_events, problems, replay_order
from pipeline.stream.replay_games import wall_delays

FEED = json.loads((Path(__file__).parent / "fixtures" / "live_feed_822727_first3.json").read_text())


@pytest.fixture
def feed():
    return copy.deepcopy(FEED)


def test_only_pitches_become_events(feed):
    events, rejects = pitch_events(feed)
    # 11 playEvents: 7 pitches and 4 non-pitch actions (game advisories, a mound visit)
    assert len(events) == 7 and rejects == []
    assert [(e["at_bat_index"], e["pitch_number"]) for e in events] == [
        (0, 1),
        (1, 1),
        (1, 2),
        (1, 3),
        (1, 4),
        (2, 1),
        (2, 2),
    ]


def test_event_fields_come_from_the_feed(feed):
    first = pitch_events(feed)[0][0]
    assert first == {
        "schema_version": SCHEMA_VERSION,
        "game_pk": 822727,
        "at_bat_index": 0,
        "pitch_number": 1,
        "event_time": "2026-06-03T17:06:51.177Z",
        "pitcher_id": 674841,
        "batter_id": 681715,
        "pitch_type": "FF",
        "start_speed": 92.0,
        "spin_rate": 2384,
        "description": "In play, out(s)",
        "inning": 1,
        "half": "top",
    }


def test_missing_pitch_data_is_kept_with_null_speed(feed):
    """An untracked pitch is still a pitch (Gold counts it), so it is not a dead letter."""
    pitch = feed["liveData"]["plays"]["allPlays"][1]["playEvents"][0]
    del pitch["pitchData"]
    del pitch["details"]["type"]
    events, rejects = pitch_events(feed)
    assert rejects == [] and len(events) == 7
    untracked = events[1]
    assert (untracked["start_speed"], untracked["spin_rate"], untracked["pitch_type"]) == (None, None, None)


def test_incomplete_and_malformed_pitches_are_rejected_with_reasons(feed):
    plays = feed["liveData"]["plays"]["allPlays"]
    del plays[1]["playEvents"][1]["startTime"]
    plays[2]["playEvents"][0]["startTime"] = "yesterday"
    del plays[2]["matchup"]["pitcher"]
    events, rejects = pitch_events(feed)
    assert len(events) == 4
    reasons = sorted(r["reason"] for r in rejects)
    assert reasons == [
        "missing event_time",
        "missing pitcher_id",
        "missing pitcher_id; unparseable event_time: 'yesterday'",
    ]
    assert all(r["stage"] == "replayer" and r["game_pk"] == 822727 and r["payload"] for r in rejects)


def test_a_feed_without_plays_is_one_reject():
    events, rejects = pitch_events({"gamePk": 1, "liveData": {}})
    assert events == [] and rejects[0]["reason"] == "feed has no liveData.plays.allPlays"


def test_type_problems_are_reported():
    event = {
        "schema_version": 2,
        "game_pk": "823617",
        "at_bat_index": 0,
        "pitch_number": 1,
        "event_time": "2026-06-12T23:16:01Z",
        "pitcher_id": 1,
        "batter_id": 2,
        "start_speed": "fast",
    }
    assert problems(event) == [
        "game_pk is not an integer: '823617'",
        "start_speed is not a number: 'fast'",
        "unsupported schema_version 2",
    ]


def test_replay_order_interleaves_games_by_event_time():
    a = {"game_pk": 2, "at_bat_index": 0, "pitch_number": 1, "event_time": "2026-06-12T23:00:05Z"}
    b = {"game_pk": 1, "at_bat_index": 9, "pitch_number": 3, "event_time": "2026-06-12T23:00:01.500Z"}
    assert sorted([a, b], key=replay_order) == [b, a]


def test_wall_delays_scale_with_speed_and_cap_idle_gaps():
    times = ["2026-06-12T23:00:00Z", "2026-06-12T23:01:00Z", "2026-06-13T23:00:00Z"]
    events = [{"event_time": t} for t in times]
    assert wall_delays(events, speed=60, max_gap=5) == [0.0, 1.0, 5.0]
