"""The streaming rules in plain Python: window membership, watermark lateness, and the velocity-drop alert.

The Spark job builds its expressions from these constants, and the unit tests and the late-data demo use the
functions to predict exactly what Spark should do.

Windows (event time): 10 minutes long, a new one every 2 minutes, aligned to the epoch like Spark's window():
[00:00, 00:10), [00:02, 00:12), ... So every pitch falls in exactly WINDOW / SLIDE = 5 overlapping windows.

Watermark: after each micro-batch Spark sets watermark = (max event_time seen so far) - WATERMARK. A window
whose end <= watermark is finalised and its state dropped; a later event can no longer change it. Lateness
is therefore decided PER WINDOW: an event 10 minutes behind the newest one is too late for the windows that
already closed, but still counts in any of its windows that end after the watermark.
"""

from datetime import datetime, timedelta, timezone

WINDOW = timedelta(minutes=10)
SLIDE = timedelta(minutes=2)
WATERMARK = timedelta(minutes=5)

# The per-game pitch count is grouped by "baseball day": a 1-day window starting at 10:00 UTC (6 a.m. Eastern).
# Checked on the 2025-2026 schedules in Bronze: every game played on its own date starts between 10:00 UTC and
# 02:15 UTC the next morning, so it ends hours before the next window opens. A suspended game (started one
# day, finished on a later one; 34 in 2025, 29 in 2026, incl. moved games) gets one row per day, by design.
DAY_START_UTC = timedelta(hours=10)

DROP_MPH = 2.0  # alert when the window's average is this far (or more) below the season baseline...
MIN_PITCHES = 5  # ...over at least this many pitches with a measured speed

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def window_starts(event_time: datetime, window: timedelta = WINDOW, slide: timedelta = SLIDE) -> list[datetime]:
    """Start of every sliding window containing event_time (start <= t < start + window), oldest first."""
    offset = (event_time - EPOCH) % slide
    latest = event_time - offset
    starts = []
    start = latest
    while start > event_time - window:
        starts.append(start)
        start -= slide
    return sorted(starts)


def baseball_day(event_time: datetime):
    """The date of the day window containing event_time (the US date the game was played)."""
    return (event_time - DAY_START_UTC).date()


def watermark(max_event_time: datetime, delay: timedelta = WATERMARK) -> datetime:
    return max_event_time - delay


def open_windows(event_time: datetime, max_event_time: datetime, window: timedelta = WINDOW) -> list[datetime]:
    """The windows of event_time that still accept it: those ending after the current watermark."""
    mark = watermark(max_event_time)
    return [s for s in window_starts(event_time, window) if s + window > mark]


def is_velocity_drop(avg_speed: float | None, baseline: float | None, tracked_pitches: int) -> bool:
    """A window is a velocity_drop when it has >= MIN_PITCHES measured pitches averaging >= DROP_MPH below
    the pitcher's season average for that pitch type. No baseline (a new pitch, or a pitcher without one)
    means no alert."""
    if avg_speed is None or baseline is None or tracked_pitches < MIN_PITCHES:
        return False
    return baseline - avg_speed >= DROP_MPH
