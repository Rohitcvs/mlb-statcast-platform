"""The streaming rules: window membership, watermark lateness and the velocity_drop alert."""

from datetime import datetime, timedelta, timezone

from pipeline.stream.rules import baseball_day, is_velocity_drop, open_windows, watermark, window_starts


def t(hhmmss: str) -> datetime:
    return datetime.fromisoformat(f"2026-06-12T{hhmmss}+00:00")


def test_every_pitch_is_in_five_sliding_windows():
    starts = window_starts(t("23:17:30"))
    assert starts == [t("23:08:00"), t("23:10:00"), t("23:12:00"), t("23:14:00"), t("23:16:00")]


def test_a_pitch_on_a_window_boundary_belongs_to_the_window_starting_there():
    starts = window_starts(t("23:18:00"))
    assert starts[0] == t("23:10:00") and starts[-1] == t("23:18:00") and len(starts) == 5
    assert t("23:08:00") not in starts  # [23:08, 23:18) ends just before the pitch


def test_watermark_is_newest_event_minus_five_minutes():
    assert watermark(t("23:40:00")) == t("23:35:00")


def test_three_minutes_late_is_counted_everywhere():
    newest = t("23:40:00")
    late = newest - timedelta(minutes=3)  # 23:37: all its windows end after 23:41 > watermark 23:35
    assert open_windows(late, newest) == window_starts(late)


def test_ten_minutes_late_only_reaches_windows_that_are_still_open():
    newest = t("23:40:00")
    late = newest - timedelta(minutes=10)  # 23:30, windows starting 23:22 ... 23:30
    assert window_starts(late) == [t("23:22:00"), t("23:24:00"), t("23:26:00"), t("23:28:00"), t("23:30:00")]
    # watermark 23:35: [23:22, 23:32) and [23:24, 23:34) are closed; the three ending after 23:35 still count it
    assert open_windows(late, newest) == [t("23:26:00"), t("23:28:00"), t("23:30:00")]


def test_more_than_fifteen_minutes_late_is_dropped_completely():
    newest = t("23:40:00")
    assert open_windows(newest - timedelta(minutes=16), newest) == []


def test_velocity_drop_rule():
    assert is_velocity_drop(93.0, 95.0, 5)  # exactly 2.0 mph over exactly 5 pitches
    assert not is_velocity_drop(93.1, 95.0, 5)  # 1.9 mph
    assert not is_velocity_drop(90.0, 95.0, 4)  # too few measured pitches
    assert not is_velocity_drop(90.0, None, 12)  # no season baseline for this pitch
    assert not is_velocity_drop(None, 95.0, 0)


def test_window_math_uses_utc_epoch_alignment():
    starts = window_starts(datetime(2026, 6, 12, 23, 17, 30, tzinfo=timezone.utc))
    assert all(s.minute % 2 == 0 and s.second == 0 for s in starts)


def test_a_night_game_stays_on_its_us_date_and_the_day_turns_at_10_utc():
    assert baseball_day(datetime.fromisoformat("2026-06-13T03:35:21+00:00")).isoformat() == "2026-06-12"
    assert baseball_day(datetime.fromisoformat("2026-06-13T09:59:59+00:00")).isoformat() == "2026-06-12"
    assert baseball_day(datetime.fromisoformat("2026-06-13T10:00:00+00:00")).isoformat() == "2026-06-13"
