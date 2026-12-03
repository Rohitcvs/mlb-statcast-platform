from datetime import date

import pytest

from pipeline.common.dates import date_range, incremental_window, next_watermark

SEASON_START = date(2026, 3, 25)


def test_incremental_rereads_watermark_day_and_two_before():
    start, end = incremental_window(date(2026, 5, 10), SEASON_START, today=date(2026, 5, 12))
    assert start == date(2026, 5, 8)  # 8th, 9th, 10th re-read for late Statcast corrections
    assert end == date(2026, 5, 11)  # yesterday; today's games may be in progress


def test_first_incremental_run_starts_at_season_start():
    assert incremental_window(None, SEASON_START, today=date(2026, 3, 28)) == (SEASON_START, date(2026, 3, 27))


def test_lookback_never_reaches_before_season_start():
    start, _ = incremental_window(date(2026, 3, 26), SEASON_START, today=date(2026, 3, 30))
    assert start == SEASON_START


def test_watermark_moves_forward_to_latest_processed_date():
    assert next_watermark(date(2026, 5, 1), [date(2026, 5, 2), date(2026, 5, 3)]) == date(2026, 5, 3)


def test_backfilling_old_dates_never_moves_watermark_backwards():
    assert next_watermark(date(2026, 9, 27), [date(2026, 3, 25), date(2026, 3, 26)]) == date(2026, 9, 27)


def test_watermark_unchanged_when_nothing_processed():
    assert next_watermark(date(2026, 5, 1), []) == date(2026, 5, 1)
    assert next_watermark(None, []) is None


def test_date_range_is_inclusive_and_rejects_reversed_ranges():
    assert date_range(date(2026, 4, 1), date(2026, 4, 3)) == [date(2026, 4, 1), date(2026, 4, 2), date(2026, 4, 3)]
    with pytest.raises(ValueError):
        date_range(date(2026, 4, 3), date(2026, 4, 1))
