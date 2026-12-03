"""Pure date logic for incremental extraction. No I/O here, so it is easy to unit test."""

from datetime import date, timedelta

# Statcast rows are corrected after games (pitch classifications, exit velocities, scoring changes),
# so every incremental run re-reads the watermark day and the two days before it.
LOOKBACK_DAYS = 3


def incremental_window(watermark: date | None, season_start: date, today: date) -> tuple[date, date]:
    """Dates an incremental run should cover (inclusive).

    Start: LOOKBACK_DAYS days ending at the watermark (or the season start on the very first run).
    End: yesterday, because today's games may still be in progress.
    """
    if watermark is None:
        start = season_start
    else:
        start = max(season_start, watermark - timedelta(days=LOOKBACK_DAYS - 1))
    return start, today - timedelta(days=1)


def next_watermark(current: date | None, processed: list[date]) -> date | None:
    """Watermark after a successful run. It never moves backwards, so backfilling old dates is harmless."""
    candidates = [d for d in [current, *processed] if d is not None]
    return max(candidates) if candidates else None


def parse_date(value: str) -> date:
    return date.fromisoformat(value)


def date_range(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError(f"end date {end} is before start date {start}")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]
