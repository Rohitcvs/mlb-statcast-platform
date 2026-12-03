import json
from datetime import date

import pytest

from pipeline.extract.extract_statcast import RUN_MANIFEST_KEY, WATERMARK_KEY, run, savant_csv_url, validate_day_csv
from tests.conftest import FakeSession

HEADER = "pitch_type,game_date,pitcher,batter,game_pk,at_bat_number,pitch_number\n"


def csv_for(day: str, rows: int = 2) -> bytes:
    return (HEADER + "".join(f"FF,{day},1,2,9,1,{i + 1}\n" for i in range(rows))).encode()


def schedule(*days: str) -> bytes:
    games = [
        {"gamePk": i, "gameType": "R", "officialDate": d, "status": {"abstractGameState": "Final"}}
        for i, d in enumerate(days)
    ]
    return json.dumps({"dates": [{"date": g["officialDate"], "games": [g]} for g in games]}).encode()


class NoWait:
    def wait(self):
        pass


def test_savant_url_asks_for_exactly_one_regular_season_day():
    url = savant_csv_url(date(2026, 4, 1), 2026)
    assert url.startswith("https://baseballsavant.mlb.com/statcast_search/csv?")
    assert "game_date_gt=2026-04-01" in url and "game_date_lt=2026-04-01" in url
    assert "hfGT=R%7C" in url and "hfSea=2026%7C" in url and "type=details" in url


def test_validate_accepts_pitch_csv():
    assert validate_day_csv(csv_for("2026-04-01", 3), date(2026, 4, 1)) == 3


@pytest.mark.parametrize(
    "body, message",
    [
        (b"<html>Error</html>", "not a Statcast pitch CSV"),
        (csv_for("2026-04-02"), "row for 2026-04-02"),
    ],
)
def test_validate_rejects_bad_responses(body, message):
    with pytest.raises(ValueError, match=message):
        validate_day_csv(body, date(2026, 4, 1))


def test_validate_rejects_a_truncated_export(monkeypatch):
    monkeypatch.setattr("pipeline.extract.extract_statcast.SAVANT_ROW_CAP", 3)
    with pytest.raises(ValueError, match="truncated"):
        validate_day_csv(csv_for("2026-04-01", 3), date(2026, 4, 1))


def test_backfill_writes_hive_partitions_skips_off_days_and_sets_watermark(s3):
    session = FakeSession(
        {
            "schedule": schedule("2026-04-01", "2026-04-03"),
            "game_date_gt=2026-04-01": csv_for("2026-04-01"),
            "game_date_gt=2026-04-03": csv_for("2026-04-03"),
        }
    )
    days = run(s3, session, 2026, date(2026, 4, 1), date(2026, 4, 3), date(2026, 12, 1), NoWait())

    assert days == [date(2026, 4, 1), date(2026, 4, 3)]
    assert not any("game_date_gt=2026-04-02" in u for u in session.requested)  # no games -> no request
    assert ("bronze", "statcast/game_date=2026-04-01/statcast.csv") in s3.objects
    assert s3.json("bronze", WATERMARK_KEY)["last_game_date"] == "2026-04-03"
    assert s3.json("bronze", RUN_MANIFEST_KEY)["dates"] == ["2026-04-01", "2026-04-03"]


def test_incremental_run_rereads_lookback_window_from_watermark(s3):
    s3.put_object("bronze", WATERMARK_KEY, json.dumps({"last_game_date": "2026-04-03"}).encode())
    days_with_games = ["2026-03-31", "2026-04-01", "2026-04-02", "2026-04-03", "2026-04-04"]
    session = FakeSession({"schedule": schedule(*days_with_games)} | {f"gt={d}": csv_for(d) for d in days_with_games})

    days = run(s3, session, 2026, None, None, today=date(2026, 4, 5), pacer=NoWait())

    assert days == [date(2026, 4, 1), date(2026, 4, 2), date(2026, 4, 3), date(2026, 4, 4)]
    assert s3.json("bronze", WATERMARK_KEY)["last_game_date"] == "2026-04-04"


def test_watermark_does_not_move_when_any_day_fails(s3):
    s3.put_object("bronze", WATERMARK_KEY, json.dumps({"last_game_date": "2026-03-31"}).encode())
    session = FakeSession(
        {
            "schedule": schedule("2026-04-01", "2026-04-02"),
            "game_date_gt=2026-04-01": csv_for("2026-04-01"),
            "game_date_gt=2026-04-02": b"<html>Service unavailable</html>",
        }
    )
    with pytest.raises(ValueError):
        run(s3, session, 2026, date(2026, 4, 1), date(2026, 4, 2), date(2026, 12, 1), NoWait())
    assert s3.json("bronze", WATERMARK_KEY)["last_game_date"] == "2026-03-31"


def test_game_day_with_no_pitches_fails_instead_of_writing_an_empty_file(s3):
    session = FakeSession({"schedule": schedule("2026-04-01"), "game_date_gt=2026-04-01": HEADER.encode()})
    with pytest.raises(ValueError, match="no pitches"):
        run(s3, session, 2026, date(2026, 4, 1), date(2026, 4, 1), date(2026, 12, 1), NoWait())
    assert ("bronze", WATERMARK_KEY) not in s3.objects
