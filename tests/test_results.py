"""Check-result model, run summary and optional Slack alerting (no network)."""

import pytest

from pipeline.quality.results import CheckResult, alert_text, alert_worthy, send_alert, summarize


def result(status, subject="2026-04-01", name="volume.day_pitches", severity="warn"):
    return CheckResult(name, "gold", subject, severity, status, observed="x")


def test_invalid_values_are_rejected():
    with pytest.raises(ValueError):
        CheckResult("c", "platinum", "s", "warn", "pass")
    with pytest.raises(ValueError):
        CheckResult("c", "gold", "s", "warn", "fail")  # a warn-severity check can't fail


def test_only_failures_and_new_warnings_are_alerted():
    results = [
        result("warn", "2026-04-01"),  # was already warning: not new
        result("warn", "2026-04-02"),  # new
        result("pass", "2026-04-03"),
        result("fail", "2026-04-04", name="completeness.missing_games", severity="error"),
    ]
    previous = {("volume.day_pitches", "2026-04-01"): "warn", ("volume.day_pitches", "2026-04-02"): "pass"}
    assert [r.subject for r in alert_worthy(results, previous)] == ["2026-04-02", "2026-04-04"]


class FakeSession:
    def __init__(self, fail=False):
        self.posts, self.fail = [], fail

    def post(self, url, json, timeout):
        self.posts.append((url, json))
        if self.fail:
            raise ConnectionError("slack is down")
        return self

    def raise_for_status(self):
        pass


def test_without_a_webhook_alerts_are_only_logged():
    session = FakeSession()
    assert send_alert([result("warn")], "run-1", session=session, webhook_url="") is False
    assert session.posts == []


def test_with_a_webhook_a_short_summary_is_posted():
    session = FakeSession()
    items = [result("fail", name="completeness.missing_games", severity="error"), result("warn")]
    assert send_alert(items, "abcdef123456", session=session, webhook_url="https://hooks.example/x") is True
    url, payload = session.posts[0]
    assert url == "https://hooks.example/x"
    assert payload["text"].startswith("Statcast data quality: 1 failing, 1 new warning(s) (run abcdef12)")


def test_a_failing_webhook_never_breaks_the_run():
    assert send_alert([result("warn")], "r", session=FakeSession(fail=True), webhook_url="https://x") is False


def test_long_alerts_are_truncated_with_a_query_hint():
    text = alert_text([result("warn", str(i)) for i in range(20)], "run-1", limit=3)
    assert "... and 17 more" in text and "dq.latest" in text


def test_summary_counts_statuses_per_check():
    text = summarize([result("pass"), result("warn", "b"), result("skip", "c")])
    assert "volume.day_pitches" in text and "    1     1     0     1" in text
