"""Report batching with HTTP boundaries stubbed to avoid credentials and network access."""

import gzip
import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from databricks.labs.community_connector.sources.amazon_ads import amazon_ads
from databricks.labs.community_connector.sources.amazon_ads.amazon_ads import (
    AmazonAdsLakeflowConnect,
)


@pytest.fixture
def report_reader(monkeypatch):
    connector = AmazonAdsLakeflowConnect({})
    connector._init_ts = datetime(2026, 12, 7, tzinfo=timezone.utc)
    requests = []

    def request(method, path, profile_id=None, **kwargs):
        requests.append((method, path, profile_id, kwargs))
        if path == "/v2/profiles":
            payload = [{"profileId": 1}, {"profileId": 2}]
        elif method == "POST":
            body = json.loads(kwargs["data"])
            payload = {"reportId": f"{profile_id}:{body['startDate']}:{body['endDate']}"}
        else:
            payload = {"status": "COMPLETED", "url": path.rsplit("/", 1)[1]}
        return SimpleNamespace(status_code=200, json=lambda: payload)

    def download(url, **_kwargs):
        _, since, until = url.split(":")
        rows = [{"date": since}, {"date": until}]
        return SimpleNamespace(status_code=200, content=gzip.compress(json.dumps(rows).encode()))

    monkeypatch.setattr(connector, "_request", request)
    monkeypatch.setattr(amazon_ads.requests, "get", download)
    return connector, requests


def test_lookback_applies_once_per_trigger(report_reader):
    connector, calls = report_reader
    options = {"window_days": "2", "report_chunk_days": "2"}
    rows, first = connector.read_table(
        "sp_campaigns_report_daily", {"cursor": "2026-12-02"}, options
    )
    assert list(rows) == [
        {"date": day, "profileId": profile}
        for profile in (1, 2)
        for day in ("2026-11-30", "2026-12-01")
    ]
    assert first["cursor"] == "2026-12-01"
    rows, second = connector.read_table("sp_campaigns_report_daily", first, options)
    assert {row["date"] for row in rows} == {"2026-12-02", "2026-12-03"}
    assert second["cursor"] == "2026-12-03"
    starts = [json.loads(call[3]["data"])["startDate"] for call in calls if call[0] == "POST"]
    assert starts == ["2026-11-30", "2026-11-30", "2026-12-02", "2026-12-02"]


def test_caught_up_returns_same_offset_after_first_read(report_reader):
    connector, calls = report_reader
    rows, offset = connector.read_table("sp_campaigns_report_daily", {"cursor": "2026-12-06"}, {})
    assert list(rows)
    assert offset["cursor"] == "2026-12-06"
    count = len(calls)
    rows, unchanged = connector.read_table("sp_campaigns_report_daily", offset, {})
    assert list(rows) == []
    assert unchanged is offset
    assert len(calls) == count


def test_cap_finishes_all_profiles_in_chunk_before_advancing(report_reader):
    connector, calls = report_reader
    options = {"start_date": "2026-12-01", "report_chunk_days": "2", "max_records_per_batch": "1"}
    rows, offset = connector.read_table("sp_campaigns_report_daily", {}, options)
    assert list(rows) == [
        {"date": day, "profileId": profile}
        for profile in (1, 2)
        for day in ("2026-12-01", "2026-12-02")
    ]
    assert offset["cursor"] == "2026-12-02"
    assert len([call for call in calls if call[0] == "POST"]) == 2
    rows, offset = connector.read_table("sp_campaigns_report_daily", offset, options)
    assert {row["date"] for row in rows} == {"2026-12-03", "2026-12-04"}
    assert offset["cursor"] == "2026-12-04"


def test_submits_all_profiles_before_polling_and_polls_each_before_sleep(
    report_reader, monkeypatch
):
    connector, calls = report_reader
    request = connector._request
    polls = {}
    events = []

    def pending_once(method, path, profile_id=None, **kwargs):
        events.append((method, profile_id))
        response = request(method, path, profile_id, **kwargs)
        if method == "GET" and profile_id is not None:
            polls[profile_id] = polls.get(profile_id, 0) + 1
            if polls[profile_id] == 1:
                return SimpleNamespace(status_code=200, json=lambda: {"status": "PROCESSING"})
        return response

    monkeypatch.setattr(connector, "_request", pending_once)
    monkeypatch.setattr(amazon_ads.time, "sleep", lambda seconds: events.append(("sleep", seconds)))
    rows, offset = connector.read_table(
        "sp_campaigns_report_daily", {}, {"start_date": "2026-12-06"}
    )
    assert list(rows) == [
        {"date": "2026-12-06", "profileId": profile} for profile in (1, 2) for _ in range(2)
    ]
    assert events == [
        ("GET", None),
        ("POST", 1),
        ("POST", 2),
        ("GET", 1),
        ("GET", 2),
        ("sleep", 30.0),
        ("GET", 1),
        ("GET", 2),
    ]
    assert offset["cursor"] == "2026-12-06"


@pytest.mark.parametrize("status,error", [("FAILED", RuntimeError), ("PROCESSING", TimeoutError)])
def test_report_failure_or_timeout_does_not_return_an_offset(
    report_reader, monkeypatch, status, error
):
    connector, _ = report_reader
    request = connector._request

    def unfinished(method, path, profile_id=None, **kwargs):
        if method == "GET" and profile_id is not None:
            return SimpleNamespace(
                status_code=200, json=lambda: {"status": status, "failureReason": "bad report"}
            )
        return request(method, path, profile_id, **kwargs)

    monkeypatch.setattr(connector, "_request", unfinished)
    with pytest.raises(error):
        connector.read_table("sp_campaigns_report_daily", {}, {"report_timeout_seconds": "0"})
