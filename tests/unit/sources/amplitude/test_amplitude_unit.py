import gzip
import io
import json
import zipfile
from unittest.mock import Mock, patch

import pytest
from requests import PreparedRequest
from requests.exceptions import ChunkedEncodingError, RequestException

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

from databricks.labs.community_connector.sources.amplitude import amplitude as amplitude_module
from databricks.labs.community_connector.sources.amplitude.amplitude import (
    AmplitudeLakeflowConnect,
)
from databricks.labs.community_connector.sources.amplitude.amplitude_schemas import (
    INITIAL_BACKOFF,
    MAX_RETRIES,
)


def _connector() -> AmplitudeLakeflowConnect:
    return AmplitudeLakeflowConnect(
        {
            "api_key": "test-api-key",
            "secret_key": "test-secret-key",
        }
    )


def _mock_response(status_code: int, text: str = "", headers: dict | None = None) -> Mock:
    resp = Mock()
    resp.status_code = status_code
    resp.text = text
    resp.headers = headers or {}
    return resp


def _make_export_zip(rows: list[dict]) -> bytes:
    return _make_export_zip_lines([json.dumps(row) for row in rows])


def _make_export_zip_lines(lines: list[str]) -> bytes:
    gz_buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=gz_buffer, mode="wb") as gz:
        for line in lines:
            gz.write((line + "\n").encode("utf-8"))
    gz_bytes = gz_buffer.getvalue()

    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("events_0.json.gz", gz_bytes)
    return zip_buffer.getvalue()


def _mock_export_response(content: bytes, step: int = 7) -> Mock:
    """A 200 Export response whose body arrives in small chunks."""
    resp = _mock_response(200)
    resp.iter_content = lambda chunk_size=1: iter(
        content[i : i + step] for i in range(0, len(content), step)
    )
    return resp


def _spy_on_spool() -> tuple[list, object]:
    """Patch _spool_response to record each spooled body it returns."""
    spooled = []
    real_spool = AmplitudeLakeflowConnect._spool_response

    def spy(resp):
        body = real_spool(resp)
        spooled.append(body)
        return body

    return spooled, patch.object(AmplitudeLakeflowConnect, "_spool_response", side_effect=spy)


def test_iter_export_body_reads_zip_of_gzip_ndjson():
    rows = [{"uuid": "u1"}, {"uuid": "u2"}]
    body = io.BytesIO(_make_export_zip(rows))

    assert list(AmplitudeLakeflowConnect._iter_export_body(body)) == rows
    assert body.closed


def test_request_with_retry_retries_network_error_then_succeeds():
    connector = _connector()
    ok = _mock_response(200)

    with (
        patch(
            "databricks.labs.community_connector.sources.amplitude.amplitude.requests.get",
            side_effect=[RequestException("temporary network issue"), ok],
        ) as mocked_get,
        patch("databricks.labs.community_connector.sources.amplitude.amplitude.time.sleep") as mocked_sleep,
    ):
        resp = connector._request_with_retry("/api/2/events/list")

    assert resp is ok
    assert mocked_get.call_count == 2
    mocked_sleep.assert_called_once_with(INITIAL_BACKOFF)


def test_request_with_retry_respects_retry_after_header():
    connector = _connector()
    throttled = _mock_response(429, headers={"Retry-After": "3"})
    ok = _mock_response(200)

    with (
        patch(
            "databricks.labs.community_connector.sources.amplitude.amplitude.requests.get",
            side_effect=[throttled, ok],
        ),
        patch("databricks.labs.community_connector.sources.amplitude.amplitude.time.sleep") as mocked_sleep,
    ):
        connector._request_with_retry("/api/2/events/list")

    mocked_sleep.assert_called_once_with(3.0)


def test_request_with_retry_raises_after_repeated_network_errors():
    connector = _connector()

    with patch(
        "databricks.labs.community_connector.sources.amplitude.amplitude.requests.get",
        side_effect=RequestException("network down"),
    ):
        with pytest.raises(RuntimeError, match="failed after"):
            connector._request_with_retry("/api/2/events/list")


def test_read_events_advances_cursor_by_window():
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    resp_404 = _mock_response(404)

    with patch.object(connector, "_request_with_retry", return_value=resp_404) as mocked_request:
        records, offset = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"},
            {"window_hours": "6"},
        )

    assert list(records) == []
    # Cursor advances one hour past the inclusive window end (06:00) so the next
    # window starts at 07:00 and does not re-fetch the boundary hour. The query
    # itself still ends at the inclusive 06:00 boundary.
    assert offset == {"cursor": "2026-06-20T07:00:00+00:00"}
    mocked_request.assert_called_once_with(
        "/api/2/export",
        params={"start": "20260620T00", "end": "20260620T06"},
        stream=True,
        timeout=120,
    )


def test_read_events_streams_export_body_lazily():
    """A 200 window returns a lazy iterator over the spooled body, not a list,
    so a large window never holds every event in memory at once."""
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    rows = [{"uuid": f"u{i}", "event_type": "page_view"} for i in range(500)]
    resp = _mock_export_response(_make_export_zip(rows))
    spooled, spy = _spy_on_spool()

    with spy, patch.object(connector, "_request_with_retry", return_value=resp):
        records, offset = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"}, {"window_hours": "1"}
        )

    assert next(records) == rows[0]
    assert not spooled[0].closed
    assert list(records) == rows[1:]
    assert spooled[0].closed
    assert offset == {"cursor": "2026-06-20T02:00:00+00:00"}


def _corrupt_export_response() -> Mock:
    """A 200 Export response whose third NDJSON line is not valid JSON."""
    lines = [json.dumps({"uuid": "u0"}), json.dumps({"uuid": "u1"}), "{not json"]
    return _mock_export_response(_make_export_zip_lines(lines))


def test_read_events_defers_parsing_until_records_are_consumed():
    """Eager parsing would raise inside _read_events; lazy parsing yields the
    good rows first and raises only when the corrupt line is reached."""
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"

    with patch.object(connector, "_request_with_retry", return_value=_corrupt_export_response()):
        records, _ = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"}, {"window_hours": "1"}
        )

    assert next(records) == {"uuid": "u0"}
    assert next(records) == {"uuid": "u1"}
    with pytest.raises(json.JSONDecodeError):
        next(records)


def test_read_events_rereads_whole_window_after_a_failed_batch():
    """A batch that fails mid-body is replayed with read(start) again, which
    downloads the window afresh rather than resuming the failed iterator."""
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    rows = [{"uuid": "u0"}, {"uuid": "u1"}, {"uuid": "u2"}]
    responses = [_corrupt_export_response(), _mock_export_response(_make_export_zip(rows))]
    start = {"cursor": "2026-06-20T00:00:00+00:00"}

    with patch.object(connector, "_request_with_retry", side_effect=responses) as request:
        failed, failed_offset = connector._read_events(start, {"window_hours": "1"})
        with pytest.raises(json.JSONDecodeError):
            list(failed)
        replayed, replayed_offset = connector._read_events(start, {"window_hours": "1"})
        assert list(replayed) == rows

    assert request.call_count == 2
    assert replayed_offset == failed_offset


def test_download_export_closes_response_on_404():
    connector = _connector()
    resp = _mock_response(404)

    with patch.object(connector, "_request_with_retry", return_value=resp):
        assert connector._download_export({"start": "x", "end": "y"}) is None

    resp.close.assert_called_once()


def test_download_export_returns_none_on_replayed_404():
    """A cassette-replayed response has no raw stream; closing it must not fail."""
    connector = _connector()
    rec = ResponseRecord(
        status_code=404, headers={}, body_text=None, body_b64=None, encoding=None, url=None
    )
    resp = response_from_record(rec, PreparedRequest())

    with patch.object(connector, "_request_with_retry", return_value=resp):
        assert connector._download_export({"start": "x", "end": "y"}) is None


def test_download_export_closes_response_on_error_status():
    connector = _connector()
    resp = _mock_response(400, text="bad request")

    with (
        patch.object(connector, "_request_with_retry", return_value=resp),
        pytest.raises(RuntimeError, match="400 bad request"),
    ):
        connector._download_export({"start": "x", "end": "y"})

    resp.close.assert_called_once()


def test_read_events_handles_non_zip_body():
    """The simulator serves a plain JSON array; that path still works."""
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    rows = [{"uuid": "u1"}, {"uuid": "u2"}]
    resp = _mock_export_response(json.dumps(rows).encode())

    with patch.object(connector, "_request_with_retry", return_value=resp):
        records, _ = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"}, {"window_hours": "1"}
        )

    assert list(records) == rows


def _failing_export_response(content: bytes) -> Mock:
    """A 200 Export response whose connection drops partway through the body."""
    resp = _mock_response(200)

    def chunks(chunk_size=1):
        yield content[:10]
        raise ChunkedEncodingError("connection dropped")

    resp.iter_content = chunks
    return resp


def test_read_events_retries_a_dropped_download():
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    rows = [{"uuid": "u1"}, {"uuid": "u2"}]
    content = _make_export_zip(rows)
    responses = [_failing_export_response(content), _mock_export_response(content)]

    bodies = []

    class RecordingBody(amplitude_module._SpooledBody):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            bodies.append(self)

    with (
        patch.object(connector, "_request_with_retry", side_effect=responses) as request,
        patch.object(amplitude_module, "_SpooledBody", RecordingBody),
        patch("databricks.labs.community_connector.sources.amplitude.amplitude.time.sleep"),
    ):
        records, _ = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"}, {"window_hours": "1"}
        )

    assert list(records) == rows
    assert request.call_count == 2
    for resp in responses:
        resp.close.assert_called_once()
    assert len(bodies) == 2
    assert bodies[0].closed


def test_read_events_gives_up_on_repeated_dropped_downloads():
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    content = _make_export_zip([{"uuid": "u1"}])

    with (
        patch.object(
            connector,
            "_request_with_retry",
            side_effect=lambda *a, **k: _failing_export_response(content),
        ) as request,
        patch("databricks.labs.community_connector.sources.amplitude.amplitude.time.sleep"),
        pytest.raises(RuntimeError, match="download failed"),
    ):
        connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"}, {"window_hours": "1"}
        )

    assert request.call_count == MAX_RETRIES


def test_read_events_parses_a_body_spooled_to_disk():
    """A body over the in-memory limit rolls over to a temp file and still parses."""
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    rows = [{"uuid": f"u{i}", "event_type": "page_view"} for i in range(500)]
    content = _make_export_zip(rows)
    spooled, spy = _spy_on_spool()

    with (
        patch(
            "databricks.labs.community_connector.sources.amplitude.amplitude.EXPORT_SPOOL_MAX_MEMORY",
            len(content) // 4,
        ),
        spy,
        patch.object(
            connector, "_request_with_retry", return_value=_mock_export_response(content)
        ),
    ):
        records, _ = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"}, {"window_hours": "1"}
        )

    assert spooled[0]._rolled
    assert list(records) == rows


def test_read_events_closes_body_when_consumer_stops_early():
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    rows = [{"uuid": f"u{i}"} for i in range(10)]
    spooled, spy = _spy_on_spool()

    with (
        spy,
        patch.object(
            connector,
            "_request_with_retry",
            return_value=_mock_export_response(_make_export_zip(rows)),
        ),
    ):
        records, _ = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"}, {"window_hours": "1"}
        )

    assert next(records) == rows[0]
    assert not spooled[0].closed
    records.close()
    assert spooled[0].closed


def test_read_events_rejects_non_positive_window():
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"

    with pytest.raises(ValueError, match="window_hours"):
        connector._read_events({}, {"window_hours": "0"})


def test_flatten_user_counts_coerces_strings_and_invalid_values():
    rows = AmplitudeLakeflowConnect._flatten_user_counts(
        {
            "data": {
                "series": [["42", "oops", True]],
                "seriesMeta": ["US"],
                "xValues": ["2026-06-01", "2026-06-02", "2026-06-03"],
            }
        }
    )

    assert rows == [
        {"date": "2026-06-01", "count": 42, "segment": "US"},
        {"date": "2026-06-02", "count": None, "segment": "US"},
        {"date": "2026-06-03", "count": 1, "segment": "US"},
    ]


def test_flatten_session_length_coerces_strings_and_invalid_values():
    rows = AmplitudeLakeflowConnect._flatten_session_length(
        {
            "data": {
                "series": [["12.5", "oops", 2]],
                "xValues": ["2026-06-01", "2026-06-02", "2026-06-03"],
            }
        }
    )

    assert rows == [
        {"date": "2026-06-01", "length": 12.5},
        {"date": "2026-06-02", "length": None},
        {"date": "2026-06-03", "length": 2.0},
    ]


def test_read_events_404_at_init_ts_cap_terminates():
    """When the current window reaches the _init_ts cap, the query end must be
    capped at init_ts (not init_ts + window).  The returned cursor is one hour
    past the inclusive cap boundary, which is >= init_ts so the next call
    terminates immediately.  A 404 in that last window must not break this."""
    connector = _connector()
    connector._init_ts = "2026-06-20T06:00:00+00:00"
    resp_404 = _mock_response(404)

    with patch.object(connector, "_request_with_retry", return_value=resp_404):
        records, offset = connector._read_events(
            {"cursor": "2026-06-20T04:00:00+00:00"},
            # lookback_hours=0 isolates the init_ts cap from the availability
            # lookback (covered separately below).
            {"window_hours": "6", "lookback_hours": "0"},  # would reach 10:00, cap is 06:00
        )

    assert list(records) == []
    # Query was capped at init_ts (06:00), not 04:00 + 6h = 10:00; cursor then
    # advances one hour past the inclusive boundary (07:00 >= init_ts) so the
    # next call returns empty and the read terminates.
    assert offset == {"cursor": "2026-06-20T07:00:00+00:00"}


def test_read_events_404_then_200_returns_records_on_second_call():
    """Consecutive 404 windows followed by a 200 must return records correctly
    on the call that gets the 200, and advance the cursor past all empty windows."""
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"

    event = {"uuid": "e1", "event_type": "page_view"}
    resp_404 = _mock_response(404)
    resp_200 = _mock_export_response(_make_export_zip([event]))

    with patch.object(
        connector, "_request_with_retry", side_effect=[resp_404, resp_200]
    ):
        # First call — empty window
        records1, offset1 = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"}, {"window_hours": "2"}
        )
        assert list(records1) == []
        # Window end 02:00 is inclusive; cursor advances to 03:00 so the next
        # window does not re-fetch the 02:00 boundary hour.
        assert offset1 == {"cursor": "2026-06-20T03:00:00+00:00"}

        # Second call — window has data
        records2, offset2 = connector._read_events(offset1, {"window_hours": "2"})
        assert list(records2) == [event]
        assert offset2 == {"cursor": "2026-06-20T06:00:00+00:00"}


def test_read_events_cursor_at_init_ts_returns_empty_without_api_call():
    """Once the cursor equals init_ts the connector is caught up.  It must
    signal termination immediately without making any HTTP request."""
    connector = _connector()
    connector._init_ts = "2026-06-20T06:00:00+00:00"

    with patch.object(connector, "_request_with_retry") as mocked_request:
        records, offset = connector._read_events(
            {"cursor": "2026-06-20T06:00:00+00:00"}, {"lookback_hours": "0"}
        )

    assert list(records) == []
    assert offset == {"cursor": "2026-06-20T06:00:00+00:00"}
    mocked_request.assert_not_called()


def test_read_events_applies_default_2h_lookback():
    """With no lookback option, the readable ceiling is init_ts - 2h, so the
    query never reaches the in-progress hours whose data has not published yet."""
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    resp_404 = _mock_response(404)

    with patch.object(connector, "_request_with_retry", return_value=resp_404) as mocked:
        records, offset = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"},
            {"window_hours": "24"},  # would reach 24:00, but ceiling is 10:00
        )

    assert list(records) == []
    # Query end capped at 12:00 - 2h = 10:00; cursor advances one hour past it.
    assert mocked.call_args.kwargs["params"]["end"] == "20260620T10"
    assert offset == {"cursor": "2026-06-20T11:00:00+00:00"}


def test_read_events_lookback_overridable():
    """lookback_hours overrides the default 2h availability buffer."""
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    resp_404 = _mock_response(404)

    with patch.object(connector, "_request_with_retry", return_value=resp_404) as mocked:
        records, offset = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"},
            {"window_hours": "24", "lookback_hours": "5"},
        )

    assert list(records) == []
    # Ceiling = 12:00 - 5h = 07:00.
    assert mocked.call_args.kwargs["params"]["end"] == "20260620T07"
    assert offset == {"cursor": "2026-06-20T08:00:00+00:00"}


def test_read_events_lookback_zero_reads_to_init():
    """lookback_hours=0 disables the buffer and reads up to the init_ts snapshot."""
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"
    resp_404 = _mock_response(404)

    with patch.object(connector, "_request_with_retry", return_value=resp_404) as mocked:
        records, offset = connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"},
            {"window_hours": "24", "lookback_hours": "0"},
        )

    assert list(records) == []
    assert mocked.call_args.kwargs["params"]["end"] == "20260620T12"
    assert offset == {"cursor": "2026-06-20T13:00:00+00:00"}


def test_read_events_rejects_negative_lookback():
    connector = _connector()
    connector._init_ts = "2026-06-20T12:00:00+00:00"

    with pytest.raises(ValueError, match="lookback_hours"):
        connector._read_events(
            {"cursor": "2026-06-20T00:00:00+00:00"}, {"lookback_hours": "-1"}
        )


def test_flatten_user_counts_multiple_segments_unique_per_date():
    """When g= (group-by) is active, the API returns one series per group.
    Each (date, segment) pair must be a distinct row so CDC upserts by the
    composite primary key ['date', 'segment'] don't overwrite each other."""
    rows = AmplitudeLakeflowConnect._flatten_user_counts(
        {
            "data": {
                "series": [[10, 20], [30, 40]],
                "seriesMeta": ["US", "UK"],
                "xValues": ["2026-06-01", "2026-06-02"],
            }
        }
    )

    assert len(rows) == 4  # 2 dates × 2 segments
    assert {"date": "2026-06-01", "count": 10, "segment": "US"} in rows
    assert {"date": "2026-06-01", "count": 30, "segment": "UK"} in rows
    assert {"date": "2026-06-02", "count": 20, "segment": "US"} in rows
    assert {"date": "2026-06-02", "count": 40, "segment": "UK"} in rows
    # All (date, segment) pairs are distinct — safe as a composite CDC key.
    date_segment_pairs = {(r["date"], r["segment"]) for r in rows}
    assert len(date_segment_pairs) == 4


def test_active_users_counts_primary_key_includes_segment():
    """Regression: primary key must be ['date', 'segment'] (not just ['date'])
    to avoid CDC overwrites when the g= table option produces multiple
    segments per date."""
    from databricks.labs.community_connector.sources.amplitude.amplitude_schemas import (
        TABLE_METADATA,
    )

    assert TABLE_METADATA["active_users_counts"]["primary_keys"] == ["date", "segment"]


def test_retry_count_matches_configured_max_attempts():
    connector = _connector()
    unavailable = _mock_response(503)

    with (
        patch(
            "databricks.labs.community_connector.sources.amplitude.amplitude.requests.get",
            return_value=unavailable,
        ) as mocked_get,
        patch("databricks.labs.community_connector.sources.amplitude.amplitude.time.sleep"),
    ):
        resp = connector._request_with_retry("/api/2/events/list")

    assert resp is unavailable
    assert mocked_get.call_count == MAX_RETRIES
