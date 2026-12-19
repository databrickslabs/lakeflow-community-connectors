"""Unit tests for the Microsoft Purview connector's source-specific logic.

These exercise the pure logic directly with mocked HTTP — no network, no
simulator. The full read cycle against the community-connector API is covered
by ``LakeflowConnectTests`` (``test_microsoft_purview_lakeflow_connect.py``);
this file targets the pieces that harness does not fully drive:

* auth / connection configuration (token precedence, required options),
* the ``nextLink`` pagination helper (all three endpoints share it),
* retry + non-200 error handling,
* the client-side incremental cursor engine (strict ``> since`` boundary so a
  non-empty batch always advances the offset, the
  init-time upper cap, and convergence when no forward progress is made),
* record shaping (``purview_tenant_id`` stamping, contacts normalization).
"""

import pytest

from databricks.labs.community_connector.sources.microsoft_purview import (
    microsoft_purview as mp,
)
from databricks.labs.community_connector.sources.microsoft_purview import (
    microsoft_purview_utils as mp_utils,
)
from databricks.labs.community_connector.sources.microsoft_purview.microsoft_purview import (  # noqa: E501
    MicrosoftPurviewLakeflowConnect,
)
from databricks.labs.community_connector.sources.microsoft_purview.microsoft_purview_schemas import (  # noqa: E501
    API_VERSION,
    DEFAULT_ENDPOINT,
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
)
from databricks.labs.community_connector.sources.microsoft_purview.microsoft_purview_utils import (  # noqa: E501
    api_get,
    next_link_paginate,
    normalize_contacts,
    request_with_retry,
    skip_top_paginate,
)

# An init cap comfortably after any record timestamp used here, so the
# init-time upper bound never filters test records unless a test sets it.
_FAR_FUTURE_TS = "9999-12-31T23:59:59+00:00"


# --------------------------------------------------------------------------- #
# Test doubles
# --------------------------------------------------------------------------- #


class _Resp:
    """Minimal stand-in for a ``requests.Response``."""

    def __init__(self, status=200, json_body=None, headers=None, text=""):
        self.status_code = status
        self._json = {} if json_body is None else json_body
        self.headers = headers or {}
        self.text = text

    def json(self):
        return self._json


class _Session:
    """Pops queued responses on ``.get`` and records each call."""

    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []  # list of (url, params)

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params))
        return self._responses.pop(0)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def _connector(**overrides) -> MicrosoftPurviewLakeflowConnect:
    opts = {"tenant_id": "tenant-abc", "access_token": "fake-token"}
    opts.update(overrides)
    conn = MicrosoftPurviewLakeflowConnect(opts)
    # Neutralize the init-time upper cap so tests control emission purely via
    # the cursor / sort logic under test (individual tests may override it).
    conn._init_ts = _FAR_FUTURE_TS
    return conn


def _rec(rec_id: str, last_modified: str | None) -> dict:
    system_data = {} if last_modified is None else {"lastModifiedAt": last_modified}
    return {"id": rec_id, "systemData": system_data}


def _drain(result):
    records, end_offset = result
    return list(records), end_offset


# --------------------------------------------------------------------------- #
# Auth / connection configuration
# --------------------------------------------------------------------------- #


class TestAuthAndConfig:
    def test_tenant_id_required(self):
        with pytest.raises(ValueError, match="tenant_id"):
            MicrosoftPurviewLakeflowConnect({"access_token": "t"})

    def test_account_is_accepted_as_tenant_id_alias(self):
        conn = MicrosoftPurviewLakeflowConnect(
            {"account": "tenant-xyz", "access_token": "t"}
        )
        assert conn.tenant_id == "tenant-xyz"

    def test_access_token_sets_bearer_header(self):
        conn = _connector(access_token="abc123")
        assert conn._session.headers["Authorization"] == "Bearer abc123"

    def test_token_is_accepted_as_fallback(self):
        conn = MicrosoftPurviewLakeflowConnect(
            {"tenant_id": "t", "token": "personal"}
        )
        assert conn._session.headers["Authorization"] == "Bearer personal"

    def test_access_token_takes_precedence_over_token(self):
        conn = MicrosoftPurviewLakeflowConnect(
            {"tenant_id": "t", "access_token": "injected", "token": "personal"}
        )
        assert conn._session.headers["Authorization"] == "Bearer injected"

    def test_missing_token_raises(self):
        with pytest.raises(ValueError, match="access_token"):
            MicrosoftPurviewLakeflowConnect({"tenant_id": "t"})

    def test_endpoint_defaults_and_strips_trailing_slash(self):
        assert _connector().endpoint == DEFAULT_ENDPOINT
        custom = _connector(endpoint="https://host.example.com/")
        assert custom.endpoint == "https://host.example.com"

    def test_page_size_is_clamped(self):
        assert _connector(page_size="0")._page_size == 1
        assert _connector(page_size="100000")._page_size == MAX_PAGE_SIZE
        assert _connector(page_size="not-a-number")._page_size == DEFAULT_PAGE_SIZE
        assert _connector(page_size="250")._page_size == 250


# --------------------------------------------------------------------------- #
# Pagination: next_link_paginate
# --------------------------------------------------------------------------- #


class TestNextLinkPaginate:
    def test_follows_nextlink_across_pages(self):
        session = _Session(
            [
                _Resp(json_body={"value": [{"id": "1"}], "nextLink": "https://x/p2"}),
                _Resp(json_body={"value": [{"id": "2"}, {"id": "3"}]}),
            ]
        )
        out = list(
            next_link_paginate(session, "https://x/p1", {"api-version": API_VERSION}, "t")
        )
        assert [r["id"] for r in out] == ["1", "2", "3"]

    def test_stops_when_nextlink_absent(self):
        session = _Session([_Resp(json_body={"value": [{"id": "1"}]})])
        out = list(next_link_paginate(session, "https://x/p1", {}, "t"))
        assert [r["id"] for r in out] == ["1"]
        assert len(session.calls) == 1

    def test_params_only_applied_to_first_call(self):
        """nextLink is an absolute URL that already embeds the query, so params
        must be sent on the first call only."""
        session = _Session(
            [
                _Resp(json_body={"value": [{"id": "1"}], "nextLink": "https://x/p2"}),
                _Resp(json_body={"value": [{"id": "2"}]}),
            ]
        )
        params = {"api-version": API_VERSION, "top": "100"}
        list(next_link_paginate(session, "https://x/p1", params, "t"))
        assert session.calls[0] == ("https://x/p1", params)
        assert session.calls[1] == ("https://x/p2", None)

    def test_empty_value_page_stops(self):
        session = _Session([_Resp(json_body={"value": [], "nextLink": "https://x/p2"})])
        out = list(next_link_paginate(session, "https://x/p1", {}, "t"))
        assert out == []
        # Must not follow nextLink after an empty page.
        assert len(session.calls) == 1


class TestReaderReadsAllPages:
    """Reader-level regression for the truncation bug: read_table must return
    every record across skip/top pages when the endpoint sends no nextLink.
    (The LakeflowConnectTests harness does not compare record counts against
    the corpus, so it cannot catch truncation — this test does.)"""

    @staticmethod
    def _page(ids, count):
        return _Resp(json_body={
            "value": [
                {"id": i, "systemData": {"lastModifiedAt": f"2026-01-01T00:00:{n:02d}Z"}}
                for n, i in ids
            ],
            "count": count,
        })

    @pytest.mark.parametrize("table", ["terms", "data_products"])
    def test_read_table_returns_records_from_every_page(self, table):
        conn = _connector(page_size="2")
        conn._session = _Session([
            self._page([(0, "a"), (1, "b")], 5),
            self._page([(2, "c"), (3, "d")], 5),
            self._page([(4, "e")], 5),
        ])
        records, end_offset = _drain(conn.read_table(table, {}, {}))
        assert [r["id"] for r in records] == ["a", "b", "c", "d", "e"]
        assert end_offset == {"cursor": "2026-01-01T00:00:04Z"}


class TestSkipTopPaginate:
    """skip/top paging for dataProducts / terms. Verified live: these endpoints
    return ``{value, count}`` and NO ``nextLink``, so the connector must advance
    ``skip`` itself. Following only nextLink truncated at ``top`` records."""

    @staticmethod
    def _recs(*ids):
        return [{"id": i} for i in ids]

    def test_regression_reads_past_first_page_without_nextlink(self):
        """The Altria bug: 250 terms, top=100, no nextLink -> must yield all 250,
        not stop at 100."""
        pages = [
            _Resp(json_body={"value": self._recs(*range(0, 100)), "count": 250}),
            _Resp(json_body={"value": self._recs(*range(100, 200)), "count": 250}),
            _Resp(json_body={"value": self._recs(*range(200, 250)), "count": 250}),
        ]
        session = _Session(pages)
        out = list(skip_top_paginate(session, "https://x/terms", {"top": "100"}, "terms"))
        assert [r["id"] for r in out] == list(range(250))
        assert [c[1]["skip"] for c in session.calls] == ["0", "100", "200"]
        assert all(c[1]["top"] == "100" for c in session.calls)

    def test_stops_when_count_reached_without_extra_call(self):
        session = _Session([
            _Resp(json_body={"value": self._recs("a", "b"), "count": 3}),
            _Resp(json_body={"value": self._recs("c"), "count": 3}),
        ])
        out = list(skip_top_paginate(session, "https://x/t", {"top": "2"}, "t"))
        assert [r["id"] for r in out] == ["a", "b", "c"]
        assert len(session.calls) == 2  # no wasted empty-page request

    def test_stops_on_empty_page_when_no_count(self):
        session = _Session([
            _Resp(json_body={"value": self._recs("a", "b")}),
            _Resp(json_body={"value": []}),
        ])
        out = list(skip_top_paginate(session, "https://x/t", {"top": "2"}, "t"))
        assert [r["id"] for r in out] == ["a", "b"]
        assert [c[1]["skip"] for c in session.calls] == ["0", "2"]

    def test_server_capped_top_still_pages_everything(self):
        """If the server returns fewer than the requested top per page, skip must
        advance by the records actually returned (not by top) and keep going."""
        session = _Session([
            _Resp(json_body={"value": self._recs("a", "b"), "count": 5}),
            _Resp(json_body={"value": self._recs("c", "d"), "count": 5}),
            _Resp(json_body={"value": self._recs("e"), "count": 5}),
        ])
        out = list(skip_top_paginate(session, "https://x/t", {"top": "1000"}, "t"))
        assert [r["id"] for r in out] == ["a", "b", "c", "d", "e"]
        assert [c[1]["skip"] for c in session.calls] == ["0", "2", "4"]

    def test_follows_nextlink_if_one_is_returned(self):
        session = _Session([
            _Resp(json_body={"value": self._recs("a"), "nextLink": "https://x/p2"}),
            _Resp(json_body={"value": self._recs("b")}),
            _Resp(json_body={"value": []}),
        ])
        out = list(skip_top_paginate(session, "https://x/t", {"top": "1"}, "t"))
        assert [r["id"] for r in out] == ["a", "b"]
        assert session.calls[1] == ("https://x/p2", None)

    def test_server_ignoring_skip_does_not_loop_forever(self):
        """Guard: a server that ignores skip returns the same page again; stop
        instead of re-reading it indefinitely."""
        same = {"value": self._recs("a", "b")}
        session = _Session([_Resp(json_body=same), _Resp(json_body=same)])
        out = list(skip_top_paginate(session, "https://x/t", {"top": "2"}, "t"))
        assert [r["id"] for r in out] == ["a", "b"]
        assert len(session.calls) == 2


# --------------------------------------------------------------------------- #
# Retry + error handling
# --------------------------------------------------------------------------- #


class TestRetryAndErrors:
    def test_retries_retriable_status_then_succeeds(self, monkeypatch):
        monkeypatch.setattr(mp_utils.time, "sleep", lambda _s: None)
        session = _Session(
            [
                _Resp(status=503),
                _Resp(status=429),
                _Resp(status=200, json_body={"ok": True}),
            ]
        )
        resp = request_with_retry(session, "https://x")
        assert resp.status_code == 200
        assert len(session.calls) == 3

    def test_retry_honors_retry_after_header(self, monkeypatch):
        slept = []
        monkeypatch.setattr(mp_utils.time, "sleep", lambda s: slept.append(s))
        session = _Session(
            [
                _Resp(status=503, headers={"Retry-After": "7"}),
                _Resp(status=200, json_body={}),
            ]
        )
        request_with_retry(session, "https://x")
        assert slept == [7.0]

    def test_api_get_returns_json_on_200(self):
        session = _Session([_Resp(status=200, json_body={"value": [1, 2]})])
        assert api_get(session, "https://x", None, "t") == {"value": [1, 2]}

    def test_api_get_raises_on_non_200(self, monkeypatch):
        monkeypatch.setattr(mp_utils.time, "sleep", lambda _s: None)
        session = _Session([_Resp(status=404, text="not found")] * 6)
        with pytest.raises(RuntimeError, match="404"):
            api_get(session, "https://x", None, "terms")


# --------------------------------------------------------------------------- #
# Incremental cursor engine: _incremental_from_iter
# --------------------------------------------------------------------------- #


class TestIncrementalEngine:
    def test_strict_boundary_does_not_reemit_and_offset_advances(self):
        """Strict ``> since``: the boundary record (cursor == since) is NOT
        re-emitted, so a non-empty batch always advances the end offset past the
        start. Re-emitting the boundary while keeping the offset would violate the
        SimpleDataSourceStreamReader contract (SIMPLE_STREAM_READER_OFFSET_DID_NOT_
        ADVANCE). ``lastModifiedAt`` has sub-second (100-ns) precision, so distinct
        records don't share a cursor value — nothing is lost by the strict skip."""
        conn = _connector()
        arrival = [
            _rec("a", "2026-01-01T00:00:00+00:00"),  # == since -> skipped (strict)
            _rec("b", "2026-02-01T00:00:00+00:00"),  # > since -> emitted
        ]
        records, end_offset = _drain(
            conn._incremental_from_iter(
                iter(arrival),
                start_offset={"cursor": "2026-01-01T00:00:00+00:00"},
                transform=lambda r: r,
            )
        )
        assert [r["id"] for r in records] == ["b"]
        # Non-empty batch -> offset advanced past start (contract).
        assert end_offset == {"cursor": "2026-02-01T00:00:00+00:00"}
        assert end_offset != {"cursor": "2026-01-01T00:00:00+00:00"}

    def test_only_boundary_records_yields_empty_batch_and_converges(self):
        """When the only matching records are AT the watermark (cursor == since),
        strict `>` skips them all -> empty batch + unchanged offset, which
        converges cleanly (an empty batch may keep the same offset; a non-empty
        one may not)."""
        conn = _connector()
        arrival = [
            _rec("old", "2025-12-31T23:59:59+00:00"),  # < since -> skipped
            _rec("edge", "2026-01-01T00:00:00+00:00"),  # == since -> skipped (strict)
        ]
        records, end_offset = _drain(
            conn._incremental_from_iter(
                iter(arrival),
                start_offset={"cursor": "2026-01-01T00:00:00+00:00"},
                transform=lambda r: r,
            )
        )
        assert records == []
        assert end_offset == {"cursor": "2026-01-01T00:00:00+00:00"}

    def test_init_ts_cap_skips_records_modified_after_start(self):
        conn = _connector()
        conn._init_ts = "2026-06-01T00:00:00+00:00"
        arrival = [
            _rec("past", "2026-01-01T00:00:00+00:00"),  # <= cap -> emitted
            _rec("future", "2026-09-01T00:00:00+00:00"),  # > cap -> skipped
        ]
        records, end_offset = _drain(
            conn._incremental_from_iter(iter(arrival), {}, transform=lambda r: r)
        )
        assert [r["id"] for r in records] == ["past"]
        assert end_offset == {"cursor": "2026-01-01T00:00:00+00:00"}

    def test_no_forward_progress_returns_start_offset(self):
        """When nothing new is emitted, end_offset must equal start_offset so the
        Trigger.AvailableNow microbatch converges."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00+00:00"}
        # All records at/below `since` -> filtered out.
        arrival = [_rec("a", "2026-01-01T00:00:00+00:00")]
        records, end_offset = _drain(
            conn._incremental_from_iter(iter(arrival), start, transform=lambda r: r)
        )
        assert records == []
        assert end_offset == start

    def test_watermark_advances_to_max_seen(self):
        conn = _connector()
        arrival = [
            _rec("a", "2026-03-01T00:00:00+00:00"),
            _rec("b", "2026-01-01T00:00:00+00:00"),
            _rec("c", "2026-05-01T00:00:00+00:00"),
        ]
        records, end_offset = _drain(
            conn._incremental_from_iter(iter(arrival), {}, transform=lambda r: r)
        )
        assert len(records) == 3
        assert end_offset == {"cursor": "2026-05-01T00:00:00+00:00"}

    def test_since_at_or_after_init_short_circuits(self):
        conn = _connector()
        conn._init_ts = "2026-06-01T00:00:00+00:00"
        # Already caught up: since >= init cap -> nothing can be emitted, and the
        # iterator must not even be consumed.
        def _boom():
            raise AssertionError("iterator should not be consumed")
            yield  # pragma: no cover

        start = {"cursor": "2026-06-01T00:00:00+00:00"}
        records, end_offset = _drain(
            conn._incremental_from_iter(_boom(), start, transform=lambda r: r)
        )
        assert records == []
        assert end_offset == start

    def test_record_with_no_cursor_is_emitted_but_does_not_move_watermark(self):
        conn = _connector()
        arrival = [
            _rec("a", "2026-02-01T00:00:00+00:00"),
            _rec("nocursor", None),  # no systemData.lastModifiedAt
        ]
        records, end_offset = _drain(
            conn._incremental_from_iter(iter(arrival), {}, transform=lambda r: r)
        )
        assert {r["id"] for r in records} == {"a", "nocursor"}
        assert end_offset == {
            "cursor": "2026-02-01T00:00:00+00:00",
            "uncursored_rows": {"nocursor": mp._fingerprint(_rec("nocursor", None))},
        }

    def test_purview_7_digit_timestamps_advance_the_offset(self):
        """Purview emits 100-ns precision with a trailing 'Z'. Python 3.10's
        fromisoformat rejects 7 fractional digits; if parsing failed, every
        cursor would be uncomparable and the batch would never advance."""
        conn = _connector()
        arrival = [
            _rec("a", "2026-09-22T20:32:33.4438881Z"),
            _rec("b", "2026-09-22T20:32:33.4438882Z"),
        ]
        records, end_offset = _drain(
            conn._incremental_from_iter(iter(arrival), {}, transform=lambda r: r)
        )
        assert {r["id"] for r in records} == {"a", "b"}
        assert end_offset == {"cursor": "2026-09-22T20:32:33.4438882Z"}

    def test_mixed_iso_spellings_compare_as_timestamps(self):
        """The cursor ('Z') and _init_ts ('+00:00', with a fraction) differ in
        spelling. As strings, '...:33Z' > '...:33.5+00:00' ('Z' sorts after '.'),
        so a string compare would wrongly treat a record from before the cap as
        after it and skip it. Parsed, it is earlier and must be emitted."""
        conn = _connector()
        conn._init_ts = "2026-09-22T20:32:33.500000+00:00"
        arrival = [
            _rec("before_cap", "2026-09-22T20:32:33Z"),
            _rec("after_cap", "2026-09-22T20:32:34.0000001Z"),
        ]
        assert "2026-09-22T20:32:33Z" > conn._init_ts  # the string-compare trap
        records, end_offset = _drain(
            conn._incremental_from_iter(iter(arrival), {}, transform=lambda r: r)
        )
        assert [r["id"] for r in records] == ["before_cap"]
        assert end_offset == {"cursor": "2026-09-22T20:32:33Z"}

    def test_saved_cursor_below_init_time_is_not_treated_as_caught_up(self):
        """The early return when caught up compares the saved cursor with init
        time. As strings, '...:33Z' > '...:33.500000+00:00', so a string compare
        would return early and miss a record from between the two. Parsed,
        the saved cursor is earlier, so the record at '...:33.2Z' is emitted."""
        conn = _connector()
        conn._init_ts = "2026-09-22T20:32:33.500000+00:00"
        since = "2026-09-22T20:32:33Z"
        assert since > conn._init_ts  # the string-compare trap
        records, end_offset = _drain(
            conn._incremental_from_iter(
                iter([_rec("between", "2026-09-22T20:32:33.2Z")]),
                {"cursor": since},
                transform=lambda r: r,
            )
        )
        assert [r["id"] for r in records] == ["between"]
        assert end_offset == {"cursor": "2026-09-22T20:32:33.2Z"}

    def test_boundary_with_z_spelling_is_skipped(self):
        """A resumed run must skip the boundary record even when the saved
        cursor and the record use Purview's own 'Z' spelling."""
        conn = _connector()
        since = "2026-09-22T20:32:33.4438881Z"
        arrival = [_rec("edge", since), _rec("new", "2026-09-22T20:32:33.4438882Z")]
        records, end_offset = _drain(
            conn._incremental_from_iter(
                iter(arrival), {"cursor": since}, transform=lambda r: r
            )
        )
        assert [r["id"] for r in records] == ["new"]
        assert end_offset == {"cursor": "2026-09-22T20:32:33.4438882Z"}

    def test_batch_without_parseable_cursor_fails_the_read(self):
        """A non-empty batch must advance the offset. If no record in the read
        has a usable cursor (a Purview format change), the offset can't move;
        rather than drop the rows or return them against an unchanged offset
        (Spark's obscure SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE), the read
        fails with an error that names the table and an example value."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}
        arrival = [_rec("nocursor", None), _rec("garbage", "not-a-timestamp")]
        with pytest.raises(RuntimeError, match=r"Microsoft Purview terms: 2 record\(s\) have no "
                                               r"parseable systemData.lastModifiedAt \(e.g. missing\)"):
            conn._incremental_from_iter(iter(arrival), start, transform=lambda r: r,
                                        label="terms")

    def test_odd_row_on_a_quiet_table_lands_once_then_converges(self, caplog):
        """Everything else is already ingested and nothing changes: the row
        without a parseable cursor still lands, once. Its id is recorded in the
        offset, so the batch advances (Spark requires it), and the next read
        skips it and converges instead of failing or re-emitting it."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}

        def arrival():
            return iter([_rec("old", "2026-04-01T00:00:00Z"), _rec("nocursor", None)])

        with caplog.at_level("WARNING", logger=mp.__name__):
            records, off1 = _drain(
                conn._incremental_from_iter(arrival(), start, transform=lambda r: r,
                                            label="terms")
            )
        assert [r["id"] for r in records] == ["nocursor"]
        assert off1 == {"cursor": "2026-05-01T00:00:00Z", "uncursored_rows": {
            "nocursor": mp._fingerprint(_rec("nocursor", None), mp.TABLE_SCHEMAS["terms"])}}
        assert "terms: emitting 1 record(s) with no parseable" in caplog.text
        assert "(e.g. missing)" in caplog.text

        again, off2 = _drain(
            conn._incremental_from_iter(arrival(), off1, transform=lambda r: r, label="terms")
        )
        assert again == []
        assert off2 == off1  # converged

    def test_odd_rows_ride_along_once_with_a_batch_that_advances(self):
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}
        arrival = [_rec("nocursor", None), _rec("new", "2026-05-02T00:00:00Z")]
        records, off1 = _drain(
            conn._incremental_from_iter(iter(arrival), start, transform=lambda r: r)
        )
        assert sorted(r["id"] for r in records) == ["new", "nocursor"]
        fp = mp._fingerprint(_rec("nocursor", None))
        assert off1 == {"cursor": "2026-05-02T00:00:00Z", "uncursored_rows": {"nocursor": fp}}

        # A later advancing batch keeps the recorded ids and doesn't re-emit them.
        later = [_rec("nocursor", None), _rec("newer", "2026-05-03T00:00:00Z")]
        records2, off2 = _drain(
            conn._incremental_from_iter(iter(later), off1, transform=lambda r: r)
        )
        assert [r["id"] for r in records2] == ["newer"]
        assert off2 == {"cursor": "2026-05-03T00:00:00Z", "uncursored_rows": {"nocursor": fp}}

    def test_edited_cursorless_row_is_emitted_again(self):
        """A tracked row whose content changes, with its cursor still unusable,
        is emitted again so the edit reaches the table."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}
        old = _rec("old", "2026-04-01T00:00:00Z")
        before = {"id": "odd", "name": "v1", "systemData": {"lastModifiedAt": "not-a-date"}}
        after = {"id": "odd", "name": "v2", "systemData": {"lastModifiedAt": "not-a-date"}}
        _, off1 = _drain(conn._incremental_from_iter(iter([old, before]), start,
                                                     transform=lambda r: r))
        records, off2 = _drain(conn._incremental_from_iter(iter([old, after]), off1,
                                                           transform=lambda r: r))
        assert [r["name"] for r in records] == ["v2"]
        assert off2["uncursored_rows"] == {"odd": mp._fingerprint(after)}

    def test_tracked_rows_are_pruned_to_this_read(self):
        """A row that's gone, or now has a parseable cursor, drops out of the
        offset, so the map never outgrows the rows that currently lack one."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z",
                 "uncursored_rows": {"gone": "x", "fixed": "y"}}
        arrival = [_rec("fixed", "2026-04-01T00:00:00Z")]  # now has an old cursor
        records, off1 = _drain(conn._incremental_from_iter(iter(arrival), start,
                                                           transform=lambda r: r))
        assert records == []
        assert off1 == {"cursor": "2026-05-01T00:00:00Z"}  # pruned, so it changed
        again, off2 = _drain(conn._incremental_from_iter(iter(arrival), off1,
                                                         transform=lambda r: r))
        assert again == [] and off2 == off1  # then converges

    @pytest.mark.parametrize("rows", [
        [{"id": "dup", "name": "a"}, {"id": "dup", "name": "b"}],  # same id, different content
        [{"name": "a"}, {"name": "b"}],  # no id: both key as "None"
        [{"id": "dup", "name": "a"}, {"id": "dup", "name": "a"}],  # one row on two pages
    ])
    def test_duplicate_cursorless_rows_in_one_read_settle(self, rows):
        """Two cursor-less copies of one id must not replace each other's
        fingerprint, or each read would re-emit one without moving the offset
        and Spark would fail every trigger. The first copy wins."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}
        old = _rec("old", "2026-04-01T00:00:00Z")
        offset, emitted = start, []
        for _ in range(3):
            records, end = _drain(conn._incremental_from_iter(
                iter([old] + [dict(r) for r in rows]), offset, transform=lambda r: r))
            assert not (records and end == offset), "non-empty batch did not advance"
            emitted.append(len(records))
            offset = end
        assert emitted == [1, 0, 0]  # lands once, then converges

    def test_transient_duplicate_lands_the_fresh_copy_on_the_next_read(self, caplog):
        """A row edited while a read pages can be listed twice in that read. The
        first copy lands (with a warning); the next read lists it once, its
        fingerprint differs, and the fresh content lands."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}
        old = _rec("old", "2026-04-01T00:00:00Z")
        stale = {"id": "x", "name": "stale", "systemData": {}}
        fresh = {"id": "x", "name": "fresh", "systemData": {}}
        with caplog.at_level("WARNING", logger=mp.__name__):
            first, off1 = _drain(conn._incremental_from_iter(
                iter([old, stale, fresh]), start, transform=lambda r: r))
        assert [r["name"] for r in first] == ["stale"]
        assert "listed twice in one read" in caplog.text
        second, _ = _drain(conn._incremental_from_iter(
            iter([old, fresh]), off1, transform=lambda r: r))
        assert [r["name"] for r in second] == ["fresh"]

    def test_real_shaper_etag_change_does_not_re_emit(self):
        """data_products shaped rows still carry ``etag``, which the table
        doesn't store; the fingerprint covers schema fields only."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}
        old = {"id": "old", "systemData": {"lastModifiedAt": "2026-04-01T00:00:00Z"}}

        def product(etag):
            return {"id": "odd", "name": "P", "etag": etag, "systemData": {}}

        shape = conn._shape_data_product
        first, off1 = _drain(conn._incremental_from_iter(
            iter([old, product("1")]), start, transform=shape, label="data_products"))
        assert [r["id"] for r in first] == ["odd"]
        again, off2 = _drain(conn._incremental_from_iter(
            iter([old, product("2")]), off1, transform=shape, label="data_products"))
        assert again == [] and off2 == off1

    def test_cursorless_row_without_an_id_warns(self, caplog):
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}
        with caplog.at_level("WARNING", logger=mp.__name__):
            conn._incremental_from_iter(
                iter([_rec("old", "2026-04-01T00:00:00Z"), {"name": "no id"}]), start,
                transform=lambda r: r)
        assert "also has no id" in caplog.text

    def test_field_not_ingested_does_not_re_emit_a_cursorless_row(self):
        """The fingerprint is taken on the shaped record, so a raw field that
        changes on every request but isn't ingested can't re-emit the row."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}

        def shape(r):
            return {k: v for k, v in r.items() if k != "etag"}

        _, off1 = _drain(conn._incremental_from_iter(
            iter([_rec("old", "2026-04-01T00:00:00Z"), {"id": "odd", "etag": "1"}]), start,
            transform=shape))
        again, off2 = _drain(conn._incremental_from_iter(
            iter([_rec("old", "2026-04-01T00:00:00Z"), {"id": "odd", "etag": "2"}]), off1,
            transform=shape))
        assert again == [] and off2 == off1

    def test_pruning_keeps_rows_still_cursorless(self):
        conn = _connector()
        odd = _rec("odd", None)
        start = {"cursor": "2026-05-01T00:00:00Z",
                 "uncursored_rows": {"gone": "x", "odd": mp._fingerprint(odd)}}
        records, end_offset = _drain(conn._incremental_from_iter(
            iter([_rec("old", "2026-04-01T00:00:00Z"), odd]), start, transform=lambda r: r))
        assert records == []  # "odd" is unchanged, so it isn't re-emitted
        assert end_offset == {"cursor": "2026-05-01T00:00:00Z",
                              "uncursored_rows": {"odd": mp._fingerprint(odd)}}

    def test_offset_saved_by_1_0_2_resumes_unchanged(self):
        """Offsets saved before this change have only ``cursor``."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}
        records, end_offset = _drain(conn._incremental_from_iter(
            iter([_rec("new", "2026-05-02T00:00:00Z")]), start, transform=lambda r: r))
        assert [r["id"] for r in records] == ["new"]
        assert end_offset == {"cursor": "2026-05-02T00:00:00Z"}

    def test_old_records_without_progress_still_converge(self):
        """No new records is not an error: the offset is echoed and the read converges."""
        conn = _connector()
        start = {"cursor": "2026-05-01T00:00:00Z"}
        arrival = [_rec("old", "2026-04-01T00:00:00Z")]
        records, end_offset = _drain(
            conn._incremental_from_iter(iter(arrival), start, transform=lambda r: r)
        )
        assert records == []
        assert end_offset == start


class TestParseTs:
    @pytest.mark.parametrize(
        "value",
        [
            "2026-09-22T20:32:33.4438881Z",
            "2026-09-22T20:32:33.443888Z",
            "2026-09-22T20:32:33Z",
            "2026-09-22T20:32:33.443888+00:00",
        ],
    )
    def test_parses_purview_and_isoformat_spellings(self, value):
        assert MicrosoftPurviewLakeflowConnect._parse_ts(value) is not None

    def test_keeps_100ns_precision(self):
        parse = MicrosoftPurviewLakeflowConnect._parse_ts
        assert parse("2026-09-22T20:32:33.4438881Z") < parse("2026-09-22T20:32:33.4438882Z")

    def test_equal_instants_in_different_spellings_compare_equal(self):
        parse = MicrosoftPurviewLakeflowConnect._parse_ts
        assert parse("2026-09-22T20:32:33.4438880Z") == parse(
            "2026-09-22T20:32:33.443888+00:00"
        )
        assert parse("2026-09-22T22:32:33Z") == parse("2026-09-23T00:32:33+02:00")

    @pytest.mark.parametrize("value", [None, "", "not-a-timestamp", 123])
    def test_unparseable_returns_none(self, value):
        assert MicrosoftPurviewLakeflowConnect._parse_ts(value) is None


class TestRecordCursor:
    def test_extracts_last_modified_at(self):
        raw = {"systemData": {"lastModifiedAt": "2026-01-01T00:00:00+00:00"}}
        assert (
            MicrosoftPurviewLakeflowConnect._record_cursor(raw)
            == "2026-01-01T00:00:00+00:00"
        )

    def test_missing_system_data_returns_none(self):
        assert MicrosoftPurviewLakeflowConnect._record_cursor({}) is None

    def test_non_string_cursor_returns_none(self):
        raw = {"systemData": {"lastModifiedAt": 123}}
        assert MicrosoftPurviewLakeflowConnect._record_cursor(raw) is None


# --------------------------------------------------------------------------- #
# Record shaping
# --------------------------------------------------------------------------- #


class TestShaping:
    def test_shapers_stamp_tenant_id(self):
        conn = _connector(tenant_id="tid-1")
        assert conn._shape_business_domain({"id": "d"})["purview_tenant_id"] == "tid-1"
        assert conn._shape_data_product({"id": "p"})["purview_tenant_id"] == "tid-1"
        assert conn._shape_term({"id": "t"})["purview_tenant_id"] == "tid-1"

    def test_cdc_shapers_promote_cursor_to_top_level(self):
        """data_products/terms promote systemData.lastModifiedAt to a top-level
        ``last_modified_at`` column so it can serve as the cdc sequence_by
        (SDP APPLY CHANGES can't resolve a nested sequence_by path)."""
        conn = _connector()
        raw = {"id": "x", "systemData": {"lastModifiedAt": "2026-09-18T00:00:00+00:00"}}
        assert conn._shape_data_product(raw)["last_modified_at"] == "2026-09-18T00:00:00+00:00"
        assert conn._shape_term(raw)["last_modified_at"] == "2026-09-18T00:00:00+00:00"
        # business_domains is a snapshot — no cursor column promoted.
        assert "last_modified_at" not in conn._shape_business_domain({"id": "d"})

    def test_normalize_contacts_keeps_declared_roles_and_coerces(self):
        value = {
            "owner": [{"id": "o1", "description": "d", "extra": "dropped"}],
            "expert": [{"id": "e1", "description": None}],
            "unknownRole": [{"id": "x"}],  # not a declared role -> dropped
        }
        out = normalize_contacts(value)
        assert out["owner"] == [{"id": "o1", "description": "d"}]
        assert out["expert"] == [{"id": "e1", "description": None}]
        assert out["databaseAdmin"] is None
        assert "unknownRole" not in out

    def test_normalize_contacts_none_on_empty_or_non_dict(self):
        assert normalize_contacts(None) is None
        assert normalize_contacts({}) is None
        assert normalize_contacts("nope") is None


# --------------------------------------------------------------------------- #
# read_table dispatch
# --------------------------------------------------------------------------- #


class TestReadTableDispatch:
    def test_business_domains_is_snapshot_with_empty_offset(self, monkeypatch):
        monkeypatch.setattr(
            mp,
            "next_link_paginate",
            lambda *a, **k: iter([{"id": "d1"}, {"id": "d2"}]),
        )
        conn = _connector(tenant_id="tid-1")
        records, end_offset = _drain(conn.read_table("business_domains", {}, {}))
        assert [r["id"] for r in records] == ["d1", "d2"]
        assert all(r["purview_tenant_id"] == "tid-1" for r in records)
        # Snapshot: no incremental offset is carried.
        assert end_offset == {}

    def test_unsupported_table_raises(self):
        conn = _connector()
        with pytest.raises(ValueError, match="Unsupported table"):
            conn.read_table("not_a_table", {}, {})


# --------------------------------------------------------------------------- #
# Table options -> API query params
# --------------------------------------------------------------------------- #


class TestTableOptionsToQueryParams:
    """Each reader must translate its supported table_options into the correct
    Purview query-param names (domain_id -> domainId, etc.) and omit params for
    options that weren't supplied."""

    @staticmethod
    def _capture(monkeypatch):
        calls = []

        def fake(session, url, params, label, **kwargs):
            calls.append({"url": url, "params": dict(params), "label": label})
            return iter([])

        # business_domains pages via nextLink; data_products / terms via skip/top.
        monkeypatch.setattr(mp, "next_link_paginate", fake)
        monkeypatch.setattr(mp, "skip_top_paginate", fake)
        return calls

    def test_business_domains_translates_write_only(self, monkeypatch):
        calls = self._capture(monkeypatch)
        _drain(
            _connector().read_table(
                "business_domains", {}, {"write_only": "true"}
            )
        )
        assert calls[0]["url"].endswith("/datagovernance/catalog/businessdomains")
        assert calls[0]["params"].get("writeOnly") == "true"
        assert calls[0]["params"].get("api-version")

    def test_business_domains_omits_write_only_when_absent(self, monkeypatch):
        calls = self._capture(monkeypatch)
        _drain(_connector().read_table("business_domains", {}, {}))
        assert "writeOnly" not in calls[0]["params"]

    def test_data_products_translates_domain_and_order_by(self, monkeypatch):
        calls = self._capture(monkeypatch)
        _drain(
            _connector().read_table(
                "data_products", {}, {"domain_id": "dom-1", "order_by": "name asc"}
            )
        )
        params = calls[0]["params"]
        assert calls[0]["url"].endswith("/datagovernance/catalog/dataProducts")
        assert params.get("domainId") == "dom-1"
        assert params.get("orderBy") == "name asc"
        assert params.get("top")  # page size always set on the skip/top endpoints

    def test_data_products_omits_optional_params_when_absent(self, monkeypatch):
        calls = self._capture(monkeypatch)
        _drain(_connector().read_table("data_products", {}, {}))
        params = calls[0]["params"]
        assert "domainId" not in params
        assert "orderBy" not in params

    def test_terms_translates_all_filters(self, monkeypatch):
        calls = self._capture(monkeypatch)
        _drain(
            _connector().read_table(
                "terms",
                {},
                {
                    "domain_id": "dom-1",
                    "parent_id": "par-1",
                    "keyword": "pii",
                    "order_by": "name asc",
                },
            )
        )
        params = calls[0]["params"]
        assert calls[0]["url"].endswith("/datagovernance/catalog/terms")
        assert params.get("domainId") == "dom-1"
        assert params.get("parentId") == "par-1"
        assert params.get("keyword") == "pii"
        assert params.get("orderBy") == "name asc"

    def test_terms_omits_optional_params_when_absent(self, monkeypatch):
        calls = self._capture(monkeypatch)
        _drain(_connector().read_table("terms", {}, {}))
        params = calls[0]["params"]
        for key in ("domainId", "parentId", "keyword", "orderBy"):
            assert key not in params


# --------------------------------------------------------------------------- #
# Connector version reporting
# --------------------------------------------------------------------------- #


class TestConnectorVersion:
    def test_constant_matches_pyproject(self):
        """CONNECTOR_VERSION must equal pyproject.toml's version, so the version a
        customer finds in copied or merged source is the real one. (Regex, not
        tomllib, so this runs on Python 3.10.)"""
        import pathlib
        import re

        pyproject = pathlib.Path(mp.__file__).with_name("pyproject.toml").read_text()
        match = re.search(r'^version\s*=\s*"([^"]+)"', pyproject, re.M)
        assert match, "no version in pyproject.toml"
        assert mp.CONNECTOR_VERSION == match.group(1)

    def test_version_logged_once_per_process(self, caplog, monkeypatch):
        monkeypatch.setattr(MicrosoftPurviewLakeflowConnect, "_version_logged", False)
        with caplog.at_level("INFO", logger=mp.__name__):
            _connector()
            _connector()
        hits = [r for r in caplog.records if mp.CONNECTOR_VERSION in r.getMessage()]
        assert len(hits) == 1
        assert "Microsoft Purview connector version" in hits[0].getMessage()


# --------------------------------------------------------------------------- #
# Empty objects in struct-typed fields
# --------------------------------------------------------------------------- #


class TestEmptyStructsBecomeNone:
    """Purview returns ``additionalProperties: {}`` on a data product with no
    data assets. The framework rejects an empty dict for a StructType, which
    aborted a whole managed pipeline, so the shapers turn ``{}`` into None."""

    def test_data_product_with_empty_additional_properties_converts(self):
        from databricks.labs.community_connector.libs.utils import parse_value
        from databricks.labs.community_connector.sources.microsoft_purview.microsoft_purview_schemas import (  # noqa: E501
            TABLE_SCHEMAS,
        )

        raw = {
            "id": "dp-1",
            "name": "no assets yet",
            "additionalProperties": {},
            "systemData": {"lastModifiedAt": "2026-11-11T17:55:26Z"},
        }
        rec = _connector()._shape_data_product(raw)
        assert rec["additionalProperties"] is None
        # The exact conversion that failed on the managed pipeline must succeed.
        row = parse_value(rec, TABLE_SCHEMAS["data_products"])
        assert row["additionalProperties"] is None

    def test_non_empty_struct_is_kept(self):
        raw = {"id": "dp-2", "additionalProperties": {"assetCount": 3}, "systemData": {}}
        rec = _connector()._shape_data_product(raw)
        assert rec["additionalProperties"] == {"assetCount": 3}
        assert rec["systemData"] is None  # empty nested struct also normalized

    def test_helper_handles_nested_structs_and_arrays(self):
        from pyspark.sql.types import ArrayType, StringType, StructField, StructType

        inner = StructType([StructField("a", StringType())])
        schema = StructType([
            StructField("s", StructType([StructField("child", inner)])),
            StructField("arr", ArrayType(inner)),
            StructField("plain", StringType()),
        ])
        rec = {"s": {"child": {}}, "arr": [{}, {"a": "x"}], "plain": ""}
        out = mp_utils.empty_structs_to_none(rec, schema)
        assert out == {"s": {"child": None}, "arr": [None, {"a": "x"}], "plain": ""}
