"""Unit tests for the Microsoft Purview connector's source-specific logic.

These exercise the pure logic directly with mocked HTTP — no network, no
simulator. The full read cycle against the community-connector API is covered
by ``LakeflowConnectTests`` (``test_microsoft_purview_lakeflow_connect.py``);
this file targets the pieces that harness does not fully drive:

* auth / connection configuration (token precedence, required options),
* the pagination helpers (``nextLink``, ``skip``/``top`` and continuation token),
* retry + non-200 error handling,
* the client-side incremental cursor engine (strict ``> since`` boundary so a
  non-empty batch always advances the offset, the
  init-time upper cap, and convergence when no forward progress is made),
* record shaping (``purview_tenant_id`` stamping, contacts normalization).
"""

import json
import re
from collections import Counter
from pathlib import Path

import pytest
import yaml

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
    MAX_RETRIES,
    TABLE_METADATA,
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

    def test_empty_page_with_next_link_is_followed(self):
        # The link, not the page, says whether more records exist.
        session = _Session(
            [
                _Resp(json_body={"value": [], "nextLink": "https://x/p2"}),
                _Resp(json_body={"value": [{"id": "2"}]}),
            ]
        )
        out = list(next_link_paginate(session, "https://x/p1", {}, "t"))
        assert [r["id"] for r in out] == ["2"]

    def test_repeated_next_link_raises(self):
        page = {"value": [{"id": "1"}], "nextLink": "https://x/p2"}
        session = _Session([_Resp(json_body=page), _Resp(json_body=page)])
        with pytest.raises(RuntimeError, match="repeated the nextLink"):
            list(next_link_paginate(session, "https://x/p1", {}, "t"))

    def test_page_without_a_list_raises(self):
        session = _Session([_Resp(json_body={"items": []})])
        with pytest.raises(RuntimeError, match="unrecognized t response"):
            list(next_link_paginate(session, "https://x/p1", {}, "t"))

    def test_a_list_body_where_a_records_key_is_expected_raises(self):
        # Not AttributeError from body.get: the intended shape error.
        expected = r"unrecognized t response: expected a list under 'value', got list"
        with pytest.raises(RuntimeError, match=expected):
            mp_utils.page_records([{"id": "1"}], "value", "t")
        session = _Session([_Resp(json_body=[{"id": "1"}])])
        with pytest.raises(RuntimeError, match=expected):
            list(next_link_paginate(session, "https://x/p1", {}, "t"))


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

    def test_empty_page_with_next_link_is_followed(self):
        session = _Session(
            [
                _Resp(json_body={"value": [], "nextLink": "https://x/t?skip=0&top=2"}),
                _Resp(json_body={"value": self._recs("a")}),
                _Resp(json_body={"value": []}),
            ]
        )
        out = list(skip_top_paginate(session, "https://x/t", {"top": "2"}, "t"))
        assert [r["id"] for r in out] == ["a"]

    def test_repeated_empty_next_link_raises(self):
        # Review repro: every page is {"value": [], "nextLink": X} with the same X.
        class _Repeating:
            calls = 0

            def get(self, url, params=None, timeout=None):
                self.calls += 1
                assert self.calls < 10, "still looping"
                return _Resp(json_body={"value": [], "nextLink": "https://x/next"})

        with pytest.raises(RuntimeError, match="repeated the nextLink for terms"):
            list(skip_top_paginate(_Repeating(), "https://x", {"top": "2"}, "terms"))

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

    def test_server_ignoring_skip_raises(self):
        """Guard: a server that ignores skip returns the same page again. Fail
        instead of ending the read early as if the table were complete."""
        same = {"value": self._recs("a", "b")}
        session = _Session([_Resp(json_body=same), _Resp(json_body=same)])
        out = []
        with pytest.raises(RuntimeError, match="repeated the previous page for terms"):
            out.extend(skip_top_paginate(session, "https://x/t", {"top": "2"}, "terms"))
        assert [r["id"] for r in out] == ["a", "b"]
        assert [p["skip"] for _, p in session.calls] == ["0", "2"]

    def test_pages_with_the_same_ids_but_other_data_are_read_on(self):
        # Equal-length pages with equal IDs: only identical records mean the
        # server ignored skip.
        pages = [
            {"value": [{"id": "f", "v": 1}], "count": 3},
            {"value": [{"id": "f", "v": 2}], "count": 3},
            {"value": [{"id": "f", "v": 3}], "count": 3},
        ]
        session = _Session([_Resp(json_body=b) for b in pages])
        out = list(skip_top_paginate(session, "https://x/t", {"top": "1"}, "terms"))
        assert [r["v"] for r in out] == [1, 2, 3]

    def test_pages_that_only_start_with_the_same_id_are_read_on(self):
        # The simulator's synthesized future records reuse one ID, so two pages
        # can start with it without the server ignoring skip.
        pages = [{"value": self._recs("f", "f"), "count": 3}, {"value": self._recs("f"), "count": 3}]
        session = _Session([_Resp(json_body=b) for b in pages])
        out = list(skip_top_paginate(session, "https://x/t", {"top": "2"}, "terms"))
        assert [r["id"] for r in out] == ["f", "f", "f"]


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

    @pytest.mark.parametrize("status", [401, 403])
    def test_auth_error_names_the_url_and_the_likely_cause(self, status):
        url = "https://x/datagovernance/quality/business-domains/d1/data-assets/a1/rules"
        session = _Session([_Resp(status=status, text='{"error": "Forbidden"}')])
        with pytest.raises(RuntimeError) as err:
            api_get(session, f"{url}?skipToken=secret-ish", {"api-version": "v"}, "dq_rules")
        message = str(err.value)
        assert message.startswith(f"Microsoft Purview API error for dq_rules: {status} from {url}.")
        assert "The token may have expired or may lack the needed role." in message
        assert "Data Quality" not in message
        assert message.endswith('{"error": "Forbidden"}')
        assert "?" not in message and "skipToken" not in message and "api-version" not in message

    def test_other_errors_name_the_url_without_its_query(self):
        session = _Session([_Resp(status=400, text="bad request")])
        with pytest.raises(RuntimeError) as err:
            api_get(session, "https://x/terms?skip=0", None, "terms")
        assert str(err.value) == (
            "Microsoft Purview API error for terms: 400 from https://x/terms. bad request"
        )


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

    @pytest.mark.parametrize("value", ["0001-01-01T00:00:00+05:00", "9999-12-31T23:59:59-05:00"])
    def test_out_of_range_after_utc_conversion_returns_none(self, value):
        """Near the date limits, converting to UTC overflows. That must read as
        a bad value (None), not raise and fail the whole read."""
        assert mp.MicrosoftPurviewLakeflowConnect._parse_ts(value) is None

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

    @pytest.mark.parametrize("table", ["data_products", "terms"])
    def test_a_table_page_size_sets_top_through_the_data_source(self, table):
        # The pipeline reads a table with .option("tableName", ...) and
        # .options(**table_config) (pipeline/ingestion_pipeline.py), and
        # LakeflowSource.__init__ builds the connector from those options
        # (sparkpds/lakeflow_datasource.py). So a table's page_size reaches it.
        from databricks.labs.community_connector.sources.microsoft_purview import (
            MicrosoftPurviewDataSource,
        )

        table_config = {"page_size": "7"}
        source = MicrosoftPurviewDataSource(
            {"tableName": table, "tenant_id": "tenant-abc", "access_token": "fake-token"}
            | table_config
        )
        session = _Session([_Resp(json_body={"value": [], "count": 0})])
        source.lakeflow_connect._session = session
        rows, _ = source.simpleStreamReader(source.schema()).read({})
        assert list(rows) == []
        ((url, params),) = session.calls
        path = {"data_products": "dataProducts", "terms": "terms"}[table]
        assert url.endswith(f"/datagovernance/catalog/{path}")
        assert params["top"] == "7"

    @pytest.mark.parametrize("table", ["data_products", "terms"])
    @pytest.mark.parametrize("value", ["dom-1,dom-2", "dom-1,", " , "])
    def test_a_comma_in_domain_id_raises_on_catalog_tables(self, monkeypatch, table, value):
        # The API's domainId filter takes one value; the dq_* tables take a list in
        # root_domain_ids.
        calls = self._capture(monkeypatch)
        with pytest.raises(ValueError, match=r"domain_id takes one domain ID.*root_domain_ids on the dq_\* tables"):
            _drain(_connector().read_table(table, {}, {"domain_id": value}))
        assert calls == []

    @pytest.mark.parametrize("table", ["data_products", "terms"])
    @pytest.mark.parametrize("value", ["dom-1", " dom-1 "])
    def test_a_single_domain_id_is_sent_as_given(self, monkeypatch, table, value):
        calls = self._capture(monkeypatch)
        _drain(_connector().read_table(table, {}, {"domain_id": value}))
        assert calls[0]["params"]["domainId"] == value


# --------------------------------------------------------------------------- #
# Connector version reporting
# --------------------------------------------------------------------------- #


class TestConnectorSpec:
    def test_allowlist_holds_the_table_options_the_code_reads(self):
        # page_size is a connection option that a table can also set: the pipeline
        # passes a table's options into the connector's options.
        spec = yaml.safe_load((Path(mp.__file__).parent / "connector_spec.yaml").read_text())
        allowlist = spec["external_options_allowlist"].split(",")
        assert allowlist == [
            "domain_id",
            "parent_id",
            "keyword",
            "order_by",
            "write_only",
            "page_size",
            "root_domain_ids",
        ]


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


# --------------------------------------------------------------------------- #
# Data quality tables (opt-in)
# --------------------------------------------------------------------------- #

_DOM, _SUB, _PROD, _CAT = "dom-1", "sub-1", "prod-1", "cat-1"
_ZERO = "00000000-0000-0000-0000-000000000000"
_FQN = "databricks://ms-1/catalogs/demo/schemas/sales/tables/customers"
_DQ_TABLES = ["dq_assets", "dq_rules", "dq_rule_results"]


def _col(name):
    return {"type": "Column", "value": name}


_RULE = {
    "id": "rule-1",
    "name": "NotNull_rule_1",
    "description": "",
    "type": "NotNull",
    "status": "Active",
    "typeProperties": {"column": _col("customer_label")},
    # Portal-made rules carry these settings beside typeProperties.
    "filters": ["incremental"],
    "isClonedRule": False,
    # Live shape: status is a boolean and alert an object.
    "threshold": {
        "lower": 80,
        "upper": 95,
        "status": True,
        "alert": {"status": False, "condition": None, "receivers": []},
    },
}
# A distinct value per result field, so a swapped or dropped field fails.
_SNAPSHOT = {
    "assetScore": 0.85,
    "rules": [
        dict(
            _RULE,
            score=0.9,
            totalRows=200,
            passedRows=180,
            failedRows=12,
            emptyRows=5,
            miscastRows=3,
        )
    ],
    "job": {"jobId": "job-1"},
}


class _Router:
    """A session answering by URL: ``routes`` maps a regex to a ``(url, params)
    -> _Resp`` function or a list of responses popped in order."""

    def __init__(self, routes):
        self.routes = [(re.compile(p), r) for p, r in routes.items()]
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params))
        for pattern, route in self.routes:
            if pattern.search(url):
                return route(url, params) if callable(route) else route.pop(0)
        raise AssertionError(f"unexpected request {url}")

    def to(self, pattern):
        return [c for c in self.calls if re.search(pattern, c[0])]


def _ok(body):
    return lambda url, params: _Resp(json_body=body)


def _not_found(code):
    """A 404 with the live "not found" body."""
    body = {"error": {"code": code, "message": "... does not exist."}}
    return _Resp(status=404, json_body=body, text=json.dumps(body))


def _missing(url, params):
    return _not_found("DataQualityNotFoundError")


class _EmptyResp(_Resp):
    """The live 404 for a wrong route: no body, so ``.json()`` fails."""

    def __init__(self, status):
        super().__init__(status=status)

    def json(self):
        raise ValueError("Expecting value: line 1 column 1 (char 0)")


def _wrong_route(url, params):
    return _EmptyResp(404)


class _NullResp(_Resp):
    """A 200 whose JSON body is ``null``."""

    def __init__(self):
        super().__init__(status=200, text="null")

    def json(self):
        return None


def _null_200(url, params):
    return _NullResp()


def _routes(**overrides):
    """One domain with subdomain ``sub-1``; data product ``prod-1`` lives in the
    subdomain with one catalog asset. The domain asset list is the live empty
    body, as for a domain whose rules all live under data products."""

    def products(url, params):
        rows = [{"id": _PROD, "domain": _SUB}] if params["domainId"] == _SUB else []
        return _Resp(json_body={"value": rows, "count": len(rows)})

    routes = {
        "businessdomains": _ok({"value": [{"id": _DOM}, {"id": _SUB, "parentId": _DOM}]}),
        "dataProducts$": products,
        "relationships$": _ok({"value": [{"entityId": _CAT}]}),
        "dataAssets/": _ok({"id": _CAT, "source": {"fqn": _FQN}}),
        "data-products/[^/]+/data-assets/[^/]+/rules$": _ok([_RULE]),
        "data-products/[^/]+/data-assets/[^/]+/snapshots$": _ok(_SNAPSHOT),
        "business-domains/[^/]+/assets$": _ok({"continuationToken": None, "response": []}),
        # Live, an asset with no rules answers 200 [], and one with no run a 404.
        "business-domains/[^/]+/data-assets/[^/]+/rules$": _ok([]),
        "business-domains/[^/]+/data-assets/[^/]+/snapshots$": _missing,
    }
    # Overrides first: the router takes the first pattern that matches.
    return {**overrides, **{k: v for k, v in routes.items() if k not in overrides}}


def _dq(routes=None, **options):
    conn = _connector(include_data_quality="true", **options)
    conn._session = _Router(routes or _routes())
    return conn


def _read(conn, table, **table_options):
    records, offset = conn.read_table(table, {}, table_options)
    assert offset == {}
    return list(records)


class TestDataQualityTables:
    @pytest.mark.parametrize(
        "options",
        [{}, {"include_data_quality": "false"}]
        + [{"include_data_quality": v} for v in ("1", "yes", "on", "")],
    )
    def test_listed_and_read_only_with_the_connection_option(self, options):
        # {} is a 1.0.x connection after an upgrade: it has no such option.
        # Only "true" turns the tables on, as the spec and the error say.
        conn = _connector(**options)
        assert conn.list_tables() == ["business_domains", "data_products", "terms"]
        for table in _DQ_TABLES:
            with pytest.raises(ValueError, match="connection option include_data_quality"):
                conn.read_table(table, {}, {})
            # A table option doesn't enable them; only the connection option does.
            with pytest.raises(ValueError, match="connection option include_data_quality"):
                conn.read_table(table, {}, {"include_data_quality": "true"})
        assert set(_DQ_TABLES) <= set(_dq().list_tables())
        assert _read(_dq(), "dq_rules")

    @pytest.mark.parametrize("value", ["true", "TRUE", " True "])
    def test_true_is_case_insensitive_and_trimmed(self, value):
        assert set(_DQ_TABLES) <= set(_connector(include_data_quality=value).list_tables())

    def test_snapshots_keyed_by_domain_product_and_asset(self):
        meta = {t: _connector().read_table_metadata(t, {}) for t in _DQ_TABLES}
        assert {m["ingestion_type"] for m in meta.values()} == {"snapshot"}
        scope = ["businessDomainId", "dataProductId", "assetId"]
        assert meta["dq_assets"]["primary_keys"] == scope
        assert (
            meta["dq_rules"]["primary_keys"]
            == meta["dq_rule_results"]["primary_keys"]
            == (scope + ["id"])
        )

    def test_portal_rule_is_read_through_the_data_product_path(self):
        # Live: the portal stored its rule under the data product and the catalog
        # asset ID of a subdomain; the domain-scoped "asset DQ" calls showed nothing.
        conn = _dq()
        (rec,) = _read(conn, "dq_rules")
        assert (rec["businessDomainId"], rec["dataProductId"], rec["assetId"]) == (
            _SUB,
            _PROD,
            _CAT,
        )
        assert (rec["id"], rec["type"], rec["column"]) == ("rule-1", "NotNull", "customer_label")
        assert rec["purview_tenant_id"] == "tenant-abc"
        ((url, params),) = conn._session.to("/rules$")
        assert url.endswith(
            f"/quality/business-domains/{_SUB}/data-products/{_PROD}/data-assets/{_CAT}/rules"
        )
        assert params == {"api-version": "2026-01-12-preview"}
        ((url, params),) = conn._session.to("relationships$")
        assert params == {"api-version": API_VERSION, "entityType": "DATAASSET"}

    @pytest.mark.parametrize(
        "rule_type,props,expected",
        [
            ("Unique", {"column": _col("id")}, ("id", None, None, None)),
            (
                "Duplicate",
                {"columns": [_col("id"), _col("region")]},
                (None, ["id", "region"], None, None),
            ),
            (
                "Regex",
                {"column": _col("email"), "pattern": "^[^@]+@[^@]+$"},
                ("email", None, None, "^[^@]+@[^@]+$"),
            ),
            (
                "TypeMatch",
                {"column": _col("ordered_on"), "dataType": "date"},
                ("ordered_on", None, None, None),
            ),
            (
                "CustomTruth",
                {"condition": "{quantity} > 0", "columns": [_col("quantity")]},
                (None, ["quantity"], "{quantity} > 0", None),
            ),
            (
                "CustomSQL",
                {"condition": "qty > 0", "columns": [_col("qty")]},
                (None, ["qty"], "qty > 0", None),
            ),
            (
                "ReferenceCheck",
                {
                    "column": _col("region"),
                    "referenceColumn": _col("code"),
                    "referenceAsset": {"type": "DataAssetReference", "referenceId": "c"},
                    "referenceDataProduct": {"type": "DataProductReference", "referenceId": "p"},
                },
                ("region", None, None, None),
            ),
        ],
    )
    def test_live_rule_shapes_keep_type_properties_whole(self, rule_type, props, expected):
        # expected: (column, columns, condition, pattern), written out per case.
        rule = dict(_RULE, type=rule_type, typeProperties=props)
        (rec,) = _read(
            _dq(_routes(**{"data-products/[^/]+/data-assets/[^/]+/rules$": _ok([rule])})),
            "dq_rules",
        )
        assert json.loads(rec["typeProperties"]) == props
        assert (rec["column"], rec["columns"], rec["condition"], rec["pattern"]) == expected

    def test_rule_settings_and_the_raw_rule_are_kept(self):
        (rec,) = _read(_dq(), "dq_rules")
        assert json.loads(rec["filters"]) == ["incremental"]
        assert json.loads(rec["threshold"]) == _RULE["threshold"]
        assert json.loads(rec["rule_json"]) == _RULE

    @pytest.mark.parametrize(
        "value,expected",
        [(None, None), ({}, "{}"), ([], "[]"), ({"b": 1, "a": 2}, '{"a": 2, "b": 1}'), ("x", '"x"')],
    )
    def test_json_text_is_null_only_for_none(self, value, expected):
        assert mp_utils.json_text(value) == expected

    @pytest.mark.parametrize("key", ["typeProperties", "filters", "threshold"])
    @pytest.mark.parametrize("value,expected", [("absent", None), (None, None), ({}, "{}")])
    def test_json_columns_share_one_rule(self, key, value, expected):
        # Absent or None gives null; any other value, {} included, its JSON text.
        rule = {k: v for k, v in _RULE.items() if k != key}
        if value != "absent":
            rule[key] = value
        rules = {"data-products/[^/]+/data-assets/[^/]+/rules$": _ok([rule])}
        (rec,) = _read(_dq(_routes(**rules)), "dq_rules")
        assert rec[key] == expected

    def test_rule_without_settings_has_null_settings(self):
        rule = {k: v for k, v in _RULE.items() if k not in ("filters", "threshold")}
        rules = {"data-products/[^/]+/data-assets/[^/]+/rules$": _ok([rule])}
        (rec,) = _read(_dq(_routes(**rules)), "dq_rules")
        assert (rec["filters"], rec["threshold"]) == (None, None)
        assert json.loads(rec["rule_json"]) == rule

    def test_assets_from_both_paths(self):
        standalone = {"assetId": "dq-9", "fqn": "abfss://lake/raw/orders", "dataProductId": _ZERO}
        conn = _dq(
            _routes(
                **{
                    "business-domains/[^/]+/assets$": lambda u, p: _Resp(
                        json_body={
                            "continuationToken": None,
                            "response": [standalone] if f"/{_DOM}/" in u else [],
                        }
                    )
                }
            )
        )
        rows = {(r["dataProductId"], r["assetId"]): r["fqn"] for r in _read(conn, "dq_assets")}
        assert rows == {(_PROD, _CAT): _FQN, (_ZERO, "dq-9"): "abfss://lake/raw/orders"}
        ((_, params),) = conn._session.to("dataAssets/")
        assert params["includeLineage"] == "false"
        # The domain path asks for assets outside any data product only.
        assert {p["dataProductId"] for _, p in conn._session.to("/assets$")} == {_ZERO}

    def test_rule_results_from_the_latest_snapshot(self):
        conn = _dq()
        (rec,) = _read(conn, "dq_rule_results")
        assert (rec["assetId"], rec["id"], rec["name"]) == (_CAT, "rule-1", "NotNull_rule_1")
        assert rec["totalRows"] == 200
        assert rec["passedRows"] == 180
        assert rec["failedRows"] == 12
        assert rec["emptyRows"] == 5
        assert rec["miscastRows"] == 3
        assert rec["score"] == 0.9
        assert rec["assetScore"] == 0.85
        assert rec["jobId"] == "job-1"
        ((url, params),) = conn._session.to("data-products/.*/snapshots$")
        assert url.endswith(
            f"/quality/business-domains/{_SUB}/data-products/{_PROD}/data-assets/{_CAT}/snapshots"
        )
        assert params == {"api-version": "2026-01-12-preview"}

    def test_snapshot_without_a_job_has_a_null_job_id(self):
        snapshot = {k: v for k, v in _SNAPSHOT.items() if k != "job"}
        snaps = {"data-products/[^/]+/data-assets/[^/]+/snapshots$": _ok(snapshot)}
        (rec,) = _read(_dq(_routes(**snaps)), "dq_rule_results")
        assert rec["jobId"] is None

    def test_standalone_asset_without_fqn_has_a_null_fqn(self):
        # Its assetId is a DQ asset ID, not a catalog one: no catalog lookup.
        conn = _dq(
            _routes(
                **{
                    "business-domains/[^/]+/assets$": lambda u, p: _Resp(
                        json_body={
                            "continuationToken": None,
                            "response": [{"assetId": "dq-9"}] if f"/{_DOM}/" in u else [],
                        }
                    )
                }
            )
        )
        rows = {r["assetId"]: r["fqn"] for r in _read(conn, "dq_assets")}
        assert rows == {_CAT: _FQN, "dq-9": None}
        assert [u for u, _ in conn._session.to("dataAssets/")] == [
            f"https://api.purview-service.microsoft.com/datagovernance/catalog/dataAssets/{_CAT}"
        ]

    def test_scopes_carry_their_kind(self):
        standalone = {"continuationToken": None, "response": [{"assetId": "dq-9", "fqn": "f"}]}
        conn = _dq(_routes(**{"business-domains/[^/]+/assets$": _ok(standalone)}))
        kinds = {(s["dataProductId"], s["kind"]) for s in conn._dq_scopes([], Counter())}
        assert kinds == {(_PROD, "product"), (_ZERO, "standalone")}

    def test_a_product_scope_takes_its_fqn_from_the_catalog_even_with_an_fqn_key(self):
        # The scope kind, not the presence of an fqn key, picks the lookup.
        conn = _dq()
        scope = {
            "kind": "product",
            "businessDomainId": _SUB,
            "dataProductId": _PROD,
            "assetId": _CAT,
            "fqn": None,
        }
        (rec,) = conn._dq_rows("dq_assets", scope, {}, Counter())
        assert rec["fqn"] == _FQN
        assert len(conn._session.to("dataAssets/")) == 1

    def test_a_product_without_a_domain_takes_the_queried_domain(self):
        # prod-2 has no domain field: its scope uses the domain it was listed under.
        def products(url, params):
            rows = {_SUB: [{"id": _PROD, "domain": _SUB}], _DOM: [{"id": "prod-2"}]}
            rows = rows[params["domainId"]]
            return _Resp(json_body={"value": rows, "count": len(rows)})

        conn = _dq(_routes(**{"dataProducts$": products}))
        rows = {r["dataProductId"]: r["businessDomainId"] for r in _read(conn, "dq_rules")}
        assert rows == {_PROD: _SUB, "prod-2": _DOM}
        quality = f"{DEFAULT_ENDPOINT}/datagovernance/quality/business-domains"
        assert sorted(u for u, _ in conn._session.to("/rules$")) == [
            f"{quality}/{_DOM}/data-products/prod-2/data-assets/{_CAT}/rules",
            f"{quality}/{_SUB}/data-products/{_PROD}/data-assets/{_CAT}/rules",
        ]

    def test_an_asset_linked_by_two_products_is_looked_up_once(self):
        def products(url, params):
            rows = [{"id": p, "domain": _SUB} for p in ("prod-1", "prod-2")]
            rows = rows if params["domainId"] == _SUB else []
            return _Resp(json_body={"value": rows, "count": len(rows)})

        conn = _dq(_routes(**{"dataProducts$": products}))
        rows = {(r["dataProductId"], r["assetId"]): r["fqn"] for r in _read(conn, "dq_assets")}
        assert rows == {("prod-1", _CAT): _FQN, ("prod-2", _CAT): _FQN}
        assert len(conn._session.to("dataAssets/")) == 1

    def test_deleted_catalog_asset_has_a_null_fqn_and_the_others_land(self):
        # A stale relationship can point at a data asset deleted from the catalog.
        def data_asset(url, params):
            if url.endswith("/cat-gone"):
                return _not_found("DataCatalogNotFoundError")
            return _Resp(json_body={"id": _CAT, "source": {"fqn": _FQN}})

        relationships = {"value": [{"entityId": _CAT}, {"entityId": "cat-gone"}]}
        conn = _dq(_routes(**{"relationships$": _ok(relationships), "dataAssets/": data_asset}))
        rows = {r["assetId"]: r["fqn"] for r in _read(conn, "dq_assets")}
        assert rows == {_CAT: _FQN, "cat-gone": None}

    def _dq_log(self, caplog, conn, table, **table_options):
        with caplog.at_level("INFO", logger=mp.__name__):
            _read(conn, table, **table_options)
        return [r.getMessage() for r in caplog.records if "Microsoft Purview dq_" in r.getMessage()]

    def test_rows_are_yielded_as_read_and_logged_at_the_end(self, caplog):
        # The first row arrives before the last scope is requested, and the
        # summary line is logged only when the iterator is exhausted.
        relationships = {"value": [{"entityId": _CAT}, {"entityId": "cat-2"}]}
        conn = _dq(_routes(**{"relationships$": _ok(relationships)}))
        with caplog.at_level("INFO", logger=mp.__name__):
            records, offset = conn.read_table("dq_rules", {}, {})
            first = next(records)
            assert (first["assetId"], first["id"]) == (_CAT, "rule-1")
            assert [u for u, _ in conn._session.to("/rules$")] == [
                f"{DEFAULT_ENDPOINT}/datagovernance/quality/business-domains/{_SUB}"
                f"/data-products/{_PROD}/data-assets/{_CAT}/rules"
            ]
            assert not [r for r in caplog.records if "Microsoft Purview dq_" in r.getMessage()]
            rest = list(records)
        assert offset == {}
        assert [r["assetId"] for r in rest] == ["cat-2"]
        lines = [r.getMessage() for r in caplog.records if "Microsoft Purview dq_" in r.getMessage()]
        assert lines == [
            "Microsoft Purview dq_rules: root_domain_ids=all domains=2 "
            "data_products=1 assets=2 not_found=0 rows=2"
        ]

    def test_each_read_logs_its_counts(self, caplog):
        routes = _routes(**{"data-products/[^/]+/data-assets/[^/]+/snapshots$": _missing})
        assert self._dq_log(caplog, _dq(routes), "dq_rule_results", root_domain_ids=_DOM) == [
            f"Microsoft Purview dq_rule_results: root_domain_ids={_DOM} domains=2 "
            "data_products=1 assets=1 not_found=1 rows=0"
        ]

    def test_the_log_counts_catalog_404s_and_says_all_without_root_domain_ids(self, caplog):
        def data_asset(url, params):
            if url.endswith("/cat-gone"):
                return _not_found("DataCatalogNotFoundError")
            return _Resp(json_body={"id": _CAT, "source": {"fqn": _FQN}})

        relationships = {"value": [{"entityId": _CAT}, {"entityId": "cat-gone"}]}
        conn = _dq(_routes(**{"relationships$": _ok(relationships), "dataAssets/": data_asset}))
        assert self._dq_log(caplog, conn, "dq_assets") == [
            "Microsoft Purview dq_assets: root_domain_ids=all domains=2 "
            "data_products=1 assets=2 not_found=1 rows=2"
        ]

    def test_domain_path_reads_rules_of_assets_outside_products(self):
        routes = _routes(
            **{
                "business-domains/[^/]+/assets$": lambda u, p: _Resp(
                    json_body={
                        "continuationToken": None,
                        "response": [{"assetId": "dq-9", "fqn": "f"}] if f"/{_DOM}/" in u else [],
                    }
                ),
                "business-domains/[^/]+/data-assets/[^/]+/rules$": _ok([dict(_RULE, id="rule-9")]),
            }
        )
        conn = _dq(routes)
        rows = {(r["dataProductId"], r["id"]) for r in _read(conn, "dq_rules")}
        assert rows == {(_PROD, "rule-1"), (_ZERO, "rule-9")}
        ((url, params),) = [c for c in conn._session.to("/rules$") if "dq-9" in c[0]]
        assert url.endswith(f"/business-domains/{_DOM}/data-assets/dq-9/rules")
        assert params["dataProductId"] == _ZERO

    def test_asset_list_pages_by_continuation_token(self):
        # Live shape: {"continuationToken", "response"}, not the documented
        # {"value", "nextLink"}; the token goes back as a query parameter.
        pages = [
            _Resp(json_body={"continuationToken": "t1", "response": [{"assetId": "a1"}]}),
            _Resp(json_body={"continuationToken": "t2", "response": []}),
            _Resp(json_body={"continuationToken": None, "response": [{"assetId": "a2"}]}),
        ]
        conn = _dq(
            _routes(
                **{
                    "businessdomains": _ok({"value": [{"id": _SUB}]}),
                    "business-domains/[^/]+/assets$": pages,
                }
            )
        )
        ids = {r["assetId"] for r in _read(conn, "dq_assets", root_domain_ids=_SUB)}
        assert ids == {_CAT, "a1", "a2"}
        calls = list(conn._session.to("/assets$"))
        assert all(
            p["api-version"] == "2026-01-12-preview" and p["dataProductId"] == _ZERO
            for _, p in calls
        )
        tokens = [p.get("continuationToken") for _, p in calls]
        assert tokens == [None, "t1", "t2"]

    def test_repeated_continuation_token_raises(self):
        page = {"continuationToken": "t1", "response": [{"assetId": "a1"}]}
        conn = _dq(_routes(**{"business-domains/[^/]+/assets$": _ok(page)}))
        with pytest.raises(RuntimeError, match="repeated the continuationToken"):
            _read(conn, "dq_assets")

    @pytest.mark.parametrize("body", [{"value": [], "nextLink": None}, {"response": {}}])
    def test_unknown_asset_list_shape_raises(self, body):
        conn = _dq(_routes(**{"business-domains/[^/]+/assets$": _ok(body)}))
        with pytest.raises(RuntimeError, match="unrecognized dq_assets response"):
            _read(conn, "dq_assets")

    def test_rules_response_that_is_not_a_list_raises(self):
        conn = _dq(_routes(**{"data-products/[^/]+/data-assets/[^/]+/rules$": _ok({"x": 1})}))
        with pytest.raises(RuntimeError, match="unrecognized dq_rules response"):
            _read(conn, "dq_rules")

    def test_root_domain_ids_reads_its_subdomains(self):
        # Live: the dataProducts domainId filter is exact, and products made in a
        # subdomain are listed only under it.
        conn = _dq()
        rows = _read(conn, "dq_rules", root_domain_ids=_DOM)
        assert [r["businessDomainId"] for r in rows] == [_SUB]
        assert [p["domainId"] for _, p in conn._session.to("dataProducts$")] == [_DOM, _SUB]

    def test_a_snapshots_404_means_no_run_yet(self):
        routes = _routes(**{"data-products/[^/]+/data-assets/[^/]+/snapshots$": _missing})
        assert _read(_dq(routes), "dq_rule_results") == []

    @pytest.mark.parametrize(
        "route",
        [
            "data-products/[^/]+/data-assets/[^/]+/rules$",
            "business-domains/[^/]+/data-assets/[^/]+/rules$",
        ],
    )
    def test_a_rules_404_raises(self, route):
        # Live, an asset with no rules answers 200 []; a rules 404 is not "no rules".
        standalone = {"continuationToken": None, "response": [{"assetId": "dq-9", "fqn": "f"}]}
        routes = _routes(
            **{route: _missing, "business-domains/[^/]+/assets$": _ok(standalone)}
        )
        with pytest.raises(RuntimeError, match="dq_rules: 404 from https://"):
            _read(_dq(routes), "dq_rules")

    def test_an_asset_with_no_rules_answers_an_empty_list(self, caplog):
        routes = _routes(**{"data-products/[^/]+/data-assets/[^/]+/rules$": _ok([])})
        assert self._dq_log(caplog, _dq(routes), "dq_rules") == [
            "Microsoft Purview dq_rules: root_domain_ids=all domains=2 "
            "data_products=1 assets=1 not_found=0 rows=0"
        ]

    def test_a_404_without_a_not_found_code_raises(self):
        # Live, a wrong route answers 404 with an empty body; a snapshot read
        # as empty there would delete the table's rows.
        routes = _routes(**{"data-products/[^/]+/data-assets/[^/]+/snapshots$": _wrong_route})
        with pytest.raises(RuntimeError) as err:
            _read(_dq(routes), "dq_rule_results")
        url = (
            f"{DEFAULT_ENDPOINT}/datagovernance/quality/business-domains/{_SUB}"
            f"/data-products/{_PROD}/data-assets/{_CAT}/snapshots"
        )
        assert str(err.value).startswith(
            f"Microsoft Purview API error for dq_snapshots: 404 from {url}."
        )
        assert "?" not in str(err.value)

    def test_a_catalog_404_without_a_not_found_code_raises(self):
        with pytest.raises(RuntimeError, match=r"data_asset: 404 from https://\S+/dataAssets/cat-1\."):
            _read(_dq(_routes(**{"dataAssets/": _wrong_route})), "dq_assets")

    @pytest.mark.parametrize(
        "body",
        [{}, {"error": {"code": "NotFound"}}, {"error": "DataQualityNotFoundError"}, []],
    )
    def test_missing_ok_needs_a_not_found_error_code(self, body):
        session = _Session([_Resp(status=404, json_body=body)])
        with pytest.raises(RuntimeError, match="404 from https://x/a/rules"):
            api_get(session, "https://x/a/rules?x=1", None, "dq_rules", missing_ok=True)

    @pytest.mark.parametrize(
        "table,route,label",
        [
            ("dq_rules", "data-products/[^/]+/data-assets/[^/]+/rules$", "dq_rules"),
            ("dq_rule_results", "data-products/[^/]+/data-assets/[^/]+/snapshots$", "dq_snapshots"),
            ("dq_assets", "dataAssets/", "data_asset"),
        ],
    )
    def test_a_200_with_a_null_body_raises(self, table, route, label):
        # A null body read as "missing" would empty the snapshot, or clear fqn.
        with pytest.raises(RuntimeError, match=rf"null body for {label} from https://\S+\.$"):
            _read(_dq(_routes(**{route: _null_200})), table)

    @pytest.mark.parametrize("body", [{}, {"rules": {}}])
    def test_a_snapshot_without_a_rules_list_raises(self, body):
        # Read as empty, such a body would clear the asset's dq_rule_results rows.
        snaps = {"data-products/[^/]+/data-assets/[^/]+/snapshots$": _ok(body)}
        with pytest.raises(RuntimeError, match="unrecognized dq_snapshots response"):
            _read(_dq(_routes(**snaps)), "dq_rule_results")

    @pytest.mark.parametrize("body", [[], [_SNAPSHOT]])
    def test_a_snapshot_list_body_raises_the_labelled_error(self, body):
        # The records are read before job, so a list body gets the labelled
        # error and not AttributeError from body.get("job").
        snaps = {"data-products/[^/]+/data-assets/[^/]+/snapshots$": _ok(body)}
        with pytest.raises(RuntimeError) as err:
            _read(_dq(_routes(**snaps)), "dq_rule_results")
        assert str(err.value) == (
            "Microsoft Purview API returned an unrecognized dq_snapshots response: "
            "expected a list under 'rules', got list"
        )

    @pytest.mark.parametrize(
        "table,leaf",
        [("dq_rules", "rules"), ("dq_rule_results", "snapshots")],
    )
    @pytest.mark.parametrize("rule_id", ["absent", None, ""])
    def test_a_record_without_an_id_raises(self, table, leaf, rule_id):
        # Microsoft's reference doesn't mark id as required on a rule or a
        # snapshot result; read as is, it would be a null primary key.
        rule = {k: v for k, v in _SNAPSHOT["rules"][0].items() if k != "id"}
        if rule_id != "absent":
            rule["id"] = rule_id
        body = [rule] if leaf == "rules" else dict(_SNAPSHOT, rules=[rule])
        route = f"data-products/[^/]+/data-assets/[^/]+/{leaf}$"
        with pytest.raises(RuntimeError) as err:
            _read(_dq(_routes(**{route: _ok(body)})), table)
        url = (
            f"{DEFAULT_ENDPOINT}/datagovernance/quality/business-domains/{_SUB}"
            f"/data-products/{_PROD}/data-assets/{_CAT}/{leaf}"
        )
        assert str(err.value) == (
            f"Microsoft Purview API returned a {table} record with no id from {url}."
        )

    def test_a_null_body_error_names_the_url_without_its_query(self):
        session = _Session([_NullResp()])
        with pytest.raises(RuntimeError) as err:
            api_get(session, "https://x/a/rules?skipToken=t", None, "dq_rules", missing_ok=True)
        assert str(err.value) == (
            "Microsoft Purview API returned a null body for dq_rules from https://x/a/rules."
        )

    @pytest.mark.parametrize(
        "table,route,code",
        [
            ("dq_rule_results", "data-products/[^/]+/data-assets/[^/]+/snapshots$", "DataQualityNotFoundError"),
            ("dq_assets", "dataAssets/", "DataCatalogNotFoundError"),
        ],
    )
    def test_a_not_found_404_still_means_missing(self, table, route, code):
        rows = _read(_dq(_routes(**{route: lambda u, p: _not_found(code)})), table)
        if table == "dq_assets":
            assert [r["fqn"] for r in rows] == [None]
        else:
            assert rows == []

    @pytest.mark.parametrize("code", ["DataQualityNotFoundError", "DataCatalogNotFoundError"])
    def test_missing_ok_returns_none_for_a_not_found_error(self, code):
        session = _Session([_not_found(code)])
        assert api_get(session, "https://x/a", None, "t", missing_ok=True) is None

    @pytest.mark.parametrize("table", ["business_domains", "data_products", "terms"])
    def test_a_catalog_403_has_no_data_quality_hint(self, table):
        conn = _connector()
        conn._session = _Session([_Resp(status=403, text="denied")])
        with pytest.raises(RuntimeError) as err:
            _drain(conn.read_table(table, {}, {}))
        assert "may lack the needed role" in str(err.value)
        assert "Data Quality" not in str(err.value)

    def test_a_catalog_403_inside_a_dq_read_has_no_data_quality_hint(self):
        routes = _routes(**{"dataAssets/": lambda u, p: _Resp(status=403, text="denied")})
        with pytest.raises(RuntimeError, match="data_asset: 403") as err:
            _read(_dq(routes), "dq_assets")
        assert "Data Quality" not in str(err.value)

    @pytest.mark.parametrize(
        "table,route,label",
        [
            ("dq_rules", "data-products/[^/]+/data-assets/[^/]+/rules$", "dq_rules"),
            ("dq_rule_results", "data-products/[^/]+/data-assets/[^/]+/snapshots$", "dq_snapshots"),
            ("dq_assets", "business-domains/[^/]+/assets$", "dq_assets"),
        ],
    )
    def test_a_dq_403_names_the_data_quality_role(self, table, route, label):
        routes = _routes(**{route: lambda u, p: _Resp(status=403, text="denied")})
        with pytest.raises(RuntimeError, match=f"{label}: 403") as err:
            _read(_dq(routes), table)
        assert (
            "The token may have expired or may lack a Data Quality role on the governance domain."
            in str(err.value)
        )

    _RULES_URL = (
        f"{DEFAULT_ENDPOINT}/datagovernance/quality/business-domains/{_SUB}"
        f"/data-products/{_PROD}/data-assets/{_CAT}/rules"
    )

    def test_a_400_raises_the_generic_error_with_the_url(self):
        routes = _routes(
            **{
                "data-products/[^/]+/data-assets/[^/]+/rules$": lambda u, p: _Resp(
                    status=400, text="bad request"
                )
            }
        )
        conn = _dq(routes)
        with pytest.raises(RuntimeError) as err:
            _read(conn, "dq_rules")
        assert str(err.value) == (
            f"Microsoft Purview API error for dq_rules: 400 from {self._RULES_URL}. bad request"
        )
        # A 400 isn't retried.
        assert len(conn._session.to("/rules$")) == 1

    def test_a_503_that_persists_raises_after_max_retries(self, monkeypatch):
        slept = []
        monkeypatch.setattr(mp_utils.time, "sleep", slept.append)
        routes = _routes(
            **{
                "data-products/[^/]+/data-assets/[^/]+/rules$": lambda u, p: _Resp(
                    status=503, text="unavailable"
                )
            }
        )
        conn = _dq(routes)
        with pytest.raises(RuntimeError) as err:
            _read(conn, "dq_rules")
        assert str(err.value) == (
            f"Microsoft Purview API error for dq_rules: 503 from {self._RULES_URL}. unavailable"
        )
        assert len(conn._session.to("/rules$")) == MAX_RETRIES
        # No wait after the last attempt.
        assert len(slept) == MAX_RETRIES - 1

    def test_a_scope_listed_twice_is_read_once(self):
        conn = _dq(_routes(**{"relationships$": _ok({"value": [{"entityId": _CAT}] * 2})}))
        assert len(_read(conn, "dq_rules")) == 1
        assert len(conn._session.to("/rules$")) == 1

    @pytest.mark.parametrize("table", ["dq_assets", "dq_rules", "dq_rule_results"])
    def test_keys_that_differ_only_in_scope_are_all_kept(self, table):
        # One rule ID under two assets, one asset in two products; an exact
        # duplicate row inside one response is kept once.
        def products(url, params):
            rows = [{"id": p, "domain": _SUB} for p in ("prod-1", "prod-2")]
            rows = rows if params["domainId"] == _SUB else []
            return _Resp(json_body={"value": rows, "count": len(rows)})

        def relationships(url, params):
            assets = ["cat-1", "cat-2"] if "/prod-1/" in url else ["cat-1"]
            return _Resp(json_body={"value": [{"entityId": a} for a in assets]})

        routes = _routes(
            **{
                "dataProducts$": products,
                "relationships$": relationships,
                "data-products/[^/]+/data-assets/[^/]+/rules$": _ok([_RULE, _RULE]),
                "data-products/[^/]+/data-assets/[^/]+/snapshots$": _ok(
                    dict(_SNAPSHOT, rules=_SNAPSHOT["rules"] * 2)
                ),
            }
        )
        rows = _read(_dq(routes), table)
        keys = sorted((r["dataProductId"], r["assetId"], r.get("id")) for r in rows)
        rule_id = None if table == "dq_assets" else "rule-1"
        # A list, not a set: the duplicate rule in each response must be dropped.
        assert len(rows) == 3
        assert keys == [
            ("prod-1", "cat-1", rule_id),
            ("prod-1", "cat-2", rule_id),
            ("prod-2", "cat-1", rule_id),
        ]

    def test_root_domain_ids_reaches_a_grandchild_domain(self):
        domains = [
            {"id": _DOM},
            {"id": _SUB, "parentId": _DOM},
            {"id": "grand-1", "parentId": _SUB},
            {"id": "other-1"},
        ]

        def products(url, params):
            owner = {"grand-1": "prod-g", "other-1": "prod-o"}.get(params["domainId"])
            rows = [{"id": owner, "domain": params["domainId"]}] if owner else []
            return _Resp(json_body={"value": rows, "count": len(rows)})

        conn = _dq(
            _routes(**{"businessdomains": _ok({"value": domains}), "dataProducts$": products})
        )
        rows = _read(conn, "dq_rules", root_domain_ids=_DOM)
        assert {(r["businessDomainId"], r["dataProductId"]) for r in rows} == {
            ("grand-1", "prod-g")
        }
        queried = dict.fromkeys(p["domainId"] for _, p in conn._session.to("dataProducts$"))
        assert list(queried) == [_DOM, _SUB, "grand-1"]

    @pytest.mark.parametrize(
        "value,expected",
        [
            # Child before parent: the child first, then the parent's remaining subtree.
            (f"other-1,{_SUB},{_DOM}", ["other-1", "other-sub", _SUB, _DOM]),
            # Parent before child: the child, already reached under its parent, isn't
            # walked again as a root.
            (f"{_DOM},{_SUB}", [_DOM, _SUB]),
        ],
    )
    def test_overlapping_roots_query_each_domain_once_in_the_order_given(self, value, expected):
        domains = [
            {"id": _DOM},
            {"id": _SUB, "parentId": _DOM},
            {"id": "other-1"},
            {"id": "other-sub", "parentId": "other-1"},
        ]
        conn = _dq(_routes(**{"businessdomains": _ok({"value": domains})}))
        _read(conn, "dq_rules", root_domain_ids=value)
        products = [p["domainId"] for _, p in conn._session.to("dataProducts$")]
        asset_lists = [
            u.split("/business-domains/")[1].split("/")[0] for u, _ in conn._session.to("/assets$")
        ]
        assert products == expected
        assert asset_lists == expected

    @pytest.mark.parametrize("value", ["no-such-domain", f"{_DOM},no-such-domain"])
    def test_an_unknown_root_raises(self, value):
        conn = _dq()
        with pytest.raises(ValueError, match="root_domain_ids.*'no-such-domain'"):
            _read(conn, "dq_rules", root_domain_ids=value)
        assert conn._session.to("dataProducts$") == []

    @pytest.mark.parametrize("value", [",", " , "])
    def test_root_domain_ids_without_ids_raises_before_any_request(self, value):
        conn = _dq()
        with pytest.raises(ValueError, match="root_domain_ids has no domain ID"):
            conn.read_table("dq_rules", {}, {"root_domain_ids": value})
        assert conn._session.calls == []

    @pytest.mark.parametrize("table", _DQ_TABLES)
    @pytest.mark.parametrize("value", [_DOM, f"{_DOM},{_SUB}", ""])
    def test_domain_id_on_a_dq_table_fails_before_any_request(self, table, value):
        conn = _dq()
        with pytest.raises(ValueError, match="root_domain_ids") as err:
            conn.read_table(table, {}, {"domain_id": value})
        assert str(err.value).startswith(f"domain_id is not an option of {table}")
        assert conn._session.calls == []

    def test_the_log_line_shows_the_roots(self, caplog):
        (line,) = self._dq_log(caplog, _dq(), "dq_rules", root_domain_ids=f" {_SUB} , {_DOM} ")
        assert line.startswith(f"Microsoft Purview dq_rules: root_domain_ids={_SUB},{_DOM} domains=2 ")

    def test_empty_relationship_page_with_next_link_is_followed(self):
        link = "https://x/datagovernance/catalog/dataProducts/prod-1/relationships?page=2"
        routes = _routes(
            **{
                "relationships": [
                    _Resp(json_body={"value": [], "nextLink": link}),
                    _Resp(json_body={"value": [{"entityId": _CAT}]}),
                ]
            }
        )
        assert len(_read(_dq(routes), "dq_rules")) == 1


def _cat(n):
    return f"7d1c3a52-5b0e-4f7a-9a51-2f3c8e1d0a{n:02d}"


# The corpus marks this catalog data asset as deleted.
_DELETED_CAT = "7d1c3a52-5b0e-4f7a-9a51-2f3c8e1d0a99"


def _dq_asset(n):
    return f"5e2b9c40-1111-4a2b-8c3d-0000000000{n:02d}"


def _rule(n):
    return f"b1f6c0de-0000-4c1e-9a00-0000000000{n:02d}"


_ROOT1, _ROOT1_SUB, _ROOT2 = "bravo-78-pk0", "hotel-93-pk1", "oscar-72-pk2"


def _sim_ids():
    """Primary keys the simulator corpus must yield, written out by hand."""
    parent, sub, p_parent, p_sub = "bravo-78-pk0", "hotel-93-pk1", "yankee-1-pk1", "alpha-30-pk0"
    cat, dq, rule = _cat, _dq_asset, _rule
    assets = {(parent, p_parent, cat(1))} | {(sub, p_sub, cat(n)) for n in range(2, 7)}
    assets |= {(parent, _ZERO, dq(n)) for n in range(1, 6)} | {(sub, _ZERO, dq(6))}
    rules = {(parent, p_parent, cat(1), rule(n)) for n in range(1, 6)}
    rules |= {
        (sub, p_sub, cat(2), rule(6)),
        (sub, p_sub, cat(2), rule(7)),
        (sub, p_sub, cat(3), rule(8)),
    }
    # rule 10 sits on the standalone asset of the asset list's third page.
    rules |= {(parent, _ZERO, dq(1), rule(9)), (parent, _ZERO, dq(5), rule(10))}
    # A second root domain with one standalone asset, rule and result.
    assets |= {(_ROOT2, _ZERO, dq(7))}
    rules |= {(_ROOT2, _ZERO, dq(7), rule(11))}
    results = {k for k in rules if k[3] in {rule(n) for n in (1, 2, 3, 4, 5, 6, 7, 9, 11)}}
    return {"dq_assets": assets, "dq_rules": rules, "dq_rule_results": results}


_SIM_TABLES = "databricks://0c0ffee0-0000-4000-8000-00000000f00d/catalogs/demo/schemas/sales/tables"


def _sim_fqns():
    """The fqn of each corpus asset, written out by hand: a product asset's comes
    from its catalog record, a standalone asset's from the DQ asset list."""
    tables = ["customers", "orders", "order_lines", "invoices", "payments", "regions"]
    fqns = {_cat(n): f"{_SIM_TABLES}/{t}" for n, t in enumerate(tables, start=1)}
    fqns.update({_dq_asset(n): f"{_SIM_TABLES}/staging_{n}" for n in range(1, 8)})
    return fqns


class TestDataQualityThroughSimulator:
    """The connector against the simulator: every page of both paths is read,
    and missing snapshots don't stop the read."""

    @staticmethod
    def _read_all(table, **table_options):
        from pathlib import Path

        from databricks.labs.community_connector.source_simulator.simulator import Simulator
        from databricks.labs.community_connector.source_simulator.specs.microsoft_purview import (
            handlers,
        )

        spec = Path(handlers.__file__).resolve().parents[1]
        with Simulator(
            mode="simulate", spec_path=spec / "endpoints.yaml", corpus_dir=spec / "corpus"
        ):
            conn = _connector(include_data_quality="true", page_size="2")
            keys = TABLE_METADATA[table]["primary_keys"]
            return {tuple(r[k] for k in keys) for r in _read(conn, table, **table_options)}

    @staticmethod
    def _read_rows(table, **table_options):
        """Primary keys as a list, so duplicates show."""
        from databricks.labs.community_connector.source_simulator.simulator import Simulator
        from databricks.labs.community_connector.source_simulator.specs.microsoft_purview import (
            handlers,
        )

        spec = Path(handlers.__file__).resolve().parents[1]
        with Simulator(
            mode="simulate", spec_path=spec / "endpoints.yaml", corpus_dir=spec / "corpus"
        ):
            conn = _connector(include_data_quality="true", page_size="2")
            keys = TABLE_METADATA[table]["primary_keys"]
            return [tuple(r[k] for k in keys) for r in _read(conn, table, **table_options)]

    @staticmethod
    def _in(domains, table):
        return {k for k in _sim_ids()[table] if k[0] in domains}

    def test_each_corpus_asset_has_its_exact_fqn(self):
        # An asset the simulator doesn't hold would get the template's fqn, so
        # the exact value shows that each lookup used the right asset ID.
        from databricks.labs.community_connector.source_simulator.simulator import Simulator
        from databricks.labs.community_connector.source_simulator.specs.microsoft_purview import (
            handlers,
        )

        spec = Path(handlers.__file__).resolve().parents[1]
        with Simulator(
            mode="simulate", spec_path=spec / "endpoints.yaml", corpus_dir=spec / "corpus"
        ):
            conn = _connector(include_data_quality="true", page_size="2")
            rows = _read(conn, "dq_assets")
        keys = TABLE_METADATA["dq_assets"]["primary_keys"]
        fqns = _sim_fqns()
        assert len(rows) == len(fqns)
        assert {tuple(r[k] for k in keys): r["fqn"] for r in rows} == {
            k: fqns[k[2]] for k in _sim_ids()["dq_assets"]
        }

    @pytest.mark.parametrize("table", ["dq_assets", "dq_rules", "dq_rule_results"])
    def test_complete_primary_keys(self, table):
        expected = _sim_ids()[table]
        assert self._read_all(table) == expected
        assert self._read_all(table, root_domain_ids=_ROOT1) == self._in({_ROOT1, _ROOT1_SUB}, table)
        assert self._read_all(table, root_domain_ids=_ROOT1_SUB) == self._in({_ROOT1_SUB}, table)
        assert self._read_all(table, root_domain_ids=_ROOT2) == self._in({_ROOT2}, table)

    @pytest.mark.parametrize("table", ["dq_assets", "dq_rules", "dq_rule_results"])
    def test_two_roots_read_both_domains(self, table):
        rows = self._read_rows(table, root_domain_ids=f"{_ROOT1},{_ROOT2}")
        assert set(rows) == self._in({_ROOT1, _ROOT1_SUB, _ROOT2}, table)
        assert {k[0] for k in rows} == {_ROOT1, _ROOT1_SUB, _ROOT2}

    @pytest.mark.parametrize("table", ["dq_assets", "dq_rules", "dq_rule_results"])
    @pytest.mark.parametrize("value", [f"{_ROOT1},{_ROOT1_SUB}", f"{_ROOT1_SUB},{_ROOT1}"])
    def test_overlapping_roots_read_each_domain_once(self, table, value):
        rows = self._read_rows(table, root_domain_ids=value)
        assert len(rows) == len(set(rows))
        assert set(rows) == self._in({_ROOT1, _ROOT1_SUB}, table)

    @pytest.mark.parametrize("table", ["dq_assets", "dq_rules", "dq_rule_results"])
    def test_whitespace_and_empty_items_are_skipped(self, table):
        rows = self._read_rows(table, root_domain_ids=f" {_ROOT1} , ,{_ROOT2}, ")
        assert set(rows) == self._in({_ROOT1, _ROOT1_SUB, _ROOT2}, table)


class TestCatalogThroughSimulator:
    @pytest.mark.parametrize("table", ["data_products", "terms"])
    def test_page_size_one_reads_every_row(self, table):
        # The simulator's synthesized future records share one ID, so one-record
        # pages can carry equal IDs with different data. The init-time cap
        # keeps those future records out of the six rows.
        from databricks.labs.community_connector.source_simulator.simulator import Simulator
        from databricks.labs.community_connector.source_simulator.specs.microsoft_purview import (
            handlers,
        )

        spec = Path(handlers.__file__).resolve().parents[1]
        with Simulator(
            mode="simulate", spec_path=spec / "endpoints.yaml", corpus_dir=spec / "corpus"
        ):
            conn = MicrosoftPurviewLakeflowConnect(
                {"tenant_id": "tenant-abc", "access_token": "fake-token", "page_size": "1"}
            )
            records, _ = conn.read_table(table, {}, {})
            rows = list(records)
        assert len(rows) == 6
        assert len({r["id"] for r in rows}) == 6


_LIVE_RULES = json.loads((Path(__file__).parent / "live_rule_shapes.json").read_text())
_CORPUS = (
    Path(mp.__file__).resolve().parents[2]
    / "source_simulator/specs/microsoft_purview/corpus"
)


def _shape_diff(expected, actual, path="rule", optional=()):
    """Where ``actual`` differs from ``expected`` in keys or value types, at every level."""
    if isinstance(expected, dict):
        if not isinstance(actual, dict):
            return [f"{path}: {type(actual).__name__}, live dict"]
        diffs = [f"{path}.{k}: missing" for k in sorted(set(expected) - set(actual) - set(optional))]
        diffs += [f"{path}.{k}: not in the live rule" for k in sorted(set(actual) - set(expected))]
        for k in sorted(set(expected) & set(actual)):
            diffs += _shape_diff(expected[k], actual[k], f"{path}.{k}")
        return diffs
    if isinstance(expected, list):
        if not isinstance(actual, list):
            return [f"{path}: {type(actual).__name__}, live list"]
        if not expected:  # an empty live list says nothing about its items
            return []
        return [d for i, x in enumerate(actual) for d in _shape_diff(expected[0], x, f"{path}[{i}]")]
    if type(actual) is not type(expected):
        return [f"{path}: {type(actual).__name__}, live {type(expected).__name__}"]
    return []


class TestCorpusRulesMatchLiveShapes:
    """Every corpus rule has the keys and value types of the live rule of its
    type (``live_rule_shapes.json``, generic values). ``dimension`` is optional."""

    _RULES = json.loads((_CORPUS / "dq_rules.json").read_text())

    @pytest.mark.parametrize("rule", _RULES, ids=lambda r: r["id"][-2:] + "-" + r["type"])
    def test_rule_matches_the_live_shape(self, rule):
        live = dict(
            _LIVE_RULES["common"],
            typeProperties=_LIVE_RULES["typeProperties_by_type"][rule["type"]],
        )
        assert _shape_diff(live, rule, optional=("dimension",)) == []

    def test_snapshot_rules_carry_the_live_threshold_shape(self):
        snapshots = json.loads((_CORPUS / "dq_snapshots.json").read_text())
        thresholds = [r["threshold"] for s in snapshots for r in s["rules"] if "threshold" in r]
        assert thresholds
        live = _LIVE_RULES["common"]["threshold"]
        assert [d for t in thresholds for d in _shape_diff(live, t, "threshold")] == []

    def test_the_shape_check_catches_the_old_threshold(self):
        old = dict(_LIVE_RULES["common"]["threshold"], status="Active", alert=True)
        assert _shape_diff(_LIVE_RULES["common"]["threshold"], old, "threshold") == [
            "threshold.alert: bool, live dict",
            "threshold.status: str, live bool",
        ]


class TestDataQualitySimulator:
    @staticmethod
    def _serve(name, url):
        from pathlib import Path

        import requests

        from databricks.labs.community_connector.source_simulator.corpus import CorpusStore
        from databricks.labs.community_connector.source_simulator.specs.microsoft_purview.handlers import (  # noqa: E501
            data_quality as h,
        )

        corpus = CorpusStore.load(Path(h.__file__).resolve().parents[1] / "corpus")
        return getattr(h, name)(requests.Request("GET", url).prepare(), None, corpus).json()

    def test_relationships_span_three_pages(self):
        url = (
            "https://x/datagovernance/catalog/dataProducts/alpha-30-pk0/relationships"
            "?entityType=DATAASSET"
        )
        pages = [self._serve("serve_relationships", url)]
        while "nextLink" in pages[-1]:
            pages.append(self._serve("serve_relationships", pages[-1]["nextLink"]))
        assert len(pages) == 3 and sum(len(p["value"]) for p in pages) == 5

    def test_domain_asset_list_spans_three_pages_in_the_live_shape(self):
        url = (
            f"https://x/datagovernance/quality/business-domains/bravo-78-pk0/assets"
            f"?dataProductId={_ZERO}"
        )
        pages = [self._serve("serve_assets", url)]
        while pages[-1]["continuationToken"]:
            pages.append(
                self._serve(
                    "serve_assets", f"{url}&continuationToken={pages[-1]['continuationToken']}"
                )
            )
        assert len(pages) == 3 and sum(len(p["response"]) for p in pages) == 5
        assert all(set(p) == {"continuationToken", "response"} for p in pages)


class TestSimulatorMatchesLiveShapes:
    """Shapes from the 2026-12-17 live run that the spec validator compares."""

    _BASE = "https://api.purview-service.microsoft.com/datagovernance/catalog"

    @staticmethod
    def _simulator():
        from databricks.labs.community_connector.source_simulator.simulator import Simulator
        from databricks.labs.community_connector.source_simulator.specs.microsoft_purview import (
            handlers,
        )

        spec = Path(handlers.__file__).resolve().parents[1]
        return Simulator(
            mode="simulate", spec_path=spec / "endpoints.yaml", corpus_dir=spec / "corpus"
        )

    def _pages(self, url, page_size):
        import requests

        pages, skip = [], 0
        while True:
            body = requests.get(url, params={"top": page_size, "skip": skip}, timeout=5).json()
            pages.append(body)
            skip += len(body["value"])
            if not body["value"]:
                return pages

    # 6 corpus records plus 3 synthesized future ones; one product in the subdomain.
    @pytest.mark.parametrize(
        "path,total",
        [("dataProducts", 9), ("dataProducts?domainId=hotel-93-pk1", 1), ("terms", 9)],
    )
    def test_paged_lists_send_the_total_count_on_every_page(self, path, total):
        with self._simulator():
            pages = self._pages(f"{self._BASE}/{path}", 2)
        assert sum(len(p["value"]) for p in pages) == total
        assert [p["count"] for p in pages] == [total] * len(pages)

    def test_relationships_send_the_total_count_on_every_page(self):
        import requests

        url = f"{self._BASE}/dataProducts/alpha-30-pk0/relationships?entityType=DATAASSET"
        with self._simulator():
            pages = [requests.get(url, timeout=5).json()]
            while "nextLink" in pages[-1]:
                pages.append(requests.get(pages[-1]["nextLink"], timeout=5).json())
        assert [p["count"] for p in pages] == [5, 5, 5]

    def test_records_carry_the_live_keys(self):
        import requests

        with self._simulator():
            domains = requests.get(f"{self._BASE}/businessdomains", timeout=5).json()["value"]
            asset = requests.get(f"{self._BASE}/dataAssets/{_cat(1)}", timeout=5).json()
        assert all(isinstance(d["isStagingDomain"], bool) for d in domains)
        assert set(asset) >= {"id", "isMigrated", "name", "source", "systemData"}

    def test_a_data_asset_in_the_corpus_returns_its_record(self):
        import requests

        corpus = json.loads((_CORPUS / "data_assets.json").read_text())
        (record,) = [r for r in corpus if r["id"] == _cat(1)]
        with self._simulator():
            resp = requests.get(f"{self._BASE}/dataAssets/{_cat(1)}", timeout=5)
        assert resp.status_code == 200
        assert resp.json() == record

    def test_a_data_asset_marked_deleted_returns_the_live_404(self):
        import requests

        with self._simulator():
            resp = requests.get(f"{self._BASE}/dataAssets/{_DELETED_CAT}", timeout=5)
        assert resp.status_code == 404
        error = resp.json()["error"]
        assert error["code"] == "DataCatalogNotFoundError"
        assert error["message"] == f"DataAsset with id {_DELETED_CAT} does not exist."

    def test_an_unknown_data_asset_gets_a_template_with_the_live_keys_only(self):
        """The live validator sends live asset IDs, which the corpus doesn't hold,
        so the simulator answers them with a template. This checks the template's
        keys only, not its values; the fqn of each corpus asset is checked in
        ``TestDataQualityThroughSimulator``, and the live 404 for a deleted asset
        in ``test_a_data_asset_marked_deleted_returns_the_live_404``."""
        import requests

        asset = "00000000-0000-0000-0000-0000000000a1"
        with self._simulator():
            resp = requests.get(f"{self._BASE}/dataAssets/{asset}", timeout=5)
        assert resp.status_code == 200
        body = resp.json()
        assert set(body) == {"id", "isMigrated", "name", "source", "systemData", "type"}
        assert body["id"] == asset
        assert isinstance(body["source"]["fqn"], str)

    def test_not_found_bodies_carry_the_live_error_keys(self):
        import requests

        quality = "https://api.purview-service.microsoft.com/datagovernance/quality"
        snapshots = (
            f"{quality}/business-domains/bravo-78-pk0/data-products/yankee-1-pk1"
            "/data-assets/no-such-asset/snapshots"
        )
        with self._simulator():
            responses = [
                requests.get(f"{self._BASE}/dataAssets/{_DELETED_CAT}", timeout=5),
                requests.get(snapshots, timeout=5),
            ]
        for resp in responses:
            assert resp.status_code == 404
            assert set(resp.json()["error"]) == {
                "code", "message", "details", "target", "innererror"
            }
