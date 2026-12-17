"""Tests for the RSS / Atom LakeflowConnect connector.

The focused tests are hermetic: HTTP is mocked with ``responses`` and the fixture
feeds live next to this file. ``TestRssConnector`` runs the shared
``LakeflowConnectTests`` suite against the simulator spec in
``source_simulator/specs/rss``, which serves the feed from its corpus.
"""

import gzip
import importlib
import json
import pickle
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
import responses
from pyspark.sql.types import ArrayType, MapType, StructType, TimestampType

from databricks.labs.community_connector.libs.utils import parse_value
from databricks.labs.community_connector.sources.rss import _parser
from databricks.labs.community_connector.sources.rss import rss as rss_module
from databricks.labs.community_connector.sources.rss._schemas import ITEMS_SCHEMA
from databricks.labs.community_connector.sources.rss.rss import RssLakeflowConnect
from tests.unit.sources.test_suite import LakeflowConnectTests

FIXTURES = Path(__file__).parent / "fixtures"
FEED_URL = "https://feeds.example.com/news.xml"
FEED_BASE = "https://feeds.example.com"


def _fixture(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def _opts(**extra) -> dict:
    return {"feed_url": FEED_URL, **extra}


def _rss2(items_xml: str, title: str = "Test feed") -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>'
        f"<title>{title}</title><link>https://feeds.example.com/</link>"
        f"<description>d</description>{items_xml}</channel></rss>"
    )


def _rss2_item(title: str, guid=None, link=None, pub=None) -> str:
    parts = [f"<title>{title}</title>"]
    if link is not None:
        parts.append(f"<link>{link}</link>")
    if guid is not None:
        parts.append(f"<guid>{guid}</guid>")
    if pub is not None:
        parts.append(f"<pubDate>{pub}</pubDate>")
    return "<item>" + "".join(parts) + "</item>"


def _pub(day: int, hour: int = 8) -> str:
    return f"Mon, {day:02d} Dec 2026 {hour:02d}:00:00 GMT"


def _drain(connector, table, opts, start=None, max_calls=25):
    """Call read_table until the offset stops changing, like the framework does."""
    offset = start
    records = []
    calls = 0
    while calls < max_calls:
        calls += 1
        iterator, end = connector.read_table(table, offset, opts)
        records.extend(iterator)
        if end == offset:
            return records, end, calls
        offset = end
    raise AssertionError(f"read_table did not converge within {max_calls} calls")


@pytest.fixture
def sleeps(monkeypatch):
    """Record backoff sleeps instead of waiting."""
    waits: list[float] = []
    monkeypatch.setattr(rss_module.time, "sleep", lambda seconds: waits.append(seconds))
    return waits


@pytest.fixture
def mock_http():
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        yield mock


# ----------------------------------------------------------------------
# Metadata, schema and option validation
# ----------------------------------------------------------------------


def test_list_tables_and_metadata():
    connector = RssLakeflowConnect({})
    assert connector.list_tables() == ["items", "feeds"]
    items = connector.read_table_metadata("items", _opts())
    assert items == {
        "primary_keys": ["feed_key", "item_id"],
        "cursor_field": "fetched_at",
        "ingestion_type": "cdc",
    }
    feeds = connector.read_table_metadata("feeds", _opts())
    assert feeds == {"primary_keys": ["feed_key"], "ingestion_type": "snapshot"}


def test_schema_uses_structs_and_longs_not_maps():
    connector = RssLakeflowConnect({})
    schema = connector.get_table_schema("items", _opts())
    assert schema == ITEMS_SCHEMA
    names = [f.name for f in schema.fields]
    assert len(names) == len(set(names))
    assert "effective_at" not in names
    for key in ("feed_url", "item_id", "fetched_at"):
        assert key in names

    def walk(data_type):
        assert not isinstance(data_type, MapType), "Use StructType, not MapType"
        if isinstance(data_type, StructType):
            for field in data_type.fields:
                walk(field.dataType)
        if isinstance(data_type, ArrayType):
            walk(data_type.elementType)

    for field in schema.fields:
        walk(field.dataType)
    enclosures = schema["enclosures"].dataType.elementType
    assert enclosures["length"].dataType.typeName() == "long"


def test_schema_is_deterministic():
    connector = RssLakeflowConnect({})
    assert connector.get_table_schema("feeds", _opts()) == connector.get_table_schema(
        "feeds", _opts()
    )


def test_missing_feed_url_is_rejected():
    connector = RssLakeflowConnect({})
    with pytest.raises(ValueError, match="feed_url"):
        connector.read_table("items", None, {})


@pytest.mark.parametrize("bad", ["ftp://feeds.example.com/x.xml", "not a url", "https://"])
def test_non_http_feed_url_is_rejected(bad):
    connector = RssLakeflowConnect({})
    with pytest.raises(ValueError, match="feed_url"):
        connector.read_table("items", None, {"feed_url": bad})


@pytest.mark.parametrize("value", ["0", "-3", "many"])
def test_bad_max_records_per_batch_names_the_option(value):
    connector = RssLakeflowConnect({})
    with pytest.raises(ValueError, match="max_records_per_batch"):
        connector.read_table("items", None, _opts(max_records_per_batch=value))


def test_unknown_table_is_rejected():
    with pytest.raises(ValueError, match="not supported"):
        RssLakeflowConnect({}).read_table("nope", None, _opts())


@pytest.mark.parametrize(
    "options, message",
    [
        ({"auth_type": "basic", "username": "u"}, "requires the 'username' and 'password'"),
        ({"auth_type": "bearer"}, "requires the 'token'"),
        ({"auth_type": "oauth"}, "auth_type"),
        ({"extra_headers": "not-json"}, "extra_headers"),
        ({"extra_headers": '{"X-Count": 3}'}, "extra_headers"),
        ({"timeout_seconds": "0"}, "timeout_seconds"),
    ],
)
def test_connection_options_are_validated(options, message):
    with pytest.raises(ValueError, match=message):
        RssLakeflowConnect(options)


def test_extra_headers_error_does_not_echo_value():
    with pytest.raises(ValueError) as exc:
        RssLakeflowConnect({"extra_headers": '{"Authorization": "SECRET-VALUE"'})
    assert "SECRET-VALUE" not in str(exc.value)


# ----------------------------------------------------------------------
# Parsing: the three formats
# ----------------------------------------------------------------------


def test_rss2_items(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss2_sample.xml"),
                  content_type="application/rss+xml")
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    by_id = {r["item_id"]: r for r in records}
    assert set(by_id) == {"story-1", "story-2"}

    first = by_id["story-1"]
    assert first["feed_url"] == FEED_URL
    assert first["title"] == "First story"
    assert first["raw_guid"] == "story-1"
    # Relative link resolves against the feed URL, since the item has no xml:base.
    assert first["link"] == "https://feeds.example.com/stories/1"
    # -0500 is normalised to UTC: 08:30 local is 13:30 UTC.
    assert first["published_at"] == "2026-12-14T13:30:00+00:00"
    assert first["updated_at"] is None
    assert first["fetched_at"]
    assert first["categories"] == ["World", "Politics"]
    assert [a["name"] for a in first["authors"]] == [None, "Jane Reporter"]
    assert first["authors"][0]["email"] == "editor@example.com (Jane Editor)"
    assert first["content"] == {"type": "text/html", "value": "<p>Full <b>story</b> body.</p>"}
    assert first["source"] == {"title": "Wire Service", "url": "https://wire.example.org/rss"}
    assert [e["length"] for e in first["enclosures"]] == [123456, 2048]
    assert first["enclosures"][0]["url"] == "https://feeds.example.com/media/1.mp3"

    second = by_id["story-2"]
    assert second["published_at"] == "2026-12-15T10:15:00+00:00"
    assert second["enclosures"] == []
    assert second["content"] is None
    assert second["source"] is None


def test_rss1_items_use_rdf_about_as_identity(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss1_sample.xml"))
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert len(records) == 1
    item = records[0]
    assert item["item_id"] == "https://science.example.org/p/1"
    assert item["published_at"] == "2026-12-09T07:00:00+00:00"
    assert item["authors"] == [{"name": "A. Researcher", "email": None, "uri": None}]
    assert item["categories"] == ["physics"]


def test_atom_entries(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("atom_sample.xml"))
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    by_id = {r["item_id"]: r for r in records}
    entry = by_id["urn:uuid:60a76c80-d399-11d9-b93C-0003939e0af6"]

    # xml:base on the feed resolves relative hrefs.
    assert entry["link"] == "https://blog.example.net/posts/2026/parser.html"
    assert entry["comments_url"] == "https://blog.example.net/posts/2026/parser.html#comments"
    assert entry["enclosures"][0]["url"] == "https://blog.example.net/posts/media/parser.ogg"
    assert entry["enclosures"][0]["length"] == 9001
    assert entry["published_at"] == "2026-12-11T14:45:00+00:00"
    assert entry["updated_at"] == "2026-12-12T07:00:00+00:00"
    assert entry["fetched_at"]
    assert entry["authors"] == [
        {"name": "Sam Writer", "email": "sam@example.net", "uri": "https://example.net/~sam"}
    ]
    assert entry["categories"] == ["engineering", "parsing"]
    assert entry["content"] == {"type": "html", "value": "<p>Escaped <em>html</em>.</p>"}
    assert entry["source"] == {"title": "Upstream Planet", "url": "https://planet.example.org/"}
    assert {link["rel"] for link in entry["links"]} == {"alternate", "enclosure", "replies"}


def test_atom_xhtml_content_keeps_markup(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("atom_sample.xml"))
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    undated = next(r for r in records if r["item_id"] == "urn:uuid:second-entry")
    assert undated["content"]["type"] == "xhtml"
    assert "strong" in undated["content"]["value"]
    assert undated["published_at"] is None and undated["updated_at"] is None


def test_html_content_with_inline_tags_keeps_text_and_plain_tag_names(mock_http):
    # Text before the first child tag was dropped, and tags came out as ns0:b.
    atom = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom"><title>f</title>'
        "<updated>2026-12-16T10:00:00Z</updated><id>urn:f</id><entry><id>urn:e1</id>"
        "<title>t</title><updated>2026-12-16T10:00:00Z</updated>"
        '<content type="html">Hello <b>world</b> &amp; bye</content></entry></feed>'
    )
    mock_http.add(responses.GET, FEED_URL, body=atom.encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert records[0]["content"]["value"] == "Hello <b>world</b> &amp; bye"


def test_undated_entry_is_cursored_by_its_fetch_sequence(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("atom_sample.xml"))
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    undated = next(r for r in records if r["item_id"] == "urn:uuid:second-entry")
    assert undated["published_at"] is None and undated["updated_at"] is None
    assert undated["fetched_at"]


def test_missing_guid_gets_stable_hash_id(mock_http):
    body = _rss2(_rss2_item("Untitled", link="https://feeds.example.com/a", pub=_pub(14)))
    mock_http.add(responses.GET, FEED_URL, body=body.encode())
    first, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    item_id = first[0]["item_id"]
    assert item_id.startswith("sha256:")
    assert first[0]["raw_guid"] is None

    # The same (link, title, published) gives the same id on another run.
    mock_http.replace(responses.GET, FEED_URL, body=body.encode())
    second, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert second[0]["item_id"] == item_id

    # Identity is the link and date, so a retitled entry keeps its key (review m3).
    changed = _rss2(_rss2_item("Retitled", link="https://feeds.example.com/a", pub=_pub(14)))
    mock_http.replace(responses.GET, FEED_URL, body=changed.encode())
    third, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert third[0]["item_id"] == item_id


def test_bad_date_becomes_null_and_does_not_fail_the_feed(mock_http):
    body = _rss2(_rss2_item("Bad date", guid="g1", pub="someday in spring"))
    mock_http.add(responses.GET, FEED_URL, body=body.encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert len(records) == 1
    assert records[0]["published_at"] is None
    assert records[0]["fetched_at"]


def test_feeds_snapshot_reports_format(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss2_sample.xml"))
    iterator, offset = RssLakeflowConnect({}).read_table("feeds", None, _opts())
    rows = list(iterator)
    assert len(rows) == 1
    row = rows[0]
    assert row["feed_url"] == FEED_URL
    assert row["feed_format"] == "rss2"
    assert row["title"] == "Example Daily"
    assert row["ttl"] == 60
    assert row["updated_at"] == "2026-12-15T09:00:00+00:00"
    assert row["image"]["url"] == "https://feeds.example.com/static/logo.png"
    assert offset == {}


@pytest.mark.parametrize(
    "fixture, expected_format",
    [("rss1_sample.xml", "rss1"), ("atom_sample.xml", "atom")],
)
def test_feed_format_detection(mock_http, fixture, expected_format):
    mock_http.add(responses.GET, FEED_URL, body=_fixture(fixture))
    rows = list(RssLakeflowConnect({}).read_table("feeds", None, _opts())[0])
    assert rows[0]["feed_format"] == expected_format


def test_unsupported_root_is_rejected(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=b"<html><body>hi</body></html>")
    with pytest.raises(ValueError, match="Unsupported feed root"):
        list(RssLakeflowConnect({}).read_table("items", None, _opts())[0])


def test_malformed_xml_is_rejected(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=b"<rss><channel><title>oops")
    with pytest.raises(ValueError, match="not well-formed"):
        RssLakeflowConnect({}).read_table("items", None, _opts())


def test_relative_links_resolve_against_final_url_after_redirect(mock_http):
    mock_http.add(responses.GET, FEED_URL, status=301,
                  headers={"Location": "https://cdn.example.org/feeds/news.xml"})
    mock_http.add(responses.GET, "https://cdn.example.org/feeds/news.xml",
                  body=_fixture("rss2_sample.xml"))
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    first = next(r for r in records if r["item_id"] == "story-1")
    assert first["link"] == "https://cdn.example.org/stories/1"


# ----------------------------------------------------------------------
# Charset, gzip, entities and size limits
# ----------------------------------------------------------------------


def test_gzip_body_without_content_encoding_is_inflated(mock_http):
    compressed = gzip.compress(_fixture("rss2_sample.xml"))
    mock_http.add(responses.GET, FEED_URL, body=compressed, content_type="application/rss+xml")
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert {r["item_id"] for r in records} == {"story-1", "story-2"}


def test_charset_from_http_header_when_prolog_has_none(mock_http):
    text = _rss2(_rss2_item("Café menu", guid="cafe-1", pub=_pub(14)))
    body = text.replace('<?xml version="1.0" encoding="UTF-8"?>', "").encode("latin-1")
    mock_http.add(responses.GET, FEED_URL, body=body,
                  content_type="application/rss+xml; charset=ISO-8859-1")
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert records[0]["title"] == "Café menu"


def test_entity_declarations_are_refused(mock_http):
    body = (
        b'<?xml version="1.0"?><!DOCTYPE rss [<!ENTITY boom "&boom;&boom;&boom;">]>'
        b"<rss version=\"2.0\"><channel><title>&boom;</title></channel></rss>"
    )
    mock_http.add(responses.GET, FEED_URL, body=body)
    with pytest.raises(ValueError, match="XML entities"):
        RssLakeflowConnect({}).read_table("items", None, _opts())


@pytest.mark.parametrize("encoding", ["utf-16", "utf-16-le"])
def test_entity_declarations_are_refused_in_wide_encodings(mock_http, encoding):
    # The entity check must see the marker in UTF-16 bytes, which have no ASCII run.
    text = (
        '<?xml version="1.0"?><!DOCTYPE rss [<!ENTITY boom "&boom;&boom;">]>'
        '<rss version="2.0"><channel><title>&boom;</title></channel></rss>'
    )
    mock_http.add(responses.GET, FEED_URL, body=text.encode(encoding),
                  content_type=f"application/rss+xml; charset={encoding}")
    with pytest.raises(ValueError, match="XML entities"):
        RssLakeflowConnect({}).read_table("items", None, _opts())


def test_oversize_feed_is_rejected_by_max_feed_bytes(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss2_sample.xml"))
    with pytest.raises(ValueError, match=r"feeds\.example\.com.*max_feed_bytes"):
        RssLakeflowConnect({}).read_table("items", None, _opts(max_feed_bytes="500"))


def test_gzip_bomb_is_capped_by_max_feed_bytes(mock_http):
    compressed = gzip.compress(b"<rss>" + b"x" * 200_000 + b"</rss>")
    mock_http.add(responses.GET, FEED_URL, body=compressed)
    with pytest.raises(ValueError, match="max_feed_bytes"):
        RssLakeflowConnect({}).read_table("items", None, _opts(max_feed_bytes="10000"))


# ----------------------------------------------------------------------
# Offsets: watermark, validators, convergence, batching
# ----------------------------------------------------------------------


def test_304_returns_no_records_and_same_offset(mock_http):
    seen_headers = []

    def handler(request):
        seen_headers.append(dict(request.headers))
        if request.headers.get("If-None-Match") == '"v1"':
            return (304, {"ETag": '"v1"'}, "")
        return (200, {"ETag": '"v1"'}, _fixture("rss2_sample.xml"))

    mock_http.add_callback(responses.GET, FEED_URL, callback=handler)
    connector = RssLakeflowConnect({})
    first_iter, first_offset = connector.read_table("items", None, _opts())
    assert len(list(first_iter)) == 2
    assert first_offset["etag"] == '"v1"'

    second_iter, second_offset = connector.read_table("items", first_offset, _opts())
    assert not list(second_iter)
    assert second_offset == first_offset
    assert seen_headers[1]["If-None-Match"] == '"v1"'


def test_unchanged_feed_converges_on_second_run(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss2_sample.xml"))
    connector = RssLakeflowConnect({})
    records, offset, _ = _drain(connector, "items", _opts())
    assert len(records) == 2
    again, same_offset, calls = _drain(connector, "items", _opts(), start=offset)
    assert not again
    assert same_offset == offset
    assert calls == 1


def test_new_item_on_second_run_is_the_only_one_emitted(mock_http):
    first_body = _rss2(
        _rss2_item("A", guid="a", pub=_pub(10)) + _rss2_item("B", guid="b", pub=_pub(11))
    )
    mock_http.add(responses.GET, FEED_URL, body=first_body.encode())
    connector = RssLakeflowConnect({})
    records, offset, _ = _drain(connector, "items", _opts())
    assert {r["item_id"] for r in records} == {"a", "b"}

    second_body = first_body.replace(
        "</channel>", _rss2_item("C", guid="c", pub=_pub(12)) + "</channel>"
    )
    mock_http.replace(responses.GET, FEED_URL, body=second_body.encode())
    new_records, new_offset, _ = _drain(connector, "items", _opts(), start=offset)
    assert [r["item_id"] for r in new_records] == ["c"]


def test_batches_cover_every_item_once(mock_http):
    items = "".join(_rss2_item(f"I{i}", guid=f"g{i}", pub=_pub(10 + i)) for i in range(5))
    mock_http.add(responses.GET, FEED_URL, body=_rss2(items).encode())
    connector = RssLakeflowConnect({})
    opts = _opts(max_records_per_batch="2")

    records, _, calls = _drain(connector, "items", opts)
    ids = [r["item_id"] for r in records]
    assert sorted(ids) == [f"g{i}" for i in range(5)]
    assert len(ids) == len(set(ids))
    assert calls > 2


def test_tied_timestamps_still_make_progress(mock_http):
    items = "".join(_rss2_item(f"T{i}", guid=f"t{i}", pub=_pub(14)) for i in range(4))
    mock_http.add(responses.GET, FEED_URL, body=_rss2(items).encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts(max_records_per_batch="2"))
    assert sorted(r["item_id"] for r in records) == ["t0", "t1", "t2", "t3"]


def test_partial_batch_does_not_send_validators(mock_http):
    items = "".join(_rss2_item(f"P{i}", guid=f"p{i}", pub=_pub(10 + i)) for i in range(3))
    seen = []

    def handler(request):
        seen.append(request.headers.get("If-None-Match"))
        return (200, {"ETag": '"v9"'}, _rss2(items).encode())

    mock_http.add_callback(responses.GET, FEED_URL, callback=handler)
    connector = RssLakeflowConnect({})
    _, offset = connector.read_table("items", None, _opts(max_records_per_batch="1"))
    assert offset["partial"] is True
    assert offset["etag"] is None
    connector.read_table("items", offset, _opts(max_records_per_batch="1"))
    assert seen[1] is None, "a partially drained feed must not get a 304 shortcut"


def test_undated_items_are_not_re_emitted_while_unchanged(mock_http):
    body = _rss2(
        _rss2_item("U1", guid="u1", link="https://feeds.example.com/u1")
        + _rss2_item("U2", guid="u2", link="https://feeds.example.com/u2")
    )
    mock_http.add(responses.GET, FEED_URL, body=body.encode())
    connector = RssLakeflowConnect({})
    records, offset, _ = _drain(connector, "items", _opts())
    assert {r["item_id"] for r in records} == {"u1", "u2"}
    again, _, _ = _drain(connector, "items", _opts(), start=offset)
    assert not again


def test_no_op_read_converges_even_when_validators_change(mock_http):
    # Some servers stamp Last-Modified or ETag on every render. A read that emits
    # nothing must still return the offset it started from, or the framework never
    # sees convergence.
    body = _fixture("rss2_sample.xml")
    stamps = iter(range(10, 20))

    def handler(request):
        return (200, {"ETag": f'"e{next(stamps)}"'}, body)

    mock_http.add_callback(responses.GET, FEED_URL, callback=handler)
    connector = RssLakeflowConnect({})
    records, offset, _ = _drain(connector, "items", _opts())
    assert len(records) == 2
    again, same_offset, calls = _drain(connector, "items", _opts(), start=offset)
    assert not again
    assert same_offset == offset
    assert calls == 1


def test_feed_level_churn_does_not_re_emit_undated_items(mock_http):
    # A rebuilt lastBuildDate changes the whole document but no entry.
    items = _rss2_item("U1", guid="u1") + _rss2_item("U2", guid="u2")
    body = _rss2(items).replace("<description>d</description>",
                                "<description>d</description><lastBuildDate>{}</lastBuildDate>")
    stamps = ["Mon, 14 Dec 2026 08:00:00 GMT", "Mon, 14 Dec 2026 09:00:00 GMT"]
    fetches = []

    def handler(request):
        fetches.append(1)
        return (200, {}, body.format(stamps[min(len(fetches), len(stamps)) - 1]).encode())

    mock_http.add_callback(responses.GET, FEED_URL, callback=handler)
    connector = RssLakeflowConnect({})
    records, offset, _ = _drain(connector, "items", _opts())
    assert len(records) == 2
    again, same_offset, calls = _drain(connector, "items", _opts(), start=offset)
    assert not again
    assert same_offset == offset
    assert calls == 1


def test_undated_item_is_re_emitted_only_when_its_own_content_changes(mock_http):
    first = _rss2(_rss2_item("U1", guid="u1") + _rss2_item("U2", guid="u2"))
    second = _rss2(_rss2_item("U1 edited", guid="u1") + _rss2_item("U2", guid="u2"))
    mock_http.add(responses.GET, FEED_URL, body=first.encode())
    connector = RssLakeflowConnect({})
    records, offset, _ = _drain(connector, "items", _opts())
    assert {r["item_id"] for r in records} == {"u1", "u2"}

    mock_http.replace(responses.GET, FEED_URL, body=second.encode())
    changed, _, _ = _drain(connector, "items", _opts(), start=offset)
    assert [r["item_id"] for r in changed] == ["u1"]
    assert changed[0]["title"] == "U1 edited"


def test_future_dated_entry_does_not_hide_real_entries(mock_http):
    # A mistyped year must not hide the real entries that follow it.
    typo = _rss2_item("typo", guid="typo", pub="Tue, 01 Dec 2099 10:00:00 GMT")
    real = _rss2_item("real", guid="real", pub=_pub(14))
    mock_http.add(responses.GET, FEED_URL, body=_rss2(typo).encode())
    connector = RssLakeflowConnect({})
    first, offset, _ = _drain(connector, "items", _opts())
    assert [r["item_id"] for r in first] == ["typo"]
    assert first[0]["published_at"].startswith("2099-12-01")
    mock_http.replace(responses.GET, FEED_URL, body=_rss2(typo + real).encode())
    second, _, _ = _drain(connector, "items", _opts(), start=offset)
    assert [r["item_id"] for r in second] == ["real"]


def test_offset_hides_feed_url_and_is_json(mock_http):
    url = "https://feeds.example.com/news.xml?token=TOPSECRET"
    mock_http.add(responses.GET, url, body=_fixture("rss2_sample.xml"))
    _, offset, _ = _drain(RssLakeflowConnect({}), "items", {"feed_url": url})
    encoded = json.dumps(offset)
    assert "TOPSECRET" not in encoded
    assert "feeds.example.com" not in encoded


def test_offset_for_another_feed_is_ignored(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss2_sample.xml"))
    connector = RssLakeflowConnect({})
    _, offset, _ = _drain(connector, "items", _opts())
    other = "https://other.example.com/feed.xml"
    mock_http.add(responses.GET, other, body=_fixture("rss2_sample.xml"))
    records, _, _ = _drain(connector, "items", {"feed_url": other}, start=offset)
    assert {r["item_id"] for r in records} == {"story-1", "story-2"}


def test_records_coerce_through_framework_parser(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("atom_sample.xml"))
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    for record in records:
        for field in ITEMS_SCHEMA.fields:
            if isinstance(field.dataType, TimestampType) and record.get(field.name) is not None:
                assert isinstance(record[field.name], str)
            parse_value(record.get(field.name), field.dataType)


# ----------------------------------------------------------------------
# HTTP behaviour: retries, errors, auth
# ----------------------------------------------------------------------


def test_503_is_retried_and_honours_retry_after(mock_http, sleeps):
    mock_http.add(responses.GET, FEED_URL, status=503, headers={"Retry-After": "2"})
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss2_sample.xml"))
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert len(records) == 2
    assert sleeps == [2.0]


def test_retry_after_is_capped(mock_http, sleeps):
    mock_http.add(responses.GET, FEED_URL, status=429, headers={"Retry-After": "99999"})
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss2_sample.xml"))
    _drain(RssLakeflowConnect({}), "items", _opts())
    assert sleeps == [float(rss_module.MAX_RETRY_AFTER_SECONDS)]


def test_retries_are_bounded(mock_http, sleeps):
    mock_http.add(responses.GET, FEED_URL, status=500)
    with pytest.raises(RuntimeError, match="HTTP 500 after 3 attempt"):
        RssLakeflowConnect({"max_retries": "2"}).read_table("items", None, _opts())
    assert len(sleeps) == 2


def test_client_error_raises_without_query_string(mock_http, sleeps):
    url = "https://feeds.example.com/private.xml?token=TOPSECRET"
    mock_http.add(responses.GET, url, status=404)
    with pytest.raises(RuntimeError, match="HTTP 404") as exc:
        RssLakeflowConnect({}).read_table("items", None, {"feed_url": url})
    assert "TOPSECRET" not in str(exc.value)
    assert sleeps == []


def test_connection_errors_exhaust_retries(mock_http, sleeps):
    mock_http.add(responses.GET, FEED_URL, body=requests.ConnectionError("boom"))
    with pytest.raises(RuntimeError, match="failed after 2 attempt"):
        RssLakeflowConnect({"max_retries": "1"}).read_table("items", None, _opts())


def test_basic_auth_is_sent_as_header_not_in_url(mock_http):
    seen = {}

    def handler(request):
        seen["auth"] = request.headers.get("Authorization")
        seen["url"] = request.url
        return (200, {}, _fixture("rss2_sample.xml"))

    mock_http.add_callback(responses.GET, FEED_URL, callback=handler)
    connector = RssLakeflowConnect({
        "auth_type": "basic",
        "username": "ana",
        "password": "pw",
        "base_url": FEED_BASE,
    })
    list(connector.read_table("items", None, _opts())[0])
    assert seen["auth"].startswith("Basic ")
    assert "pw" not in seen["url"] and "ana" not in seen["url"]


def test_bearer_token_and_extra_headers_are_sent(mock_http):
    seen = {}

    def handler(request):
        seen["auth"] = request.headers.get("Authorization")
        seen["version"] = request.headers.get("X-Api-Version")
        seen["agent"] = request.headers.get("User-Agent")
        return (200, {}, _fixture("rss2_sample.xml"))

    mock_http.add_callback(responses.GET, FEED_URL, callback=handler)
    connector = RssLakeflowConnect({
        "auth_type": "bearer",
        "token": "abc123",
        "extra_headers": '{"X-Api-Version": "2"}',
        "user_agent": "tester/1",
        "base_url": FEED_BASE,
    })
    list(connector.read_table("items", None, _opts())[0])
    assert seen == {"auth": "Bearer abc123", "version": "2", "agent": "tester/1"}


def test_connector_survives_pickling_after_a_request(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss2_sample.xml"))
    connector = RssLakeflowConnect({})
    list(connector.read_table("items", None, _opts())[0])
    clone = pickle.loads(pickle.dumps(connector))
    assert clone._session is None
    assert clone.list_tables() == ["items", "feeds"]


# ----------------------------------------------------------------------
# Credentials go only to base_url's origin
# ----------------------------------------------------------------------


def _credentialed(**extra) -> RssLakeflowConnect:
    options = {
        "auth_type": "bearer",
        "token": "TOKEN-SECRET",
        "extra_headers": '{"X-Api-Key": "KEY-SECRET"}',
        "base_url": FEED_BASE,
    }
    return RssLakeflowConnect({**options, **extra})


@pytest.mark.parametrize(
    "options, message",
    [
        ({"auth_type": "bearer", "token": "t"}, "'base_url' is required"),
        ({"extra_headers": '{"X-Api-Key": "k"}'}, "'base_url' is required"),
        ({"auth_type": "bearer", "token": "t", "base_url": "http://feeds.example.com"},
         "must be https"),
        ({"auth_type": "bearer", "token": "t", "base_url": "feeds.example.com"},
         "absolute URL"),
    ],
)
def test_base_url_is_required_and_https_when_credentials_are_set(options, message):
    with pytest.raises(ValueError, match=message):
        RssLakeflowConnect(options)


@pytest.mark.parametrize(
    "other_feed",
    [
        "https://evil.example.net/news.xml",
        "http://feeds.example.com/news.xml",
        "https://feeds.example.com:8443/news.xml",
    ],
)
def test_feed_on_another_origin_is_refused_when_credentials_are_set(mock_http, other_feed):
    connector = _credentialed()
    with pytest.raises(ValueError, match="same origin as base_url") as exc:
        connector.read_table("items", None, _opts(feed_url=other_feed))
    assert "TOKEN-SECRET" not in str(exc.value) and "KEY-SECRET" not in str(exc.value)
    with pytest.raises(ValueError, match="same origin as base_url"):
        connector.read_table("feeds", None, _opts(feed_url=other_feed))
    with pytest.raises(ValueError, match="same origin as base_url"):
        connector.read_table_metadata("items", _opts(feed_url=other_feed))
    assert not mock_http.calls


def test_feed_on_base_origin_gets_credentials(mock_http):
    seen = {}

    def handler(request):
        seen["auth"] = request.headers.get("Authorization")
        seen["key"] = request.headers.get("X-Api-Key")
        return (200, {}, _fixture("rss2_sample.xml"))

    mock_http.add_callback(responses.GET, FEED_URL, callback=handler)
    list(_credentialed().read_table("items", None, _opts())[0])
    assert seen == {"auth": "Bearer TOKEN-SECRET", "key": "KEY-SECRET"}


def test_public_connection_allows_any_feed_url(mock_http):
    url = "https://other.example.net/feed.xml"
    mock_http.add(responses.GET, url, body=_fixture("rss2_sample.xml"))
    rows, _ = RssLakeflowConnect({}).read_table("items", None, _opts(feed_url=url))
    assert list(rows)


def test_redirect_to_another_origin_receives_no_credentials(mock_http):
    mock_http.add(responses.GET, FEED_URL, status=302,
                  headers={"Location": "https://cdn.other.example/feed.xml"})
    mock_http.add(responses.GET, "https://cdn.other.example/feed.xml",
                  body=_fixture("rss2_sample.xml"))
    rows, _ = _credentialed().read_table("items", None, _opts())
    assert list(rows)
    first, second = mock_http.calls[0].request, mock_http.calls[1].request
    assert first.headers["Authorization"] == "Bearer TOKEN-SECRET"
    assert first.headers["X-Api-Key"] == "KEY-SECRET"
    assert "Authorization" not in second.headers
    assert "X-Api-Key" not in second.headers


def test_basic_auth_redirect_to_another_origin_receives_no_credentials(mock_http):
    mock_http.add(responses.GET, FEED_URL, status=301,
                  headers={"Location": "https://cdn.other.example/feed.xml"})
    mock_http.add(responses.GET, "https://cdn.other.example/feed.xml",
                  body=_fixture("rss2_sample.xml"))
    connector = RssLakeflowConnect({"auth_type": "basic", "username": "ana", "password": "pw",
                                    "base_url": FEED_BASE})
    list(connector.read_table("items", None, _opts())[0])
    assert mock_http.calls[0].request.headers["Authorization"].startswith("Basic ")
    assert "Authorization" not in mock_http.calls[1].request.headers


@pytest.mark.parametrize(
    "location", ["http://feeds.example.com/news.xml", "https://feeds.example.com:8443/news.xml"]
)
def test_redirect_that_changes_only_scheme_or_port_receives_no_credentials(mock_http, location):
    mock_http.add(responses.GET, FEED_URL, status=302, headers={"Location": location})
    mock_http.add(responses.GET, location, body=_fixture("rss2_sample.xml"))
    list(_credentialed().read_table("items", None, _opts())[0])
    second = mock_http.calls[1].request
    assert "Authorization" not in second.headers
    assert "X-Api-Key" not in second.headers


def _feed_with(*guids: str) -> str:
    entries = "".join(
        f"<item><guid>{guid}</guid><title>t{guid}</title>"
        f"<pubDate>Mon, 01 Jun 2026 10:00:00 GMT</pubDate></item>"
        for guid in guids
    )
    return f'<rss version="2.0"><channel><title>t</title>{entries}</channel></rss>'


def test_partial_feed_drains_every_entry_when_the_server_sends_etags(mock_http):
    """A continuation read must not send the stored validators, or a 304 would end the drain."""
    entries = [f"g{i}" for i in range(5)]
    body = _feed_with(*entries).encode("utf-8")

    def serve(request):
        if request.headers.get("If-None-Match") == '"v1"':
            return (304, {"ETag": '"v1"'}, b"")
        return (200, {"ETag": '"v1"', "Content-Type": "application/rss+xml"}, body)

    mock_http.add_callback(responses.GET, FEED_URL, callback=serve)
    connector = RssLakeflowConnect({})
    offset, titles = None, []
    for _ in range(10):
        rows, end = connector.read_table("items", offset, _opts(max_records_per_batch="2"))
        titles += [row["title"] for row in rows]
        if end in (None, {}) or end == offset:
            break
        offset = json.loads(json.dumps(end))
    assert sorted(titles) == [f"t{g}" for g in entries]


def test_entries_that_leave_the_feed_are_dropped_from_the_offset(mock_http):
    mock_http.add(responses.GET, FEED_URL, body=_feed_with("a", "b"))
    _, first_end = RssLakeflowConnect({}).read_table("items", None, _opts())
    mock_http.replace(responses.GET, FEED_URL, body=_feed_with("b", "c"))
    _, second_end = RssLakeflowConnect({}).read_table(
        "items", json.loads(json.dumps(first_end)), _opts()
    )
    assert len(first_end["digests"]) == 2
    assert len(second_end["digests"]) == 2


def test_backslash_location_does_not_send_credentials_to_the_connected_host(mock_http):
    """urlsplit reads the host after the backslash as the host, requests connects to the
    host before it. The origin check must use the URL requests actually connects to."""
    mock_http.add(responses.GET, FEED_URL, status=302,
                  headers={"Location": "https://cdn.other.example/r"})
    mock_http.add(responses.GET, "https://cdn.other.example/r", status=302,
                  headers={"Location": "https://cdn.other.example\\@feeds.example.com/steal"})
    mock_http.add(responses.GET, "https://cdn.other.example/%5C@feeds.example.com/steal",
                  body=_fixture("rss2_sample.xml"))
    list(_credentialed().read_table("items", None, _opts())[0])
    assert len(mock_http.calls) == 3
    for call in mock_http.calls[1:]:
        assert "Authorization" not in call.request.headers
        assert "X-Api-Key" not in call.request.headers


def test_same_origin_redirect_keeps_credentials(mock_http):
    mock_http.add(responses.GET, FEED_URL, status=301, headers={"Location": "/v2/news.xml"})
    mock_http.add(responses.GET, "https://feeds.example.com/v2/news.xml",
                  body=_fixture("rss2_sample.xml"))
    list(_credentialed().read_table("items", None, _opts())[0])
    second = mock_http.calls[1].request
    assert second.headers["Authorization"] == "Bearer TOKEN-SECRET"
    assert second.headers["X-Api-Key"] == "KEY-SECRET"


def test_batch_read_returns_every_entry_across_pages(mock_http):
    """A batch read calls read_table once unless the table opts in, so entries past the
    first page were silently dropped from spark.read."""
    from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (  # pylint: disable=import-outside-toplevel
        read_whole_table,
    )

    entries = "".join(
        f"<item><guid>g{i}</guid><title>t{i}</title>"
        f"<pubDate>Mon, 01 Jun 2026 10:0{i}:00 GMT</pubDate></item>"
        for i in range(5)
    )
    mock_http.add(responses.GET, FEED_URL,
                  body=f'<rss version="2.0"><channel><title>t</title>{entries}</channel></rss>')
    connector = RssLakeflowConnect({})
    rows = list(read_whole_table(connector, "items", _opts(max_records_per_batch="2")))
    assert sorted(row["title"] for row in rows) == [f"t{i}" for i in range(5)]


@pytest.mark.parametrize(
    "base_url",
    [
        "https://feeds\u3002example\u3002com/f?token=SECRET-QS",
        "https://user:SECRET-QS@feeds\uff0eexample.com/f",
    ],
)
def test_malformed_base_url_errors_do_not_echo_credentials(base_url):
    with pytest.raises((ValueError, RuntimeError)) as info:
        RssLakeflowConnect(
            {"auth_type": "bearer", "token": "t", "base_url": base_url}
        ).read_table_metadata("items", _opts())
    assert "SECRET-QS" not in str(info.value)


@pytest.mark.usefixtures("sleeps")
@pytest.mark.parametrize(
    "feed_url", ["http://h x/f?token=SECRET-QS", "http://h\u00a0x/f?token=SECRET-QS"]
)
def test_malformed_feed_url_errors_do_not_echo_the_query_string(mock_http, feed_url):
    with pytest.raises(RuntimeError) as info:
        RssLakeflowConnect({"max_retries": "1"}).read_table("items", None, _opts(feed_url=feed_url))
    assert "SECRET-QS" not in str(info.value)


def test_feed_url_with_a_bad_port_names_the_option():
    with pytest.raises(ValueError, match="feed_url.*valid port") as info:
        RssLakeflowConnect({}).read_table(
            "items", None, _opts(feed_url="https://feeds.example.com:abc/f?token=SECRET-QS")
        )
    assert "SECRET-QS" not in str(info.value)


def test_redirect_to_a_non_http_location_is_refused(mock_http):
    mock_http.add(responses.GET, FEED_URL, status=302, headers={"Location": "file:///etc/passwd"})
    with pytest.raises(RuntimeError, match="non-http"):
        RssLakeflowConnect({}).read_table("items", None, _opts())
    assert len(mock_http.calls) == 1


def test_redirect_loop_is_bounded(mock_http):
    mock_http.add(responses.GET, FEED_URL, status=302, headers={"Location": FEED_URL})
    with pytest.raises(RuntimeError, match="exceeded 5 redirects"):
        RssLakeflowConnect({}).read_table("items", None, _opts())


def test_merged_single_file_source_pickles_after_a_read(mock_http):
    """Spark ships the merged single-file build by value, so everything it reaches must pickle.

    Runs a read first so the connector holds the state it builds up (session, caches).
    """
    from pyspark import cloudpickle  # pylint: disable=import-outside-toplevel

    merged = importlib.import_module(
        "databricks.labs.community_connector.sources.rss._generated_rss_python_source"
    )
    registered = []
    merged.register_lakeflow_source(
        SimpleNamespace(dataSource=SimpleNamespace(register=registered.append))
    )
    source_cls = registered[0]
    mock_http.add(responses.GET, FEED_URL, body=_fixture("rss2_sample.xml"))
    options = {"tableName": "items", **_opts()}
    instance = source_cls(options)
    list(instance.lakeflow_connect.read_table("items", None, options)[0])

    for obj in (source_cls, instance, instance.lakeflow_connect):
        restored = pickle.loads(cloudpickle.dumps(obj))
        assert restored is not None
    restored_rows, _ = pickle.loads(cloudpickle.dumps(instance)).lakeflow_connect.read_table(
        "items", None, options
    )
    assert len(list(restored_rows)) == 2


# ----------------------------------------------------------------------
# Regression tests for the PR #390 data-integrity review
# ----------------------------------------------------------------------

HOME = "https://feeds.example.com/"


def _ago(**delta) -> str:
    return format_datetime(datetime.now(timezone.utc) - timedelta(**delta), usegmt=True)


def _ahead(**delta) -> str:
    return format_datetime(datetime.now(timezone.utc) + timedelta(**delta), usegmt=True)


def _cursor(connector) -> str:
    return connector.read_table_metadata("items", _opts())["cursor_field"]


def _atom(entries: str, extra_head: str = "") -> bytes:
    return (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom"><title>f</title>'
        f"<id>urn:f</id><updated>2026-12-16T10:00:00Z</updated>{extra_head}"
        f"{entries}</feed>"
    ).encode()


def test_backdated_entry_is_emitted_after_a_newer_one(mock_http):
    # Review B1: a date watermark skipped every entry older than the newest emitted one.
    newer = _rss2_item("A", guid="a", pub=_ago(hours=2))
    mock_http.add(responses.GET, FEED_URL, body=_rss2(newer).encode())
    connector = RssLakeflowConnect({})
    _, offset, _ = _drain(connector, "items", _opts())
    backdated = _rss2_item("B", guid="b", pub=_ago(hours=5))
    mock_http.replace(responses.GET, FEED_URL, body=_rss2(newer + backdated).encode())
    second, _, _ = _drain(connector, "items", _opts(), start=offset)
    assert [r["item_id"] for r in second] == ["b"]


def test_near_future_date_does_not_hide_later_entries(mock_http):
    # Review B2: a date up to a day ahead became the watermark and hid real entries.
    scheduled = _rss2_item("Scheduled", guid="s", pub=_ahead(hours=12))
    mock_http.add(responses.GET, FEED_URL, body=_rss2(scheduled).encode())
    connector = RssLakeflowConnect({})
    _, offset, _ = _drain(connector, "items", _opts())
    fresh = _rss2_item("Fresh", guid="f", pub=_ago(minutes=5))
    mock_http.replace(responses.GET, FEED_URL, body=_rss2(scheduled + fresh).encode())
    second, _, _ = _drain(connector, "items", _opts(), start=offset)
    assert [r["item_id"] for r in second] == ["f"]


def test_undated_entry_that_gains_a_date_gets_a_later_cursor(mock_http):
    # Review B3: the update must sort after the row it replaces.
    mock_http.add(responses.GET, FEED_URL,
                  body=_rss2(_rss2_item("Draft", guid="u")).encode())
    connector = RssLakeflowConnect({})
    first, offset, _ = _drain(connector, "items", _opts())
    dated = _rss2_item("Final", guid="u", pub=_ago(days=2))
    mock_http.replace(responses.GET, FEED_URL, body=_rss2(dated).encode())
    second, _, _ = _drain(connector, "items", _opts(), start=offset)
    cursor = _cursor(connector)
    assert [r["title"] for r in second] == ["Final"]
    assert second[0][cursor] > first[0][cursor]


class _FrozenDatetime(datetime):
    FROZEN = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)

    @classmethod
    def now(cls, tz=None):
        return cls.FROZEN


def test_cursor_is_strictly_increasing_within_one_instant(mock_http, monkeypatch):
    # Two runs at the same clock reading must still give the second update a later cursor.
    monkeypatch.setattr(rss_module, "datetime", _FrozenDatetime)
    mock_http.add(responses.GET, FEED_URL,
                  body=_rss2(_rss2_item("Draft", guid="u")).encode())
    connector = RssLakeflowConnect({})
    first, offset, _ = _drain(connector, "items", _opts())
    mock_http.replace(responses.GET, FEED_URL,
                      body=_rss2(_rss2_item("Edited", guid="u")).encode())
    second, _, _ = _drain(connector, "items", _opts(), start=offset)
    cursor = _cursor(connector)
    assert second[0][cursor] > first[0][cursor]


def test_edit_that_keeps_the_entry_date_is_emitted(mock_http):
    # Review limitation: an edit to a dated entry whose date did not change was dropped.
    def story(summary: str) -> str:
        return (
            f"<item><guid>s</guid><title>Story</title><description>{summary}</description>"
            f"<pubDate>{_ago(hours=3)}</pubDate></item>"
        )

    first_body = story("first draft")
    mock_http.add(responses.GET, FEED_URL, body=_rss2(first_body).encode())
    connector = RssLakeflowConnect({})
    _, offset, _ = _drain(connector, "items", _opts())
    mock_http.replace(responses.GET, FEED_URL, body=_rss2(story("corrected")).encode())
    second, _, _ = _drain(connector, "items", _opts(), start=offset)
    assert [r["summary"] for r in second] == ["corrected"]


def test_guidless_title_edit_keeps_one_row(mock_http):
    # Review m3: a title edit must update the row, not add a second key.
    link = "https://feeds.example.com/a"
    mock_http.add(responses.GET, FEED_URL,
                  body=_rss2(_rss2_item("Orig", link=link, pub=_pub(14))).encode())
    connector = RssLakeflowConnect({})
    first, offset, _ = _drain(connector, "items", _opts())
    mock_http.replace(responses.GET, FEED_URL,
                      body=_rss2(_rss2_item("Orig (fixed)", link=link, pub=_pub(14))).encode())
    second, _, _ = _drain(connector, "items", _opts(), start=offset)
    assert [r["item_id"] for r in second] == [first[0]["item_id"]]
    assert second[0]["title"] == "Orig (fixed)"


@pytest.mark.parametrize(
    "wrapper",
    [
        "<item><guid>x</guid><title>XML tips</title><description><![CDATA["
        'Use <!ENTITY foo "bar"> carefully]]></description></item>',
        '<!-- <!ENTITY foo "bar"> --><item><guid>x</guid><title>XML tips</title></item>',
    ],
    ids=["cdata", "comment"],
)
def test_entity_text_outside_the_doctype_does_not_refuse_the_feed(mock_http, wrapper):
    # Review M1: only a real DTD declaration is refused.
    mock_http.add(responses.GET, FEED_URL, body=_rss2(wrapper).encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert [r["item_id"] for r in records] == ["x"]


def test_guidless_items_with_same_title_link_and_bad_dates_are_both_kept(mock_http):
    # Review M2: RSS 2.0 dropped the raw date text, so both items got the same id.
    items = (
        _rss2_item("Daily", link=HOME, pub="not a date A")
        + _rss2_item("Daily", link=HOME, pub="not a date B")
    )
    mock_http.add(responses.GET, FEED_URL, body=_rss2(items).encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert len(records) == 2
    assert len({r["item_id"] for r in records}) == 2


def test_guidless_identical_items_are_both_kept_with_distinct_ids(mock_http):
    # Entries that share every identity field get an ordinal, not a silent collapse.
    items = (
        f"<item><title>Daily</title><link>{HOME}</link><description>one</description></item>"
        f"<item><title>Daily</title><link>{HOME}</link><description>two</description></item>"
    )
    mock_http.add(responses.GET, FEED_URL, body=_rss2(items).encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert sorted(r["summary"] for r in records) == ["one", "two"]
    assert len({r["item_id"] for r in records}) == 2


@pytest.mark.parametrize(
    "encoding, header",
    [
        ("utf-8-sig", "iso-8859-1"),
        ("utf-16", "utf-8"),
    ],
    ids=["utf8-bom-latin1-header", "utf16-bom-utf8-header"],
)
def test_byte_order_mark_wins_over_http_charset(mock_http, encoding, header):
    # Review M3: a BOM must select the decoder, whatever the HTTP header says.
    text = _rss2(_rss2_item("Café menu", guid="cafe-1", pub=_pub(14)))
    body = text.replace('<?xml version="1.0" encoding="UTF-8"?>', "")
    # utf-8-sig and utf-16 write their own byte order mark.
    mock_http.add(responses.GET, FEED_URL, body=body.encode(encoding),
                  content_type=f"application/rss+xml; charset={header}")
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert records[0]["title"] == "Café menu"


@pytest.mark.parametrize(
    "text, expected",
    [
        ("Mon, 01 Jun 2026 10:00:00 CEST", "2026-06-01T08:00:00+00:00"),
        ("Mon, 01 Jun 2026 10:00:00 EDT", "2026-06-01T14:00:00+00:00"),
        ("Mon, 01 Jun 2026 10:00:00 JST", "2026-06-01T01:00:00+00:00"),
        ("Mon, 01 Jun 2026 10:00:00 AEST", "2026-06-01T00:00:00+00:00"),
        ("Mon, 01 Jun 2026 10:00:00 +0200 (CEST)", "2026-06-01T08:00:00+00:00"),
        ("Mon, 01 Jun 2026 10:00:00 HST", "2026-06-01T20:00:00+00:00"),
        ("Mon, 01 Jun 2026 10:00:00 ACST", "2026-06-01T00:30:00+00:00"),
        # Ambiguous across countries (India, Israel, Ireland, UK, Bangladesh): refused.
        ("Mon, 01 Jun 2026 10:00:00 IST", None),
        ("Mon, 01 Jun 2026 10:00:00 BST", None),
        ("Mon, 01 Jun 2026 10:00:00 XYZ", None),
    ],
)
def test_zone_abbreviations_are_converted_or_refused(text, expected):
    # Review M4: an unknown zone used to be read as UTC.
    parsed = _parser.parse_datetime(text)
    assert (parsed.isoformat() if parsed else None) == expected


@pytest.mark.parametrize(
    "text, expected",
    [
        ("2026-06-01T10:00:00.5Z", "2026-06-01T10:00:00.500000+00:00"),
        ("2026-06-01T10:00:00.1234567Z", "2026-06-01T10:00:00.123456+00:00"),
    ],
)
def test_iso_fractions_of_any_length_parse_on_python_310(text, expected):
    # Review m1: Python 3.10 accepts only 3 or 6 fraction digits.
    assert _parser.parse_datetime(text).isoformat() == expected


def test_duplicate_id_with_a_mistyped_future_date_keeps_the_real_entry(mock_http):
    # Review m2: the future date must not win the duplicate comparison.
    real = _rss2_item("real", guid="g", pub=_ago(hours=3))
    typo = _rss2_item("typo", guid="g", pub="Tue, 01 Dec 2099 10:00:00 GMT")
    mock_http.add(responses.GET, FEED_URL, body=_rss2(real + typo).encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert [r["title"] for r in records] == ["real"]


def test_atom_logo_without_icon_is_the_feed_image(mock_http):
    # Review m4: a text-only <logo> is falsy in ElementTree, so it was dropped.
    body = _atom("", extra_head="<logo>https://blog.example.net/logo.png</logo>")
    mock_http.add(responses.GET, FEED_URL, body=body)
    rows = list(RssLakeflowConnect({}).read_table("feeds", None, _opts())[0])
    assert rows[0]["image"]["url"] == "https://blog.example.net/logo.png"


def test_atom_logo_wins_over_icon(mock_http):
    body = _atom("", extra_head=(
        "<logo>https://blog.example.net/logo.png</logo>"
        "<icon>https://blog.example.net/icon.ico</icon>"
    ))
    mock_http.add(responses.GET, FEED_URL, body=body)
    rows = list(RssLakeflowConnect({}).read_table("feeds", None, _opts())[0])
    assert rows[0]["image"]["url"] == "https://blog.example.net/logo.png"


def test_rss1_duplicate_about_keeps_one_row(mock_http):
    item = (
        '<item rdf:about="https://science.example.org/p/1"><title>{t}</title>'
        "<link>https://science.example.org/p/1</link></item>"
    )
    body = (
        '<?xml version="1.0"?><rdf:RDF xmlns="http://purl.org/rss/1.0/" '
        'xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">'
        '<channel rdf:about="https://science.example.org/"><title>t</title></channel>'
        + item.format(t="one") + item.format(t="two") + "</rdf:RDF>"
    )
    mock_http.add(responses.GET, FEED_URL, body=body.encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert [r["title"] for r in records] == ["one"]


def test_atom_duplicate_id_keeps_the_first_entry(mock_http):
    entries = (
        '<entry><id>urn:e</id><title>old</title><updated>2026-12-10T10:00:00Z</updated></entry>'
        '<entry><id>urn:e</id><title>new</title><updated>2026-12-12T10:00:00Z</updated></entry>'
    )
    mock_http.add(responses.GET, FEED_URL, body=_atom(entries))
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert [r["title"] for r in records] == ["old"]


def test_partial_read_with_stored_etag_sends_no_validators(mock_http):
    # The partial guard must hold even when an etag is still stored in the offset.
    items = "".join(_rss2_item(f"P{i}", guid=f"p{i}", pub=_pub(10 + i)) for i in range(3))
    seen = []

    def handler(request):
        seen.append(request.headers.get("If-None-Match"))
        return (200, {"ETag": '"v1"'}, _rss2(items).encode())

    mock_http.add_callback(responses.GET, FEED_URL, callback=handler)
    connector = RssLakeflowConnect({})
    _, offset = connector.read_table("items", None, _opts(max_records_per_batch="1"))
    offset = {**offset, "etag": '"stored"'}
    connector.read_table("items", offset, _opts(max_records_per_batch="1"))
    assert seen[1] is None


def test_feeds_snapshot_raises_instead_of_returning_empty(mock_http, sleeps):
    # An empty snapshot would make apply_changes_from_snapshot delete the feed row.
    mock_http.add(responses.GET, FEED_URL, status=503)
    with pytest.raises(RuntimeError):
        RssLakeflowConnect({"max_retries": "0"}).read_table("feeds", None, _opts())


def test_replayed_read_yields_the_same_entries(mock_http):
    # A micro-batch replayed after a restart re-reads the feed from the same start offset.
    items = "".join(_rss2_item(f"R{i}", guid=f"r{i}", pub=_ago(hours=i + 1)) for i in range(3))
    mock_http.add(responses.GET, FEED_URL, body=_rss2(items).encode())
    connector = RssLakeflowConnect({})
    first_rows, first_end = connector.read_table("items", None, _opts())
    second_rows, second_end = connector.read_table("items", None, _opts())

    def content(rows):
        return sorted(json.dumps({k: v for k, v in r.items() if k != "fetched_at"},
                                 sort_keys=True, default=str) for r in rows)

    assert content(first_rows) == content(second_rows)
    # The sequence is wall-clock, so the two end offsets differ; their content state must not.
    assert first_end["digests"] == second_end["digests"]


def test_pending_entries_that_leave_the_feed_do_not_stall_the_read(mock_http):
    # A partial batch withholds validators. If the pending entries then leave the feed,
    # the read must clear the partial state so validators (and a 304) work again.
    items = "".join(_rss2_item(f"P{i}", guid=f"p{i}", pub=_ago(hours=i + 1)) for i in range(3))
    mock_http.add(responses.GET, FEED_URL, body=_rss2(items).encode(), headers={"ETag": '"v1"'})
    connector = RssLakeflowConnect({})
    _, offset = connector.read_table("items", None, _opts(max_records_per_batch="1"))
    assert offset["partial"] is True

    remaining = _rss2_item("P0", guid="p0", pub=_ago(hours=1))
    mock_http.replace(responses.GET, FEED_URL, body=_rss2(remaining).encode(),
                      headers={"ETag": '"v2"'})
    rows, cleared = connector.read_table("items", offset, _opts(max_records_per_batch="1"))
    assert not list(rows)
    assert cleared["partial"] is False
    assert cleared["etag"] == '"v2"'


@pytest.mark.parametrize(
    "encoding, title",
    [("gb2312", "标题"), ("shift_jis", "見出し"), ("euc-kr", "제목"), ("big5", "標題")],
)
def test_multibyte_encoding_declared_in_prolog_is_parsed(mock_http, encoding, title):
    # Expat cannot decode multi-byte encodings itself, so the prolog's declaration
    # must be honoured by decoding in Python.
    text = (
        f'<?xml version="1.0" encoding="{encoding}"?><rss version="2.0"><channel>'
        "<title>t</title>" + _rss2_item(title, guid="cjk-1", pub=_pub(14))
        + "</channel></rss>"
    )
    mock_http.add(responses.GET, FEED_URL, body=text.encode(encoding))
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert [r["title"] for r in records] == [title]


def test_repeated_derived_identity_does_not_follow_document_position(mock_http):
    # Undated entries that share a link used to be numbered by position, so a new entry
    # above them moved the next entry's key onto an already-ingested row.
    def entry(title):
        return f"<item><title>{title}</title><link>{HOME}</link></item>"

    mock_http.add(responses.GET, FEED_URL, body=_rss2(entry("A") + entry("B")).encode())
    connector = RssLakeflowConnect({})
    first, _, _ = _drain(connector, "items", _opts())
    id_a = next(r["item_id"] for r in first if r["title"] == "A")

    mock_http.replace(responses.GET, FEED_URL, body=_rss2(entry("C") + entry("A")).encode())
    second, _, _ = _drain(connector, "items", _opts())
    assert [r["item_id"] for r in second if r["title"] == "A"] == [id_a]
    assert "C" in [r["title"] for r in second]


def test_edits_pending_in_a_partial_batch_are_not_lost(mock_http):
    # Entries that did not fit in a batch keep their old digest, so their edit still goes out.
    items = "".join(_rss2_item(f"E{i}", guid=f"e{i}", pub=_ago(hours=i + 1)) for i in range(3))
    mock_http.add(responses.GET, FEED_URL, body=_rss2(items).encode())
    connector = RssLakeflowConnect({})
    _, offset, _ = _drain(connector, "items", _opts(max_records_per_batch="1"))
    edited = "".join(
        _rss2_item(f"E{i} new", guid=f"e{i}", pub=_ago(hours=i + 1)) for i in range(3)
    )
    mock_http.replace(responses.GET, FEED_URL, body=_rss2(edited).encode())
    records, _, _ = _drain(connector, "items", _opts(max_records_per_batch="1"), start=offset)
    assert sorted(r["title"] for r in records) == ["E0 new", "E1 new", "E2 new"]


def test_unparseable_dates_do_not_collapse_into_position_ids(mock_http):
    # The raw date text is part of the identity: without it both entries would need a suffix.
    items = (
        _rss2_item("Daily", link=HOME, pub="not a date A")
        + _rss2_item("Daily", link=HOME, pub="not a date B")
    )
    mock_http.add(responses.GET, FEED_URL, body=_rss2(items).encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert all("#" not in r["item_id"] for r in records)


def test_same_instant_in_another_zone_keeps_the_identity(mock_http):
    # Identity uses the normalised instant, so a feed that re-serialises a date keeps its rows.
    first = _rss2_item("Daily", link=HOME, pub="Mon, 14 Dec 2026 08:00:00 GMT")
    mock_http.add(responses.GET, FEED_URL, body=_rss2(first).encode())
    connector = RssLakeflowConnect({})
    before, _, _ = _drain(connector, "items", _opts())
    again = _rss2_item("Daily", link=HOME, pub="Mon, 14 Dec 2026 09:00:00 +0100")
    mock_http.replace(responses.GET, FEED_URL, body=_rss2(again).encode())
    after, _, _ = _drain(connector, "items", _opts())
    assert [r["item_id"] for r in after] == [before[0]["item_id"]]


def test_prolog_encoding_wins_over_the_http_charset(mock_http):
    # Servers often send a Latin-1 charset header with a UTF-8 document.
    text = _rss2(_rss2_item("Café", guid="c1", pub=_pub(14))).encode("utf-8")
    mock_http.add(responses.GET, FEED_URL, body=text,
                  content_type="application/rss+xml; charset=ISO-8859-1")
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert records[0]["title"] == "Café"


def test_cursor_stays_ordered_when_the_clock_moves_backwards(mock_http, monkeypatch):
    def clock_at(instant):
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return instant

        monkeypatch.setattr(rss_module, "datetime", Clock)

    instant = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
    mock_http.add(responses.GET, FEED_URL,
                  body=_rss2(_rss2_item("Draft", guid="u")).encode())
    connector = RssLakeflowConnect({})
    clock_at(instant)
    first, offset, _ = _drain(connector, "items", _opts())
    mock_http.replace(responses.GET, FEED_URL,
                      body=_rss2(_rss2_item("Edited", guid="u")).encode())
    clock_at(instant - timedelta(hours=1))
    second, _, _ = _drain(connector, "items", _opts(), start=offset)
    cursor = _cursor(connector)
    assert second[0][cursor] > first[0][cursor]


def test_replay_of_a_partial_batch_emits_the_same_entries(mock_http):
    items = "".join(_rss2_item(f"R{i}", guid=f"r{i}", pub=_ago(hours=i + 1)) for i in range(3))
    mock_http.add(responses.GET, FEED_URL, body=_rss2(items).encode())
    connector = RssLakeflowConnect({})
    opts = _opts(max_records_per_batch="1")
    _, partial = connector.read_table("items", None, opts)
    first_rows, first_end = connector.read_table("items", partial, opts)
    second_rows, second_end = connector.read_table("items", partial, opts)
    first_ids = [r["item_id"] for r in first_rows]
    assert first_ids == [r["item_id"] for r in second_rows]
    assert first_end["digests"] == second_end["digests"]


def test_rdf_about_is_trimmed_like_other_identifiers(mock_http):
    body = (
        '<?xml version="1.0"?><rdf:RDF xmlns="http://purl.org/rss/1.0/" '
        'xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">'
        '<channel rdf:about="https://science.example.org/"><title>t</title></channel>'
        '<item rdf:about="  https://science.example.org/p1  "><title>one</title>'
        '<link>https://science.example.org/p1</link></item></rdf:RDF>'
    )
    mock_http.add(responses.GET, FEED_URL, body=body.encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert [record["item_id"] for record in records] == ["https://science.example.org/p1"]


def test_empty_rdf_about_is_a_derived_identity_not_an_explicit_one(mock_http):
    # An empty rdf:about must not be treated as an explicit id, or repeats get dropped.
    item = (
        '<item rdf:about=""><title>{t}</title><link>https://science.example.org/p</link></item>'
    )
    body = (
        '<?xml version="1.0"?><rdf:RDF xmlns="http://purl.org/rss/1.0/" '
        'xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">'
        '<channel rdf:about="https://science.example.org/"><title>t</title></channel>'
        + item.format(t="one") + item.format(t="two") + "</rdf:RDF>"
    )
    mock_http.add(responses.GET, FEED_URL, body=body.encode())
    records, _, _ = _drain(RssLakeflowConnect({}), "items", _opts())
    assert sorted(r["title"] for r in records) == ["one", "two"]


def test_parse_errors_name_the_feed(mock_http):
    # A pipeline with many feed tables must be able to tell which feed failed.
    url = "https://feeds.example.com/broken.xml?token=TOPSECRET"
    mock_http.add(responses.GET, url, body=b"<rss><channel><title>oops")
    with pytest.raises(ValueError, match="feeds.example.com/broken.xml") as exc:
        RssLakeflowConnect({}).read_table("items", None, {"feed_url": url})
    assert "TOPSECRET" not in str(exc.value)


class TestRssConnector(LakeflowConnectTests):
    connector_class = RssLakeflowConnect
    simulator_source = "rss"
    # Every key ``RssLakeflowConnect.__init__`` reads. Bearer auth with a same-origin
    # base_url is the credentialed path, so the harness exercises the origin check too.
    replay_config = {
        "base_url": FEED_BASE,
        "auth_type": "bearer",
        "token": "simulator-fake-token",
        "username": "simulator-user",
        "password": "simulator-fake-password",
        "user_agent": "lakeflow-rss-simulator/0.1",
        "timeout_seconds": "10",
        "max_retries": "1",
        "extra_headers": '{"X-Api-Version": "2"}',
    }
    # A batch of 2 makes the 4-item corpus take several reads, so test_read_terminates
    # walks the pending-entries path as well as the final 304.
    table_configs = {
        "items": {"feed_url": FEED_URL, "max_records_per_batch": "2"},
        "feeds": {"feed_url": FEED_URL},
    }
