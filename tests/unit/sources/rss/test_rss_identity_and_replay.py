"""Tests for feed identity redaction, the empty-page guard and replay through the stream reader.

Split from test_rss_lakeflow_connect.py to keep both modules under the pylint line limit.
Hermetic: HTTP is mocked with ``responses``.
"""

import json
import logging

import pytest
import responses

from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (
    TABLE_NAME,
    LakeflowStreamReader,
)
from databricks.labs.community_connector.sources.rss import rss as rss_module
from databricks.labs.community_connector.sources.rss._schemas import ITEMS_SCHEMA
from databricks.labs.community_connector.sources.rss.rss import RssLakeflowConnect

FEED_URL = "https://feeds.example.com/news.xml"


@pytest.fixture
def mock_http():
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        yield mock


def _opts(**extra) -> dict:
    return {"feed_url": FEED_URL, **extra}


def _feed_with(*guids: str) -> str:
    entries = "".join(
        f"<item><guid>{guid}</guid><title>t{guid}</title>"
        f"<pubDate>Mon, 01 Jun 2026 10:00:00 GMT</pubDate></item>"
        for guid in guids
    )
    return f'<rss version="2.0"><channel><title>t</title>{entries}</channel></rss>'


def _read_all(connector, url):
    """Read items to convergence the way the framework does, returning rows and offset."""
    rows, offset = [], None
    for _ in range(25):
        iterator, end = connector.read_table("items", offset, _opts(feed_url=url))
        rows.extend(iterator)
        if end == offset:
            return rows, end
        offset = end
    raise AssertionError("read_table did not converge")


def test_query_token_never_reaches_rows_offsets_or_logs(mock_http, caplog):
    url = "https://feeds.example.com/news.xml?token=SECRET-QV&lang=en#frag"
    mock_http.add(responses.GET, url, body=_feed_with("a").encode("utf-8"))
    connector = RssLakeflowConnect({})
    with caplog.at_level(logging.DEBUG):
        items, offset = _read_all(connector, url)
        feeds = list(connector.read_table("feeds", None, _opts(feed_url=url))[0])
    blob = json.dumps([items, offset, feeds], default=str) + caplog.text
    assert "SECRET-QV" not in blob
    expected = "https://feeds.example.com/news.xml?token=***&lang=***"
    assert {row["feed_url"] for row in items + feeds} == {expected}
    assert {row["feed_key"] for row in items + feeds} == {rss_module._feed_key(url)}


def test_urls_differing_only_in_a_query_value_get_different_feed_keys(mock_http):
    first = "https://feeds.example.com/news.xml?token=ONE"
    second = "https://feeds.example.com/news.xml?token=TWO"
    mock_http.add(responses.GET, first, body=_feed_with("a").encode("utf-8"))
    mock_http.add(responses.GET, second, body=_feed_with("a").encode("utf-8"))
    connector = RssLakeflowConnect({})
    keys = set()
    for url in (first, second):
        rows = list(connector.read_table("feeds", None, _opts(feed_url=url))[0])
        keys.add(rows[0]["feed_key"])
        assert rows[0]["feed_url"] == "https://feeds.example.com/news.xml?token=***"
    assert len(keys) == 2


def test_empty_page_while_paging_keeps_the_digests_and_the_next_read_fills_the_gap(mock_http):
    """An empty page is not evidence that entries left the feed. The digests of entries already
    emitted are kept, so they are not emitted again; entries still owed have no digest, so the
    next full read emits them."""
    mock_http.add(responses.GET, FEED_URL, body=_feed_with("a", "b", "c").encode("utf-8"))
    connector = RssLakeflowConnect({})
    first_rows, first_end = connector.read_table("items", None, _opts(max_records_per_batch="2"))
    assert [row["title"] for row in first_rows] == ["ta", "tb"]
    first_end = json.loads(json.dumps(first_end))
    assert first_end["partial"] is True

    mock_http.replace(responses.GET, FEED_URL, body=_feed_with().encode("utf-8"))
    empty_rows, empty_end = connector.read_table(
        "items", first_end, _opts(max_records_per_batch="2")
    )
    assert not list(empty_rows)
    assert len(empty_end["digests"]) == 2

    mock_http.replace(responses.GET, FEED_URL, body=_feed_with("a", "b", "c").encode("utf-8"))
    rows, _ = connector.read_table(
        "items", json.loads(json.dumps(empty_end)), _opts(max_records_per_batch="2")
    )
    assert [row["title"] for row in rows] == ["tc"]


def test_relative_links_do_not_carry_the_feed_query_token(mock_http):
    url = "https://feeds.example.com/news.xml?token=SECRET-LK"
    body = (
        '<rss version="2.0"><channel><title>t</title>'
        '<item><guid>x</guid><title>a</title><link>#e1</link>'
        '<enclosure url="?page=2" type="audio/mpeg" length="1"/></item></channel></rss>'
    )
    mock_http.add(responses.GET, "https://feeds.example.com/news.xml", body=body.encode("utf-8"))
    rows = list(RssLakeflowConnect({}).read_table("items", None, _opts(feed_url=url))[0])
    blob = json.dumps(rows, default=str)
    assert "SECRET-LK" not in blob
    assert rows[0]["link"] == "https://feeds.example.com/news.xml#e1"


def test_bare_token_before_a_semicolon_is_masked(mock_http):
    url = "https://feeds.example.com/news.xml?SECRET-SC;a=1"
    mock_http.add(
        responses.GET, "https://feeds.example.com/news.xml", body=_feed_with("a").encode("utf-8")
    )
    rows = list(RssLakeflowConnect({}).read_table("feeds", None, _opts(feed_url=url))[0])
    assert "SECRET-SC" not in rows[0]["feed_url"]
    assert rows[0]["feed_url"] == "https://feeds.example.com/news.xml?***&a=***"


def _stream_reader(connector, page_size="2"):
    options = {TABLE_NAME: "items", "feed_url": FEED_URL, "max_records_per_batch": page_size}
    return LakeflowStreamReader(options, ITEMS_SCHEMA, connector)


def _winners(rows) -> dict:
    """The row with the latest fetched_at per item_id, which is what AUTO CDC keeps."""
    names = ITEMS_SCHEMA.fieldNames()
    item, fetched, title = names.index("item_id"), names.index("fetched_at"), names.index("title")
    winners: dict = {}
    for row in rows:
        best = winners.get(row[item])
        if best is None or row[fetched] > best[0]:
            winners[row[item]] = (row[fetched], row[title])
    return {key: value[1] for key, value in winners.items()}


def test_replay_of_a_checkpointed_batch_keeps_every_entry(mock_http, caplog):
    mock_http.add(responses.GET, FEED_URL, body=_feed_with("a", "b", "c", "d", "e").encode("utf-8"))
    emitted = []
    reader = _stream_reader(RssLakeflowConnect({}))
    rows, first_end = reader.read({})
    emitted += list(rows)
    first_end = json.loads(json.dumps(first_end))
    rows, second_end = reader.read(first_end)
    emitted += list(rows)
    second_end = json.loads(json.dumps(second_end))

    # A restarted process replays the batch that ended at second_end.
    restarted = _stream_reader(RssLakeflowConnect({}))
    with caplog.at_level(logging.WARNING):
        emitted += list(restarted.readBetweenOffsets(first_end, second_end))
    assert "without landing" in caplog.text

    rows, _ = restarted.read(second_end)
    emitted += list(rows)
    assert _winners(emitted) == {key: f"t{key}" for key in "abcde"}


def test_replay_after_the_feed_changed_returns_the_current_content(mock_http):
    """A replay reads the feed as it is now. The next batch corrects an entry whose content changed."""
    mock_http.add(responses.GET, FEED_URL, body=_feed_with("a", "b", "c", "d", "e").encode("utf-8"))
    emitted = []
    reader = _stream_reader(RssLakeflowConnect({}))
    rows, first_end = reader.read({})
    emitted += list(rows)
    first_end = json.loads(json.dumps(first_end))
    rows, second_end = reader.read(first_end)
    emitted += list(rows)
    second_end = json.loads(json.dumps(second_end))

    edited = _feed_with("a", "b", "c", "d", "e").replace("<title>tc</title>", "<title>tc2</title>")
    mock_http.replace(responses.GET, FEED_URL, body=edited.encode("utf-8"))
    restarted = _stream_reader(RssLakeflowConnect({}))
    emitted += list(restarted.readBetweenOffsets(first_end, second_end))
    rows, _ = restarted.read(second_end)
    emitted += list(rows)
    assert _winners(emitted) == {"a": "ta", "b": "tb", "c": "tc2", "d": "td", "e": "te"}
