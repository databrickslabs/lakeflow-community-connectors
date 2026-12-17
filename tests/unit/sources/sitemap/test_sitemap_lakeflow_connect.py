"""Tests for the sitemap connector.

All HTTP is mocked with ``responses``; no test touches the network or needs
credentials. ``time.sleep`` is patched so retries and request pacing run
instantly, and DNS is stubbed to a public address unless a test says otherwise.

The generic ``LakeflowConnectTests`` harness is not used: it is built around
a source simulator spec (``simulator_source``) and otherwise runs in live
mode, which would call real sites. The focused tests below cover the same
contract for the parts that matter to this connector.
"""

import gzip
import importlib
import json
import pickle
import time
from types import SimpleNamespace

import pytest
import requests
import responses

from databricks.labs.community_connector.libs.utils import parse_value
from databricks.labs.community_connector.sources.sitemap import SitemapLakeflowConnect
from databricks.labs.community_connector.sources.sitemap import _http
from databricks.labs.community_connector.sources.sitemap._http import (
    FetchError,
    gunzip_capped,
    parse_http_date,
)
from databricks.labs.community_connector.sources.sitemap._parsing import (
    SitemapParseError,
    decode_html,
    extract_page,
    parse_sitemap,
    parse_w3c_datetime,
)
from databricks.labs.community_connector.sources.sitemap._schemas import PAGES_SCHEMA, URLS_SCHEMA
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import read_whole_table

SITE = "https://www.example.com"
SITEMAP = f"{SITE}/sitemap.xml"
ROBOTS = f"{SITE}/robots.txt"
NO_DELAY = {"request_delay_seconds": "0"}
URLSET_NS = 'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'
PUBLIC_IP = "93.184.216.34"


def urlset(*entries: str) -> bytes:
    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n<urlset {URLSET_NS}>\n'
        + "\n".join(entries)
        + "\n</urlset>\n"
    ).encode()


def url_entry(loc: str, lastmod: str = None, extra: str = "") -> str:
    lastmod_xml = f"<lastmod>{lastmod}</lastmod>" if lastmod else ""
    return f"<url><loc>{loc}</loc>{lastmod_xml}{extra}</url>"


def index(*locs: str) -> bytes:
    children = "".join(f"<sitemap><loc>{loc}</loc></sitemap>" for loc in locs)
    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n<sitemapindex {URLSET_NS}>{children}</sitemapindex>'
    ).encode()


def html_page(
    title: str = "Title", body: str = "<p>Hello world</p>", extra_head: str = ""
) -> bytes:
    return (
        f'<!doctype html><html lang="en"><head><title>{title}</title>'
        f'<meta name="description" content="A test page">{extra_head}</head>'
        f"<body>{body}</body></html>"
    ).encode()


def connector(**table_like) -> SitemapLakeflowConnect:
    return SitemapLakeflowConnect({**NO_DELAY, **table_like})


def read_all(conn, table, opts, max_batches=200):
    """Drive read_table the way a snapshot batch read does: until the offset stops moving."""
    rows, offset, batches = [], None, 0
    while True:
        records, end = conn.read_table(table, offset, opts)
        rows.extend(records)
        batches += 1
        assert batches <= max_batches, "offset did not converge"
        if end == offset or not end:
            return rows, end
        offset = end


def fetched(rsps, url):
    return [c for c in rsps.calls if c.request.url == url]


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    sleeps = []
    monkeypatch.setattr(time, "sleep", lambda s: sleeps.append(s))
    return sleeps


@pytest.fixture(autouse=True)
def _public_dns(monkeypatch):
    monkeypatch.setattr(_http, "resolve_host", lambda host: [PUBLIC_IP])


@pytest.fixture
def rsps():
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        mock.add(responses.GET, ROBOTS, status=404)
        yield mock


# --------------------------------------------------------------------- parsing


def test_parse_sitemap_urlset_with_extensions():
    body = urlset(
        url_entry(
            f"{SITE}/a?x=1#frag",
            "2024-05-01T10:00:00+02:00",
            "<changefreq>daily</changefreq><priority>0.8</priority>"
            "<image:image xmlns:image='http://www.google.com/schemas/sitemap-image/1.1'>"
            "<image:loc>https://img.example.com/a.png</image:loc>"
            "<image:caption>cap</image:caption></image:image>"
            "<xhtml:link xmlns:xhtml='http://www.w3.org/1999/xhtml' rel='alternate' "
            "hreflang='de' href='https://www.example.com/de/a'/>",
        )
    )
    document = parse_sitemap(body)
    assert document.kind == "urlset"
    entry = document.url_entries[0]
    assert entry.loc == f"{SITE}/a?x=1#frag"
    assert entry.lastmod.isoformat() == "2024-05-01T08:00:00+00:00"
    assert entry.changefreq == "daily"
    assert entry.priority == 0.8
    assert entry.images == [
        {"loc": "https://img.example.com/a.png", "caption": "cap", "title": None}
    ]
    assert entry.alternates == [{"href": "https://www.example.com/de/a", "hreflang": "de"}]


def test_w3c_datetime_forms():
    assert parse_w3c_datetime("2024-01-05").isoformat() == "2024-01-05T00:00:00+00:00"
    assert parse_w3c_datetime("2024-01-05T12:30Z").isoformat() == "2024-01-05T12:30:00+00:00"
    assert parse_w3c_datetime("2024-01-05T12:30:15.5-05:00").isoformat() == (
        "2024-01-05T17:30:15.500000+00:00"
    )
    assert parse_w3c_datetime("not a date") is None
    assert parse_w3c_datetime(None) is None


@pytest.mark.parametrize("value", [
    "9999-12-31T23:00:00-05:00",
    "0001-01-01T00:00:00+05:00",
    "2024-01-01T00:00:00+99:99",
])
def test_out_of_range_lastmod_is_null_not_a_failure(value):
    assert parse_w3c_datetime(value) is None
    assert parse_sitemap(urlset(url_entry(f"{SITE}/a", value))).url_entries[0].lastmod is None


def test_out_of_range_http_date_is_ignored():
    assert parse_http_date("Fri, 31 Dec 9999 23:00:00 -0500") is None
    assert parse_http_date("Fri, 02 Feb 2024 00:00:00 GMT").isoformat() == (
        "2024-02-02T00:00:00+00:00"
    )


@pytest.mark.parametrize("encoding", ["utf-8", "utf-16"])
def test_xml_entities_and_doctype_are_rejected(encoding):
    bomb = (
        '<?xml version="1.0"?><!DOCTYPE urlset [<!ENTITY a "aaaa">]>'
        "<urlset><url><loc>&a;</loc></url></urlset>"
    ).encode(encoding)
    with pytest.raises(SitemapParseError):
        parse_sitemap(bomb)


def test_text_extraction_skips_scripts_and_resolves_links():
    html = html_page(
        title="  Home &amp; More ",
        body="<h1>Main   heading</h1><script>var x = 1;</script><style>p{}</style>"
        "<p>Visible <a href='/about#team'>about</a> and <a href='https://other.org/x'>x</a>"
        "<a href='mailto:a@b.c'>mail</a></p><h2>Sub</h2>",
        extra_head='<link rel="canonical" href="/home">',
    )
    result = extract_page(html.decode(), f"{SITE}/")
    assert result["title"] == "Home & More"
    assert result["meta_description"] == "A test page"
    assert result["canonical_url"] == f"{SITE}/home"
    assert result["lang"] == "en"
    assert result["headings"] == ["Main heading", "Sub"]
    assert "var x" not in result["text"] and "p{}" not in result["text"]
    assert "Visible about and x" in result["text"]
    assert result["links"] == [f"{SITE}/about", "https://other.org/x"]


def test_body_text_survives_a_missing_head_end_tag():
    result = extract_page("<html><head><title>t</title><body><p>kept</p>", f"{SITE}/")
    assert "kept" in result["text"]


def test_charset_and_duration_edge_values_do_not_fail_the_parse():
    assert isinstance(decode_html(b"caf\xc3\xa9", "text/html; charset=idna"), str)
    body = urlset(url_entry(
        f"{SITE}/v",
        extra=(
            "<video:video xmlns:video='http://www.google.com/schemas/sitemap-video/1.1'>"
            "<video:duration>²</video:duration></video:video>"
        ),
    ))
    assert parse_sitemap(body).url_entries[0].videos[0]["duration"] is None


# -------------------------------------------------------- snapshot of urls


def test_plain_sitemap_lists_urls(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry(f"{SITE}/a", "2024-03-01"),
        url_entry(f"{SITE}/b"),
    ), content_type="application/xml")
    rows, end = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
    by_url = {r["url"]: r for r in rows}
    assert set(by_url) == {f"{SITE}/a", f"{SITE}/b"}
    assert by_url[f"{SITE}/a"]["lastmod"] == "2024-03-01T00:00:00.000000Z"
    assert by_url[f"{SITE}/b"]["lastmod"] is None
    assert all(r["sitemap_root"] == SITEMAP and r["source_sitemap"] == SITEMAP for r in rows)
    assert end["url"] in by_url


def test_each_run_is_a_fresh_listing_with_new_and_removed_urls(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry(f"{SITE}/a", "2024-01-01"),
        url_entry(f"{SITE}/gone"),
    ))
    conn = connector()
    first, _ = read_all(conn, "urls", {"sitemap_url": SITEMAP})
    assert {r["url"] for r in first} == {f"{SITE}/a", f"{SITE}/gone"}

    rsps.replace(responses.GET, SITEMAP, body=urlset(
        url_entry(f"{SITE}/a", "2024-01-01"),
        url_entry(f"{SITE}/new"),                  # unstamped and added later: must appear
        url_entry(f"{SITE}/older", "2023-01-01"),  # back-dated: must appear
    ))
    second, _ = read_all(conn, "urls", {"sitemap_url": SITEMAP})
    assert {r["url"] for r in second} == {f"{SITE}/a", f"{SITE}/new", f"{SITE}/older"}


def test_index_expands_children_including_gzip(rsps):
    child_a = f"{SITE}/posts.xml"
    child_b = f"{SITE}/pages.xml.gz"
    rsps.add(responses.GET, SITEMAP, body=index(child_a, child_b), content_type="application/xml")
    rsps.add(responses.GET, child_a, body=urlset(url_entry(f"{SITE}/post-1")),
             content_type="application/xml")
    rsps.add(
        responses.GET,
        child_b,
        body=gzip.compress(urlset(url_entry(f"{SITE}/page-1"))),
        content_type="application/gzip",
    )
    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
    found = {r["url"]: r["source_sitemap"] for r in rows}
    assert found == {f"{SITE}/post-1": child_a, f"{SITE}/page-1": child_b}


def test_index_cycle_terminates_and_each_sitemap_fetched_once(rsps):
    a, b = f"{SITE}/a.xml", f"{SITE}/b.xml"
    leaf = f"{SITE}/leaf.xml"
    rsps.add(responses.GET, SITEMAP, body=index(a), content_type="application/xml")
    rsps.add(responses.GET, a, body=index(b, SITEMAP, leaf), content_type="application/xml")
    rsps.add(responses.GET, b, body=index(a, SITEMAP), content_type="application/xml")
    rsps.add(responses.GET, leaf, body=urlset(url_entry(f"{SITE}/only")),
             content_type="application/xml")
    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
    assert [r["url"] for r in rows] == [f"{SITE}/only"]
    fetched_urls = [c.request.url for c in rsps.calls if c.request.url != ROBOTS]
    assert sorted(fetched_urls) == sorted([SITEMAP, a, b, leaf])


def test_failed_child_sitemap_fails_the_run(rsps):
    """A skipped child would make the snapshot delete its URLs, so a 5xx must fail the run."""
    rsps.add(responses.GET, SITEMAP, body=index(f"{SITE}/ok.xml", f"{SITE}/bad.xml"))
    rsps.add(responses.GET, f"{SITE}/ok.xml", body=urlset(url_entry(f"{SITE}/ok")))
    rsps.add(responses.GET, f"{SITE}/bad.xml", status=500)
    with pytest.raises(FetchError, match="HTTP 500"):
        read_all(connector(max_retries="0"), "urls", {"sitemap_url": SITEMAP})


def test_gone_child_sitemap_is_dropped_when_the_table_opts_in(rsps):
    rsps.add(responses.GET, SITEMAP, body=index(f"{SITE}/gone.xml", f"{SITE}/ok.xml"))
    rsps.add(responses.GET, f"{SITE}/gone.xml", status=404)
    rsps.add(responses.GET, f"{SITE}/ok.xml", body=urlset(url_entry(f"{SITE}/ok")))
    opts = {"sitemap_url": SITEMAP, "skip_missing_child_sitemaps": "true"}
    rows, _ = read_all(connector(), "urls", opts)
    assert [r["url"] for r in rows] == [f"{SITE}/ok"]


def test_index_whose_children_are_all_gone_refuses_an_empty_snapshot(rsps):
    """A deploy misroute that 404s every child must not delete the whole table."""
    rsps.add(responses.GET, SITEMAP, body=index(f"{SITE}/a.xml", f"{SITE}/b.xml"))
    rsps.add(responses.GET, f"{SITE}/a.xml", status=404)
    rsps.add(responses.GET, f"{SITE}/b.xml", status=404)
    opts = {"sitemap_url": SITEMAP, "skip_missing_child_sitemaps": "true"}
    with pytest.raises(FetchError, match="no readable sitemap"):
        read_all(connector(), "urls", opts)


def test_child_sitemap_on_a_non_public_address_fails_the_run(rsps, monkeypatch):
    """A blocked child is not 404/410: dropping it would delete its URLs, so the run fails."""
    rsps.add(responses.GET, SITEMAP, body=index("https://internal.example.com/s.xml"))
    monkeypatch.setattr(_http, "resolve_host", lambda host: ["10.0.0.5"])
    with pytest.raises(FetchError, match="non-public"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP, "same_host_only": "false"})


def test_no_readable_sitemap_refuses_an_empty_snapshot(rsps):
    rsps.add(responses.GET, SITEMAP, status=404)
    with pytest.raises(FetchError, match="no readable sitemap"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP})


def test_robots_sitemap_discovery_and_fallback(rsps):
    rsps.replace(responses.GET, ROBOTS,
                 body="User-agent: *\nAllow: /\nSitemap: " + f"{SITE}/s1.xml\n")
    rsps.add(responses.GET, f"{SITE}/s1.xml", body=urlset(url_entry(f"{SITE}/from-robots")))
    rows, _ = read_all(connector(), "urls", {"site_url": SITE})
    assert [r["url"] for r in rows] == [f"{SITE}/from-robots"]

    other = "https://fallback.example.com"
    rsps.add(responses.GET, f"{other}/robots.txt", status=404)
    rsps.add(responses.GET, f"{other}/sitemap.xml", body=urlset(url_entry(f"{other}/fallback")))
    rows, _ = read_all(connector(), "urls", {"site_url": other})
    assert [r["url"] for r in rows] == [f"{other}/fallback"]


def test_cross_host_and_non_http_entries_are_rejected(rsps):
    evil_child = "https://evil.example.net/child.xml"
    rsps.add(responses.GET, SITEMAP, body=index(evil_child, f"{SITE}/ok.xml"),
             content_type="application/xml")
    rsps.add(responses.GET, f"{SITE}/ok.xml", body=urlset(
        url_entry(f"{SITE}/ok"),
        url_entry("https://evil.example.net/page"),
        url_entry("ftp://www.example.com/file"),
    ))
    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
    assert [r["url"] for r in rows] == [f"{SITE}/ok"]
    assert not any("evil" in c.request.url for c in rsps.calls)


def test_include_and_exclude_patterns_and_max_urls(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry(f"{SITE}/blog/1"),
        url_entry(f"{SITE}/blog/tag/x"),
        url_entry(f"{SITE}/shop/1"),
        url_entry(f"{SITE}/blog/2"),
    ))
    opts = {
        "sitemap_url": SITEMAP,
        "include_patterns": '["/blog/"]',
        "exclude_patterns": "/tag/",
    }
    rows, _ = read_all(connector(), "urls", opts)
    assert sorted(r["url"] for r in rows) == [f"{SITE}/blog/1", f"{SITE}/blog/2"]

    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP, "max_urls": "1"})
    assert len(rows) == 1


def test_malformed_sitemap_locs_are_skipped_not_fatal(rsps):
    """Malformed <loc> values (unclosed IPv6 bracket, empty label) must not fail the run."""
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry(f"{SITE}/ok"),
        url_entry("http://[::1/x"),
        url_entry("http://a..example.com/y"),
    ))
    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP, "same_host_only": "false"})
    assert sorted(r["url"] for r in rows) == sorted([f"{SITE}/ok", "http://a..example.com/y"])


def test_malformed_redirect_and_unresolvable_host_are_recorded_per_page(rsps):
    rsps.add(responses.GET, SITEMAP,
             body=urlset(url_entry(f"{SITE}/bad-redirect"), url_entry(f"{SITE}/long")))
    rsps.add(responses.GET, f"{SITE}/bad-redirect", status=302,
             headers={"Location": "http://[::1/x"})
    rsps.add(responses.GET, f"{SITE}/long", status=200, body=html_page(), content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "same_host_only": "false", "max_failed_page_ratio": "1"}
    rows, _ = read_all(connector(), "pages", opts)
    by_url = {r["url"]: r for r in rows}
    assert by_url[f"{SITE}/bad-redirect"]["skipped_reason"] == "blocked_url"


def test_padded_gzip_sitemap_is_read():
    padded = gzip.compress(b"hello") + b"\x00" * 8
    assert gunzip_capped(padded, 1000) == b"hello"


def test_heading_text_excludes_script_and_style():
    result = extract_page("<h1>A<script>var x=1</script></h1>", f"{SITE}/")
    assert result["headings"] == ["A"]


def test_quoted_charset_in_content_type_is_honored():
    body = "café".encode("iso-8859-1")
    assert decode_html(body, 'text/html; charset="iso-8859-1"') == "café"


def test_out_of_range_video_duration_is_null():
    body = urlset(url_entry(
        f"{SITE}/v",
        extra=(
            "<video:video xmlns:video='http://www.google.com/schemas/sitemap-video/1.1'>"
            "<video:duration>" + "9" * 25 + "</video:duration></video:video>"
        ),
    ))
    assert parse_sitemap(body).url_entries[0].videos[0]["duration"] is None


def test_index_nested_deeper_than_the_limit_fails_the_run(rsps):
    levels = [f"{SITE}/level{i}.xml" for i in range(7)]
    rsps.add(responses.GET, SITEMAP, body=index(levels[0]))
    for i in range(6):
        rsps.add(responses.GET, levels[i], body=index(levels[i + 1]))
    rsps.add(responses.GET, levels[6], body=urlset(url_entry(f"{SITE}/deep")))
    with pytest.raises(ValueError, match="nested deeper"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP})


def test_more_sitemap_files_than_the_limit_fails_the_run(rsps, monkeypatch):
    from databricks.labs.community_connector.sources.sitemap import sitemap as sitemap_module

    monkeypatch.setattr(sitemap_module, "MAX_SITEMAP_FILES", 2)
    children = [f"{SITE}/c{i}.xml" for i in range(3)]
    rsps.add(responses.GET, SITEMAP, body=index(*children))
    for child in children:
        rsps.add(responses.GET, child, body=urlset(url_entry(child.replace(".xml", ""))))
    with pytest.raises(ValueError, match="more than 2 sitemap files"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP})


def test_malformed_child_sitemap_with_status_200_fails_the_run(rsps):
    rsps.add(responses.GET, SITEMAP, body=index(f"{SITE}/ok.xml", f"{SITE}/oops.xml"))
    rsps.add(responses.GET, f"{SITE}/ok.xml", body=urlset(url_entry(f"{SITE}/ok")))
    rsps.add(responses.GET, f"{SITE}/oops.xml", body=b"<html>oops</html>", status=200)
    with pytest.raises(SitemapParseError):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP})


def test_redirect_loop_on_a_sitemap_fails_the_run(rsps):
    rsps.add(responses.GET, SITEMAP, status=302, headers={"Location": SITEMAP})
    with pytest.raises(FetchError, match="redirects"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP})


def test_redirect_loop_on_a_page_is_recorded_as_fetch_error(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/loop")))
    rsps.add(responses.GET, f"{SITE}/loop", status=302, headers={"Location": f"{SITE}/loop"})
    rows, _ = read_all(connector(), "pages",
                       {"sitemap_url": SITEMAP, "max_failed_page_ratio": "1"})
    assert rows[0]["skipped_reason"] == "fetch_error"


def test_regex_that_starts_with_a_bracket_is_a_regex(rsps):
    rsps.add(responses.GET, SITEMAP,
             body=urlset(url_entry(f"{SITE}/docs/a"), url_entry(f"{SITE}/x")))
    opts = {"sitemap_url": SITEMAP, "include_patterns": "[a-z]+/docs/"}
    rows, _ = read_all(connector(), "urls", opts)
    assert [r["url"] for r in rows] == [f"{SITE}/docs/a"]


def test_snapshot_batch_read_pages_through_every_url_once(rsps):
    """The framework's snapshot path: every URL, no duplicates, the listing fetched once."""
    tied = [url_entry(f"{SITE}/t{i}", "2024-01-01") for i in range(5)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*tied))
    opts = {"sitemap_url": SITEMAP, "max_records_per_batch": "2"}
    rows = list(read_whole_table(connector(), "urls", opts))
    assert sorted(r["url"] for r in rows) == sorted(f"{SITE}/t{i}" for i in range(5))
    assert len(fetched(rsps, SITEMAP)) == 1


def test_invalid_table_options_fail_fast():
    conn = connector()
    with pytest.raises(ValueError, match="Exactly one"):
        conn.read_table("urls", None, {"sitemap_url": SITEMAP, "site_url": SITE})
    with pytest.raises(ValueError, match="invalid regex"):
        conn.read_table("urls", None, {"sitemap_url": SITEMAP, "include_patterns": "(["})
    with pytest.raises(ValueError, match="auth_type"):
        SitemapLakeflowConnect({"auth_type": "digest"})
    with pytest.raises(ValueError, match="requires 'token'"):
        SitemapLakeflowConnect({"auth_type": "bearer", "base_url": SITE})
    with pytest.raises(ValueError, match="base_url"):
        SitemapLakeflowConnect({"auth_type": "bearer", "token": "t"})
    with pytest.raises(ValueError, match="must be https"):
        SitemapLakeflowConnect(
            {"auth_type": "bearer", "token": "t", "base_url": "http://x.example"}
        )
    with pytest.raises(ValueError, match="finite"):
        SitemapLakeflowConnect({"timeout_seconds": "nan"})


def test_schemas_and_metadata():
    conn = connector()
    assert conn.list_tables() == ["urls", "pages"]
    for table, schema in (("urls", URLS_SCHEMA), ("pages", PAGES_SCHEMA)):
        assert conn.get_table_schema(table, {}) is schema
        assert conn.read_table_metadata(table, {}) == {
            "primary_keys": ["sitemap_root", "url"],
            "cursor_field": None,
            "ingestion_type": "snapshot",
        }
        assert conn.batch_read_follows_offsets(table, {}) is True
        assert "cursor_ts" not in schema.fieldNames()
    with pytest.raises(ValueError, match="not supported"):
        conn.get_table_schema("nope", {})


# ------------------------------------------------------------------ robots


def test_robots_disallow_leaves_the_page_out(rsps):
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nDisallow: /private/\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry(f"{SITE}/public"),
        url_entry(f"{SITE}/private/secret"),
    ))
    rsps.add(responses.GET, f"{SITE}/public", body=html_page(), content_type="text/html")
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert [r["url"] for r in rows] == [f"{SITE}/public"]
    assert not any("/private/" in c.request.url for c in rsps.calls)


def test_robots_server_error_fails_the_run(rsps):
    rsps.replace(responses.GET, ROBOTS, status=503)
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/a")))
    with pytest.raises(Exception, match="cannot crawl safely"):
        read_all(connector(max_retries="0"), "pages", {"sitemap_url": SITEMAP})


def test_robots_throttled_fails_closed(rsps):
    rsps.replace(responses.GET, ROBOTS, status=429)
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/a")))
    with pytest.raises(Exception, match="cannot crawl safely"):
        read_all(connector(max_retries="0"), "pages", {"sitemap_url": SITEMAP})


def test_oversized_robots_fails_closed_instead_of_allowing_everything(rsps):
    rsps.replace(responses.GET, ROBOTS, body=b"#" * (600 * 1024))
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/a")))
    with pytest.raises(Exception, match="larger than"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP})


def test_respect_robots_false_ignores_disallow(rsps):
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nDisallow: /\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/a")))
    rsps.add(responses.GET, f"{SITE}/a", body=html_page(), content_type="text/html")
    rows, _ = read_all(connector(respect_robots_txt="false"), "pages", {"sitemap_url": SITEMAP})
    assert [r["url"] for r in rows] == [f"{SITE}/a"]


def test_crawl_delay_is_honored(rsps, _no_sleep):
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nCrawl-delay: 3\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/d1"), url_entry(f"{SITE}/d2")))
    rsps.add(responses.GET, f"{SITE}/d1", body=html_page(), content_type="text/html")
    rsps.add(responses.GET, f"{SITE}/d2", body=html_page(), content_type="text/html")
    conn = SitemapLakeflowConnect({"request_delay_seconds": "0.1"})
    read_all(conn, "pages", {"sitemap_url": SITEMAP})
    assert any(s >= 2.5 for s in _no_sleep)


def test_crawl_delay_is_capped(rsps, _no_sleep):
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nCrawl-delay: 3600\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/d1"), url_entry(f"{SITE}/d2")))
    rsps.add(responses.GET, f"{SITE}/d1", body=html_page(), content_type="text/html")
    rsps.add(responses.GET, f"{SITE}/d2", body=html_page(), content_type="text/html")
    conn = SitemapLakeflowConnect({"request_delay_seconds": "0.1"})
    read_all(conn, "pages", {"sitemap_url": SITEMAP})
    assert max(_no_sleep) <= 60.0


# ------------------------------------------------------------ pages table


def test_pages_extracts_fields_and_records_status(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry(f"{SITE}/a", "2024-02-02T00:00:00Z"),
        url_entry(f"{SITE}/gone", "2024-02-03T00:00:00Z"),
    ))
    rsps.add(
        responses.GET, f"{SITE}/a", body=html_page(body="<h1>Hi</h1><p>Body</p>"),
        content_type="text/html; charset=utf-8",
        headers={"ETag": '"v1"', "Last-Modified": "Fri, 02 Feb 2024 00:00:00 GMT"},
    )
    rsps.add(responses.GET, f"{SITE}/gone", status=404)
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    by_url = {r["url"]: r for r in rows}
    page = by_url[f"{SITE}/a"]
    assert page["title"] == "Title" and page["headings"] == ["Hi"]
    assert "Body" in page["text"] and page["lang"] == "en"
    assert page["content_sha256"] and page["content_length"] > 0
    assert page["etag"] == '"v1"' and page["last_modified"] == "2024-02-02T00:00:00.000000Z"
    assert page["sitemap_lastmod"] == "2024-02-02T00:00:00.000000Z"
    assert by_url[f"{SITE}/gone"]["skipped_reason"] == "http_404"
    assert by_url[f"{SITE}/gone"]["http_status"] == 404


def test_transient_page_failure_is_recorded_and_retried_next_run(rsps):
    """A 5xx after retries must not drop the page: the row says why, and the next run fetches it."""
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/flaky", "2024-01-01")))
    rsps.add(responses.GET, f"{SITE}/flaky", status=500)
    conn = connector(max_retries="1")
    opts = {"sitemap_url": SITEMAP, "max_failed_page_ratio": "1"}
    rows, _ = read_all(conn, "pages", opts)
    assert [r["url"] for r in rows] == [f"{SITE}/flaky"]
    assert rows[0]["skipped_reason"] == "http_500"
    assert rows[0]["http_status"] == 500

    rsps.reset()
    rsps.add(responses.GET, ROBOTS, status=404)
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/flaky", "2024-01-01")))
    rsps.add(responses.GET, f"{SITE}/flaky", body=html_page(title="recovered"),
             content_type="text/html")
    rows, _ = read_all(conn, "pages", opts)
    assert len(fetched(rsps, f"{SITE}/flaky")) == 1
    assert rows[0]["title"] == "recovered" and rows[0]["skipped_reason"] is None


def test_network_error_on_a_page_is_recorded_as_fetch_error(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/net")))
    rsps.add(responses.GET, f"{SITE}/net", body=requests.ConnectionError("reset by peer"))
    rows, _ = read_all(connector(max_retries="1"), "pages",
                       {"sitemap_url": SITEMAP, "max_failed_page_ratio": "1"})
    assert [r["url"] for r in rows] == [f"{SITE}/net"]
    assert rows[0]["skipped_reason"] == "fetch_error"
    assert rows[0]["http_status"] is None


def test_non_html_page_is_recorded_without_body(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/doc.pdf")))
    rsps.add(responses.GET, f"{SITE}/doc.pdf", body=b"%PDF-1.4", content_type="application/pdf")
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert len(rows) == 1
    assert rows[0]["skipped_reason"] == "non_html"
    assert rows[0]["text"] is None and rows[0]["content_sha256"] is None


def test_oversized_page_is_recorded_as_too_large(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/big")))
    rsps.add(responses.GET, f"{SITE}/big", body=b"x" * 5000, content_type="text/html")
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP, "max_page_bytes": "1000"})
    assert rows[0]["skipped_reason"] == "too_large"
    assert rows[0]["text"] is None


def test_redirect_off_host_is_recorded_and_not_fetched(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/moved")))
    rsps.add(responses.GET, f"{SITE}/moved", status=301,
             headers={"Location": "https://elsewhere.example.org/page"})
    rsps.add(responses.GET, "https://elsewhere.example.org/page", body=html_page(),
             content_type="text/html")
    rows, _ = read_all(connector(), "pages",
                       {"sitemap_url": SITEMAP, "max_failed_page_ratio": "1"})
    assert rows[0]["skipped_reason"] == "redirected_off_host"
    assert rows[0]["final_url"] == "https://elsewhere.example.org/page"
    assert rows[0]["text"] is None
    assert not fetched(rsps, "https://elsewhere.example.org/page")


def test_same_host_redirect_is_followed_and_checked_against_robots(rsps):
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nDisallow: /private/\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/a"), url_entry(f"{SITE}/b")))
    rsps.add(responses.GET, f"{SITE}/a", status=301, headers={"Location": f"{SITE}/final"})
    rsps.add(responses.GET, f"{SITE}/final", body=html_page(title="final"),
             content_type="text/html")
    rsps.add(responses.GET, f"{SITE}/b", status=301, headers={"Location": f"{SITE}/private/x"})
    rsps.add(responses.GET, f"{SITE}/private/x", body=html_page(), content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "max_failed_page_ratio": "1"}
    rows, _ = read_all(connector(), "pages", opts)
    by_url = {r["url"]: r for r in rows}
    assert by_url[f"{SITE}/a"]["final_url"] == f"{SITE}/final"
    assert by_url[f"{SITE}/a"]["title"] == "final"
    assert by_url[f"{SITE}/b"]["skipped_reason"] == "redirected_robots_disallowed"
    assert not fetched(rsps, f"{SITE}/private/x")


def test_gzip_size_cap_holds_across_concatenated_members():
    member = gzip.compress(b"x" * 600)
    with pytest.raises(FetchError, match="exceeds"):
        gunzip_capped(member + member, 1000)


def test_pages_on_non_public_addresses_are_blocked_without_a_request(rsps, monkeypatch):
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry("http://169.254.169.254/latest/meta-data/"),
        url_entry("https://internal.example.com/secret"),
    ))
    monkeypatch.setattr(
        _http, "resolve_host",
        lambda host: ["10.0.0.5"] if host == "internal.example.com" else [PUBLIC_IP],
    )
    opts = {"sitemap_url": SITEMAP, "same_host_only": "false", "max_failed_page_ratio": "1"}
    rows, _ = read_all(connector(), "pages", opts)
    by_url = {r["url"]: r for r in rows}
    assert by_url["http://169.254.169.254/latest/meta-data/"]["skipped_reason"] == "blocked_url"
    assert by_url["https://internal.example.com/secret"]["skipped_reason"] == "blocked_url"
    assert not any("169.254" in c.request.url or "internal" in c.request.url for c in rsps.calls)


def test_redirect_to_metadata_address_is_refused_before_it_is_requested(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/r")))
    rsps.add(responses.GET, f"{SITE}/r", status=302,
             headers={"Location": "http://169.254.169.254/latest/meta-data/"})
    opts = {"sitemap_url": SITEMAP, "same_host_only": "false", "max_failed_page_ratio": "1"}
    rows, _ = read_all(connector(), "pages", opts)
    assert rows[0]["skipped_reason"] == "blocked_url"
    assert not any("169.254" in c.request.url for c in rsps.calls)


def test_conditional_get_is_not_used(rsps):
    """A validator cache cannot survive between runs, so pages are fetched without If-None-Match."""
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/c")))
    rsps.add(responses.GET, f"{SITE}/c", body=html_page(), content_type="text/html",
             headers={"ETag": '"abc"'})
    read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    page_calls = fetched(rsps, f"{SITE}/c")
    assert len(page_calls) == 2
    assert all("If-None-Match" not in c.request.headers for c in page_calls)


def test_pages_paged_batches_fetch_each_page_once_per_run(rsps):
    entries = [url_entry(f"{SITE}/p{i}", f"2024-01-{i + 1:02d}") for i in range(7)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(7):
        rsps.add(responses.GET, f"{SITE}/p{i}", body=html_page(title=f"p{i}"),
                 content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "max_records_per_batch": "2"}
    rows = list(read_whole_table(connector(), "pages", opts))
    assert sorted(r["url"] for r in rows) == sorted(f"{SITE}/p{i}" for i in range(7))
    assert all(len(fetched(rsps, f"{SITE}/p{i}")) == 1 for i in range(7))
    assert len(fetched(rsps, SITEMAP)) == 1


def test_mass_transient_page_failures_abort_the_snapshot(rsps):
    """Throttling of most pages must fail the run, not overwrite the table with failures."""
    entries = [url_entry(f"{SITE}/t{i}") for i in range(30)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(30):
        rsps.add(responses.GET, f"{SITE}/t{i}", status=429)
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(max_retries="0"), "pages", {"sitemap_url": SITEMAP})


def test_pickled_connector_mid_read_fails_instead_of_rebuilding_the_list(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/a"), url_entry(f"{SITE}/b")))
    rsps.add(responses.GET, f"{SITE}/a", body=html_page(), content_type="text/html")
    rsps.add(responses.GET, f"{SITE}/b", body=html_page(), content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "max_records_per_batch": "1"}
    conn = connector()
    _, offset = conn.read_table("pages", None, opts)
    clone = pickle.loads(pickle.dumps(conn))
    with pytest.raises(RuntimeError, match="lost mid-run"):
        clone.read_table("pages", offset, opts)


def test_permanent_page_failures_do_not_trigger_the_abort(rsps):
    """404s and non-HTML pages are expected content, not transient failures."""
    entries = [url_entry(f"{SITE}/n{i}") for i in range(30)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(15):
        rsps.add(responses.GET, f"{SITE}/n{i}", status=404)
    for i in range(15, 30):
        rsps.add(responses.GET, f"{SITE}/n{i}", body=b"%PDF", content_type="application/pdf")
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert len(rows) == 30


def test_transient_failure_ratio_boundary(rsps):
    entries = [url_entry(f"{SITE}/b{i}") for i in range(20)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(5):
        rsps.add(responses.GET, f"{SITE}/b{i}", status=500)
    for i in range(5, 20):
        rsps.add(responses.GET, f"{SITE}/b{i}", body=html_page(), content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "max_failed_page_ratio": "0.25"}
    rows, _ = read_all(connector(max_retries="0"), "pages", opts)
    assert len(rows) == 20

    rsps.reset()
    rsps.add(responses.GET, ROBOTS, status=404)
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(6):
        rsps.add(responses.GET, f"{SITE}/b{i}", body=requests.ConnectionError("reset"))
    for i in range(6, 20):
        rsps.add(responses.GET, f"{SITE}/b{i}", body=html_page(), content_type="text/html")
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(max_retries="0"), "pages", opts)


def test_offset_round_trips_through_json_and_pickle(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/x"), url_entry(f"{SITE}/y")))
    for page in ("x", "y"):
        rsps.add(responses.GET, f"{SITE}/{page}", body=html_page(), content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "max_records_per_batch": "1"}
    _, offset = connector().read_table("pages", None, opts)
    assert json.loads(json.dumps(offset)) == offset
    assert pickle.loads(pickle.dumps(offset)) == offset


def test_pickled_connector_drops_http_and_run_state_and_rebuilds(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/x")))
    rsps.add(responses.GET, f"{SITE}/x", body=html_page(), content_type="text/html")
    conn = connector()
    read_all(conn, "pages", {"sitemap_url": SITEMAP})
    assert conn._http is not None and conn._catalogs
    clone = pickle.loads(pickle.dumps(conn))
    assert clone._http is None
    assert clone._catalogs == {}
    rows, _ = read_all(clone, "pages", {"sitemap_url": SITEMAP})
    assert len(rows) == 1
    assert len(fetched(rsps, SITEMAP)) == 2


# ------------------------------------------------------- retries & auth


def test_429_honors_retry_after_then_succeeds(rsps, _no_sleep):
    rsps.add(responses.GET, SITEMAP, status=429, headers={"Retry-After": "7"})
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/r")))
    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
    assert [r["url"] for r in rows] == [f"{SITE}/r"]
    assert 7.0 in _no_sleep


def test_network_error_is_retried_then_succeeds(rsps):
    rsps.add(responses.GET, SITEMAP, body=requests.ConnectionError("boom"))
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/n")))
    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
    assert [r["url"] for r in rows] == [f"{SITE}/n"]
    assert len(fetched(rsps, SITEMAP)) == 2


def test_nan_retry_after_does_not_crash_the_backoff(rsps, _no_sleep):
    rsps.add(responses.GET, SITEMAP, status=503, headers={"Retry-After": "nan"})
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/n")))
    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
    assert [r["url"] for r in rows] == [f"{SITE}/n"]
    assert all(0 <= s < 1e6 for s in _no_sleep)


def test_persistent_server_error_on_root_sitemap_raises(rsps):
    rsps.add(responses.GET, SITEMAP, status=500)
    with pytest.raises(Exception, match="HTTP 500"):
        read_all(connector(max_retries="1"), "urls", {"sitemap_url": SITEMAP})


def test_gzip_helper_refuses_bombs_and_truncation_and_reads_members():
    with pytest.raises(FetchError, match="exceeds"):
        gunzip_capped(gzip.compress(b"x" * 10_000), 1000)
    with pytest.raises(FetchError, match="truncated|corrupt"):
        gunzip_capped(gzip.compress(b"hello world")[:-6], 1000)
    assert gunzip_capped(gzip.compress(b"aaa") + gzip.compress(b"bbb"), 1000) == b"aaabbb"


def test_bearer_token_is_not_sent_to_other_hosts(rsps):
    cdn_child = "https://cdn.example.com/child.xml"
    rsps.add(responses.GET, SITEMAP, body=index(cdn_child), content_type="application/xml")
    rsps.add(responses.GET, cdn_child, body=urlset(url_entry("https://cdn.example.com/a")))
    conn = connector(auth_type="bearer", token="secret-token", base_url=SITE)
    rows, _ = read_all(conn, "urls", {"sitemap_url": SITEMAP, "same_host_only": "false"})
    assert [r["url"] for r in rows] == ["https://cdn.example.com/a"]
    assert fetched(rsps, SITEMAP)[0].request.headers["Authorization"] == "Bearer secret-token"
    assert "Authorization" not in fetched(rsps, cdn_child)[0].request.headers


def test_secrets_are_not_forwarded_on_a_redirect_to_another_host(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/r")))
    rsps.add(responses.GET, f"{SITE}/r", status=302,
             headers={"Location": "https://cdn.example.com/page"})
    rsps.add(responses.GET, "https://cdn.example.com/robots.txt", status=404)
    rsps.add(responses.GET, "https://cdn.example.com/page", body=html_page(),
             content_type="text/html")
    conn = connector(extra_headers='{"X-Api-Key": "k1"}', base_url=SITE)
    read_all(conn, "pages", {"sitemap_url": SITEMAP, "same_host_only": "false"})
    assert fetched(rsps, f"{SITE}/r")[0].request.headers["X-Api-Key"] == "k1"
    assert "X-Api-Key" not in fetched(rsps, "https://cdn.example.com/page")[0].request.headers


def test_secrets_are_not_sent_over_plain_http_to_the_base_host(rsps):
    """Same host over http is a different origin: the token must not go out in cleartext."""
    rsps.add(responses.GET, "http://www.example.com/robots.txt", status=404)
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry("http://www.example.com/plain")))
    rsps.add(responses.GET, "http://www.example.com/plain", body=html_page(),
             content_type="text/html")
    conn = connector(auth_type="bearer", token="secret-token", base_url=SITE)
    read_all(conn, "pages", {"sitemap_url": SITEMAP})
    assert fetched(rsps, SITEMAP)[0].request.headers["Authorization"] == "Bearer secret-token"
    assert "Authorization" not in fetched(rsps, "http://www.example.com/plain")[0].request.headers


def test_mixed_case_host_still_gets_the_secrets(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry("https://WWW.Example.com/p")))
    rsps.add(responses.GET, "https://WWW.Example.com/p", body=html_page(), content_type="text/html")
    conn = connector(auth_type="bearer", token="secret-token", base_url=SITE)
    read_all(conn, "pages", {"sitemap_url": SITEMAP})
    page_call = [c for c in rsps.calls if c.request.url.lower() == "https://www.example.com/p"][0]
    assert page_call.request.headers["Authorization"] == "Bearer secret-token"


def test_robots_outage_fails_even_when_robots_is_not_enforced(rsps):
    """robots.txt also names the shards, so an unreadable one must not fall back to /sitemap.xml."""
    rsps.replace(responses.GET, ROBOTS, status=503)
    rsps.add(responses.GET, f"{SITE}/sitemap.xml", body=urlset(url_entry(f"{SITE}/fb")))
    with pytest.raises(FetchError, match="cannot crawl safely"):
        read_all(connector(respect_robots_txt="false"), "urls", {"site_url": SITE})


def test_table_host_must_be_the_base_url_host_when_secrets_are_set():
    conn = connector(auth_type="bearer", token="t", base_url=SITE)
    with pytest.raises(ValueError, match="base_url"):
        conn.read_table("urls", None, {"sitemap_url": "https://other.example.org/sitemap.xml"})


def test_basic_auth_and_extra_headers_are_sent(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/h")))
    conn = connector(
        auth_type="basic", username="u", password="p", base_url=SITE,
        extra_headers='{"Accept-Language": "en"}', user_agent="my-agent/1.0",
    )
    read_all(conn, "urls", {"sitemap_url": SITEMAP})
    call = fetched(rsps, SITEMAP)[0]
    assert call.request.headers["Authorization"].startswith("Basic ")
    assert call.request.headers["Accept-Language"] == "en"
    assert call.request.headers["User-Agent"] == "my-agent/1.0"


def test_secret_settings_do_not_appear_in_the_repr():
    conn = connector(auth_type="bearer", token="secret-token-value", base_url=SITE)
    assert "secret-token-value" not in repr(conn._settings)


# ------------------------------------------------------------- rows vs schemas


def test_rows_convert_to_declared_schemas(rsps):
    """Every emitted field must convert through the framework's parse_value against its schema."""
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry(
            f"{SITE}/rich", "2024-04-04T04:04:04Z",
            "<changefreq>weekly</changefreq><priority>0.5</priority>"
            "<image:image xmlns:image='http://www.google.com/schemas/sitemap-image/1.1'>"
            "<image:loc>https://img.example.com/r.jpg</image:loc></image:image>"
            "<news:news xmlns:news='http://www.google.com/schemas/sitemap-news/0.9'>"
            "<news:publication><news:name>Daily</news:name><news:language>en</news:language>"
            "</news:publication><news:publication_date>2024-04-03</news:publication_date>"
            "<news:title>Headline</news:title></news:news>"
            "<video:video xmlns:video='http://www.google.com/schemas/sitemap-video/1.1'>"
            "<video:title>Clip</video:title><video:duration>120</video:duration>"
            "<video:publication_date>2024-04-02T10:00:00Z</video:publication_date></video:video>",
        ),
    ))
    rsps.add(responses.GET, f"{SITE}/rich", body=html_page(), content_type="text/html")

    conn = connector()
    urls_rows, _ = read_all(conn, "urls", {"sitemap_url": SITEMAP})
    pages_rows, _ = read_all(conn, "pages", {"sitemap_url": SITEMAP})
    for schema, rows in ((URLS_SCHEMA, urls_rows), (PAGES_SCHEMA, pages_rows)):
        assert rows
        for row in rows:
            assert set(row) == {f.name for f in schema.fields}
            for field in schema.fields:
                parse_value(row[field.name], field.dataType)
    news = urls_rows[0]["news"]
    assert news["publication_date"] == "2024-04-03T00:00:00.000000Z"
    assert urls_rows[0]["videos"][0]["duration"] == 120


# ------------------------------------------------------- data integrity
#
# Each test pins one way a run could write a snapshot that deletes or blanks stored rows
# because of a transient or ambiguous condition. The snapshot apply cannot tell a removed
# row from a failed one, so these runs must fail instead.


@pytest.mark.parametrize("status", [500, 503, 429, 403, 401, 407, 408, 425, 520])
def test_a_single_failed_page_fails_a_small_run_by_default(rsps, status):
    rsps.add(responses.GET, SITEMAP, body=urlset(*[url_entry(f"{SITE}/s{i}") for i in range(3)]))
    rsps.add(responses.GET, f"{SITE}/s0", body=html_page(), content_type="text/html")
    rsps.add(responses.GET, f"{SITE}/s1", status=status)
    rsps.add(responses.GET, f"{SITE}/s2", body=html_page(), content_type="text/html")
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(max_retries="0"), "pages", {"sitemap_url": SITEMAP})


def test_nineteen_pages_all_unavailable_fail_the_run(rsps):
    """The old guard needed 20 pages; a 19-page site wrote 19 null rows and stayed green."""
    entries = [url_entry(f"{SITE}/p{i}") for i in range(19)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(19):
        rsps.add(responses.GET, f"{SITE}/p{i}", status=503)
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(max_retries="0"), "pages", {"sitemap_url": SITEMAP})


def test_failed_pages_within_the_ratio_are_recorded_with_their_error(rsps):
    entries = [url_entry(f"{SITE}/r{i:02d}") for i in range(40)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(40):
        if i < 4:
            rsps.add(responses.GET, f"{SITE}/r{i:02d}", status=500)
        else:
            rsps.add(responses.GET, f"{SITE}/r{i:02d}", body=html_page(), content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "max_failed_page_ratio": "0.1"}
    rows, _ = read_all(connector(max_retries="0"), "pages", opts)
    assert len(rows) == 40
    failed = [r for r in rows if r["skipped_reason"]]
    assert len(failed) == 4 and all(r["text"] is None for r in failed)


def test_failure_ratio_is_judged_against_the_whole_run(rsps):
    """Five failures in the first batch of forty pages are 12.5%, over a 10% limit."""
    entries = [url_entry(f"{SITE}/w{i:02d}") for i in range(40)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(40):
        if i < 5:
            rsps.add(responses.GET, f"{SITE}/w{i:02d}", status=500)
        else:
            rsps.add(responses.GET, f"{SITE}/w{i:02d}", body=html_page(), content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "max_failed_page_ratio": "0.1", "max_records_per_batch": "10"}
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(max_retries="0"), "pages", opts)


@pytest.mark.parametrize("status", [401, 403])
def test_access_denied_pages_fail_the_run_by_default(rsps, status):
    """An expired token or a WAF block would otherwise replace every page with a null row."""
    entries = [url_entry(f"{SITE}/q{i}") for i in range(30)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(30):
        if i < 10:
            rsps.add(responses.GET, f"{SITE}/q{i}", status=status)
        else:
            rsps.add(responses.GET, f"{SITE}/q{i}", body=html_page(), content_type="text/html")
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP})


def test_page_redirected_off_host_fails_the_run_by_default(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/moved")))
    rsps.add(responses.GET, f"{SITE}/moved", status=301,
             headers={"Location": "https://elsewhere.example.org/page"})
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP})


def test_page_on_a_non_public_address_fails_the_run_by_default(rsps, monkeypatch):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry("https://internal.example.com/x")))
    monkeypatch.setattr(
        _http, "resolve_host",
        lambda host: ["10.0.0.5"] if host == "internal.example.com" else [PUBLIC_IP],
    )
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(), "pages",
                 {"sitemap_url": SITEMAP, "same_host_only": "false"})


@pytest.mark.parametrize("status", [404, 410])
def test_gone_child_sitemap_fails_the_run_by_default(rsps, status):
    """A 404 on a listed shard would otherwise delete that shard's URLs from both tables."""
    rsps.add(responses.GET, SITEMAP, body=index(f"{SITE}/gone.xml", f"{SITE}/ok.xml"))
    rsps.add(responses.GET, f"{SITE}/gone.xml", status=status)
    rsps.add(responses.GET, f"{SITE}/ok.xml", body=urlset(url_entry(f"{SITE}/ok")))
    with pytest.raises(FetchError, match="skip_missing_child_sitemaps"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP})


def test_empty_urlset_fails_the_run_instead_of_deleting_every_row(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset())
    with pytest.raises(FetchError, match="empty snapshot"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP})


def test_empty_urlset_is_written_only_when_the_table_allows_it(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset())
    rows, _ = read_all(connector(), "urls",
                       {"sitemap_url": SITEMAP, "allow_empty_snapshot": "true"})
    assert not rows


def test_include_filter_matching_nothing_fails_the_run(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/a")))
    with pytest.raises(FetchError, match="empty snapshot"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP, "include_patterns": "/nomatch/"})


def test_robots_that_disallows_every_page_fails_the_pages_run(rsps):
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nDisallow: /\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(*[url_entry(f"{SITE}/d{i}") for i in range(25)]))
    with pytest.raises(FetchError, match="robots.txt disallows"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP})


def test_robots_that_disallows_every_page_is_written_only_when_allowed(rsps):
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nDisallow: /\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(*[url_entry(f"{SITE}/d{i}") for i in range(25)]))
    rows, _ = read_all(connector(), "pages",
                       {"sitemap_url": SITEMAP, "allow_empty_snapshot": "true"})
    assert not rows


def test_robots_403_fails_instead_of_reading_only_the_fallback_sitemap(rsps):
    """The robots-listed shard must not be dropped (and deleted) because robots.txt was denied."""
    rsps.replace(responses.GET, ROBOTS, status=403)
    rsps.add(responses.GET, f"{SITE}/sitemap.xml", body=urlset(url_entry(f"{SITE}/x/1")))
    with pytest.raises(FetchError, match="cannot crawl safely"):
        read_all(connector(max_retries="0"), "urls", {"site_url": SITE})


def test_robots_allow_under_disallow_keeps_the_allowed_pages(rsps):
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nDisallow: /\nAllow: /blog/\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/blog/a"),
                                                 url_entry(f"{SITE}/shop/b")))
    rsps.add(responses.GET, f"{SITE}/blog/a", body=html_page(title="blog"),
             content_type="text/html")
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert [r["url"] for r in rows] == [f"{SITE}/blog/a"]


def test_robots_wildcards_and_end_anchor_are_enforced(rsps):
    rsps.replace(responses.GET, ROBOTS,
                 body="User-agent: *\nDisallow: /*.pdf$\nDisallow: /tmp/*/private\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry(f"{SITE}/doc.pdf"),
        url_entry(f"{SITE}/doc.pdf.html"),
        url_entry(f"{SITE}/tmp/x/private"),
        url_entry(f"{SITE}/tmp/x/public"),
    ))
    rsps.add(responses.GET, f"{SITE}/doc.pdf.html", body=html_page(), content_type="text/html")
    rsps.add(responses.GET, f"{SITE}/tmp/x/public", body=html_page(), content_type="text/html")
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert sorted(r["url"] for r in rows) == [f"{SITE}/doc.pdf.html", f"{SITE}/tmp/x/public"]
    assert not fetched(rsps, f"{SITE}/doc.pdf") and not fetched(rsps, f"{SITE}/tmp/x/private")


def test_robots_parser_longest_match_and_allow_wins_ties():
    from databricks.labs.community_connector.sources.sitemap._robots import RobotsRules

    rules = RobotsRules.parse(
        "User-agent: *\nDisallow: /a\nAllow: /a/b\nAllow: /t\nDisallow: /t\n"
    )
    assert rules.can_fetch("lakeflow-sitemap-connector", "https://x.example/a/b/c")
    assert not rules.can_fetch("lakeflow-sitemap-connector", "https://x.example/a/c")
    assert rules.can_fetch("lakeflow-sitemap-connector", "https://x.example/t")
    assert rules.can_fetch("lakeflow-sitemap-connector", "https://x.example/other")


def test_bom_before_robots_user_agent_does_not_drop_the_group(rsps):
    rsps.replace(responses.GET, ROBOTS, body=b"\xef\xbb\xbfUser-agent: *\nDisallow: /private/\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/public"),
                                                 url_entry(f"{SITE}/private/secret")))
    rsps.add(responses.GET, f"{SITE}/public", body=html_page(), content_type="text/html")
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert [r["url"] for r in rows] == [f"{SITE}/public"]


def test_max_urls_keeps_the_lowest_urls_whatever_the_sitemap_order(rsps):
    urls = [f"{SITE}/m/{c}" for c in "abcde"]

    def run(entries):
        rsps.reset()
        rsps.add(responses.GET, ROBOTS, status=404)
        rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
        rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP, "max_urls": "3"})
        return sorted(r["url"] for r in rows)

    expected = [f"{SITE}/m/a", f"{SITE}/m/b", f"{SITE}/m/c"]
    assert run([url_entry(u) for u in urls]) == expected
    assert run([url_entry(u) for u in reversed(urls)]) == expected
    assert run([url_entry(f"{SITE}/m/new")] + [url_entry(u) for u in urls]) == expected


def test_url_listed_in_two_sitemaps_takes_the_same_row_in_either_order(rsps):
    def run(children):
        rsps.reset()
        rsps.add(responses.GET, ROBOTS, status=404)
        rsps.add(responses.GET, SITEMAP, body=index(*children))
        rsps.add(responses.GET, f"{SITE}/a.xml",
                 body=urlset(url_entry(f"{SITE}/dup", "2024-01-01")))
        rsps.add(responses.GET, f"{SITE}/b.xml",
                 body=urlset(url_entry(f"{SITE}/dup", "2024-06-01")))
        rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
        assert len(rows) == 1
        return rows[0]["source_sitemap"], rows[0]["lastmod"]

    a, b = f"{SITE}/a.xml", f"{SITE}/b.xml"
    assert run([a, b]) == run([b, a])


def test_urls_differing_only_in_host_case_are_one_row(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/x"),
                                                 url_entry("https://WWW.Example.com/x")))
    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
    assert len(rows) == 1


def test_gzip_page_without_content_encoding_is_decoded(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/z")))
    rsps.add(responses.GET, f"{SITE}/z", body=gzip.compress(html_page(title="zipped")),
             content_type="text/html")
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert rows[0]["title"] == "zipped" and rows[0]["skipped_reason"] is None


def test_robots_sitemap_lines_on_another_host_name_the_remedy(rsps):
    rsps.replace(responses.GET, ROBOTS, body="Sitemap: https://other.example.org/s.xml\n")
    with pytest.raises(FetchError, match="same_host_only"):
        read_all(connector(), "urls", {"site_url": SITE})


def test_bom_in_a_html_page_overrides_a_wrong_header_charset():
    body = b"\xef\xbb\xbf<html>caf\xc3\xa9</html>"
    assert decode_html(body, "text/html; charset=iso-8859-1") == "<html>café</html>"


def test_crawl_delay_warning_is_logged_once_per_origin(rsps, _no_sleep, caplog):
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nCrawl-delay: 120\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/c1"), url_entry(f"{SITE}/c2"),
                                                 url_entry(f"{SITE}/c3")))
    for i in (1, 2, 3):
        rsps.add(responses.GET, f"{SITE}/c{i}", body=html_page(), content_type="text/html")
    with caplog.at_level("WARNING"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert sum("Crawl-delay" in r.getMessage() for r in caplog.records) == 1


def test_new_table_options_are_validated():
    conn = connector()
    for name, value in (("max_failed_page_ratio", "2"), ("max_failed_page_ratio", "nan")):
        with pytest.raises(ValueError, match="max_failed_page_ratio"):
            conn.read_table("pages", None, {"sitemap_url": SITEMAP, name: value})
    with pytest.raises(ValueError, match="allow_empty_snapshot"):
        conn.read_table("urls", None, {"sitemap_url": SITEMAP, "allow_empty_snapshot": "maybe"})


def test_redirects_into_a_disallowed_path_fail_the_run_by_default(rsps):
    """A site-wide login redirect must not delete every pages row without a failure."""
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nDisallow: /login\n")
    entries = [url_entry(f"{SITE}/r{i}") for i in range(5)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(5):
        rsps.add(responses.GET, f"{SITE}/r{i}", status=302, headers={"Location": f"{SITE}/login"})
    rsps.add(responses.GET, f"{SITE}/login", body=html_page(title="login"),
             content_type="text/html")
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert not fetched(rsps, f"{SITE}/login")


@pytest.mark.parametrize("status", [404, 400, 451, 304])
def test_all_pages_answering_permanent_errors_fail_the_run_by_default(rsps, status):
    """A misrouted deploy answering every page with a non-2xx status must not blank the content."""
    entries = [url_entry(f"{SITE}/g{i}") for i in range(30)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(30):
        rsps.add(responses.GET, f"{SITE}/g{i}", status=status)
    with pytest.raises(FetchError, match="permanent HTTP error"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP})


def test_all_pages_404_are_written_only_when_the_ratio_allows_it(rsps):
    entries = [url_entry(f"{SITE}/h{i}") for i in range(30)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(30):
        rsps.add(responses.GET, f"{SITE}/h{i}", status=404)
    rows, _ = read_all(connector(), "pages",
                       {"sitemap_url": SITEMAP, "max_unfetched_page_ratio": "1"})
    assert len(rows) == 30
    assert all(r["skipped_reason"] == "http_404" and r["text"] is None for r in rows)


def test_unfetched_ratio_is_inclusive_at_its_limit(rsps):
    entries = [url_entry(f"{SITE}/k{i}") for i in range(4)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    rsps.add(responses.GET, f"{SITE}/k0", status=404)
    rsps.add(responses.GET, f"{SITE}/k1", status=410)
    rsps.add(responses.GET, f"{SITE}/k2", body=html_page(), content_type="text/html")
    rsps.add(responses.GET, f"{SITE}/k3", body=html_page(), content_type="text/html")
    rows, _ = read_all(connector(), "pages", {"sitemap_url": SITEMAP})
    assert len(rows) == 4

    rsps.replace(responses.GET, f"{SITE}/k2", status=404)
    with pytest.raises(FetchError, match="permanent HTTP error"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP})


def test_failure_ratio_counts_failures_across_batches_not_per_batch(rsps):
    """Two failures in each of four batches are 8 of 40, over a 10% limit of 4."""
    entries = [url_entry(f"{SITE}/y{i:02d}") for i in range(40)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(40):
        if i % 10 < 2:
            rsps.add(responses.GET, f"{SITE}/y{i:02d}", status=500)
        else:
            rsps.add(responses.GET, f"{SITE}/y{i:02d}", body=html_page(), content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "max_failed_page_ratio": "0.1", "max_records_per_batch": "10"}
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(max_retries="0"), "pages", opts)


def test_failures_within_the_whole_run_ratio_pass_even_when_clustered(rsps):
    """Four failures in the first batch of forty are exactly the 10% limit, so they pass."""
    entries = [url_entry(f"{SITE}/z{i:02d}") for i in range(40)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(40):
        if i < 4:
            rsps.add(responses.GET, f"{SITE}/z{i:02d}", status=500)
        else:
            rsps.add(responses.GET, f"{SITE}/z{i:02d}", body=html_page(), content_type="text/html")
    opts = {"sitemap_url": SITEMAP, "max_failed_page_ratio": "0.1", "max_records_per_batch": "10"}
    rows, _ = read_all(connector(max_retries="0"), "pages", opts)
    assert len(rows) == 40


def test_no_readable_sitemap_still_fails_when_empty_is_allowed(rsps):
    rsps.add(responses.GET, SITEMAP, status=404)
    with pytest.raises(FetchError, match="no readable sitemap"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP, "allow_empty_snapshot": "true"})


def test_unavailable_pages_still_fail_when_empty_is_allowed(rsps):
    entries = [url_entry(f"{SITE}/u{i}") for i in range(3)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(3):
        rsps.add(responses.GET, f"{SITE}/u{i}", status=503)
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(max_retries="0"), "pages",
                 {"sitemap_url": SITEMAP, "allow_empty_snapshot": "true"})


def test_disallowed_pages_count_out_of_the_failure_denominator(rsps):
    """Eight of ten listed pages are disallowed. The two that remain both fail: 2 of 2 > 50%."""
    rsps.replace(responses.GET, ROBOTS, body="User-agent: *\nDisallow: /d/\n")
    entries = [url_entry(f"{SITE}/d/{i}") for i in range(8)]
    entries += [url_entry(f"{SITE}/x/1"), url_entry(f"{SITE}/x/2")]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    rsps.add(responses.GET, f"{SITE}/x/1", status=500)
    rsps.add(responses.GET, f"{SITE}/x/2", status=500)
    opts = {"sitemap_url": SITEMAP, "max_failed_page_ratio": "0.5"}
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(max_retries="0"), "pages", opts)


def test_corrupt_gzip_page_counts_as_a_failure(rsps):
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/bad-gz")))
    rsps.add(responses.GET, f"{SITE}/bad-gz", body=b"\x1f\x8b not really gzip",
             content_type="text/html")
    with pytest.raises(FetchError, match="transiently"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP})


def test_empty_robots_user_agent_does_not_replace_the_star_group(rsps):
    from databricks.labs.community_connector.sources.sitemap._robots import RobotsRules

    rules = RobotsRules.parse("User-agent:\nDisallow: /\n\nUser-agent: *\nDisallow: /private/\n")
    assert rules.can_fetch("lakeflow-sitemap-connector", "https://x.example/public")
    assert not rules.can_fetch("lakeflow-sitemap-connector", "https://x.example/private/a")


def test_relative_robots_sitemap_line_is_read_not_guessed(rsps):
    rsps.replace(responses.GET, ROBOTS, body="Sitemap: /s1.xml\n")
    rsps.add(responses.GET, f"{SITE}/s1.xml", body=urlset(url_entry(f"{SITE}/from-relative")))
    rows, _ = read_all(connector(), "urls", {"site_url": SITE})
    assert [r["url"] for r in rows] == [f"{SITE}/from-relative"]


def test_robots_sitemap_line_that_is_not_http_fails_the_run(rsps):
    rsps.replace(responses.GET, ROBOTS, body="Sitemap: ftp://www.example.com/s.xml\n")
    with pytest.raises(FetchError, match="not an http"):
        read_all(connector(), "urls", {"site_url": SITE})


def test_relative_child_in_a_sitemap_index_is_read_not_dropped(rsps):
    """A relative index <loc> that is skipped would delete its shard's URLs from both tables."""
    rsps.add(responses.GET, SITEMAP, body=index(f"{SITE}/a.xml", "/b.xml"))
    rsps.add(responses.GET, f"{SITE}/a.xml", body=urlset(url_entry(f"{SITE}/from-a")))
    rsps.add(responses.GET, f"{SITE}/b.xml", body=urlset(url_entry(f"{SITE}/from-b")))
    rows, _ = read_all(connector(), "urls", {"sitemap_url": SITEMAP})
    assert sorted(r["url"] for r in rows) == [f"{SITE}/from-a", f"{SITE}/from-b"]


def test_index_child_that_is_not_http_fails_the_run(rsps):
    rsps.add(responses.GET, SITEMAP, body=index(f"{SITE}/a.xml", "ftp://www.example.com/b.xml"))
    rsps.add(responses.GET, f"{SITE}/a.xml", body=urlset(url_entry(f"{SITE}/from-a")))
    with pytest.raises(FetchError, match="not an http"):
        read_all(connector(), "urls", {"sitemap_url": SITEMAP})


def test_unfetched_count_spans_batches(rsps):
    """Thirty pages that all 404, in batches of ten, must fail: the whole run is 100% unfetched."""
    entries = [url_entry(f"{SITE}/n{i:02d}") for i in range(30)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(30):
        rsps.add(responses.GET, f"{SITE}/n{i:02d}", status=404)
    with pytest.raises(FetchError, match="permanent HTTP error"):
        read_all(connector(), "pages", {"sitemap_url": SITEMAP, "max_records_per_batch": "10"})


def test_unfetched_ratio_is_judged_over_the_whole_run(rsps):
    """Ten 404s, all in the first batch of forty, are 25%: under the 50% limit, so they pass."""
    entries = [url_entry(f"{SITE}/m{i:02d}") for i in range(40)]
    rsps.add(responses.GET, SITEMAP, body=urlset(*entries))
    for i in range(40):
        if i < 10:
            rsps.add(responses.GET, f"{SITE}/m{i:02d}", status=404)
        else:
            rsps.add(responses.GET, f"{SITE}/m{i:02d}", body=html_page(), content_type="text/html")
    rows, _ = read_all(connector(), "pages",
                       {"sitemap_url": SITEMAP, "max_records_per_batch": "10"})
    assert len(rows) == 40


def test_options_reject_values_that_would_disable_a_guard(rsps):
    conn = connector()
    for name, value in (("max_unfetched_page_ratio", "2"), ("max_unfetched_page_ratio", "nan")):
        with pytest.raises(ValueError, match=name):
            conn.read_table("pages", None, {"sitemap_url": SITEMAP, name: value})
    with pytest.raises(ValueError, match="skip_missing_child_sitemaps"):
        conn.read_table("urls", None,
                        {"sitemap_url": SITEMAP, "skip_missing_child_sitemaps": "maybe"})


def test_merged_single_file_source_pickles():
    """Spark ships the merged single-file build by value, so everything it reaches must pickle."""
    from pyspark import cloudpickle  # pylint: disable=import-outside-toplevel

    merged = importlib.import_module(
        "databricks.labs.community_connector.sources.sitemap._generated_sitemap_python_source"
    )
    registered = []
    merged.register_lakeflow_source(
        SimpleNamespace(dataSource=SimpleNamespace(register=registered.append))
    )
    source_cls = registered[0]
    restored = pickle.loads(cloudpickle.dumps(source_cls))
    assert restored is not None
