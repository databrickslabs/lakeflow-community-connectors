"""robots.txt rules, and the scenario fixtures served the way raw.githubusercontent.com serves them.

Kept apart from the main test module so each stays under the module-size lint limit. Helpers
and the autouse fixtures used by the main module are repeated here.
"""

import importlib
import pathlib
import pickle
import time
from types import SimpleNamespace

import pytest
import responses

from databricks.labs.community_connector.sources.sitemap import _http, _robots
from databricks.labs.community_connector.sources.sitemap._http import FetchError
from databricks.labs.community_connector.sources.sitemap._robots import RobotsRules
from tests.unit.sources.sitemap.test_sitemap_lakeflow_connect import (
    NO_DELAY,
    PUBLIC_IP,
    ROBOTS,
    SITE,
    SITEMAP,
    connector,
    fetched,
    html_page,
    read_all,
    url_entry,
    urlset,
)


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


def test_robots_outage_fails_even_when_robots_is_not_enforced(rsps):
    """robots.txt also names the shards, so an unreadable one must not fall back to /sitemap.xml."""
    rsps.replace(responses.GET, ROBOTS, status=503)
    rsps.add(responses.GET, f"{SITE}/sitemap.xml", body=urlset(url_entry(f"{SITE}/fb")))
    with pytest.raises(FetchError, match="cannot crawl safely"):
        read_all(connector(respect_robots_txt="false"), "urls", {"site_url": SITE})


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


def test_robots_sitemap_lines_on_another_host_name_the_remedy(rsps):
    rsps.replace(responses.GET, ROBOTS, body="Sitemap: https://other.example.org/s.xml\n")
    with pytest.raises(FetchError, match="same_host_only"):
        read_all(connector(), "urls", {"site_url": SITE})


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


def test_gone_sitemap_listed_by_robots_fails_the_run(rsps):
    """robots.txt Sitemap lines are the shard list too; a 404 on one must not drop its URLs."""
    rsps.replace(responses.GET, ROBOTS,
                 body=f"Sitemap: {SITE}/s1.xml\nSitemap: {SITE}/s2.xml\n".encode())
    rsps.add(responses.GET, f"{SITE}/s1.xml", body=urlset(url_entry(f"{SITE}/one")))
    rsps.add(responses.GET, f"{SITE}/s2.xml", status=404)
    with pytest.raises(FetchError, match="skip_missing_child_sitemaps"):
        read_all(connector(), "urls", {"site_url": SITE})
    rows, _ = read_all(connector(), "urls",
                       {"site_url": SITE, "skip_missing_child_sitemaps": "true"})
    assert [r["url"] for r in rows] == [f"{SITE}/one"]


def test_html_served_as_robots_txt_fails_instead_of_narrowing_the_listing(rsps):
    """A 200 challenge or login page has no Sitemap lines; trusting it would delete shards."""
    rsps.replace(responses.GET, ROBOTS, body=b"<!doctype html><html><body>Checking your browser",
                 content_type="text/html")
    with pytest.raises(FetchError, match="looks like an HTML page"):
        read_all(connector(), "urls", {"site_url": SITE})


def test_robots_named_group_overrides_the_star_group_in_both_directions():
    rules = RobotsRules.parse(
        "User-agent: *\nDisallow: /a\n\nUser-agent: Lakeflow-SITEMAP-connector\nAllow: /a\n"
        "\nUser-agent: other-bot\nAllow: /\nUser-agent: *\nDisallow: /b\n"
    )
    assert rules.can_fetch("lakeflow-sitemap-connector", f"{SITE}/a") is True
    assert rules.can_fetch("lakeflow-sitemap-connector", f"{SITE}/b") is True
    assert rules.can_fetch("another-crawler", f"{SITE}/a") is False
    assert rules.can_fetch("another-crawler", f"{SITE}/b") is False


def test_robots_two_groups_for_the_same_agent_are_both_applied():
    rules = RobotsRules.parse(
        "User-agent: lakeflow-sitemap-connector\nDisallow: /a\n\n"
        "User-agent: lakeflow-sitemap-connector\nDisallow: /b\n"
    )
    assert rules.can_fetch("lakeflow-sitemap-connector", f"{SITE}/a") is False
    assert rules.can_fetch("lakeflow-sitemap-connector", f"{SITE}/b") is False
    assert rules.can_fetch("lakeflow-sitemap-connector", f"{SITE}/c") is True


def test_robots_query_strings_are_matched_by_path_patterns():
    rules = RobotsRules.parse("User-agent: *\nDisallow: /*?\n")
    assert rules.can_fetch("lakeflow-sitemap-connector", f"{SITE}/a?x=1") is False
    assert rules.can_fetch("lakeflow-sitemap-connector", f"{SITE}/a") is True


def test_robots_credentials_are_never_sent_to_robots_txt(rsps):
    rsps.replace(responses.GET, ROBOTS, body=b"User-agent: *\nAllow: /\n")
    rsps.add(responses.GET, SITEMAP, body=urlset(url_entry(f"{SITE}/a")))
    conn = connector(auth_type="bearer", token="s3cret-token", base_url=SITE)
    read_all(conn, "urls", {"site_url": SITE})
    robots_calls = fetched(rsps, ROBOTS)
    assert robots_calls
    for call in robots_calls:
        assert "Authorization" not in call.request.headers
        assert "s3cret-token" not in str(call.request.headers)


def test_robots_patterns_compile_once_not_on_every_check(monkeypatch):
    """Each page is checked against robots.txt more than once; re-compiling per check costs 50x."""
    compiled = []
    real_compile = _robots._compile  # pylint: disable=protected-access
    monkeypatch.setattr(_robots, "_compile", lambda p: (compiled.append(p), real_compile(p))[1])
    rules = RobotsRules.parse("User-agent: *\nDisallow: /private\nAllow: /private/ok\n")
    after_parse = len(compiled)
    for _ in range(50):
        assert rules.can_fetch("lakeflow-sitemap-connector", f"{SITE}/private/a") is False
    assert len(compiled) == after_parse


# Scenario fixtures served the way raw.githubusercontent.com serves them: every file is
# text/plain, and a missing file is a 404. Its robots.txt is a 404 too.
FIXTURES = pathlib.Path(__file__).parent / "fixtures"
RAW_ORIGIN = "https://raw.githubusercontent.com"
RAW_FIXTURES = (f"{RAW_ORIGIN}/databrickslabs/lakeflow-community-connectors/"
                "feat/connector-sitemap/tests/unit/sources/sitemap/fixtures")


def serve_raw_fixtures(rsps, *names):
    rsps.add(responses.GET, f"{RAW_ORIGIN}/robots.txt", status=404, body=b"404: Not Found",
             content_type="text/plain; charset=utf-8")
    for name in names:
        rsps.add(responses.GET, f"{RAW_FIXTURES}/{name}", body=(FIXTURES / name).read_bytes(),
                 content_type="text/plain; charset=utf-8")


def test_good_sitemap_served_as_text_plain_is_read(rsps):
    serve_raw_fixtures(rsps, "good_sitemap.xml", "about.html", "pricing.html", "faq.html")
    sitemap = f"{RAW_FIXTURES}/good_sitemap.xml"
    urls_rows, _ = read_all(connector(), "urls", {"sitemap_url": sitemap})
    assert sorted(r["url"] for r in urls_rows) == sorted(
        f"{RAW_FIXTURES}/{name}" for name in ("about.html", "pricing.html", "faq.html"))
    # The server labels pages text/plain, so the connector records them without a body.
    pages_rows, _ = read_all(connector(), "pages", {"sitemap_url": sitemap})
    assert len(pages_rows) == 3
    assert {r["skipped_reason"] for r in pages_rows} == {"non_html"}


def test_empty_urlset_served_from_raw_fails_the_run(rsps):
    serve_raw_fixtures(rsps, "empty_urlset.xml")
    with pytest.raises(FetchError, match="list no URL"):
        read_all(connector(), "urls", {"sitemap_url": f"{RAW_FIXTURES}/empty_urlset.xml"})


def test_index_with_a_missing_child_served_from_raw_fails_the_run(rsps):
    serve_raw_fixtures(rsps, "index_with_missing_child.xml", "good_sitemap.xml")
    rsps.add(responses.GET, f"{RAW_FIXTURES}/missing_child_sitemap.xml", status=404,
             body=b"404: Not Found", content_type="text/plain; charset=utf-8")
    with pytest.raises(FetchError, match="skip_missing_child_sitemaps"):
        read_all(connector(), "urls",
                 {"sitemap_url": f"{RAW_FIXTURES}/index_with_missing_child.xml"})


def test_merged_single_file_source_pickles_after_a_read(rsps):
    """Spark ships the merged single-file build by value. Round-trip the class and an instance
    whose robots.txt and catalog caches were filled by a real read, then read through the copy."""
    from pyspark import cloudpickle  # pylint: disable=import-outside-toplevel

    merged = importlib.import_module(
        "databricks.labs.community_connector.sources.sitemap._generated_sitemap_python_source"
    )
    registered = []
    merged.register_lakeflow_source(
        SimpleNamespace(dataSource=SimpleNamespace(register=registered.append))
    )
    source_cls = registered[0]
    assert pickle.loads(cloudpickle.dumps(source_cls)) is not None

    rsps.replace(responses.GET, ROBOTS, body=f"User-agent: *\nDisallow: /*.pdf$\n"
                 f"Sitemap: {SITEMAP}\n".encode())
    rsps.add(responses.GET, SITEMAP, body=urlset(
        url_entry(f"{SITE}/a"), url_entry(f"{SITE}/doc.pdf")))
    rsps.add(responses.GET, f"{SITE}/a", body=html_page(title="Kept"), content_type="text/html")
    conn = source_cls(dict(NO_DELAY)).lakeflow_connect
    opts = {"site_url": SITE}
    rows, _ = read_all(conn, "pages", opts)
    assert [r["url"] for r in rows] == [f"{SITE}/a"]
    assert conn._client._robots and conn._catalogs  # pylint: disable=protected-access

    restored = pickle.loads(cloudpickle.dumps(conn))
    assert restored._catalogs == {} and restored._http is None  # pylint: disable=protected-access
    rows_again, _ = read_all(restored, "pages", opts)
    assert [r["url"] for r in rows_again] == [f"{SITE}/a"]
    assert rows_again[0]["title"] == "Kept"
