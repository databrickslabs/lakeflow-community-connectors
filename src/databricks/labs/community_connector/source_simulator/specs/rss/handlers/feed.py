"""Custom handler that serves an RSS 2.0 document rendered from the corpus.

The ``items`` corpus is one entry per feed item and the ``feeds`` corpus is the channel
metadata. Items with no ``guid`` are rendered without one, so the connector derives
their identity from the content, as it does for real feeds.

The ETag is a digest of the rendered body, so it changes exactly when the corpus does.
"""

from __future__ import annotations

import base64
import hashlib
from typing import Any, Optional
from xml.sax.saxutils import escape, quoteattr

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

CONTENT_TYPE = "application/rss+xml; charset=utf-8"
LAST_MODIFIED = "Thu, 04 Jun 2026 09:00:00 GMT"


def serve_feed(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    body = _render_feed(corpus).encode("utf-8")
    etag = '"' + hashlib.sha256(body).hexdigest()[:32] + '"'
    validators = {"ETag": etag, "Last-Modified": LAST_MODIFIED}
    if _not_modified(prep.headers, etag):
        return _respond(prep, 304, validators, b"")
    return _respond(prep, 200, {"Content-Type": CONTENT_TYPE, **validators}, body)


def _not_modified(headers, etag: str) -> bool:
    # RFC 9110: If-None-Match wins over If-Modified-Since when both are sent.
    if_none_match = headers.get("If-None-Match")
    if if_none_match is not None:
        tags = [tag.strip() for tag in if_none_match.split(",")]
        return "*" in tags or etag in tags
    return headers.get("If-Modified-Since") == LAST_MODIFIED


def _respond(prep: PreparedRequest, status: int, headers: dict, body: bytes) -> Response:
    record = ResponseRecord(
        status_code=status,
        headers=headers,
        body_text=None,
        body_b64=_b64(body),
        encoding="utf-8",
        url=prep.url,
    )
    response = response_from_record(record, prep)
    # The connector streams bodies (stream=True) and closes them. A response built from a
    # record has no raw stream, so mark its content as read: iter_content and close() then
    # use the bytes already held.
    response._content_consumed = True  # pylint: disable=protected-access
    return response


def _b64(body: bytes) -> Optional[str]:
    return base64.b64encode(body).decode("ascii") if body else None


def _render_feed(corpus) -> str:
    channel = corpus.get("feeds") or {}
    items = corpus.get("items") or []
    parts = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<rss version="2.0" xmlns:dc="http://purl.org/dc/elements/1.1/" '
        'xmlns:content="http://purl.org/rss/1.0/modules/content/">',
        "<channel>",
        _tag("title", channel.get("title")),
        _tag("link", channel.get("link")),
        _tag("description", channel.get("description")),
        _tag("language", channel.get("language")),
        _tag("lastBuildDate", channel.get("lastBuildDate")),
        _tag("generator", channel.get("generator")),
        _tag("ttl", channel.get("ttl")),
        _image(channel.get("image")),
    ]
    parts.extend(_item(entry) for entry in items)
    parts.append("</channel></rss>")
    return "".join(parts)


def _item(entry: dict[str, Any]) -> str:
    parts = [
        _tag("guid", entry.get("guid")),
        _tag("title", entry.get("title")),
        _tag("link", entry.get("link")),
        _tag("description", entry.get("description")),
        _tag("content:encoded", entry.get("content_encoded")),
        _tag("pubDate", entry.get("pub_date")),
        _tag("dc:modified", entry.get("dc_modified")),
        _tag("dc:creator", entry.get("dc_creator")),
        _tag("author", entry.get("author")),
        _tag("comments", entry.get("comments")),
    ]
    parts.extend(_tag("category", name) for name in entry.get("categories", []))
    parts.extend(
        f"<enclosure url={quoteattr(enc['url'])} type={quoteattr(enc['type'])} "
        f"length=\"{enc['length']}\"/>"
        for enc in entry.get("enclosures", [])
    )
    source = entry.get("source")
    if source:
        parts.append(f"<source url={quoteattr(source['url'])}>{escape(source['title'])}</source>")
    return "<item>" + "".join(p for p in parts if p) + "</item>"


def _image(image: Optional[dict]) -> str:
    if not image:
        return ""
    return (
        "<image>"
        + _tag("url", image.get("url"))
        + _tag("title", image.get("title"))
        + _tag("link", image.get("link"))
        + "</image>"
    )


def _tag(name: str, value: Any) -> str:
    if value is None or value == "":
        return ""
    return f"<{name}>{escape(str(value))}</{name}>"
