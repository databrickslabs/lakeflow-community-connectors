"""Sentry list endpoints: Link-header cursor pagination, lastSeen query, start/end window."""

import json
import re
from datetime import datetime, timezone
from urllib.parse import parse_qs, unquote, urlencode, urlsplit, urlunsplit

from requests import Response

_LOWER = re.compile(r"lastSeen:>(\S+)")
_UPPER = re.compile(r"lastSeen:<=(\S+)")


def _ts(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _page_size(query):
    if "limit" in query:
        return min(int(query["limit"]), 100)
    if "per_page" in query:
        return min(int(query["per_page"]), 100)
    return 100


def _select(spec, query, records, path):
    """Apply the endpoint's filters and newest-first ordering."""
    if spec.corpus == "issues":
        slug = path.split("/")[5]
        records = [r for r in records if r["project"]["slug"] == slug]
        lower = _LOWER.search(query.get("query", ""))
        if lower:
            records = [r for r in records if _ts(r["lastSeen"]) > _ts(lower.group(1))]
        upper = _UPPER.search(query.get("query", ""))
        if upper:
            records = [r for r in records if _ts(r["lastSeen"]) <= _ts(upper.group(1))]
        return sorted(records, key=lambda r: _ts(r["lastSeen"]), reverse=True)
    if spec.corpus == "releases":
        if "start" in query:
            records = [r for r in records if _ts(r["dateCreated"]) >= _ts(query["start"])]
        if "end" in query:
            records = [r for r in records if _ts(r["dateCreated"]) <= _ts(query["end"])]
        return sorted(records, key=lambda r: _ts(r["dateCreated"]), reverse=True)
    return records


def list_resources(prep, spec, corpus):  # pylint: disable=too-many-locals
    """Serve one Sentry list page with a Link header carrying the next cursor."""
    parts = urlsplit(prep.url)
    path = unquote(parts.path)
    raw_query = parse_qs(parts.query, keep_blank_values=True)
    query = {key: values[0] for key, values in raw_query.items()}
    records = _select(spec, query, list(corpus.get(spec.corpus)), path)

    size = _page_size(query)
    offset = int(query.get("cursor", "0"))
    page = records[offset : offset + size]
    has_next = offset + size < len(records)

    def link(cursor, rel, results):
        params = {k: v[0] for k, v in raw_query.items() if k != "cursor"}
        params["cursor"] = cursor
        url = urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(params), ""))
        return f'<{url}>; rel="{rel}"; results="{str(results).lower()}"; cursor="{cursor}"'

    next_cursor = str(offset + size)
    previous = link(str(max(offset - size, 0)), "previous", offset > 0)
    response = Response()
    response.status_code = 200
    response.headers["Content-Type"] = "application/json"
    response.headers["Link"] = f"{previous}, {link(next_cursor, 'next', has_next)}"
    response.encoding = "utf-8"
    response._content = json.dumps(page).encode("utf-8")  # pylint: disable=protected-access
    response.request = prep
    response.url = prep.url
    return response
