"""Synthetic Recurly list pages: begin/end time filters, sort and ``next`` links."""

import json
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlencode, urlsplit

from requests import Response

_ALLOWED = {"limit", "order", "sort", "begin_time", "end_time", "cursor"}
_MAX_LIMIT = 200


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def list_resources(prep, spec, corpus):
    """Serve a Recurly list envelope: ``object``, ``has_more``, ``next`` and ``data``."""
    parts = urlsplit(prep.url)
    query = {key: values[0] for key, values in parse_qs(parts.query).items()}
    unknown = set(query) - _ALLOWED
    if unknown:
        error = {"type": "bad_request", "message": str(sorted(unknown))}
        return _respond(prep, 400, {"error": error})
    sort_field = query.get("sort", "created_at")
    if sort_field not in ("created_at", "updated_at"):
        return _respond(prep, 400, {"error": {"type": "bad_request", "message": "sort"}})
    size = min(int(query.get("limit", "20")), _MAX_LIMIT)
    offset = int(query["cursor"]) if "cursor" in query else 0

    records = list(corpus.get(spec.corpus))
    if "begin_time" in query:
        begin = _timestamp(query["begin_time"])
        records = [r for r in records if _timestamp(r[sort_field]) >= begin]
    if "end_time" in query:
        end = _timestamp(query["end_time"])
        records = [r for r in records if _timestamp(r[sort_field]) <= end]
    records.sort(
        key=lambda r: (_timestamp(r[sort_field]), r["id"]), reverse=query.get("order") == "desc"
    )

    page = records[offset : offset + size]
    more = offset + size < len(records)
    next_path = None
    if more:
        next_query = {**query, "cursor": offset + size}
        next_path = f"{parts.path}?{urlencode(next_query)}"
    body = {"object": "list", "has_more": more, "next": next_path, "data": page}
    return _respond(prep, 200, body)


def _respond(prep, status, body):
    response = Response()
    response.status_code = status
    response.headers["Content-Type"] = "application/json"
    response.encoding = "utf-8"
    response._content = json.dumps(body).encode("utf-8")  # pylint: disable=protected-access
    response.request = prep
    response.url = prep.url
    return response
