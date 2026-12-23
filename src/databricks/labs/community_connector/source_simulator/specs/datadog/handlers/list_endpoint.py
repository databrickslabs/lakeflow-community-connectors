"""Datadog list handler.

The declarative simulator spec treats ``page`` as 1-based, while several Datadog
list endpoints use 0-based page numbers or differently named offset parameters.
This handler serves a corpus table with the right paging semantics for each
endpoint, driven by the ``DATADOG_PAGING`` table below.
"""

from __future__ import annotations

import json

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.interceptor import (
    request_record_from_prepared,
    response_from_record,
)
from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord

# path suffix -> (page param, size param, mode, default size, records key)
DATADOG_PAGING = {
    "/v1/monitor": ("page", "page_size", "page", 100, None),
    "/v1/dashboard": ("start", "count", "offset", 100, "dashboards"),
    "/v2/incidents": ("page[offset]", "page[size]", "offset", 10, "data"),
    "/v1/slo": ("offset", "limit", "offset", 1000, "data"),
    "/v2/users": ("page[number]", "page[size]", "page", 10, "data"),
    "/v1/synthetics/tests": ("page_number", "page_size", "page", 100, "tests"),
}


def _int(raw, default: int) -> int:
    try:
        return max(0, int(raw))
    except (TypeError, ValueError):
        return default


def serve_list(prep: PreparedRequest, spec, corpus) -> Response:
    req = request_record_from_prepared(prep)
    page_param, size_param, mode, default_size, records_key = DATADOG_PAGING[
        spec.path.removeprefix("/api")
    ]
    records = corpus.get(spec.corpus) or []
    size = max(1, _int(req.query.get(size_param), default_size))
    position = _int(req.query.get(page_param), 0)
    start = position * size if mode == "page" else position
    page = records[start:start + size]
    body = page if records_key is None else {records_key: page}
    return response_from_record(
        ResponseRecord(
            status_code=200,
            headers={"Content-Type": "application/json"},
            body_text=json.dumps(body),
            body_b64=None,
            encoding="utf-8",
            url=prep.url,
        ),
        prep,
    )
