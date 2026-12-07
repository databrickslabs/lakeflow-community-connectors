"""Consume-once handler for Infobip delivery-report endpoints.

The real API returns each delivery report only once (the queue is drained on
read). The declarative simulator is stateless, so this handler tracks a read
position per corpus object and serves each record once, then empty pages.
"""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_DEFAULT_LIMIT = 50


def _serve(prep: PreparedRequest, corpus: Any, corpus_name: str) -> Response:
    query = parse_qs(urlparse(prep.url).query)
    try:
        limit = int(query.get("limit", [_DEFAULT_LIMIT])[0])
    except (TypeError, ValueError):
        limit = _DEFAULT_LIMIT
    records = corpus.get(corpus_name) or []
    positions = corpus.__dict__.setdefault("_infobip_report_pos", {})
    pos = positions.get(corpus_name, 0)
    page = records[pos : pos + limit]
    positions[corpus_name] = pos + len(page)
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps({"results": page}, ensure_ascii=False),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def sms_reports(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    return _serve(prep, corpus, "sms_delivery_reports")


def email_reports(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    return _serve(prep, corpus, "email_delivery_reports")
