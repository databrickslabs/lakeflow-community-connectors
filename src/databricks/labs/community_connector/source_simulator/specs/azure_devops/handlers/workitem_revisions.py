"""Custom handler for the Azure DevOps reporting ``workitemrevisions`` endpoint.

Models the real API's pagination and watermark behaviour, which the generic
spec can't express:

* With no ``continuationToken``, return the first half of the revisions with
  ``isLastBatch: false`` and a page token, so the connector's mid-pagination
  resume path runs.
* With that page token, return the rest as the last batch. Like Microsoft's
  documented example, the watermark token comes back only inside ``nextLink``
  (``...?continuationToken=<token>``), with no top-level field.
* With the watermark token, return an empty last batch: no revisions are newer.
"""

from __future__ import annotations

import json
from typing import List
from urllib.parse import urlencode

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    request_record_from_prepared,
    response_from_record,
)


def serve_workitem_revisions(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    req = request_record_from_prepared(prep)
    revisions: List[dict] = corpus.get("workitem_revisions") or []
    watermark = f"sim-watermark-{len(revisions)}"
    page_token = "sim-page-2"
    half = (len(revisions) + 1) // 2
    base = (prep.url or "").split("?", 1)[0]
    token = req.query.get("continuationToken")

    if token == watermark:
        body = {"values": [], "nextLink": _link(base, watermark), "isLastBatch": True}
    elif token == page_token:
        body = {"values": revisions[half:], "nextLink": _link(base, watermark), "isLastBatch": True}
    else:
        body = {
            "values": revisions[:half],
            "continuationToken": page_token,
            "nextLink": _link(base, page_token),
            "isLastBatch": False,
        }
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps(body),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def _link(base: str, token: str) -> str:
    return f"{base}?{urlencode({'continuationToken': token, 'api-version': '7.1'})}"
