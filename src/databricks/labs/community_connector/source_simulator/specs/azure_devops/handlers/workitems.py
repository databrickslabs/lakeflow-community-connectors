"""Custom handler for the Azure DevOps bulk ``workitems`` GET.

Returns only the corpus items whose ``id`` is listed in the ``ids`` query
parameter, as the real endpoint does, so a connector that forgets to send
``ids`` (or sends the wrong ones) gets no rows instead of the whole corpus.
"""

from __future__ import annotations

import json
from typing import List

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    request_record_from_prepared,
    response_from_record,
)


def serve_workitems(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    req = request_record_from_prepared(prep)
    items: List[dict] = corpus.get("workitems") or []
    raw = req.query.get("ids") or ""
    wanted = {part.strip() for part in str(raw).split(",") if part.strip()}
    values = [item for item in items if str(item.get("id")) in wanted]
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps({"count": len(values), "value": values}),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)
