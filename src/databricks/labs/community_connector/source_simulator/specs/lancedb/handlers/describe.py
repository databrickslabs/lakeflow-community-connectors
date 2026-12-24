"""Custom simulator handler for LanceDB's ``POST /v1/table/{name}/describe/``.

Serves the ``describe_<table>`` corpus for any table name, and HTTP 404 with
the live service's error shape for a table the corpus does not have.
"""

from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import urlsplit

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_PATH_RE = re.compile(r"/v1/table/(?P<table>[^/]+)/describe/?$")


def serve_describe(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    match = _PATH_RE.search(urlsplit(prep.url or "").path)
    table = match.group("table") if match else ""
    body = corpus.get(f"describe_{table}")
    status = 200
    if not isinstance(body, dict):
        status, body = 404, {"code": 4, "error": f"Table not found: {table}"}
    rec = ResponseRecord(
        status_code=status,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps(body),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)
