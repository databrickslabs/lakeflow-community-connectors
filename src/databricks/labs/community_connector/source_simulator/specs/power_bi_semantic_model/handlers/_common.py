"""JSON helpers shared by the Power BI simulator handlers."""

from __future__ import annotations

import json
from typing import Any

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)


def parse_json_body(body: Any) -> dict[str, Any]:
    """Decode a request body as a JSON object; ``{}`` for anything else."""
    if body is None:
        return {}
    if isinstance(body, (bytes, bytearray)):
        try:
            text = body.decode("utf-8")
        except UnicodeDecodeError:
            return {}
    else:
        text = str(body)
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def json_response(prep: PreparedRequest, status: int, payload: dict[str, Any]) -> Response:
    """Build a JSON ``Response`` for ``prep``."""
    rec = ResponseRecord(
        status_code=status,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps(payload, ensure_ascii=False),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)
