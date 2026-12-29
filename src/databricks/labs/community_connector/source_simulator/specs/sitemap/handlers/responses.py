"""Builds the complete responses the sitemap handlers return."""

import base64
from typing import Optional

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)


def build_response(
    prep: PreparedRequest,
    status_code: int,
    body: bytes,
    content_type: str,
    headers: Optional[dict] = None,
) -> Response:
    """A response with the given status, body and headers, and the Content-Type given.

    The body is marked consumed. The connector streams bodies with iter_content, which reads
    a live socket unless the body is already set, and a simulated response has no socket.
    """
    record = ResponseRecord(
        status_code=status_code,
        headers={"Content-Type": content_type, **(headers or {})},
        body_text=None,
        body_b64=base64.b64encode(body).decode("ascii"),
        encoding="utf-8",
        url=prep.url,
    )
    response = response_from_record(record, prep)
    response._content_consumed = True  # pylint: disable=protected-access
    return response
