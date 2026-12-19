"""Custom simulator handlers: OAuth token exchange and jXchange SOAP search."""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from datetime import date
from typing import Any, Dict, List
from xml.sax.saxutils import escape

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_NS = "http://jackhenry.com/jxchange/TPG/2008"
_KEY_FIELDS = ("AcctId", "BrCode", "GLCostCtr", "GLProdCode")


def _respond(prep: PreparedRequest, status: int, content_type: str, text: str) -> Response:
    rec = ResponseRecord(
        status_code=status,
        headers={"Content-Type": content_type},
        body_text=text,
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def serve_token(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    body = {"access_token": "sim-access-token", "token_type": "Bearer", "expires_in": 3600}
    return _respond(prep, 200, "application/json", json.dumps(body))


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _day(value: Any) -> date | None:
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _element(name: str, value: Any) -> str:
    if value is None:
        return f"<{name}/>"
    if name == "TrnDescArray":
        rmks = "".join(f"<RmkInfo><Rmk>{escape(str(r.get('Rmk') or ''))}</Rmk></RmkInfo>"
                       for r in value)
        return f"<TrnDescArray>{rmks}</TrnDescArray>"
    return f"<{name}>{escape(str(value))}</{name}>"


def serve_soap(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    """Serve GLAcctSrch / GLHistSrch with MaxRec/Cursor pagination."""
    body = prep.body.decode("utf-8") if isinstance(prep.body, bytes) else prep.body
    root = ET.fromstring(body)
    action = next(
        (_local(e.tag) for e in root.iter() if _local(e.tag) in ("GLAcctSrch", "GLHistSrch")),
        None,
    )
    if action is None:
        return _respond(prep, 400, "text/plain", "unsupported SOAP action")
    request: Dict[str, str] = {}
    prefix_mode = ""
    for e in root.iter():
        if len(e) == 0 and e.text is not None:
            request[_local(e.tag)] = e.text.strip()
        if _local(e.tag) == "AcctId":
            prefix_mode = e.get("SrchType", "")

    if action == "GLAcctSrch":
        table, rec_tag = "gl_accounts", "GLAcctSrchRec"
        records: List[Dict[str, Any]] = list(corpus.get(table) or [])
        wanted = request.get("AcctId", "")
        if prefix_mode == "StartsWith":
            records = [r for r in records if str(r.get("AcctId", "")).startswith(wanted)]
        elif wanted:
            records = [r for r in records if str(r.get("AcctId")) == wanted]
    else:
        table, rec_tag = "gl_account_history", "GLHistSrchRec"
        records = list(corpus.get(table) or [])
        for key in _KEY_FIELDS:
            if key in request:
                records = [r for r in records if str(r.get(key)) == request[key]]
        if "BatchNum" in request:
            records = [r for r in records if str(r.get("BatchNum")) == request["BatchNum"]]
        start, end = _day(request.get("StartDt")), _day(request.get("EndDt"))
        records = [
            r for r in records
            if (d := _day(r.get("PostDt"))) is not None
            and (start is None or d >= start)
            and (end is None or d <= end)
        ]
        records.sort(key=lambda r: str(r.get("PostDt")), reverse=True)  # newest first

    max_rec = max(1, int(request.get("MaxRec") or 100))
    offset = int(request["Cursor"]) if request.get("Cursor") else 0
    page = records[offset:offset + max_rec]
    more = offset + len(page) < len(records)
    next_cursor = str(offset + len(page)) if more else ""

    recs = "".join(
        f"<{rec_tag}>" + "".join(_element(k, v) for k, v in r.items()) + f"</{rec_tag}>"
        for r in page
    )
    xml = (
        '<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">'
        f'<SOAP-ENV:Body><{action}Response xmlns="{_NS}"><SrchMsgRsHdr>'
        f"<SentRec>{len(page)}</SentRec><MoreRec>{str(more).lower()}</MoreRec>"
        f"<Cursor>{next_cursor}</Cursor><TotRec>{len(records)}</TotRec></SrchMsgRsHdr>"
        f"<{rec_tag}Array>{recs}</{rec_tag}Array></{action}Response>"
        "</SOAP-ENV:Body></SOAP-ENV:Envelope>"
    )
    return _respond(prep, 200, "text/xml; charset=utf-8", xml)
