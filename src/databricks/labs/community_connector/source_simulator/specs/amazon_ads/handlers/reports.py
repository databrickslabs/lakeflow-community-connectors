"""Custom handlers for the Amazon Ads LWA token and async reporting flow.

Reporting is create -> poll -> download (gzip JSON). The simulator is stateless:
the report id embeds the requested date range, and the "download URL" path
embeds it again, so the final handler can synthesise one row per campaign per
day without a corpus.
"""

from __future__ import annotations

import base64
import gzip
import json
from datetime import date, datetime, timedelta, timezone

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_CAMPAIGNS = [("111111111", "Sim Campaign A"), ("222222222", "Sim Campaign B")]
_DOWNLOAD_HOST = "https://offline-report-storage.example.amazonaws.com"


def _json(prep: PreparedRequest, body, status: int = 200) -> Response:
    rec = ResponseRecord(
        status_code=status,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps(body),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def serve_token(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    return _json(
        prep, {"access_token": "sim-access-token", "token_type": "bearer", "expires_in": 3600}
    )


def create_report(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    raw = prep.body or b"{}"
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    body = json.loads(raw)
    # The real API rejects report ranges that are not fully in the past; this
    # proves the connector caps its window (stands in for synthesize_future_records).
    if date.fromisoformat(body["endDate"]) >= datetime.now(timezone.utc).date():
        return _json(prep, {"code": "400", "detail": "endDate must be before today"}, 400)
    report_id = f"{body['startDate']}_{body['endDate']}"
    return _json(prep, {"reportId": report_id, "status": "PENDING"})


def poll_report(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    report_id = prep.url.split("?")[0].rsplit("/", 1)[-1]
    return _json(
        prep,
        {
            "reportId": report_id,
            "status": "COMPLETED",
            "url": f"{_DOWNLOAD_HOST}/sim/reports/{report_id}.json.gz",
        },
    )


def download_report(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    name = prep.url.split("?")[0].rsplit("/", 1)[-1].replace(".json.gz", "")
    start_s, end_s = name.split("_")
    start, end = date.fromisoformat(start_s), date.fromisoformat(end_s)
    rows = []
    day = start
    while day <= end:
        for idx, (cid, cname) in enumerate(_CAMPAIGNS):
            row = {
                "date": day.isoformat(),
                "campaignName": cname,
                "campaignId": cid,
                "campaignStatus": "ENABLED",
                "campaignBudgetAmount": 50.0,
                "impressions": 1000 + 10 * idx,
                "clicks": 20 + idx,
                "cost": 12.5 + idx,
                "purchases7d": 3,
                "sales7d": 99.5,
                "unitsSoldClicks7d": 4,
            }
            row["campaignApplicableBudgetRuleId"] = f"rule-{cid}"
            row["campaignApplicableBudgetRuleName"] = f"Sim Rule {idx}"
            row["campaignRuleBasedBudgetAmount"] = 60.0
            for w in ("1d", "7d", "14d", "30d"):
                row[f"sales{w}"] = 99.5
                row[f"attributedSalesSameSku{w}"] = 40.25
                row[f"purchases{w}"] = 3
                row[f"purchasesSameSku{w}"] = 2
                row[f"unitsSoldClicks{w}"] = 4
                row[f"unitsSoldSameSku{w}"] = 2
            rows.append(row)
        day += timedelta(days=1)
    data = gzip.compress(json.dumps(rows).encode("utf-8"))
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/octet-stream"},
        body_text=None,
        body_b64=base64.b64encode(data).decode("ascii"),
        encoding=None,
        url=prep.url,
    )
    return response_from_record(rec, prep)
