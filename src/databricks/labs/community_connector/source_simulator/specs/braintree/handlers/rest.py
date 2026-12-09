"""Custom handlers for the Braintree gateway REST (XML) endpoints."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from typing import Any, Dict, List
from urllib.parse import parse_qs, urlsplit
from xml.sax.saxutils import escape

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_PAGE_SIZE = 50


def _kebab(name: str) -> str:
    return name.replace("_", "-")


def _element(tag: str, value: Any) -> str:
    """Render a Python value as a gateway XML element."""
    name = _kebab(tag)
    if value is None:
        return f'<{name} nil="true"/>'
    if isinstance(value, bool):
        return f'<{name} type="boolean">{str(value).lower()}</{name}>'
    if isinstance(value, int):
        return f'<{name} type="integer">{value}</{name}>'
    if isinstance(value, list):
        inner = "".join(_element("item", item) for item in value)
        return f'<{name} type="array">{inner}</{name}>'
    if isinstance(value, dict):
        inner = "".join(_element(key, val) for key, val in value.items())
        return f"<{name}>{inner}</{name}>"
    return f"<{name}>{escape(str(value))}</{name}>"


def _xml_response(prep: PreparedRequest, xml: str) -> Response:
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/xml"},
        body_text=xml,
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def serve_subscription_ids(prep: PreparedRequest, spec, corpus) -> Response:
    """``advanced_search_ids``: every subscription id plus the page size."""
    ids = [r["id"] for r in corpus.get(spec.corpus) or []]
    xml = (
        f'<search-results><page-size type="integer">{_PAGE_SIZE}</page-size>'
        f'{_element("ids", ids)}</search-results>'
    )
    return _xml_response(prep, xml)


def serve_subscriptions(prep: PreparedRequest, spec, corpus) -> Response:
    """``advanced_search``: full records for the requested ids."""
    body = prep.body.decode("utf-8") if isinstance(prep.body, bytes) else prep.body
    wanted = [item.text for item in ET.fromstring(body).iter("item")]
    by_id: Dict[str, Dict[str, Any]] = {r["id"]: r for r in corpus.get(spec.corpus) or []}
    items = "".join(_element("subscription", by_id[i]) for i in wanted if i in by_id)
    return _xml_response(prep, f'<subscriptions type="collection">{items}</subscriptions>')


def serve_merchant_accounts(prep: PreparedRequest, spec, corpus) -> Response:
    """``GET merchant_accounts?page=N``: one page of accounts."""
    records: List[Dict[str, Any]] = corpus.get(spec.corpus) or []
    page = int(parse_qs(urlsplit(prep.url).query).get("page", ["1"])[0])
    chunk = records[(page - 1) * _PAGE_SIZE : page * _PAGE_SIZE]
    items = "".join(_element("merchant-account", r) for r in chunk)
    xml = (
        '<merchant-accounts type="collection">'
        f'<current-page-number type="integer">{page}</current-page-number>'
        f'<page-size type="integer">{_PAGE_SIZE}</page-size>'
        f'<total-items type="integer">{len(records)}</total-items>'
        f"{items}</merchant-accounts>"
    )
    return _xml_response(prep, xml)
