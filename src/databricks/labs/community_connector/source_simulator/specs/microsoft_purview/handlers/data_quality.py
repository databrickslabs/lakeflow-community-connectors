"""Custom handlers for the Purview endpoints the declarative spec can't model.

These endpoints are scoped by path parameters (and, on the domain path, the
``dataProductId`` query parameter), which the declarative params can't
express, so the handlers read the ids from the URL and filter the corpus.
Pages hold ``PAGE_SIZE`` records.

* ``GET /datagovernance/catalog/dataProducts`` and ``.../terms`` ->
  ``{"value": [...], "count": N}``: the spec's ``skip``/``top`` paging,
  ``domainId`` filter and sort, plus ``count``, the total of matching records,
  as the live API sends it. The declarative spec can only add fixed fields.
* ``GET /datagovernance/catalog/dataProducts/{p}/relationships`` ->
  ``{"value": [...], "nextLink"?}``: the ``data_product_relationships`` rows
  of product ``p``, paged by an absolute ``nextLink``, with the total ``count``.
* ``GET /datagovernance/catalog/dataAssets/{a}`` -> the ``data_assets`` record;
  a 404 with the live ``DataCatalogNotFoundError`` body for a record marked
  ``"deleted": true``; for any other ID, a record with every live top-level
  key, generic values and the requested ID, because the live validator sends
  live asset IDs that the corpus doesn't hold.
* ``GET .../business-domains/{d}/assets`` -> ``{"continuationToken": ...,
  "response": [...]}``, the live shape (Microsoft documents ``{value,
  nextLink}``): the ``dq_assets`` rows of domain ``d`` and ``dataProductId``.
  The token is the next offset; null on the last page.
* ``.../rules`` -> a bare list of ``dq_rules`` rows, ``[]`` when there are none
  (live, not a 404); ``.../snapshots`` -> the ``dq_snapshots`` record, or a 404
  with the live ``DataQualityNotFoundError`` body. Both for
  ``.../data-products/{p}/data-assets/{a}/`` (data-product path) and
  ``.../data-assets/{a}/?dataProductId=`` (domain path).
"""

from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.corpus import (
    apply_filters,
    apply_sort,
    slice_page,
)
from databricks.labs.community_connector.source_simulator.interceptor import response_from_record
from databricks.labs.community_connector.source_simulator.pagination import get_style

PAGE_SIZE = 2
ZERO = "00000000-0000-0000-0000-000000000000"
_SCOPE = re.compile(r"/business-domains/([^/?]+)(?:/data-products/([^/?]+))?/data-assets/([^/?]+)/")


def _respond(prep: PreparedRequest, body: Any, status: int = 200) -> Response:
    rec = ResponseRecord(
        status_code=status,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps(body),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def _not_found(prep: PreparedRequest, code: str, message: str) -> Response:
    """A 404 with the live "not found" body: ``error.code`` ends in NotFoundError."""
    error = {"code": code, "message": message, "details": None, "target": None}
    return _respond(prep, {"error": dict(error, innererror=None)}, 404)


def _query(prep: PreparedRequest) -> dict[str, str]:
    return {k: v[0] for k, v in parse_qs(urlsplit(prep.url or "").query).items()}


def _segment(prep: PreparedRequest, after: str) -> str:
    parts = urlsplit(prep.url or "").path.split("/")
    return parts[parts.index(after) + 1]


def _scope(prep: PreparedRequest) -> tuple[str, str, str]:
    """``(domain, product, asset)``: the product from the path, or the query."""
    domain, product, asset = _SCOPE.search(prep.url or "").groups()
    return domain, product or _query(prep).get("dataProductId") or ZERO, asset


def serve_counted(prep: PreparedRequest, spec, corpus) -> Response:
    """The spec's filter, sort and ``skip``/``top`` page, plus the live ``count``."""
    query = _query(prep)
    rows = apply_filters(corpus.get(spec.corpus) or [], spec.filters, query)
    sort_field, sort_order = spec.response.default_sort or (None, "asc")
    rows = apply_sort(rows, sort_field=sort_field, sort_order=sort_order)
    offset, limit = get_style(spec.response.pagination_style).parse_request(query, {}, spec)
    return _respond(prep, {"value": slice_page(rows, offset, limit), "count": len(rows)})


def serve_relationships(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    product = _segment(prep, "dataProducts")
    rows = [
        {k: v for k, v in r.items() if k != "dataProductId"}
        for r in corpus.get("data_product_relationships") or []
        if r["dataProductId"] == product
    ]
    query = _query(prep)
    start = int(query.get("continuationToken") or 0)
    body: dict[str, Any] = {"value": rows[start : start + PAGE_SIZE], "count": len(rows)}
    if start + PAGE_SIZE < len(rows):
        next_query = urlencode(dict(query, continuationToken=start + PAGE_SIZE))
        body["nextLink"] = urlunsplit(urlsplit(prep.url or "")._replace(query=next_query))
    return _respond(prep, body)


def _data_asset_template(asset: str) -> dict[str, Any]:
    """A catalog data asset with the live top-level keys and generic values."""
    stamp = "2026-01-01T00:00:00Z"
    return {
        "id": asset,
        "name": "data_asset",
        "type": "General",
        "source": {
            "type": "DataMap",
            "assetId": ZERO,
            "assetType": "databricks_table",
            "fqn": f"databricks://{ZERO}/catalogs/catalog/schemas/schema/tables/table",
        },
        "systemData": {
            "createdAt": stamp,
            "createdBy": ZERO,
            "lastModifiedAt": stamp,
            "lastModifiedBy": ZERO,
            "provisioningState": "Succeeded",
        },
        "isMigrated": False,
    }


def serve_data_asset(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    asset = _segment(prep, "dataAssets")
    for row in corpus.get("data_assets") or []:
        if row["id"] != asset:
            continue
        if row.get("deleted"):
            return _not_found(
                prep, "DataCatalogNotFoundError", f"DataAsset with id {asset} does not exist."
            )
        return _respond(prep, row)
    return _respond(prep, _data_asset_template(asset))


def serve_assets(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    domain = _segment(prep, "business-domains")
    query = _query(prep)
    rows = [
        r
        for r in corpus.get("dq_assets") or []
        if r["businessDomainId"] == domain
        and r["dataProductId"] == query.get("dataProductId", r["dataProductId"])
    ]
    start = int(query.get("continuationToken") or 0)
    more = start + PAGE_SIZE < len(rows)
    return _respond(
        prep,
        {
            "continuationToken": str(start + PAGE_SIZE) if more else None,
            "response": rows[start : start + PAGE_SIZE],
        },
    )


def serve_rules(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    scope = _scope(prep)
    rows = [
        r
        for r in corpus.get("dq_rules") or []
        if tuple(r[k]["referenceId"] for k in ("businessDomain", "dataProduct", "dataAsset"))
        == scope
    ]
    return _respond(prep, rows)


def serve_snapshot(prep: PreparedRequest, spec, corpus) -> Response:  # noqa: ARG001
    scope = _scope(prep)
    for snap in corpus.get("dq_snapshots") or []:
        if (snap["businessDomainId"], snap["dataProductId"], snap["assetId"]) == scope:
            return _respond(prep, snap)
    return _not_found(
        prep,
        "DataQualityNotFoundError",
        f'DataGovernanceDQAssetSnapshotScore with id "{scope[2]}" does not exist.',
    )
