"""Custom simulator handler for ArcGIS Feature Service ``/query`` endpoints.

The connector calls ``GET {service_url}/{layer_id}/query`` with ArcGIS query
parameters. This handler implements the subset it uses, against the corpus
file ``layer_<id>_features.json`` and the layer metadata in
``layer_<id>_info.json``:

* ``where``: a small SQL subset. ``AND`` / ``OR`` (``AND`` binds tighter),
  parentheses, ``field <op> value`` with ``= <> > >= < <=``, ``IS [NOT] NULL``
  and ``1=1``. Values are integers, decimals, ``'strings'`` and
  ``TIMESTAMP 'YYYY-MM-DD HH:MM:SS[.mmm]'`` literals (compared with the
  epoch-millisecond date values, as a real service does). A bare integer
  compared with a date field raises, matching the HTTP-200 error body a
  standardized-query service returns for it.
* ``_simulator_sub_ms_dates`` (layer info flag, simulator-only): store dates
  below the millisecond that JSON reports, as ArcGIS Online hosted layers do.
  Each date is its reported value plus the row's hidden ``_sub_ms`` fraction
  (default 0.5). ``where`` and ``orderByFields`` use the precise value, so
  ``=`` on a reported millisecond matches nothing, ``[c, c+1)`` matches
  exactly the rows reported as ``c``, and rows sharing a millisecond can sort
  out of OBJECTID order.
* ``orderByFields``: ``field [ASC|DESC]`` terms; nulls sort first ascending.
* ``resultRecordCount``: honoured only if the layer advertises
  ``supportsPagination``, and capped at the layer's ``maxRecordCount``. Without
  it the server returns ``maxRecordCount`` rows, as a real one does.
* ``outFields``, ``returnGeometry`` and ``f=json`` / ``f=geojson``.
* ``exceededTransferLimit``: true when rows remain past the page, false
  otherwise. GeoJSON responses also carry a true value under ``properties``,
  the shape seen live.

Corpus records are ``{"attributes": {...}, "geometry": <GeoJSON or null>}``;
the Esri JSON geometry is derived from the GeoJSON one.

``run_query`` is a pure function so unit tests can drive the same semantics
through ``responses`` with corpora built in code.
"""

from __future__ import annotations

import copy
import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlsplit

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def serve_query(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:
    """Answer a layer ``/query`` call from the corpus."""
    query = {
        k: v[-1]
        for k, v in parse_qs(urlsplit(prep.url or "").query, keep_blank_values=True).items()
    }
    features_name = spec.corpus  # layer_<id>_features
    info = corpus.get(features_name.replace("_features", "_info")) or {}
    records = list(corpus.get(features_name) or [])

    records = _normalise_future_clones(records, info)

    try:
        payload = run_query(records, info, query)
    except ValueError as exc:
        # A real service reports bad queries as HTTP 200 with an error body.
        payload = {
            "error": {
                "code": 400,
                "message": "Unable to complete operation.",
                "details": [str(exc)],
            }
        }
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/json; charset=utf-8"},
        body_text=json.dumps(payload),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def run_query(records: List[Dict[str, Any]], info: Dict[str, Any], query: Dict[str, str]) -> dict:
    """Apply ArcGIS query parameters to ``records`` and build the response body."""
    date_fields = {
        f["name"] for f in info.get("fields", []) if f.get("type") == "esriFieldTypeDate"
    }
    where = query.get("where", "1=1")
    predicate = _WhereParser(where, date_fields).parse()
    precise = _precise_attributes(records, date_fields, info)
    rows = [r for r in records if predicate(precise[id(r)])]

    order_by = query.get("orderByFields")
    if order_by:
        rows = _apply_order(rows, order_by, precise)

    max_count = int(info.get("maxRecordCount") or 1000)
    supports_pagination = (info.get("advancedQueryCapabilities") or {}).get(
        "supportsPagination", False
    )
    page_size = max_count
    if supports_pagination and query.get("resultRecordCount"):
        page_size = min(int(query["resultRecordCount"]), max_count)
    offset = int(query.get("resultOffset") or 0) if supports_pagination else 0
    page = rows[offset : offset + page_size]
    exceeded = offset + len(page) < len(rows)

    out_fields = query.get("outFields", "*")
    return_geometry = query.get("returnGeometry", "true").lower() == "true"
    features = [
        _render(r, out_fields, return_geometry, info, query.get("f", "json")) for r in page
    ]
    if query.get("f") == "geojson":
        return {
            "type": "FeatureCollection",
            "features": features,
            "exceededTransferLimit": exceeded,
            "properties": {"exceededTransferLimit": True} if exceeded else {},
        }
    # The top-level keys a live /query returns, so record-mode validation matches.
    oid_field = info.get("objectIdField")
    body = {
        "objectIdFieldName": oid_field,
        "uniqueIdField": {"name": oid_field, "isSystemMaintained": True},
        "globalIdFieldName": info.get("globalIdField", ""),
        "serverGens": {"minServerGen": 0, "serverGen": 0},
        "geometryType": info.get("geometryType"),
        "spatialReference": {"wkid": 4326, "latestWkid": 4326},
        "fields": [
            {k: f[k] for k in ("name", "type", "alias") if k in f} for f in info.get("fields", [])
        ],
        "features": features,
        "exceededTransferLimit": exceeded,
    }
    return body


# ---------------------------------------------------------------------------
# where
# ---------------------------------------------------------------------------

_TOKEN_RE = re.compile(
    r"\s*(?:"
    r"(?P<lparen>\()|(?P<rparen>\))"
    r"|(?P<ts>TIMESTAMP\s+'[^']*')"
    r"|(?P<str>'(?:''|[^'])*')"
    r"|(?P<num>-?\d+(?:\.\d+)?)"
    r"|(?P<op><>|>=|<=|=|>|<)"
    r"|(?P<word>[A-Za-z_][A-Za-z0-9_]*)"
    r")",
    re.IGNORECASE,
)


class _WhereParser:
    """Recursive-descent parser turning a where clause into a predicate."""

    def __init__(self, text: str, date_fields: set):
        self._tokens = self._tokenize(text)
        self._pos = 0
        self._date_fields = date_fields
        self._text = text

    @staticmethod
    def _tokenize(text: str) -> List[Tuple[str, str]]:
        tokens, pos = [], 0
        while pos < len(text):
            if text[pos:].strip() == "":
                break
            m = _TOKEN_RE.match(text, pos)
            if not m or m.end() == pos:
                raise ValueError(f"Unsupported where clause near {text[pos:]!r}")
            kind = m.lastgroup
            tokens.append((kind, m.group(kind)))
            pos = m.end()
        return tokens

    def _peek(self) -> Optional[Tuple[str, str]]:
        return self._tokens[self._pos] if self._pos < len(self._tokens) else None

    def _take(self) -> Tuple[str, str]:
        tok = self._peek()
        if tok is None:
            raise ValueError(f"Unexpected end of where clause: {self._text!r}")
        self._pos += 1
        return tok

    def _keyword(self, word: str) -> bool:
        tok = self._peek()
        if tok and tok[0] == "word" and tok[1].upper() == word:
            self._pos += 1
            return True
        return False

    def parse(self):
        pred = self._or()
        if self._peek() is not None:
            raise ValueError(f"Unexpected token {self._peek()[1]!r} in {self._text!r}")
        return pred

    def _or(self):
        parts = [self._and()]
        while self._keyword("OR"):
            parts.append(self._and())
        return parts[0] if len(parts) == 1 else (lambda r: any(p(r) for p in parts))

    def _and(self):
        parts = [self._atom()]
        while self._keyword("AND"):
            parts.append(self._atom())
        return parts[0] if len(parts) == 1 else (lambda r: all(p(r) for p in parts))

    def _atom(self):
        tok = self._peek()
        if tok and tok[0] == "lparen":
            self._take()
            inner = self._or()
            if self._take()[0] != "rparen":
                raise ValueError(f"Unbalanced parentheses in {self._text!r}")
            return inner
        if tok and tok[0] == "num":  # 1=1
            left = float(self._take()[1])
            op = self._take()[1]
            right = float(self._take()[1])
            result = _compare(left, op, right)
            return lambda r: result
        kind, field = self._take()
        if kind != "word":
            raise ValueError(f"Expected a field name, got {field!r} in {self._text!r}")
        if self._keyword("IS"):
            negate = self._keyword("NOT")
            if not self._keyword("NULL"):
                raise ValueError(f"Expected NULL after IS in {self._text!r}")
            return lambda r: (r.get(field) is None) != negate
        op_kind, op = self._take()
        if op_kind != "op":
            raise ValueError(f"Expected an operator after {field!r} in {self._text!r}")
        value = self._literal(field)
        return lambda r: r.get(field) is not None and _compare(r.get(field), op, value)

    def _literal(self, field: str) -> Any:
        kind, raw = self._take()
        if kind == "ts":
            return _timestamp_to_ms(raw)
        if field in self._date_fields:
            raise ValueError(
                f"Date field {field!r} must be compared with a TIMESTAMP or DATE literal, "
                f"got {raw!r}"
            )
        if kind == "num":
            return float(raw) if "." in raw else int(raw)
        if kind == "str":
            return raw[1:-1].replace("''", "'")
        raise ValueError(f"Unsupported literal {raw!r} in {self._text!r}")


def _timestamp_to_ms(raw: str) -> int:
    text = raw.split("'", 1)[1].rstrip("'")
    fmt = "%Y-%m-%d %H:%M:%S.%f" if "." in text else "%Y-%m-%d %H:%M:%S"
    dt = datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
    return int((dt - _EPOCH) / timedelta(milliseconds=1))


def _compare(left: Any, op: str, right: Any) -> bool:
    if op == "=":
        return left == right
    if op == "<>":
        return left != right
    if op == ">":
        return left > right
    if op == ">=":
        return left >= right
    if op == "<":
        return left < right
    if op == "<=":
        return left <= right
    raise ValueError(f"Unsupported operator {op!r}")


# ---------------------------------------------------------------------------
# orderByFields / rendering
# ---------------------------------------------------------------------------


def _precise_attributes(
    records: List[Dict[str, Any]], date_fields: set, info: Dict[str, Any]
) -> Dict[int, Dict[str, Any]]:
    """Attributes as the server compares and sorts them, keyed by ``id(record)``."""
    sub_ms = bool(info.get("_simulator_sub_ms_dates"))
    out = {}
    for r in records:
        attributes = dict(r.get("attributes") or {})
        if sub_ms:
            for name in date_fields:
                if attributes.get(name) is not None:
                    attributes[name] = attributes[name] + r.get("_sub_ms", 0.5)
        out[id(r)] = attributes
    return out


def _apply_order(
    rows: List[Dict[str, Any]], order_by: str, precise: Dict[int, Dict[str, Any]]
) -> List[Dict[str, Any]]:
    terms = []
    for term in order_by.split(","):
        parts = term.split()
        if not parts:
            continue
        terms.append((parts[0], len(parts) > 1 and parts[1].upper() == "DESC"))
    # Stable sorts applied from the last term to the first.
    for field, desc in reversed(terms):
        rows = sorted(
            rows,
            key=lambda r, f=field: (
                precise[id(r)].get(f) is not None,
                precise[id(r)].get(f) or 0,
            ),
            reverse=desc,
        )
    return rows


def _render(
    row: Dict[str, Any], out_fields: str, return_geometry: bool, info: Dict[str, Any], fmt: str
) -> Dict[str, Any]:
    attributes = dict(row.get("attributes") or {})
    if out_fields.strip() != "*":
        wanted = [f.strip() for f in out_fields.split(",")]
        attributes = {k: v for k, v in attributes.items() if k in wanted}
    geometry = row.get("geometry") if info.get("geometryType") else None
    if fmt == "geojson":
        feature: Dict[str, Any] = {
            "type": "Feature",
            "id": (row.get("attributes") or {}).get(info.get("objectIdField")),
            "properties": attributes,
        }
        if info.get("geometryType"):
            feature["geometry"] = geometry if return_geometry else None
        return feature
    feature = {"attributes": attributes}
    if return_geometry and info.get("geometryType"):
        feature["geometry"] = _to_esri(geometry)
    return feature


def _to_esri(geometry: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not geometry:
        return None
    kind, coords = geometry.get("type"), geometry.get("coordinates")
    if kind == "Point":
        return {"x": coords[0], "y": coords[1]}
    if kind == "LineString":
        return {"paths": [coords]}
    if kind == "MultiLineString":
        return {"paths": coords}
    if kind == "Polygon":
        return {"rings": coords}
    raise ValueError(f"Unsupported geometry type {kind!r}")


def _normalise_future_clones(
    records: List[Dict[str, Any]], info: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """Store the simulator's future-dated clones the way ArcGIS would.

    ``synthesize_future_records`` (endpoints.yaml) clones the last corpus
    record with its edit date set to an ISO string past now. A real service
    holds epoch milliseconds and gives every row its own OBJECTID, so convert
    the date and renumber the clones. A connector that caps its cdc read at
    its start time never returns them; one that doesn't fails to converge in
    ``test_read_terminates``.
    """
    oid_field = info.get("objectIdField", "OBJECTID")
    date_fields = [
        f["name"] for f in info.get("fields", []) if f.get("type") == "esriFieldTypeDate"
    ]
    next_oid = max((r["attributes"].get(oid_field) or 0) for r in records) + 1 if records else 1
    out = []
    for record in records:
        attributes = record.get("attributes") or {}
        iso = [f for f in date_fields if isinstance(attributes.get(f), str)]
        if iso:
            record = copy.deepcopy(record)
            for name in iso:
                ts = datetime.fromisoformat(attributes[name].replace("Z", "+00:00"))
                record["attributes"][name] = int((ts - _EPOCH) / timedelta(milliseconds=1))
            record["attributes"][oid_field] = next_oid
            next_oid += 1
        out.append(record)
    return out
