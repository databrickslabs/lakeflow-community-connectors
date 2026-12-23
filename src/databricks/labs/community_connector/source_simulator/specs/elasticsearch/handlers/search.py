"""Custom simulator handlers for the Elasticsearch REST API.

Elasticsearch takes search parameters (PIT id, sort, ``search_after``,
query) in the JSON body, which the declarative param-role pipeline can't
model. These handlers emulate the subset the connector uses:

* ``GET  /_resolve/index/{expression}`` lists indices, aliases and data
  streams from ``corpus/_cluster.json`` (hidden entries only when
  ``expand_wildcards`` includes ``hidden``/``all``).
* ``GET  /{target}/_mapping`` returns the mapping of every concrete index
  behind an index, alias or data stream.
* ``POST /{target}/_pit`` / ``DELETE /_pit`` open and close a point in time.
  Simulated PIT ids encode the target. Live PIT ids (record-mode
  validation) are opaque, so the target of the most recently opened PIT is
  used for them.
* ``POST /_search`` (PIT) and ``POST /{target}/_search`` sort, filter by
  ``exists`` and page with ``search_after``. Documents come from
  ``corpus/<concrete index>.json`` as ``{"_id", "_source"}``. Sorting on a
  ``date`` / ``date_nanos`` field appends a few clones dated a year ahead,
  so the connector's ``_init_time`` cap is exercised (the equivalent of the
  declarative ``synthesize_future_records`` directive).

  An index entry in ``corpus/_cluster.json`` with ``sim_shard_failures``
  (a list of Elasticsearch shard-failure objects) makes every search on it
  report those shards as failed, with the hits of the other shards. Tests
  set it on a loaded corpus; the committed corpus has none.
"""

from __future__ import annotations

import base64
import copy
import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_FUTURE_RECORDS = 3
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ISO_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:[.,](\d+))?)?)?"
    r"\s*(Z|z|[+-]\d{2}:?\d{2})?$"
)

# Target of the most recently opened PIT, for opaque (live) PIT ids.
_LAST_PIT_TARGET: dict[str, str] = {}


# --------------------------------------------------------------------------- #
# Endpoints
# --------------------------------------------------------------------------- #


def resolve_index(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    cluster = _cluster(corpus)
    expand = _query(prep).get("expand_wildcards", "open")
    show_hidden = "hidden" in expand or "all" in expand
    indices = [
        {k: v for k, v in entry.items() if k != "mappings"}
        for entry in cluster["indices"]
        if show_hidden or "hidden" not in (entry.get("attributes") or [])
    ]
    return _response(
        prep,
        200,
        {
            "indices": indices,
            "aliases": cluster.get("aliases") or [],
            "data_streams": cluster.get("data_streams") or [],
        },
    )


def get_mapping(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    target = _path_segment(prep, 0)
    concrete = _concrete_indices(corpus, target)
    if not concrete:
        return _not_found(prep, target)
    by_name = {e["name"]: e for e in _cluster(corpus)["indices"]}
    return _response(prep, 200, {i: {"mappings": by_name[i]["mappings"]} for i in concrete})


def open_pit(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    target = _path_segment(prep, 0)
    if not _concrete_indices(corpus, target):
        return _not_found(prep, target)
    _LAST_PIT_TARGET["target"] = target
    pit_id = base64.urlsafe_b64encode(json.dumps({"sim_target": target}).encode()).decode()
    return _response(
        prep,
        200,
        {"id": pit_id, "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0}},
    )


def close_pit(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    return _response(prep, 200, {"succeeded": True, "num_freed": 1})


def search_pit(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    body = _body(prep)
    pit_id = (body.get("pit") or {}).get("id")
    if not pit_id:
        return _error(prep, 400, "parsing_exception", "PIT search requires a pit id")
    target = _decode_pit(pit_id) or _LAST_PIT_TARGET.get("target")
    if not target:
        return _error(prep, 404, "search_context_missing_exception", "No search context found")
    payload = _search(corpus, target, body)
    payload["pit_id"] = pit_id
    return _response(prep, 200, payload)


def search_index(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    target = _path_segment(prep, 0)
    if not _concrete_indices(corpus, target):
        return _not_found(prep, target)
    return _response(prep, 200, _search(corpus, target, _body(prep)))


# --------------------------------------------------------------------------- #
# Search emulation
# --------------------------------------------------------------------------- #


def _search(corpus: Any, target: str, body: dict) -> dict:
    sort = [_sort_clause(s) for s in body.get("sort") or [{"_shard_doc": "asc"}]]
    concrete = _concrete_indices(corpus, target)
    properties = _merged_properties(corpus, concrete)

    docs: list[tuple[int, str, dict]] = []  # (shard_doc, index, doc)
    for idx_no, index in enumerate(concrete):
        for pos, doc in enumerate(corpus.get(index) or []):
            docs.append(((idx_no << 32) | pos, index, doc))
    lead_field = sort[0][0]
    if _field_type(properties, lead_field) in ("date", "date_nanos"):
        docs = _augment_with_future(docs, lead_field)

    exists = ((body.get("query") or {}).get("exists") or {}).get("field")
    if exists:
        docs = [d for d in docs if _get(d[2]["_source"], exists) is not None]

    rows = []
    for shard_doc, index, doc in docs:
        values = [
            shard_doc if field == "_shard_doc" else _sort_value(doc, field, properties)
            for field, _ in sort
        ]
        rows.append((values, index, doc))
    for pos in reversed(range(len(sort))):
        reverse = sort[pos][1] == "desc"
        rows.sort(key=lambda r, p=pos: _orderable(r[0][p]), reverse=reverse)

    search_after = body.get("search_after")
    if search_after is not None:
        rows = [r for r in rows if _after(r[0], search_after, sort)]

    size = int(body.get("size", 10))
    want_source = body.get("_source", True) is not False
    hits = []
    for values, index, doc in rows[:size]:
        hit = {"_index": index, "_id": doc["_id"], "_score": None}
        if want_source:
            hit["_source"] = doc["_source"]
        hit["sort"] = values
        hits.append(hit)
    return {
        "took": 1,
        "timed_out": False,
        "_shards": _shards(corpus, concrete),
        "hits": {"max_score": None, "hits": hits},
    }


def _shards(corpus: Any, concrete: list[str]) -> dict:
    by_name = {e["name"]: e for e in _cluster(corpus)["indices"]}
    failures = [f for i in concrete for f in by_name[i].get("sim_shard_failures") or []]
    total = len(concrete) + len(failures)
    return {
        "total": total,
        "successful": total - len(failures),
        "skipped": 0,
        "failed": len(failures),
        **({"failures": failures} if failures else {}),
    }


def _sort_clause(item: Any) -> tuple[str, str]:
    if isinstance(item, str):
        return item, "asc"
    field, spec = next(iter(item.items()))
    order = spec.get("order", "asc") if isinstance(spec, dict) else spec
    return field, str(order).lower()


def _orderable(value: Any) -> tuple:
    # None sorts last ascending (ES ``missing: _last``); keep types comparable.
    if value is None:
        return (2, 0)
    if isinstance(value, (int, float)):
        return (0, value)
    return (1, str(value))


def _after(values: list, search_after: list, sort: list[tuple[str, str]]) -> bool:
    for value, after, (_, order) in zip(values, search_after, sort):
        a, b = _orderable(value), _orderable(after)
        if a == b:
            continue
        return a > b if order == "asc" else a < b
    return False


def _augment_with_future(docs: list, field: str) -> list:
    if not docs:
        return docs
    _, index, template = docs[-1]
    base = datetime.now(timezone.utc) + timedelta(days=365)
    extra = []
    for i in range(_FUTURE_RECORDS):
        clone = copy.deepcopy(template)
        clone["_id"] = f"{template['_id']}-future-{i}"
        _set(clone["_source"], field, (base + timedelta(minutes=i)).isoformat())
        extra.append(((1 << 40) + i, index, clone))
    return docs + extra


def _sort_value(doc: dict, field: str, properties: dict) -> Any:
    value = _get(doc["_source"], field)
    if isinstance(value, list):
        value = value[0] if value else None
    field_type = _field_type(properties, field)
    if value is None or field_type not in ("date", "date_nanos"):
        return value
    nanos = _to_epoch_nanos(value, _field_format(properties, field))
    return nanos if field_type == "date_nanos" else nanos // 1_000_000


def _to_epoch_nanos(value: Any, fmt: str) -> int:
    seconds_unit = "epoch_second" in fmt and "epoch_millis" not in fmt
    if isinstance(value, (int, float)) or re.fullmatch(r"-?\d+(\.\d+)?", str(value)):
        number = float(value)
        return int(number * (1_000_000_000 if seconds_unit else 1_000_000))
    m = _ISO_RE.match(str(value).strip())
    if not m:
        raise ValueError(f"unparseable date {value!r}")
    year, month, day, hour, minute, sec, frac, tz = m.groups()
    dt = datetime(
        int(year), int(month), int(day), int(hour or 0), int(minute or 0), int(sec or 0),
        tzinfo=timezone.utc,
    )
    if tz and tz not in ("Z", "z"):
        sign = 1 if tz[0] == "+" else -1
        digits = tz[1:].replace(":", "")
        dt -= sign * timedelta(hours=int(digits[:2]), minutes=int(digits[2:4] or 0))
    whole = int((dt - _EPOCH).total_seconds())
    return whole * 1_000_000_000 + int((frac or "0")[:9].ljust(9, "0"))


# --------------------------------------------------------------------------- #
# Corpus / mapping helpers
# --------------------------------------------------------------------------- #


def _cluster(corpus: Any) -> dict:
    return corpus.get("_cluster") or {"indices": [], "aliases": [], "data_streams": []}


def _concrete_indices(corpus: Any, target: str) -> list[str]:
    cluster = _cluster(corpus)
    names = [e["name"] for e in cluster["indices"]]
    if target in names:
        return [target]
    for alias in cluster.get("aliases") or []:
        if alias["name"] == target:
            return list(alias["indices"])
    for stream in cluster.get("data_streams") or []:
        if stream["name"] == target:
            return list(stream["backing_indices"])
    return []


def _merged_properties(corpus: Any, concrete: list[str]) -> dict:
    """Top-level properties of the indices, the last index winning per field.

    Simpler than Elasticsearch: types aren't widened, and ``_sort_value``
    ignores ``numeric_type``. An alias over a ``date_nanos`` index followed by
    a ``date`` index therefore sorts in millis here, where Elasticsearch (and
    the connector's merged mapping) uses nanos. Scenario tests that need
    widened sorting must list the widest index last.
    """
    by_name = {e["name"]: e for e in _cluster(corpus)["indices"]}
    merged: dict = {}
    for name in concrete:
        merged.update((by_name[name].get("mappings") or {}).get("properties") or {})
    return merged


def _field_mapping(properties: dict, path: str) -> dict:
    current: Any = {"properties": properties}
    for part in path.split("."):
        current = (current.get("properties") or {}).get(part) or (current.get("fields") or {}).get(
            part
        )
        if not isinstance(current, dict):
            return {}
    return current


def _field_type(properties: dict, path: str) -> str | None:
    return _field_mapping(properties, path).get("type")


def _field_format(properties: dict, path: str) -> str:
    return str(_field_mapping(properties, path).get("format", ""))


def _get(source: dict, path: str) -> Any:
    if path in source:
        return source[path]
    head, _, rest = path.partition(".")
    child = source.get(head)
    if rest and isinstance(child, dict):
        return _get(child, rest)
    # Dotted keys (``{"a.b": 1}``) are equivalent to nested objects.
    for key, value in source.items():
        if "." in key and path.startswith(key + ".") and isinstance(value, dict):
            return _get(value, path[len(key) + 1 :])
    return None


def _set(source: dict, path: str, value: Any) -> None:
    parts = path.split(".")
    for part in parts[:-1]:
        source = source.setdefault(part, {})
    source[parts[-1]] = value


# --------------------------------------------------------------------------- #
# Request / response helpers
# --------------------------------------------------------------------------- #


def _decode_pit(pit_id: str) -> str | None:
    try:
        padded = pit_id + "=" * (-len(pit_id) % 4)
        decoded = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
    except (ValueError, UnicodeDecodeError):
        return None
    return decoded.get("sim_target") if isinstance(decoded, dict) else None


def _path_segment(prep: PreparedRequest, pos: int) -> str:
    segments = [s for s in urlsplit(prep.url).path.split("/") if s]
    return unquote(segments[pos]) if len(segments) > pos else ""


def _query(prep: PreparedRequest) -> dict[str, str]:
    return {k: v[-1] for k, v in parse_qs(urlsplit(prep.url).query).items()}


def _body(prep: PreparedRequest) -> dict:
    raw = prep.body
    if not raw:
        return {}
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _not_found(prep: PreparedRequest, target: str) -> Response:
    return _error(prep, 404, "index_not_found_exception", f"no such index [{target}]")


def _error(prep: PreparedRequest, status: int, err_type: str, reason: str) -> Response:
    return _response(
        prep, status, {"error": {"type": err_type, "reason": reason}, "status": status}
    )


def _response(prep: PreparedRequest, status: int, payload: dict) -> Response:
    rec = ResponseRecord(
        status_code=status,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps(payload, ensure_ascii=False),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)
