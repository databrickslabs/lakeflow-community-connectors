"""Custom simulator handler for LanceDB's ``POST /v1/table/{name}/query/``.

Emulates the plain-scan query the connector sends (``"vector": {}``):

* ``filter`` — an AND of parenthesized ``<column> <op> <literal>`` clauses
  (``>``, ``>=``, ``<``, ``<=``, ``=``, ``!=``); numbers bare, strings quoted.
  Like the live service, a timestamp column needs a typed literal
  (``updated_at > timestamp '2024-01-18T14:06:20+00:00'``) and compares as an
  instant, and a plain quoted string against a number or timestamp column is
  answered with HTTP 400 (``could not convert to literal of type ...``), as is
  any filter the handler cannot parse.
* rows are returned in ``_rowid`` order, at most ``k`` of them.
* ``columns.column_names`` projects the answer; ``_rowid`` is added when
  ``with_row_id`` is set.

The answer is an Arrow IPC *file* with the table's ``describe`` schema (from the
``describe_<table>`` corpus) and ``Content-Type:
application/vnd.apache.arrow.file`` — the same shape the live service sends, so
the connector's Arrow decoding and timestamp handling run in simulate mode.
"""

from __future__ import annotations

import base64
import datetime
import io
import json
import re
from typing import Any, Dict, List
from urllib.parse import urlsplit

import pyarrow as pa  # pylint: disable=import-error  # not in the CI pylint lock
from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_PATH_RE = re.compile(r"/v1/table/(?P<table>[^/]+)/query/?$")
_CLAUSE_RE = re.compile(
    r"^\s*(?P<col>[A-Za-z_][A-Za-z0-9_.]*)\s*(?P<op>>=|<=|!=|=|>|<)\s*"
    r"(?P<lit>(?:(?:timestamp|date)\s+)?'(?:[^']|'')*'|-?\d+(?:\.\d+)?|true|false)\s*$",
    re.IGNORECASE,
)
_OPS = {
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
    "=": lambda a, b: a == b,
    "!=": lambda a, b: a != b,
}


class _BadFilter(ValueError):
    pass


def serve_query(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    """Filter, order, limit and project the corpus; answer in Arrow IPC."""
    match = _PATH_RE.search(urlsplit(prep.url or "").path)
    table = match.group("table") if match else ""
    records = corpus.get(table)
    describe = corpus.get(f"describe_{table}")
    if isinstance(records, list):
        _assign_unique_rowids(records)
    if not isinstance(records, list) or not isinstance(describe, dict):
        return _json_response(prep, 404, {"error": f"Table not found: {table}"})

    body = _json_body(prep)
    if "vector" not in body or "k" not in body:
        return _json_response(prep, 400, {"error": "missing field `vector` or `k` in query body"})

    fields = describe["schema"]["fields"]
    ts_columns = {
        f["name"] for f in fields if str(f["type"].get("type", "")).lower().startswith("timestamp")
    }
    try:
        clauses = _parse_filter(body.get("filter"))
    except _BadFilter as exc:
        return _json_response(prep, 400, {"error": f"Invalid filter: {exc}"})

    rows = [r for r in records if all(_matches(r, c, ts_columns) for c in clauses)]
    rows.sort(key=lambda r: r["_rowid"])
    rows = rows[: int(body["k"])]

    wanted = (body.get("columns") or {}).get("column_names")
    out_fields = [f for f in fields if not wanted or f["name"] in wanted]
    if body.get("with_row_id"):
        out_fields.append({"name": "_rowid", "type": {"type": "uint64"}, "nullable": True})
    return _arrow_response(prep, rows, out_fields)


_COUNT_PATH_RE = re.compile(r"/v1/table/(?P<table>[^/]+)/count_rows/?$")


def serve_count_rows(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    """``POST .../count_rows/``: the number of corpus rows matching ``predicate``,
    answered as a bare JSON integer like the live service.  ``version`` is
    accepted and ignored (the corpus is a single version)."""
    match = _COUNT_PATH_RE.search(urlsplit(prep.url or "").path)
    table = match.group("table") if match else ""
    records = corpus.get(table)
    describe = corpus.get(f"describe_{table}")
    if isinstance(records, list):
        _assign_unique_rowids(records)
    if not isinstance(records, list) or not isinstance(describe, dict):
        return _json_response(prep, 404, {"error": f"Table not found: {table}"})
    ts_columns = {
        f["name"]
        for f in describe["schema"]["fields"]
        if str(f["type"].get("type", "")).lower().startswith("timestamp")
    }
    try:
        clauses = _parse_filter(_json_body(prep).get("predicate"))
    except _BadFilter as exc:
        return _json_response(prep, 400, {"error": f"Invalid filter: {exc}"})
    count = sum(1 for r in records if all(_matches(r, c, ts_columns) for c in clauses))
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps(count),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


# ----- filter evaluation -----------------------------------------------------


def _parse_filter(expr: str | None) -> List[tuple]:
    if not expr:
        return []
    inner = _strip_outer_parens(expr.strip())
    parts = _split_top_level_and(inner)
    if len(parts) > 1:
        return [c for part in parts for c in _parse_filter(part)]
    m = _CLAUSE_RE.match(inner)
    if not m:
        raise _BadFilter(f"unsupported clause {expr!r}")
    return [(m.group("col"), m.group("op"), _literal(m.group("lit")))]


def _strip_outer_parens(expr: str) -> str:
    """Remove parentheses that wrap the whole expression (not ``(a) AND (b)``)."""
    while expr.startswith("(") and expr.endswith(")"):
        depth, quoted = 0, False
        for i, ch in enumerate(expr):
            if ch == "'":
                quoted = not quoted
            elif not quoted and ch == "(":
                depth += 1
            elif not quoted and ch == ")":
                depth -= 1
                if depth == 0 and i != len(expr) - 1:
                    return expr
        expr = expr[1:-1].strip()
    return expr


def _split_top_level_and(expr: str) -> List[str]:
    parts, depth, quoted, start, i = [], 0, False, 0, 0
    while i < len(expr):
        ch = expr[i]
        if ch == "'":
            quoted = not quoted
        elif not quoted and ch == "(":
            depth += 1
        elif not quoted and ch == ")":
            depth -= 1
        elif not quoted and depth == 0 and expr[i : i + 5].upper() == " AND ":
            parts.append(expr[start:i])
            start = i + 5
            i += 5
            continue
        i += 1
    parts.append(expr[start:])
    return parts


class _Typed(str):
    """A ``timestamp '...'`` / ``date '...'`` literal."""


def _literal(raw: str) -> Any:
    lowered = raw.lower()
    if lowered.startswith(("timestamp", "date")):
        return _Typed(raw[raw.index("'") + 1 : -1].replace("''", "'"))
    if raw.startswith("'"):
        return raw[1:-1].replace("''", "'")
    if raw in ("true", "false"):
        return raw == "true"
    return float(raw) if "." in raw else int(raw)


def _matches(row: Dict[str, Any], clause: tuple, ts_columns: set) -> bool:
    col, op, lit = clause
    value = row.get(col)
    if value is None:
        return False
    # Like the live service: a plain quoted string is never converted to a
    # number or a timestamp; a temporal column needs a ``timestamp '...'``.
    if col in ts_columns:
        if not isinstance(lit, _Typed):
            raise _BadFilter(f"could not convert literal {lit!r} to a timestamp")
        value, lit = _to_instant(value), _to_instant(lit)
    elif isinstance(lit, str) and isinstance(value, (int, float)):
        raise _BadFilter(f"could not convert literal {lit!r} for column {col!r}")
    return _OPS[op](value, lit)


def _to_instant(value: Any) -> datetime.datetime:
    text = str(value)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed


def _assign_unique_rowids(records: List[dict]) -> None:
    """Give a repeated ``_rowid`` the next free address, in place.

    ``synthesize_future_records`` appends copies of a table's last row,
    ``_rowid`` included.  Lance gives appended rows new addresses, and the
    connector rejects a page whose ``_rowid`` does not strictly increase.
    """
    seen = set()
    next_free = max((r.get("_rowid") or 0 for r in records), default=-1) + 1
    for record in records:
        rowid = record.get("_rowid")
        if rowid is None or rowid in seen:
            record["_rowid"] = rowid = next_free
            next_free += 1
        seen.add(rowid)


# ----- Arrow encoding ----------------------------------------------------------


def _arrow_type(t: Dict[str, Any]) -> pa.DataType:
    name = str(t.get("type", "")).lower()
    if name == "fixed_size_list":
        child = (t.get("fields") or [{}])[0].get("type", {"type": "float"})
        return pa.list_(_arrow_type(child), int(t["length"]))
    if name in ("list", "large_list"):
        # Live shape: the element is ``fields[0]`` (``{"name": "item", "type": {...}}``).
        item = (t.get("fields") or [{}])[0]
        element = pa.field(
            item.get("name", "item"), _arrow_type(item.get("type", {})), item.get("nullable", True)
        )
        return pa.large_list(element) if name == "large_list" else pa.list_(element)
    if name == "struct":
        return pa.struct(
            [
                pa.field(c["name"], _arrow_type(c["type"]), c.get("nullable", True))
                for c in t.get("fields") or []
            ]
        )
    if name.startswith("timestamp"):
        # Live shape: "timestamp:us:UTC"
        parts = name.split(":")
        unit = parts[1] if len(parts) > 1 else "us"
        tz = str(t.get("type")).split(":")[2] if len(parts) > 2 else None
        return pa.timestamp(unit, tz=tz)
    return {
        "int64": pa.int64(),
        "uint64": pa.uint64(),
        "string": pa.string(),
        "utf8": pa.string(),
        "float": pa.float32(),
        "double": pa.float64(),
        "bool": pa.bool_(),
    }[name]


def _arrow_response(prep: PreparedRequest, rows: List[dict], fields: List[dict]) -> Response:
    schema = pa.schema(
        [pa.field(f["name"], _arrow_type(f["type"]), f.get("nullable", True)) for f in fields]
    )
    columns = {}
    for f in fields:
        values = [r.get(f["name"]) for r in rows]
        if str(f["type"].get("type", "")).startswith("timestamp"):
            values = [None if v is None else _to_instant(v) for v in values]
        columns[f["name"]] = values
    table = pa.Table.from_pydict(columns, schema=schema)
    sink = io.BytesIO()
    with pa.ipc.new_file(sink, schema) as writer:
        writer.write_table(table)
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/vnd.apache.arrow.file"},
        body_text=None,
        body_b64=base64.b64encode(sink.getvalue()).decode("ascii"),
        encoding=None,
        url=prep.url,
    )
    return response_from_record(rec, prep)


def _json_body(prep: PreparedRequest) -> Dict[str, Any]:
    raw = prep.body or b"{}"
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    return json.loads(raw)


def _json_response(prep: PreparedRequest, status: int, body: dict) -> Response:
    rec = ResponseRecord(
        status_code=status,
        headers={"Content-Type": "application/json"},
        body_text=json.dumps(body),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)
