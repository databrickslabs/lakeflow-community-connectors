"""OpenAPI community connector.

Reads any REST API described by an OpenAPI 3.0 / 3.1 or Swagger 2.0 document.
Each GET operation that returns a collection becomes a table. The schema comes
from the response item schema in the document. Pagination and incremental
options are declared per table, and the document is used to detect them where
it is unambiguous.

Offsets for incremental tables are ``{"cursor": <raw value>, "seen": [...]}``.
``seen`` holds digests of the records already emitted at ``cursor``. A batch
can then be cut at any record without duplicating records on the next read,
even when several records share the cursor value.
"""

import hashlib
import json
import logging
import math
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator, Optional
from urllib.parse import quote, urljoin, urlsplit

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.openapi._http import (
    AuthConfig,
    HttpClient,
    fetch_document,
    origin_of,
    redacted_url,
    validate_header_name,
)
from databricks.labs.community_connector.sources.openapi._paging import (
    PagePlan,
    PaginationOverrides,
    dig,
    link_next,
    records_at,
    resolve_plan,
    shows_next_page,
)
from databricks.labs.community_connector.sources.openapi._refs import parse_document
from databricks.labs.community_connector.sources.openapi._schema import (
    SchemaNode,
    add_string_column,
    normalize_record,
    parse_timestamp,
    project_record,
)
from databricks.labs.community_connector.sources.openapi._spec import (
    ApiSpec,
    Collection,
    path_placeholders,
)

_LOG = logging.getLogger(__name__)

DEFAULT_MAX_RECORDS_PER_BATCH = 10000
DEFAULT_MAX_PAGES = 1000
DEFAULT_TIMEOUT_SECONDS = 60
DEFAULT_MAX_RETRIES = 5
# Pages that only repeat records already read are allowed this many times max_pages per
# read. Advancing pages are what max_pages bounds, because a read stops after them.
_TIE_PAGE_FACTOR = 10
# A row that changes again at the same cursor value is re-emitted by this many reads in a
# row; the next read treats the change as seen and warns.
_CHANGE_REEMITS = 2
# Boundary entries carry 64-bit digests: a tie group is far smaller than the collision bound.
_ENTRY_DIGEST_CHARS = 16
# Count of a row that has been warned about: its changes are no longer re-emitted.
_CHANGE_WARNED = _CHANGE_REEMITS + 1
INGESTION_TYPES = ("snapshot", "cdc", "append")
# Primary key of a snapshot table that has none of its own. See _row_key.
ROW_KEY_COLUMN = "_row_key"
_AUTH_TYPES = ("none", "bearer", "basic", "api_key")
_QUERY_KEY_WARNING = (
    "api_key_in=query sends the API key in the request URL, where proxies, load balancers and "
    "server access logs can keep it. Use api_key_in=header wherever the API accepts the key in "
    "a header. The connector keeps the key out of its own errors and logs."
)
_TABLE_OPTION_KEYS = frozenset(
    {
        "path_params",
        "query_params",
        "records_path",
        "pagination",
        "page_param",
        "page_size_param",
        "page_size",
        "start_page",
        "offset_param",
        "limit_param",
        "pagination_cursor_param",
        "next_cursor_path",
        "next_url_path",
        "ingestion_type",
        "primary_keys",
        "cursor_field",
        "cursor_param",
        "cursor_lookback_seconds",
        "start_cursor",
        "max_records_per_batch",
        "digest_exclude",
        "allow_empty_snapshot",
    }
)


# ---------------------------------------------------------------------------
# Option parsing. Every value is validated once, and a bad value raises
# ValueError naming the option. Nothing is clamped or defaulted silently.
# ---------------------------------------------------------------------------


def _text(options: dict, key: str) -> str:
    value = options.get(key)
    return value.strip() if isinstance(value, str) else ""


def _int(options: dict, key: str, default: Optional[int], minimum: int) -> Optional[int]:
    raw = options.get(key)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(str(raw).strip())
    except ValueError:
        raise ValueError(f"Invalid {key}={raw!r}: expected an integer.") from None
    if value < minimum:
        raise ValueError(f"Invalid {key}={raw!r}: must be >= {minimum}.")
    return value


def _flag(options: dict, key: str) -> bool:
    raw = options.get(key)
    if raw is None or str(raw).strip() == "":
        return False
    value = str(raw).strip().lower()
    if value in ("true", "false"):
        return value == "true"
    raise ValueError(f"Invalid {key}={raw!r}: expected true or false.")


def _choice(options: dict, key: str, choices: tuple, default: str) -> str:
    value = _text(options, key) or default
    if value not in choices:
        raise ValueError(f"Invalid {key}={value!r}: expected one of {', '.join(choices)}.")
    return value


def _json_object(options: dict, key: str) -> dict:
    raw = _text(options, key)
    if not raw:
        return {}
    try:
        value = json.loads(raw)
    except ValueError:
        raise ValueError(f"Invalid {key}: expected a JSON object.") from None
    if not isinstance(value, dict):
        raise ValueError(f"Invalid {key}: expected a JSON object.")
    return value


def _stringify(key: str, name: str, value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (str, int, float)):
        return str(value)
    raise ValueError(f"Invalid {key}: the value of {name!r} must be a string, number or boolean.")


@dataclass(frozen=True)
class _Connection:
    spec_url: str
    spec_json: str
    base_url: str
    auth: AuthConfig
    timeout: int
    max_retries: int
    extra_headers: dict
    max_pages: int


def _parse_connection(options: dict) -> _Connection:
    spec_url = _text(options, "spec_url")
    spec_json = options.get("spec_json") if isinstance(options.get("spec_json"), str) else ""
    if not spec_url and not spec_json.strip():
        raise ValueError(
            "Set spec_url (the URL of the OpenAPI or Swagger document) or spec_json "
            "(the document inline)."
        )
    base_url = _text(options, "base_url").rstrip("/")
    if base_url:
        parts = urlsplit(base_url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError(f"Invalid base_url={base_url!r}: expected an absolute http(s) URL.")

    auth_type = _choice(options, "auth_type", _AUTH_TYPES, "none")
    auth = _parse_auth(options, auth_type)

    extra = _json_object(options, "extra_headers")
    extra_headers: dict[str, str] = {}
    for name, value in extra.items():
        if not validate_header_name(str(name)):
            raise ValueError(f"Invalid extra_headers: {name!r} is not a valid HTTP header name.")
        text = _stringify("extra_headers", str(name), value)
        if "\r" in text or "\n" in text:
            raise ValueError(f"Invalid extra_headers: the value of {name!r} contains a line break.")
        extra_headers[str(name)] = text

    # Credentials and extra_headers go only to base_url. The document's server list is
    # not a safe answer: a pipeline option can point spec_url at a document that names
    # its own host, so the connection must name the host itself.
    if (auth.auth_type != "none" or extra_headers) and not base_url:
        raise ValueError(
            "Option 'base_url' is required when auth_type or extra_headers is set: it names "
            "the host that receives the credentials and extra_headers."
        )
    if (auth.auth_type != "none" or extra_headers) and urlsplit(base_url).scheme != "https":
        raise ValueError("Option 'base_url' must be https when auth_type or extra_headers is set.")

    return _Connection(
        spec_url=spec_url,
        spec_json=spec_json,
        base_url=base_url,
        auth=auth,
        timeout=_int(options, "timeout_seconds", DEFAULT_TIMEOUT_SECONDS, 1),
        max_retries=_int(options, "max_retries", DEFAULT_MAX_RETRIES, 0),
        extra_headers=extra_headers,
        max_pages=_int(options, "max_pages", DEFAULT_MAX_PAGES, 1),
    )


def _parse_auth(options: dict, auth_type: str) -> AuthConfig:
    if auth_type == "bearer":
        return AuthConfig(auth_type=auth_type, token=_required(options, "token", auth_type))
    if auth_type == "basic":
        return AuthConfig(
            auth_type=auth_type,
            username=_required(options, "username", auth_type),
            password=_required(options, "password", auth_type, strip=False),
        )
    if auth_type == "api_key":
        name = _text(options, "api_key_name") or "X-API-Key"
        location = _choice(options, "api_key_in", ("header", "query"), "header")
        if location == "header" and not validate_header_name(name):
            raise ValueError(f"Invalid api_key_name={name!r}: not a valid HTTP header name.")
        return AuthConfig(
            auth_type=auth_type,
            api_key=_required(options, "api_key", auth_type),
            api_key_name=name,
            api_key_in=location,
        )
    return AuthConfig(auth_type="none")


def _required(options: dict, key: str, auth_type: str, strip: bool = True) -> str:
    value = options.get(key)
    text = value.strip() if strip and isinstance(value, str) else value
    if not isinstance(text, str) or not text:
        raise ValueError(f"{key} is required when auth_type is {auth_type}.")
    return text


@dataclass(frozen=True)
class _TableOptions:
    path_params: dict
    query_params: dict
    records_path: str
    pagination: PaginationOverrides
    ingestion_type: str
    primary_keys: Optional[tuple]
    cursor_field: str
    cursor_param: str
    lookback_seconds: int
    start_cursor: str
    max_records: int
    digest_exclude: tuple
    allow_empty_snapshot: bool


# The framework passes the connection options and its own keys in the table
# options dict too, so these names are expected there and are not reported.
_NOT_TABLE_OPTION_KEYS = frozenset(
    {
        "spec_url",
        "spec_json",
        "base_url",
        "auth_type",
        "token",
        "username",
        "password",
        "api_key",
        "api_key_name",
        "api_key_in",
        "extra_headers",
        "timeout_seconds",
        "max_retries",
        "max_pages",
        "tableName",
        "tableNameList",
        "tableConfigs",
        "isDeleteFlow",
        "namespacePrefix",
    }
)


def _parse_table_options(options: dict) -> _TableOptions:
    unknown = sorted(set(options) - _TABLE_OPTION_KEYS - _NOT_TABLE_OPTION_KEYS)
    if unknown:
        _LOG.warning("Ignoring unknown table option(s): %s", ", ".join(unknown))
    pagination = PaginationOverrides(
        style=_text(options, "pagination"),
        page_param=_text(options, "page_param"),
        page_size_param=_text(options, "page_size_param"),
        page_size=_int(options, "page_size", None, 1),
        start_page=_int(options, "start_page", None, 0),
        offset_param=_text(options, "offset_param"),
        limit_param=_text(options, "limit_param"),
        cursor_param=_text(options, "pagination_cursor_param"),
        next_cursor_path=_text(options, "next_cursor_path"),
        next_url_path=_text(options, "next_url_path"),
    )
    ingestion = _text(options, "ingestion_type")
    if ingestion and ingestion not in INGESTION_TYPES:
        raise ValueError(
            f"Invalid ingestion_type={ingestion!r}: expected one of {', '.join(INGESTION_TYPES)}."
        )
    keys_text = _text(options, "primary_keys")
    primary_keys = (
        tuple(k.strip() for k in keys_text.split(",") if k.strip()) if keys_text else None
    )
    start_cursor = _text(options, "start_cursor")
    return _TableOptions(
        path_params={
            str(k): _stringify("path_params", str(k), v)
            for k, v in _json_object(options, "path_params").items()
        },
        query_params={
            str(k): _stringify("query_params", str(k), v)
            for k, v in _json_object(options, "query_params").items()
        },
        records_path=_text(options, "records_path"),
        pagination=pagination,
        ingestion_type=ingestion,
        primary_keys=primary_keys,
        cursor_field=_text(options, "cursor_field"),
        cursor_param=_text(options, "cursor_param"),
        lookback_seconds=_int(options, "cursor_lookback_seconds", 0, 0),
        start_cursor=start_cursor,
        max_records=_int(options, "max_records_per_batch", DEFAULT_MAX_RECORDS_PER_BATCH, 1),
        digest_exclude=tuple(
            name.strip() for name in _text(options, "digest_exclude").split(",") if name.strip()
        ),
        allow_empty_snapshot=_flag(options, "allow_empty_snapshot"),
    )


# ---------------------------------------------------------------------------
# Cursor values. Timestamps compare as timezone-aware datetimes, never as
# strings, so "+05:30" and "Z" offsets order correctly. Numbers compare exactly,
# so integer ids above 2**53 keep their order.
# ---------------------------------------------------------------------------


def _cursor_key(value: Any) -> tuple:
    """Sort key for a cursor value. Numbers sort before timestamps across kinds.

    Callers must not compare keys of different kinds: the kind tag decides the
    order, not the value, so a mixed read would silently treat every record as late.
    """
    if value is None or isinstance(value, bool):
        raise ValueError(f"cursor value {value!r} is not usable")
    if isinstance(value, (int, float)):
        return (0, _finite(value))
    if isinstance(value, str):
        parsed = parse_timestamp(value)
        if parsed is not None:
            return (1, parsed)
        number = _numeric_text(value.strip())
        if number is not None:
            return (0, number)
    raise ValueError(f"cursor value {value!r} is neither an ISO 8601 timestamp nor a number")


def _finite(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"cursor value {value!r} is not a finite number")
    return value


def _numeric_text(text: str) -> Any:
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return _finite(float(text))
    except ValueError:
        return None


def _single_cursor_kind(table: "_Table", kind: Optional[int], ckey: tuple) -> int:
    """The one cursor kind every record must have. Keys of different kinds order by
    kind, not value, so mixing them would classify every record as late or new
    without any error."""
    if kind is None:
        return ckey[0]
    if ckey[0] != kind:
        raise ValueError(
            f"{table.name}: cursor_field {table.cursor_field!r} mixes timestamps and numbers, "
            "which cannot be compared; the cursor must be one kind"
        )
    return kind


def _since_value(raw: Any, lookback_seconds: int) -> Any:
    """The cursor sent to the server. Lookback is applied to the request, never stored."""
    if raw is None or lookback_seconds == 0:
        return raw
    key = _cursor_key(raw)
    if key[0] != 1:
        raise ValueError("cursor_lookback_seconds applies only to timestamp cursors")
    moment = key[1] - timedelta(seconds=lookback_seconds)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _digest(record: Any) -> str:
    encoded = json.dumps(_canonical(record), sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:32]


def _canonical(value: Any) -> Any:
    """Make equal values serialize equally: integral floats become ints (the schema
    maps both to the same column type). Non-finite floats stay floats, which JSON
    writes as NaN and Infinity, so they cannot collide with the strings "nan" or "inf"."""
    if isinstance(value, float):
        return int(value) if math.isfinite(value) and value.is_integer() else value
    if isinstance(value, dict):
        return {str(k): _canonical(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_canonical(v) for v in value]
    return value


def _row_key(record: Any, seen_counts: dict[str, int]) -> str:
    """Whole-row identity: a sha256 of the record, then ``:<n>`` for the n-th identical
    record of the same read. Duplicates stay distinct, and the key is stable while the
    source keeps the same multiset of rows."""
    if not isinstance(record, dict):
        raise ValueError(f"expected a JSON object record, got {type(record).__name__}")
    encoded = json.dumps(_canonical(record), sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    ordinal = seen_counts.get(digest, 0)
    seen_counts[digest] = ordinal + 1
    return f"{digest}:{ordinal}"


def _entry(table: "_Table", record: dict) -> str:
    """One boundary entry. A cdc entry is ``<row>:<content>``, so the same row with changed
    content is a different entry and the connector can tell it is a new version. Both parts
    are short digests: the offset carries one entry per record at the cursor value. Other
    tables keep the identity alone, because they cannot update a row."""
    projected = project_record(table.node, record)
    content = {k: v for k, v in projected.items() if k not in table.digest_exclude}
    if table.primary_keys:
        row = _digest([projected.get(k) for k in table.primary_keys])
    else:
        row = _digest(content)
    row = row[:_ENTRY_DIGEST_CHARS]
    if table.ingestion_type != "cdc":
        return row
    return f"{row}:{_digest(content)[:_ENTRY_DIGEST_CHARS]}"


def _row_of(entry: str) -> str:
    """The row part of a boundary entry written by _entry."""
    return entry.split(":", 1)[0]


class _Walk:
    """One incremental read: where the cursor stands and what the read has emitted.

    ``boundary`` counts the entries of the records emitted at ``best_key``, the same
    counts the stored offset keeps, so a record is emitted only as often as it has been
    seen. ``seen_here`` counts what this read has observed at that value.

    The recheck state is per row: ``rechecks_in[row]`` counts the reads in a row at this
    cursor value that re-emitted that row's changed version, up to ``_CHANGE_WARNED``.
    """

    def __init__(
        self,
        table: "_Table",
        raw: Any,
        key: Optional[tuple],
        stored: list,
        cap: tuple,
        rechecks: Optional[dict] = None,
    ):
        self.table = table
        self.best_raw = raw
        self.best_key = key
        self.boundary = Counter(stored)
        self.idents = (
            {_row_of(entry) for entry in stored} if table.ingestion_type == "cdc" else set()
        )
        self.seen_here: Counter = Counter()
        self.cap = cap
        self.kind = key[0] if key is not None else None
        self.previous_key: Optional[tuple] = None
        self.batch: list[dict] = []
        self.emitted: set[str] = set()
        self.advancing = 0
        self.moves = 0
        self.move_requests = 0
        self.tie_requests = 0
        self.finished = False
        self.limit_hit = False
        self.rechecks_stored = dict(rechecks or {})
        self.rechecks_in = dict(rechecks or {})
        # Rows emitted at the current cursor value by this read. A restart after a page
        # moves the cursor re-reads them, and a second version of one must not reach the batch.
        self.emitted_rows: set[str] = set()
        self.changed: dict[str, int] = {}
        self.batch_position: dict[str, int] = {}
        # Batch position of each row this read emitted, at any cursor value.
        self.read_position: dict[str, int] = {}
        self.replaced: set[str] = set()
        self.warned_rows: set[str] = set()
        self.warned_example: Optional[dict] = None


def _emit(walk: _Walk, record: dict) -> None:
    walk.batch.append(record)
    walk.advancing += 1
    walk.emitted.add(_digest(record))


def _admit_changed(walk: _Walk, record: dict, row: str, entry: str) -> bool:
    """Whether a changed version of a row already at the boundary is emitted.

    A row is re-emitted for ``_CHANGE_REEMITS`` reads in a row at one cursor value. Then its
    changes are treated as seen, so a field that changes on every request cannot keep the
    table from converging.
    """
    if row in walk.emitted_rows:
        # A later page of this read returned a newer version of a row already in the batch
        # at this cursor value. Replace the record: if the cursor moves past this value
        # later in the read, no later read asks for the row again.
        walk.batch[walk.batch_position[row]] = record
        walk.replaced.add(row)
        walk.boundary[entry] = walk.seen_here[entry]
        return False
    count = walk.rechecks_in.get(row, 0)
    if count >= _CHANGE_REEMITS:
        walk.changed[row] = _CHANGE_WARNED
        if count == _CHANGE_REEMITS:
            walk.warned_rows.add(row)
            walk.warned_example = walk.warned_example or record
        return False
    walk.changed[row] = count + 1
    walk.replaced.add(row)
    return True


def _take(walk: _Walk, record: dict) -> None:
    """Decide whether one record of the walk is emitted, and move the boundary."""
    table = walk.table
    value = _cursor_value(table, record)
    ckey = _cursor_key_for(table, value)
    walk.kind = _single_cursor_kind(table, walk.kind, ckey)
    if walk.previous_key is not None and ckey < walk.previous_key:
        raise ValueError(
            f"{table.name}: the server returned records out of ascending "
            f"{table.cursor_field!r} order, so the read cannot be checkpointed safely. "
            "Incremental tables need a server that sorts by the cursor."
        )
    walk.previous_key = ckey
    if ckey > walk.cap:
        # Sorted ascending, so every later record is later still. Holding these back keeps
        # a future-dated value (clock skew, a sentinel) from moving the cursor past real data.
        walk.finished = True
        return
    if walk.best_key is not None and ckey < walk.best_key:
        # Behind the stored cursor. A lookback window brings these back. cdc upserts them;
        # append cannot tell them from records it already appended, so it skips them.
        if table.ingestion_type == "cdc":
            digest = _digest(record)
            if digest not in walk.emitted:
                walk.emitted.add(digest)
                row = _row_of(_entry(table, record))
                if row in walk.read_position:
                    # The walk read this row earlier in the batch; its newer version replaces it.
                    walk.batch[walk.read_position[row]] = record
                else:
                    walk.read_position[row] = len(walk.batch)
                    walk.batch.append(record)
        return
    if walk.advancing >= table.max_records:
        walk.finished = True
        return
    if walk.best_key is None or ckey > walk.best_key:
        walk.best_raw, walk.best_key = value, ckey
        walk.boundary, walk.seen_here = Counter(), Counter()
        walk.idents, walk.replaced, walk.emitted_rows = set(), set(), set()
        walk.changed, walk.rechecks_in = {}, {}
        walk.warned_rows, walk.warned_example = set(), None
        walk.batch_position = {}
        walk.moves += 1
    entry = _entry(table, record)
    walk.seen_here[entry] += 1
    if walk.seen_here[entry] <= walk.boundary[entry]:
        return
    if table.ingestion_type == "cdc":
        row = _row_of(entry)
        if row in walk.idents and not _admit_changed(walk, record, row, entry):
            return
        walk.idents.add(row)
        walk.emitted_rows.add(row)
        walk.batch_position[row] = len(walk.batch)
        walk.read_position[row] = len(walk.batch)
    walk.boundary[entry] = walk.seen_here[entry]
    _emit(walk, record)


def _pruned_boundary(walk: _Walk) -> Counter:
    """Drop the stored version of a row that was re-emitted as a newer version. A primary
    key has one version per cursor value, so the old entry is stale once the new one is
    read."""
    if not walk.replaced:
        return walk.boundary
    return Counter(
        {
            entry: count
            for entry, count in walk.boundary.items()
            if _row_of(entry) not in walk.replaced or entry in walk.seen_here
        }
    )


def _rechecks_out(walk: _Walk) -> dict:
    """The recheck counts after this read. A row that is clean in a read starts again from
    zero, except a warned row, which keeps its count until the cursor moves: a clean read of
    its stored version must not restart its budget, or a field that alternates between two
    values is re-emitted indefinitely. A cursor move clears ``changed`` and ``rechecks_in``,
    so the counts only describe the cursor value the read ends on."""
    counts = dict(walk.changed)
    for row, count in walk.rechecks_in.items():
        if count == _CHANGE_WARNED:
            counts.setdefault(row, count)
    return counts


def _batch_result(walk: _Walk, empty_end: dict) -> tuple[Iterator[dict], Optional[dict]]:
    """The records and the new offset of one incremental batch.

    A batch that moves nothing is empty, and its offset is the stored one unless the
    recheck counts changed. Late records are sent only with a batch that moves the cursor,
    because the framework rejects a batch whose offset did not advance. If the page walk
    stopped with nothing moved, the cursor value has more records than the walk may pass,
    which is an error.
    """
    if walk.advancing == 0 and walk.limit_hit:
        raise RuntimeError(
            f"{walk.table.name}: {walk.tie_requests} pages held only records already read "
            f"at cursor {walk.best_raw!r}; raise max_pages or narrow the query with "
            "query_params"
        )
    if walk.warned_rows:
        example = {k: walk.warned_example.get(k) for k in walk.table.primary_keys}
        _LOG.warning(
            "%s: %d row(s) at cursor %r changed again on every read, so the connector stopped "
            "re-reading changed rows at this cursor value after %d reads (for example "
            "primary key %s). Add the fields that change on every read to digest_exclude so "
            "the table converges. Compare two responses for the row to find them.",
            walk.table.name,
            len(walk.warned_rows),
            walk.best_raw,
            _CHANGE_REEMITS,
            json.dumps(example, sort_keys=True, default=str),
        )
    rechecks = _rechecks_out(walk)
    if walk.advancing == 0 and rechecks == walk.rechecks_stored:
        return iter(()), empty_end
    boundary = _pruned_boundary(walk)
    end: dict = {"cursor": walk.best_raw, "seen": sorted(boundary.elements())}
    if rechecks:
        end["rechecks"] = dict(sorted(rechecks.items()))
    return iter([normalize_record(walk.table.node, r) for r in walk.batch]), end


# ---------------------------------------------------------------------------
# Per-table resolution
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Table:
    name: str
    url: str
    node: SchemaNode
    records_path: str
    plan: PagePlan
    query_params: dict = field(default_factory=dict)
    ingestion_type: str = "snapshot"
    primary_keys: tuple = ()
    row_key: bool = False
    cursor_field: str = ""
    cursor_param: str = ""
    lookback_seconds: int = 0
    start_cursor: str = ""
    max_records: int = DEFAULT_MAX_RECORDS_PER_BATCH
    digest_exclude: frozenset = frozenset()
    allow_empty_snapshot: bool = False


class _Loaded:
    """Everything derived from the document, created on first use."""

    def __init__(self, spec: ApiSpec, base_url: str, http: HttpClient) -> None:
        self.spec = spec
        self.base_url = base_url
        self.http = http
        self.collections: Optional[dict[str, Collection]] = None
        self.nodes: dict[tuple[str, str], tuple[str, SchemaNode]] = {}


class OpenApiLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for any OpenAPI 3.x or Swagger 2.0 API."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._conn = _parse_connection(options)
        if self._conn.auth.auth_type == "api_key" and self._conn.auth.api_key_in == "query":
            _LOG.warning(_QUERY_KEY_WARNING)
        self._loaded: Optional[_Loaded] = None
        # Incremental reads stop at this instant, so a trigger never chases data
        # that keeps arriving while it runs.
        self._init_ts = datetime.now(timezone.utc)

    # -- document ----------------------------------------------------------

    def _load(self) -> _Loaded:
        if self._loaded is not None:
            return self._loaded
        conn = self._conn
        document_url = conn.spec_url
        if conn.spec_json.strip():
            document = parse_document(conn.spec_json, "spec_json")
        else:
            document = fetch_document(conn.spec_url, conn.timeout, conn.max_retries)
        spec = ApiSpec(
            document,
            document_url,
            loader=lambda url: fetch_document(url, conn.timeout, conn.max_retries),
        )
        # With credentials, base_url is always set (see _parse_connection), so the
        # document's servers are used only for requests that carry no credentials.
        base_url = conn.base_url or spec.default_base_url()
        http = HttpClient(base_url, conn.auth, conn.extra_headers, conn.timeout, conn.max_retries)
        self._loaded = _Loaded(spec, base_url, http)
        return self._loaded

    def _collections(self) -> dict[str, Collection]:
        loaded = self._load()
        if loaded.collections is None:
            loaded.collections = {c.name: c for c in loaded.spec.collections()}
        return loaded.collections

    # -- LakeflowConnect ---------------------------------------------------

    def list_tables(self) -> list[str]:
        return list(self._collections())

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        return self._table(table_name, table_options).node.spark_type

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        table = self._table(table_name, table_options)
        return {
            "primary_keys": list(table.primary_keys),
            "cursor_field": table.cursor_field or None,
            "ingestion_type": table.ingestion_type,
        }

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], Optional[dict]]:
        table = self._table(table_name, table_options)
        if table.ingestion_type == "snapshot":
            return self._snapshot(table), None
        return self._incremental(table, start_offset)

    # -- table resolution --------------------------------------------------

    def _table(self, table_name: str, table_options: dict[str, str]) -> _Table:
        collections = self._collections()
        if table_name not in collections:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {sorted(collections)}"
            )
        collection = collections[table_name]
        operation = collection.operation
        opts = _parse_table_options(table_options or {})

        records_path, node = self._record_node(collection, opts.records_path)
        path_values = self._path_values(operation.path, opts.path_params)
        url = self._load().base_url + operation.path
        for placeholder, value in path_values.items():
            url = url.replace("{" + placeholder + "}", quote(value, safe=""))

        query_defaults = _query_defaults(operation.parameters)
        body_types = {
            name: self._load().spec.declared_type(sub, base)
            for name, (sub, base) in self._load().spec.response_properties(operation).items()
        }
        plan = resolve_plan(opts.pagination, query_defaults, operation.response_headers, body_types)
        _check_next_paths(table_name, opts.pagination, body_types)
        ingestion, keys, cursor_field, cursor_param, start_cursor = self._incremental_settings(
            table_name, opts, node
        )
        if opts.allow_empty_snapshot and ingestion != "snapshot":
            raise ValueError(
                f"{table_name}: allow_empty_snapshot applies only to snapshot tables; "
                f"{ingestion} tables never delete rows"
            )
        if opts.digest_exclude:
            _check_digest_exclude(table_name, opts.digest_exclude, ingestion, keys, node)
        row_key = ingestion == "snapshot" and not keys
        if row_key:
            node = self._with_row_key(table_name, node)
            keys = (ROW_KEY_COLUMN,)
        managed = {plan.request_param, plan.size_param, cursor_param} - {""}
        for name in opts.query_params:
            if name in managed:
                raise ValueError(
                    f"query_params sets {name!r}, which the connector sends itself for this table"
                )
        for name, required in _required_query_names(operation.parameters):
            if required and name not in opts.query_params and name not in managed:
                raise ValueError(
                    f"{operation.method} {operation.path} requires the query parameter {name!r}; "
                    "set it in query_params"
                )

        return _Table(
            name=table_name,
            url=url,
            node=node,
            records_path=records_path,
            plan=plan,
            query_params=dict(opts.query_params),
            ingestion_type=ingestion,
            primary_keys=keys,
            row_key=row_key,
            cursor_field=cursor_field,
            cursor_param=cursor_param,
            lookback_seconds=opts.lookback_seconds,
            start_cursor=start_cursor,
            max_records=opts.max_records,
            digest_exclude=frozenset(opts.digest_exclude),
            allow_empty_snapshot=opts.allow_empty_snapshot,
        )

    @staticmethod
    def _with_row_key(table_name: str, node: SchemaNode) -> SchemaNode:
        """Add the synthetic key a snapshot without a primary key is merged by.

        The SDP snapshot apply needs a key, and an API's rows often have none.
        Records are identified by their whole content, so a field change reads as a
        delete plus an insert in SCD type 1.
        """
        if node.kind != "object":
            raise ValueError(
                f"{table_name}: the records are not JSON objects, so no primary key can be "
                "derived; set primary_keys"
            )
        if any(name == ROW_KEY_COLUMN for name, _ in node.fields):
            raise ValueError(
                f"{table_name}: the records already have a {ROW_KEY_COLUMN!r} field, which the "
                "connector needs for the row key of a table with no primary key; set "
                "primary_keys to a field that identifies a row"
            )
        return add_string_column(node, ROW_KEY_COLUMN)

    def _record_node(self, collection: Collection, records_path: str) -> tuple[str, SchemaNode]:
        if not records_path:
            # Listing already built this node; rebuilding it per table read is wasted work.
            return collection.records_path, collection.node
        loaded = self._load()
        key = (collection.name, records_path)
        if key not in loaded.nodes:
            loaded.nodes[key] = loaded.spec.record_node(collection.operation, records_path)
        return loaded.nodes[key]

    @staticmethod
    def _path_values(path: str, provided: dict) -> dict:
        placeholders = path_placeholders(path)
        missing = [p for p in placeholders if p not in provided]
        if missing:
            raise ValueError(
                f"the path {path} needs {missing}; set them in the path_params table option "
                "as a JSON object"
            )
        extra = [name for name in provided if name not in placeholders]
        if extra:
            raise ValueError(f"path_params has {extra}, which {path} does not contain")
        # quote() leaves dot segments alone, and an empty value gives "//". A server that
        # normalises either would reach an operation the spec does not list.
        unsafe = [p for p in placeholders if provided[p] in ("", ".", "..")]
        if unsafe:
            raise ValueError(f"path_params {unsafe} must not be empty, '.' or '..'")
        return {p: provided[p] for p in placeholders}

    def _incremental_settings(
        self, table_name: str, opts: _TableOptions, node: SchemaNode
    ) -> tuple[str, tuple, str, str, str]:
        cursor_field, cursor_param = opts.cursor_field, opts.cursor_param
        if cursor_param and not cursor_field:
            raise ValueError(f"{table_name}: cursor_param requires cursor_field")
        if cursor_field and not cursor_param:
            raise ValueError(
                f"{table_name}: cursor_field requires cursor_param, the query parameter the "
                "server uses to filter by the cursor; without it every run re-reads the table"
            )
        if opts.lookback_seconds and not cursor_field:
            raise ValueError(f"{table_name}: cursor_lookback_seconds requires cursor_field")
        names = [name for name, _ in node.fields]
        if cursor_field and cursor_field not in names:
            raise ValueError(
                f"{table_name}: cursor_field {cursor_field!r} is not a top-level column"
            )
        keys = (
            opts.primary_keys
            if opts.primary_keys is not None
            else (("id",) if "id" in names else ())
        )
        missing_keys = [k for k in keys if k not in names]
        if missing_keys:
            raise ValueError(
                f"{table_name}: primary key(s) {missing_keys} are not top-level columns"
            )
        start_cursor = (
            _normalize_start_cursor(table_name, opts.start_cursor) if opts.start_cursor else ""
        )

        explicit = opts.ingestion_type
        if not explicit and start_cursor and not cursor_field:
            raise ValueError(f"{table_name}: start_cursor requires cursor_field and cursor_param")
        if explicit == "snapshot" or (not explicit and not cursor_field):
            if cursor_field or opts.lookback_seconds or start_cursor:
                raise ValueError(
                    f"{table_name}: cursor options cannot be combined with ingestion_type=snapshot"
                )
            return "snapshot", tuple(keys), "", "", ""
        if explicit == "cdc" or (not explicit and keys):
            if not cursor_field or not keys:
                raise ValueError(
                    f"{table_name}: incremental (cdc) reads need cursor_field, cursor_param and "
                    "a primary key (set primary_keys)"
                )
            return "cdc", tuple(keys), cursor_field, cursor_param, start_cursor
        if explicit == "append":
            if not cursor_field:
                raise ValueError(
                    f"{table_name}: ingestion_type=append needs cursor_field and cursor_param"
                )
            if opts.lookback_seconds:
                raise ValueError(
                    f"{table_name}: cursor_lookback_seconds cannot be combined with "
                    "ingestion_type=append. A late record inside the window could not be told "
                    "apart from one already appended; use ingestion_type=cdc with primary_keys."
                )
            return "append", tuple(keys), cursor_field, cursor_param, start_cursor
        # Auto with a cursor but no primary key: snapshot, as documented.
        _LOG.warning(
            "%s: cursor options ignored because the table has no primary key; "
            "it is read as a snapshot. Set primary_keys or ingestion_type to change this.",
            table_name,
        )
        return "snapshot", tuple(keys), "", "", ""

    # -- snapshot reads ----------------------------------------------------

    def _snapshot(self, table: _Table) -> Iterator[dict]:
        # One generator per read, so the row-key ordinals count across every page of it.
        seen_counts: dict[str, int] = {}
        pages = 0
        emitted = 0
        for records, step in self._request_pages(table, None):
            for record in records:
                # Before normalize_record, which rewrites the record in place.
                if table.row_key:
                    record[ROW_KEY_COLUMN] = _row_key(
                        project_record(table.node, record), seen_counts
                    )
                emitted += 1
                yield normalize_record(table.node, record)
            pages += 1
            if step is not None and pages >= self._conn.max_pages:
                raise RuntimeError(
                    f"{table.name}: more than max_pages={self._conn.max_pages} pages; a snapshot "
                    "read would be partial, and a partial snapshot deletes the missing rows. "
                    "Raise max_pages if the table is really this large."
                )
        # An empty response is indistinguishable from an emptied source, and the snapshot
        # apply would delete every row. The table must opt in to writing an empty table.
        if emitted == 0 and not table.allow_empty_snapshot:
            raise RuntimeError(
                f"{table.name}: the snapshot read returned no records. Refusing to write an empty "
                "snapshot, which would delete every row of the target table. If the source is "
                "really empty, set allow_empty_snapshot=true for this table."
            )

    # -- incremental reads -------------------------------------------------

    def _incremental(
        self, table: _Table, start_offset: Optional[dict]
    ) -> tuple[Iterator[dict], Optional[dict]]:
        empty_end = start_offset if start_offset else {}
        offset = start_offset or {}
        raw = offset.get("cursor")
        stored = list(offset.get("seen") or [])
        if raw is None and table.start_cursor:
            raw = table.start_cursor
            stored = []
        key = _cursor_key(raw) if raw is not None else None
        if key is not None and key[0] == 1 and key[1] >= self._init_ts:
            return iter(()), empty_end

        walk = _Walk(
            table,
            raw,
            key,
            stored,
            (1, self._init_ts),
            rechecks=offset.get("rechecks"),
        )
        anchor = _since_value(raw, table.lookback_seconds)
        while self._walk_anchor(walk, anchor):
            # Restart at the new boundary rather than follow the page offset or token: rows
            # that moved while the walk ran would otherwise shift past the offset and be skipped.
            anchor = _since_value(walk.best_raw, table.lookback_seconds)
        return _batch_result(walk, empty_end)

    def _walk_anchor(self, walk: _Walk, anchor: Any) -> bool:
        """Read the pages from ``anchor``. True when the walk must restart at a new boundary.

        A page that moves the boundary ends the walk from this anchor, because the rest of
        the anchor's pages would be offsets into a list that has just changed. A page that
        only repeats the boundary's records is followed by its next page, which is the
        tie-group walk. The server lists the boundary's records first, so the occurrence
        counts start again at each anchor.
        """
        walk.previous_key = None
        walk.seen_here = Counter()
        max_pages = self._conn.max_pages
        for records, step in self._request_pages(walk.table, anchor):
            moves_before = walk.moves
            for record in records:
                _take(walk, record)
                if walk.finished:
                    return False
            if step is None:
                return False
            if walk.moves > moves_before:
                walk.move_requests += 1
                if walk.move_requests >= max_pages:
                    walk.limit_hit = True
                    return False
                return True
            walk.tie_requests += 1
            if walk.tie_requests >= max_pages * _TIE_PAGE_FACTOR:
                walk.limit_hit = True
                return False
        return False

    # -- HTTP paging -------------------------------------------------------

    def _request_pages(self, table: _Table, since: Any) -> Iterator[tuple[list, Optional[tuple]]]:
        """Each page of one walk as ``(records, next_request)``, following the server's
        next-page links. ``next_request`` is ``None`` on the last page. Callers may stop
        early, which abandons the walk."""
        http = self._load().http
        plan = table.plan
        url = table.url
        params = self._initial_params(table, since)
        previous_marker: Optional[str] = None
        while True:
            response = http.get(url, params)
            try:
                body = response.json()
            except ValueError:
                raise RuntimeError(f"GET {redacted_url(url)} did not return a JSON body") from None
            records = records_at(body, table.records_path)
            if plan.style == "none":
                found = shows_next_page(
                    body, table.records_path, response.headers.get("Link", ""), url
                )
                if found:
                    raise ValueError(
                        f"{table.name}: the response has {found}, which points to another page, "
                        "but pagination is none, so the rest of the table would be dropped. Set "
                        "pagination, and next_cursor_path or next_url_path, so every page is read."
                    )
            # An empty page ends a page-number or offset walk. A cursor or next link
            # on an empty page still leads on: some APIs return empty pages while
            # filtering, and stopping there would silently return a partial table.
            if not records and plan.style in ("page", "offset", "none"):
                return
            if records and plan.style in ("page", "offset"):
                # The whole page, not its first record: pages may start with the same row
                # when the source has duplicates.
                marker = _digest(records)
                if marker == previous_marker:
                    raise ValueError(
                        f"{table.name}: the server returned the same page twice; the "
                        f"{plan.request_param!r} parameter appears to be ignored"
                    )
                previous_marker = marker
            step = self._advance(table, body, response, url, params, records)
            if step is None and plan.style in ("cursor", "next_url"):
                found = shows_next_page(body, table.records_path, "", url)
                if found:
                    raise ValueError(
                        f"{table.name}: the response has {found}, which points to another page, "
                        f"but the next-page location {plan.next_path!r} is empty or missing, so "
                        "the walk would end here. Set next_cursor_path or next_url_path to the "
                        "property that holds the next page."
                    )
            yield records, step
            if step is None:
                return
            url, params = step

    def _initial_params(self, table: _Table, since: Any) -> dict:
        plan = table.plan
        params = dict(table.query_params)
        if plan.style == "page":
            params[plan.request_param] = str(plan.start_page)
        elif plan.style == "offset":
            params[plan.request_param] = "0"
        if plan.size_param and plan.page_size is not None:
            params[plan.size_param] = str(plan.page_size)
        if since is not None:
            params[table.cursor_param] = str(since)
        return params

    def _advance(
        self,
        table: _Table,
        body: Any,
        response: requests.Response,
        url: str,
        params: dict,
        records: list,
    ) -> Optional[tuple[str, dict]]:
        """The next request for ``table``, or ``None`` when the last page was reached."""
        plan = table.plan
        if plan.style == "none":
            return None
        if plan.style in ("page", "offset"):
            current = int(params[plan.request_param])
            step = 1 if plan.style == "page" else len(records)
            return url, {**params, plan.request_param: str(current + step)}
        if plan.style == "cursor":
            token = dig(body, plan.next_path)
            if token is None or token == "":
                return None
            if isinstance(token, bool) or not isinstance(token, (str, int)):
                raise ValueError(
                    f"{table.name}: the next cursor at {plan.next_path!r} is not a string or number"
                )
            token = str(token)
            if token == params.get(plan.request_param):
                raise ValueError(f"{table.name}: the server returned the same cursor twice")
            return url, {**params, plan.request_param: token}
        if plan.style == "next_url":
            raw = dig(body, plan.next_path)
            if not raw:
                return None
            if not isinstance(raw, str):
                raise ValueError(
                    f"{table.name}: the next URL at {plan.next_path!r} is not a string"
                )
            return self._next_url(table, url, raw)
        raw = response.headers.get("Link")
        if not raw:
            return None
        next_link = link_next(raw, url)
        return self._next_url(table, url, next_link) if next_link else None

    def _next_url(self, table: _Table, current: str, raw: str) -> tuple[str, dict]:
        target = urljoin(current, raw)
        if origin_of(target) != origin_of(self._load().base_url):
            raise ValueError(
                f"{table.name}: the server's next-page link points to another host "
                f"({redacted_url(target)}); refusing to send credentials there"
            )
        if target == current:
            raise ValueError(
                f"{table.name}: the server's next-page link repeats the current request"
            )
        return target, {}


def _check_next_paths(table_name: str, overrides: PaginationOverrides, body_types: dict) -> None:
    """Warn when a next-page path is not a property the document declares.

    Not an error: a document often omits properties the server sends. A misspelt path is
    caught at read time instead, when the response shows a next page under another name.
    """
    for option, path in (
        ("next_cursor_path", overrides.next_cursor_path),
        ("next_url_path", overrides.next_url_path),
    ):
        if path and body_types and path not in body_types and path.split(".")[0] not in body_types:
            _LOG.warning(
                "%s: %s %r is not a property the document declares for this response (%s)",
                table_name,
                option,
                path,
                ", ".join(sorted(body_types)),
            )


def _check_digest_exclude(
    table_name: str, fields: tuple, ingestion: str, keys: tuple, node: SchemaNode
) -> None:
    if ingestion == "snapshot" or (ingestion == "append" and keys):
        raise ValueError(
            f"{table_name}: digest_exclude applies to cdc tables and to ingestion_type=append "
            "tables without a primary key; a primary key already identifies each record of an "
            "append table"
        )
    names = {name for name, _ in node.fields}
    unknown = [name for name in fields if name not in names]
    if unknown:
        raise ValueError(
            f"{table_name}: digest_exclude names {unknown}, which are not top-level columns. "
            "For a field inside a nested object, exclude its top-level parent column."
        )


def _query_defaults(parameters: tuple) -> dict[str, Any]:
    defaults: dict[str, Any] = {}
    for param in parameters:
        if param.get("in") != "query":
            continue
        schema = param.get("schema") if isinstance(param.get("schema"), dict) else {}
        default = param.get("default", schema.get("default"))
        defaults[str(param["name"])] = default
    return defaults


def _required_query_names(parameters: tuple) -> list[tuple[str, bool]]:
    return [
        (str(param["name"]), bool(param.get("required")))
        for param in parameters
        if param.get("in") == "query"
    ]


def _cursor_value(table: _Table, record: Any) -> Any:
    value = record.get(table.cursor_field) if isinstance(record, dict) else None
    if value is None:
        raise ValueError(
            f"{table.name}: a record has no value for cursor_field {table.cursor_field!r}; "
            "incremental reads need one on every record"
        )
    return value


def _cursor_key_for(table: _Table, value: Any) -> tuple:
    try:
        return _cursor_key(value)
    except ValueError as exc:
        raise ValueError(f"{table.name}: cursor_field {table.cursor_field!r}: {exc}") from None


def _normalize_start_cursor(table_name: str, text: str) -> str:
    try:
        key = _cursor_key(text)
    except ValueError as exc:
        raise ValueError(f"{table_name}: invalid start_cursor: {exc}") from None
    return key[1].isoformat() if key[0] == 1 else text


__all__ = ["OpenApiLakeflowConnect"]
