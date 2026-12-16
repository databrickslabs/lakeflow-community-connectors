"""Elasticsearch source connector.

Every index, alias and data stream visible to the credentials is a table.
Schemas come from the index mapping; reads use a point-in-time (PIT) with
``search_after`` paging so pages are consistent and deterministic.

Incremental tables (``cdc`` / ``append``) sort by the cursor field with
``_shard_doc`` as tie-breaker. Each ``read_table`` call opens a PIT, reads up
to ``max_records_per_batch`` records past the stored cursor and closes the
PIT.

Offset keys:
  - ``cursor``: sort value of the last record read (epoch millis for
    ``date``, epoch nanos for ``date_nanos``, the raw value for numeric and
    keyword cursors).
  - ``cursor_field``: the field ``cursor`` belongs to; a read fails if the
    table's cursor field changed since.
  - ``run``: start of the run (epoch millis) that wrote the offset.
  - ``lookback_for``: the cursor whose lookback window was (or is being) read.
  - ``window_pos``: position inside that window while it is read in batches.
"""

import logging
import time
from datetime import datetime, timezone
from typing import Any, Iterator
from urllib.parse import urlsplit

from pyspark.sql.types import StringType, StructField, StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.elasticsearch.elasticsearch_client import (
    ElasticsearchClient,
    build_auth,
)
from databricks.labs.community_connector.sources.elasticsearch.elasticsearch_schema import (
    DATE_TYPES,
    SORTABLE_CURSOR_TYPES,
    field_chain,
    find_field,
    has_builtin_date_format,
    normalize_document,
    properties_from_mapping_response,
    properties_to_struct,
)

# Date fields picked as cursor when the table options don't name one, in order.
DEFAULT_CURSOR_FIELDS = ("@timestamp", "timestamp", "updated_at")
INGESTION_TYPES = ("cdc", "append", "snapshot")

DEFAULT_PAGE_SIZE = 1000
MAX_PAGE_SIZE = 10000
DEFAULT_MAX_RECORDS_PER_BATCH = 10000
DEFAULT_PIT_KEEP_ALIVE = "1m"
DEFAULT_CDC_LOOKBACK_SECONDS = 60
# A run of documents sharing one cursor value can't be split across batches;
# fail instead of holding more than this many batches' worth in memory.
MAX_TIE_RUN_FACTOR = 10

# ``_shard_doc`` sort values are non-negative longs; pairing a cursor value with
# the largest long resumes strictly after every document holding that value.
_MAX_SHARD_DOC = 2**63 - 1

# Cursor sort-value units per second.
_UNITS_PER_SECOND = {"date": 1000, "date_nanos": 1_000_000_000}

_INDEX_FIELD = StructField("_index", StringType(), False)
_ID_FIELD = StructField("_id", StringType(), False)

logger = logging.getLogger(__name__)


class ElasticsearchLakeflowConnect(LakeflowConnect):
    """Lakeflow connector for Elasticsearch 8.x / 9.x and Elastic Cloud."""

    def __init__(self, options: dict[str, str]) -> None:
        """Connection options.

        Required:
          - ``endpoint``: HTTPS cluster URL, e.g. ``https://my-cluster.es.example.com:443``.
          - credentials for one auth method: ``api_key``; ``token``; or
            ``username`` and ``password``.
        Optional:
          - ``authentication``: ``API_KEY``, ``BEARER`` or ``BASIC`` to pick the
            method explicitly (inferred from the credentials otherwise).
          - ``verify_ssl``: ``false`` disables TLS certificate verification
            (default ``true``).
        """
        super().__init__(options)
        endpoint = (options.get("endpoint") or "").strip()
        if not endpoint:
            raise ValueError("Missing required option: endpoint")
        if urlsplit(endpoint).scheme.lower() != "https":
            raise ValueError(
                "endpoint must be an https:// URL; credentials are never sent over plain HTTP"
            )
        verify_ssl = str(options.get("verify_ssl", "true")).strip().lower() != "false"
        self._client = ElasticsearchClient(
            endpoint=endpoint, auth=build_auth(options), verify_ssl=verify_ssl
        )

        # Incremental reads never go past the time this instance was created, so
        # an AvailableNow trigger terminates even while documents keep arriving.
        self._init_time = datetime.now(timezone.utc)
        self._init_time_ms = int(self._init_time.timestamp() * 1000)

        self._tables: list[str] | None = None
        self._properties: dict[str, dict] = {}
        self._high_watermarks: dict[tuple[str, str], Any] = {}

    # ------------------------------------------------------------------ #
    # Discovery and schema
    # ------------------------------------------------------------------ #

    def list_tables(self) -> list[str]:
        """Open indices, aliases and data streams, excluding hidden and system (``.``) ones."""
        if self._tables is None:
            resp = self._client.get("/_resolve/index/*", params={"expand_wildcards": "open"})
            names: set[str] = set()
            for key in ("indices", "aliases", "data_streams"):
                for entry in resp.get(key) or []:
                    name = entry.get("name")
                    attributes = entry.get("attributes") or []
                    if name and not name.startswith(".") and "hidden" not in attributes:
                        names.add(name)
            self._tables = sorted(names)
        return self._tables

    def _validate_table(self, table_name: str) -> None:
        if not table_name or any(ch in table_name for ch in "*?,"):
            raise ValueError(
                f"Unsupported table '{table_name}': wildcards and comma-separated lists "
                "are not allowed; use a single index, alias or data stream."
            )
        if table_name not in self.list_tables():
            raise ValueError(
                f"Unsupported table '{table_name}': no open index, alias or data stream "
                "with this name is visible to the configured credentials."
            )

    def _index_properties(self, table_name: str) -> dict:
        if table_name not in self._properties:
            resp = self._client.get(f"/{table_name}/_mapping")
            self._properties[table_name] = properties_from_mapping_response(table_name, resp)
        return self._properties[table_name]

    def _array_fields(self, table_name: str, table_options: dict[str, str]) -> frozenset:
        """Validated dotted paths from the ``array_fields`` table option."""
        raw = (table_options or {}).get("array_fields") or ""
        paths = frozenset(p.strip() for p in raw.split(",") if p.strip())
        properties = self._index_properties(table_name)
        for path in paths:
            if find_field(properties, path, multi_fields=False) is None:
                raise ValueError(
                    f"array_fields entry '{path}' is not a mapped field of '{table_name}'"
                )
        return paths

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        """Schema from the index mapping plus non-null ``_index`` and ``_id`` columns."""
        self._validate_table(table_name)
        arrays = self._array_fields(table_name, table_options or {})
        schema = properties_to_struct(self._index_properties(table_name), arrays)
        return StructType(schema.fields + [_INDEX_FIELD, _ID_FIELD])

    # ------------------------------------------------------------------ #
    # Metadata
    # ------------------------------------------------------------------ #

    def _cursor_field(self, table_name: str, table_options: dict[str, str]) -> str | None:
        properties = self._index_properties(table_name)
        arrays = self._array_fields(table_name, table_options)
        configured = (table_options.get("cursor_field") or "").strip()
        if not configured:
            return next(
                (
                    name
                    for name in DEFAULT_CURSOR_FIELDS
                    if name not in arrays
                    and _is_usable_date_cursor(find_field(properties, name, multi_fields=False))
                    and not _under_nested(properties, name)
                ),
                None,
            )
        if configured.startswith("_"):
            raise ValueError(
                f"Unsupported cursor_field '{configured}': metadata fields (starting "
                "with '_') cannot be used as cursor."
            )
        field = find_field(properties, configured, multi_fields=False)
        if field is None:
            raise ValueError(
                f"cursor_field '{configured}' is not a mapped field of '{table_name}' "
                "(multi-fields such as 'title.keyword' are not in _source and cannot be used)"
            )
        field_type = field.get("type", "object")
        if field_type not in SORTABLE_CURSOR_TYPES:
            raise ValueError(
                f"cursor_field '{configured}' has type '{field_type}'; use a date, "
                "date_nanos, numeric or keyword field."
            )
        if _under_nested(properties, configured):
            raise ValueError(
                f"cursor_field '{configured}' is inside a nested field, which holds several "
                "objects per document; use a field outside nested objects."
            )
        if configured in arrays:
            raise ValueError(
                f"cursor_field '{configured}' is listed in array_fields; a cursor needs a "
                "single value per document."
            )
        if field_type in DATE_TYPES and not has_builtin_date_format(field):
            raise ValueError(
                f"cursor_field '{configured}' uses the custom date format "
                f"'{field.get('format')}'; use a field with ISO-8601 or epoch formats."
            )
        return configured

    def _default_cursor_report(self, table_name: str, table_options: dict[str, str]) -> str:
        """Why each default cursor field was skipped, for error messages."""
        properties = self._index_properties(table_name)
        arrays = self._array_fields(table_name, table_options)
        reasons = []
        for name in DEFAULT_CURSOR_FIELDS:
            field = find_field(properties, name, multi_fields=False)
            if field is None:
                reasons.append(f"'{name}' is not mapped")
            elif name in arrays:
                reasons.append(f"'{name}' is listed in array_fields")
            elif _under_nested(properties, name):
                reasons.append(f"'{name}' is inside a nested field")
            elif field.get("type") not in DATE_TYPES:
                reasons.append(f"'{name}' has type '{field.get('type', 'object')}', not a date")
            else:
                reasons.append(f"'{name}' uses the custom date format '{field.get('format')}'")
        return "; ".join(reasons)

    def _validate_lookback(
        self,
        table_name: str,
        table_options: dict[str, str],
        ingestion_type: str,
        cursor_field: str | None,
    ) -> None:
        """``lookback_seconds`` only applies to cdc tables with a date cursor."""
        if not _non_negative_int(table_options, "lookback_seconds", 0):
            return
        if ingestion_type == "append":
            raise ValueError(
                "lookback_seconds re-reads documents and would duplicate rows in an "
                "append table; use it with ingestion_type 'cdc' only."
            )
        field_type = (find_field(self._index_properties(table_name), cursor_field or "") or {}).get(
            "type"
        )
        if ingestion_type != "cdc" or field_type not in _UNITS_PER_SECOND:
            raise ValueError(
                "lookback_seconds only applies to cdc tables with a date or date_nanos "
                f"cursor; '{table_name}' is {ingestion_type} with cursor "
                f"'{cursor_field}' of type '{field_type}'."
            )

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        """``_id`` primary key; ``cdc`` with a cursor field, ``snapshot`` without one.

        ``_id`` is unique per index. For an alias over indices whose ids can
        collide, override the key with ``primary_keys: ["_index", "_id"]``.

        Table options ``cursor_field`` and ``ingestion_type`` (``cdc``,
        ``append`` or ``snapshot``) override the defaults.
        """
        self._validate_table(table_name)
        table_options = table_options or {}
        cursor_field = self._cursor_field(table_name, table_options)

        requested = (table_options.get("ingestion_type") or "").strip().lower()
        if requested and requested not in INGESTION_TYPES:
            raise ValueError(
                f"Unsupported ingestion_type '{requested}'; use one of {', '.join(INGESTION_TYPES)}."
            )
        if requested in ("cdc", "append") and cursor_field is None:
            raise ValueError(
                f"ingestion_type '{requested}' needs a cursor field, and '{table_name}' "
                f"has no usable default ({self._default_cursor_report(table_name, table_options)})."
                " Set the cursor_field table option."
            )
        ingestion_type = requested or ("cdc" if cursor_field else "snapshot")
        self._validate_lookback(table_name, table_options, ingestion_type, cursor_field)

        metadata: dict[str, Any] = {"primary_keys": ["_id"], "ingestion_type": ingestion_type}
        if ingestion_type != "snapshot":
            metadata["cursor_field"] = cursor_field
        return metadata

    # ------------------------------------------------------------------ #
    # Reads
    # ------------------------------------------------------------------ #

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        table_options = table_options or {}
        metadata = self.read_table_metadata(table_name, table_options)
        if metadata["ingestion_type"] == "snapshot":
            return self._read_snapshot(table_name, table_options), {}
        return self._read_incremental(
            table_name, start_offset or {}, table_options, metadata
        )

    def _read_snapshot(self, table_name: str, table_options: dict[str, str]) -> Iterator[dict]:
        """Lazily page through the whole index so it is never held in memory at once."""
        properties = self._index_properties(table_name)
        arrays = self._array_fields(table_name, table_options)
        page_size = _page_size(table_options)
        keep_alive = _keep_alive(table_options)
        started, count = time.monotonic(), 0
        pit_id = self._open_pit(table_name, keep_alive)
        try:
            search_after = None
            while True:
                hits = self._search_page(
                    table_name,
                    pit_id,
                    keep_alive,
                    page_size,
                    [{"_shard_doc": "asc"}],
                    None,
                    search_after,
                )
                for hit in hits:
                    count += 1
                    yield _to_record(hit, properties, arrays)
                if len(hits) < page_size:
                    logger.info(
                        "Read %d documents from '%s' (snapshot) in %.1fs",
                        count, table_name, time.monotonic() - started,
                    )
                    return
                search_after = hits[-1]["sort"]
        finally:
            self._close_pit(table_name, pit_id)

    def _lookback(self, table_name: str, cursor_field: str, metadata: dict, options: dict) -> Any:
        """Lookback in cursor sort units: cdc tables with a date cursor only."""
        field_type = (find_field(self._index_properties(table_name), cursor_field) or {}).get(
            "type"
        )
        if metadata["ingestion_type"] != "cdc" or field_type not in _UNITS_PER_SECOND:
            return 0
        seconds = _non_negative_int(options, "lookback_seconds", DEFAULT_CDC_LOOKBACK_SECONDS)
        return seconds * _UNITS_PER_SECOND[field_type]

    def _read_incremental(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
        metadata: dict,
    ) -> tuple[Iterator[dict], dict]:
        """One bounded micro-batch of documents with the cursor after the offset.

        Stops at ``max_records_per_batch`` but never between two documents with
        the same cursor value, so resuming strictly after the last cursor value
        neither skips nor repeats documents (safe for ``append`` too). A run of
        equal cursor values longer than the limit is read in full up to
        ``MAX_TIE_RUN_FACTOR`` times the limit; a longer run fails the read.

        For ``cdc`` tables with a date cursor, the first batch of each run
        starts ``lookback_seconds`` before the stored cursor, picking up
        documents that became searchable late. The re-read window is paged
        like any other batch: ``window_pos`` in the offset is the position
        inside the window, ``lookback_for`` the cursor the window belongs to.
        A lookback runs at most once per stored cursor and once per run.
        """
        cursor_field = metadata["cursor_field"]
        stored_field = start_offset.get("cursor_field")
        if stored_field and stored_field != cursor_field:
            raise ValueError(
                f"'{table_name}' was read with cursor_field '{stored_field}' and now resolves "
                f"to '{cursor_field}'. Run a full refresh, or set the cursor_field table "
                f"option to '{stored_field}'."
            )
        cursor = start_offset.get("cursor")
        high_watermark = self._high_watermark(table_name, cursor_field)
        if high_watermark is None or (cursor is not None and cursor >= high_watermark):
            return iter([]), start_offset
        lower, lookback_for = self._resume_point(
            table_name, start_offset, table_options, metadata
        )

        started = time.monotonic()
        records, last_cursor, stopped_at_limit = self._collect_batch(
            table_name, cursor_field, lower, high_watermark, table_options
        )
        if not records:
            return iter([]), start_offset
        end_offset: dict[str, Any] = {
            "cursor": last_cursor if cursor is None else max(last_cursor, cursor),
            "cursor_field": cursor_field,
            "run": self._init_time_ms,
        }
        if lookback_for is not None:
            end_offset["lookback_for"] = lookback_for
            if stopped_at_limit and last_cursor < lookback_for:
                end_offset["window_pos"] = last_cursor
        logger.info(
            "Read %d documents from '%s' (%s after %s up to %s) in %.1fs",
            len(records), table_name, cursor_field, lower, last_cursor,
            time.monotonic() - started,
        )
        return iter(records), end_offset

    def _collect_batch(
        self,
        table_name: str,
        cursor_field: str,
        lower: Any,
        high_watermark: Any,
        table_options: dict[str, str],
    ) -> tuple[list[dict], Any, bool]:
        """Records after ``lower``, the last cursor value, and whether the limit stopped it."""
        properties = self._index_properties(table_name)
        arrays = self._array_fields(table_name, table_options)
        max_records = _positive_int(
            table_options, "max_records_per_batch", DEFAULT_MAX_RECORDS_PER_BATCH
        )
        page_size = _page_size(table_options)
        keep_alive = _keep_alive(table_options)
        sort = [{cursor_field: {"order": "asc"}}, {"_shard_doc": "asc"}]
        query = {"exists": {"field": cursor_field}}

        records: list[dict] = []
        last_cursor, run_length = lower, 0
        search_after = [lower, _MAX_SHARD_DOC] if lower is not None else None
        pit_id = self._open_pit(table_name, keep_alive)
        try:
            while True:
                # Near the limit, fetch only the rows still needed plus one, which
                # shows whether a run of equal cursor values continues.
                needed = max_records - len(records)
                size = min(needed + 1, MAX_PAGE_SIZE) if 0 < needed <= page_size else page_size
                hits = self._search_page(
                    table_name, pit_id, keep_alive, size, sort, query, search_after
                )
                for hit in hits:
                    value = hit["sort"][0]
                    if value > high_watermark:
                        return records, last_cursor, False
                    if len(records) >= max_records and value != last_cursor:
                        return records, last_cursor, True
                    run_length = run_length + 1 if value == last_cursor else 1
                    if run_length > MAX_TIE_RUN_FACTOR * max_records:
                        raise RuntimeError(
                            f"More than {run_length - 1} documents in '{table_name}' share "
                            f"{cursor_field} = {value!r} ({MAX_TIE_RUN_FACTOR}x "
                            f"max_records_per_batch = {max_records}). A batch can't end inside "
                            "such a run; use a more selective cursor_field or raise "
                            "max_records_per_batch."
                        )
                    records.append(_to_record(hit, properties, arrays))
                    last_cursor = value
                if len(hits) < size:
                    return records, last_cursor, False
                search_after = hits[-1]["sort"]
        finally:
            self._close_pit(table_name, pit_id)

    def _resume_point(
        self, table_name: str, start_offset: dict, table_options: dict, metadata: dict
    ) -> tuple[Any, Any]:
        """Sort value to resume after, and the cursor whose lookback window is being read."""
        cursor = start_offset.get("cursor")
        if cursor is None:
            return None, None
        if start_offset.get("window_pos") is not None:
            return start_offset["window_pos"], start_offset.get("lookback_for", cursor)
        lookback = self._lookback(table_name, metadata["cursor_field"], metadata, table_options)
        if (
            lookback
            and start_offset.get("lookback_for") != cursor
            and start_offset.get("run") != self._init_time_ms
        ):
            return cursor - lookback, cursor
        return cursor, None

    def _high_watermark(self, table_name: str, cursor_field: str) -> Any:
        """Largest cursor sort value this instance reads up to.

        ``date`` / ``date_nanos`` cursors stop at ``_init_time``. Other cursor
        types stop at the largest value present on the first read.
        """
        key = (table_name, cursor_field)
        if key in self._high_watermarks:
            return self._high_watermarks[key]
        field_type = (find_field(self._index_properties(table_name), cursor_field) or {}).get(
            "type"
        )
        if field_type in _UNITS_PER_SECOND:
            value: Any = self._init_time_ms * (_UNITS_PER_SECOND[field_type] // 1000)
        else:
            resp = self._client.post(
                f"/{table_name}/_search",
                params={"allow_partial_search_results": "false"},
                body={
                    "size": 1,
                    "_source": False,
                    "track_total_hits": False,
                    "sort": [{cursor_field: {"order": "desc"}}],
                    "query": {"exists": {"field": cursor_field}},
                },
            )
            _raise_on_shard_failures(resp, table_name)
            hits = (resp.get("hits") or {}).get("hits") or []
            value = hits[0]["sort"][0] if hits else None
        self._high_watermarks[key] = value
        return value

    def _search_page(
        self,
        table_name: str,
        pit_id: str,
        keep_alive: str,
        size: int,
        sort: list,
        query: dict | None,
        search_after: list | None,
    ) -> list[dict]:
        body: dict[str, Any] = {
            "pit": {"id": pit_id, "keep_alive": keep_alive},
            "size": size,
            "sort": sort,
            "track_total_hits": False,
        }
        if query:
            body["query"] = query
        if search_after is not None:
            body["search_after"] = search_after
        # Shard failures must fail the read: with partial results the cursor would
        # move past documents on the failed shards.
        resp = self._client.post(
            "/_search", body=body, params={"allow_partial_search_results": "false"}
        )
        _raise_on_shard_failures(resp, table_name)
        return (resp.get("hits") or {}).get("hits") or []

    def _open_pit(self, table_name: str, keep_alive: str) -> str:
        resp = self._client.post(f"/{table_name}/_pit", params={"keep_alive": keep_alive})
        pit_id = resp.get("id")
        if not pit_id:
            raise RuntimeError(f"Elasticsearch returned no point-in-time id for '{table_name}'")
        return pit_id

    def _close_pit(self, table_name: str, pit_id: str) -> None:
        """Best effort: an unclosed PIT expires after its keep-alive."""
        try:
            self._client.delete("/_pit", body={"id": pit_id})
        except Exception as exc:  # pylint: disable=broad-except
            logger.warning(
                "Could not close the point in time for '%s' (it expires on its own): %s",
                table_name, exc,
            )


def _to_record(hit: dict, properties: dict, arrays: frozenset) -> dict:
    record = normalize_document(hit.get("_source") or {}, properties, arrays)
    record["_index"] = hit["_index"]
    record["_id"] = hit["_id"]
    return record


def _raise_on_shard_failures(resp: dict, table_name: str) -> None:
    """Fail when any shard failed, so no partial result moves the cursor."""
    shards = resp.get("_shards") or {}
    failed = shards.get("failed") or 0
    if not failed:
        return
    reasons = sorted(
        {
            str((f.get("reason") or {}).get("reason") or (f.get("reason") or {}).get("type"))
            for f in shards.get("failures") or []
        }
    )
    raise RuntimeError(
        f"Search on '{table_name}' failed on {failed} of {shards.get('total', '?')} shards"
        f"{': ' + '; '.join(reasons) if reasons else ''}. Not using partial results."
    )


def _is_usable_date_cursor(field: dict | None) -> bool:
    return bool(field) and field.get("type") in DATE_TYPES and has_builtin_date_format(field)


def _under_nested(properties: dict, path: str) -> bool:
    chain = field_chain(properties, path, multi_fields=False) or []
    return any(field.get("type") == "nested" for field in chain[:-1])


def _int_option(table_options: dict[str, str], key: str, default: int, minimum: int) -> int:
    raw = table_options.get(key)
    if raw in (None, ""):
        return default
    error = f"Table option '{key}' must be an integer >= {minimum}, got '{raw}'"
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(error) from exc
    if value < minimum:
        raise ValueError(error)
    return value


def _positive_int(table_options: dict[str, str], key: str, default: int) -> int:
    return _int_option(table_options, key, default, 1)


def _non_negative_int(table_options: dict[str, str], key: str, default: int) -> int:
    return _int_option(table_options, key, default, 0)


def _page_size(table_options: dict[str, str]) -> int:
    return min(_positive_int(table_options, "page_size", DEFAULT_PAGE_SIZE), MAX_PAGE_SIZE)


def _keep_alive(table_options: dict[str, str]) -> str:
    return str(table_options.get("pit_keep_alive") or DEFAULT_PIT_KEEP_ALIVE).strip()
