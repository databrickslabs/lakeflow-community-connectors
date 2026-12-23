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
  - ``cursor_type``: the mapping type of the cursor field, so a cursor saved
    in epoch millis (``date``) is rescaled when an alias or data stream
    widens the field to ``date_nanos``.
  - ``lookback_for``: the cursor whose lookback window was (or is being) read.
  - ``window_pos``: position inside that window while it is read in batches.
  - ``window_from``: start of a window that no update has re-read in full yet,
    because an update stopped inside it. The next window re-read starts there
    at the latest; an update that re-reads a window from its start to its
    end clears it.

Offsets hold no per-run values, so a micro-batch replayed by a new connector
instance after a restart ends at the same offset, unless documents arrived
past the first run's read limit (see ``_high_watermark``). Whether this run
already re-read its lookback window is kept on the instance instead.
"""

import logging
import re
import time
from datetime import datetime, timezone
from typing import Any, Iterator
from urllib.parse import quote, urlsplit

from pyspark.sql.types import StringType, StructField, StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.elasticsearch.elasticsearch_client import (
    ElasticsearchClient,
    build_auth,
)
from databricks.labs.community_connector.sources.elasticsearch.elasticsearch_schema import (
    DATE_TYPES,
    FLOAT_TYPES,
    INTEGER_TYPES,
    SORTABLE_CURSOR_TYPES,
    check_case_conflicts,
    field_to_spark_type,
    find_field,
    has_builtin_date_format,
    normalize_document,
    properties_from_mapping_response,
    properties_to_struct,
    resolve_path,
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

# Sort ``numeric_type`` per cursor type, so indices behind an alias or data
# stream that map the cursor with different (widened) types sort as one.
_SORT_NUMERIC_TYPE = {
    "date": "date",
    "date_nanos": "date_nanos",
    **dict.fromkeys(INTEGER_TYPES, "long"),
    **dict.fromkeys(FLOAT_TYPES, "double"),
}

_INDEX_FIELD = StructField("_index", StringType(), False)
_ID_FIELD = StructField("_id", StringType(), False)
# Top-level copy of a cursor field that is not a top-level column (an object
# path or a dotted name); the pipeline sequences by top-level columns only.
CURSOR_COLUMN = "_cursor"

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
        verify_ssl = _bool_option(options, "verify_ssl", True)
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
        # Tables this instance has read incrementally: the lookback re-read
        # happens on the first read of each table only.
        self._lookback_done: set[str] = set()
        # Tables whose current lookback window this instance re-reads from its
        # start; only such an instance may clear ``window_from``.
        self._own_windows: set[str] = set()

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
            resp = self._client.get(f"/{_path(table_name)}/_mapping")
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
        """Schema from the index mapping plus non-null ``_index`` and ``_id`` columns.

        A ``_cursor`` column is added when the cursor field is not a top-level
        column (see :meth:`read_table_metadata`).
        """
        self._validate_table(table_name)
        table_options = table_options or {}
        properties = self._index_properties(table_name)
        arrays = self._array_fields(table_name, table_options)
        fields = list(properties_to_struct(properties, arrays).fields)
        _, cursor_field = self._resolve_ingestion(table_name, table_options)
        if _needs_cursor_column(cursor_field):
            leaf = find_field(properties, cursor_field, multi_fields=False)
            fields.append(StructField(CURSOR_COLUMN, field_to_spark_type(leaf), True))
        fields += [_INDEX_FIELD, _ID_FIELD]
        # mapped fields such as `_ID` clash with the columns the connector adds
        check_case_conflicts([f.name for f in fields])
        return StructType(fields)

    def _field_type(self, table_name: str, field: str | None) -> str | None:
        """Mapping type of a (cursor) field, ``None`` if unmapped."""
        found = find_field(self._index_properties(table_name), field or "", multi_fields=False)
        return (found or {}).get("type")

    # ------------------------------------------------------------------ #
    # Metadata
    # ------------------------------------------------------------------ #

    def _cursor_field(self, table_name: str, table_options: dict[str, str]) -> str | None:
        """The Elasticsearch field the cursor sorts on: configured or the first usable default."""
        properties = self._index_properties(table_name)
        arrays = self._array_fields(table_name, table_options)
        configured = (table_options.get("cursor_field") or "").strip()
        if not configured:
            return next(
                (
                    name
                    for name in DEFAULT_CURSOR_FIELDS
                    if _cursor_problem(properties, name, arrays, dates_only=True) is None
                ),
                None,
            )
        if configured.startswith("_"):
            raise ValueError(
                f"Unsupported cursor_field '{configured}': metadata fields (starting "
                "with '_') cannot be used as cursor."
            )
        problem = _cursor_problem(properties, configured, arrays, dates_only=False)
        if problem is not None:
            raise ValueError(
                f"cursor_field '{configured}' of '{table_name}' {problem}. Use a single-valued "
                "date, date_nanos, numeric or keyword field from _source (not a multi-field "
                "such as 'title.keyword'), outside nested fields and array_fields."
            )
        if _needs_cursor_column(configured) and CURSOR_COLUMN in properties:
            raise ValueError(
                f"cursor_field '{configured}' needs a top-level '{CURSOR_COLUMN}' column, "
                f"but '{table_name}' maps a field with that name."
            )
        return configured

    def _default_cursor_report(self, table_name: str, table_options: dict[str, str]) -> str:
        """Why each default cursor field was skipped, for error messages."""
        properties = self._index_properties(table_name)
        arrays = self._array_fields(table_name, table_options)
        return "; ".join(
            f"'{name}' {_cursor_problem(properties, name, arrays, dates_only=True)}"
            for name in DEFAULT_CURSOR_FIELDS
        )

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
        field_type = self._field_type(table_name, cursor_field)
        if not _lookback_applies(ingestion_type, field_type):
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
        ``append`` or ``snapshot``) override the defaults. A cursor field that
        is not a top-level column (``event.ingested``, or ``metrics.cpu`` under
        ``subobjects: false``) is copied to the top-level ``_cursor`` column,
        which is then the reported ``cursor_field``.
        """
        self._validate_table(table_name)
        ingestion_type, cursor_field = self._resolve_ingestion(table_name, table_options or {})
        metadata: dict[str, Any] = {"primary_keys": ["_id"], "ingestion_type": ingestion_type}
        if cursor_field is not None:
            metadata["cursor_field"] = (
                CURSOR_COLUMN if _needs_cursor_column(cursor_field) else cursor_field
            )
        return metadata

    def _resolve_ingestion(
        self, table_name: str, table_options: dict[str, str]
    ) -> tuple[str, str | None]:
        """Ingestion type and the Elasticsearch cursor field (``None`` for snapshots)."""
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
        return ingestion_type, (None if ingestion_type == "snapshot" else cursor_field)

    # ------------------------------------------------------------------ #
    # Reads
    # ------------------------------------------------------------------ #

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        table_options = table_options or {}
        self._validate_table(table_name)
        ingestion_type, cursor_field = self._resolve_ingestion(table_name, table_options)
        if cursor_field is None:
            return self._read_snapshot(table_name, table_options), {}
        return self._read_incremental(
            table_name, start_offset or {}, table_options, ingestion_type, cursor_field
        )

    def _read_snapshot(self, table_name: str, table_options: dict[str, str]) -> Iterator[dict]:
        """Lazily page through the whole index so it is never held in memory at once.

        Options are validated here, before the first page is requested.
        """
        return self._snapshot_pages(
            table_name,
            self._index_properties(table_name),
            self._array_fields(table_name, table_options),
            _page_size(table_options),
            _keep_alive(table_options),
        )

    def _snapshot_pages(
        self,
        table_name: str,
        properties: dict,
        arrays: frozenset,
        page_size: int,
        keep_alive: str,
    ) -> Iterator[dict]:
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
                    yield _to_record(hit, properties, arrays, None)
                if len(hits) < page_size:
                    logger.info(
                        "Read %d documents from '%s' (snapshot) in %.1fs",
                        count, table_name, time.monotonic() - started,
                    )
                    return
                search_after = hits[-1]["sort"]
        finally:
            self._close_pit(table_name, pit_id)

    def _lookback(
        self, table_name: str, cursor_field: str, ingestion_type: str, options: dict
    ) -> Any:
        """Lookback in cursor sort units: cdc tables with a date cursor only."""
        field_type = self._field_type(table_name, cursor_field)
        if not _lookback_applies(ingestion_type, field_type):
            return 0
        seconds = _non_negative_int(options, "lookback_seconds", DEFAULT_CDC_LOOKBACK_SECONDS)
        return seconds * _UNITS_PER_SECOND[field_type]

    def _read_incremental(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
        ingestion_type: str,
        cursor_field: str,
    ) -> tuple[Iterator[dict], dict]:
        """One bounded micro-batch of documents with the cursor after the offset.

        Stops at ``max_records_per_batch`` but never between two documents with
        the same cursor value, so resuming strictly after the last cursor value
        neither skips nor repeats documents (safe for ``append`` too, except for
        a replay after a restart; see :meth:`_high_watermark`). A run of
        equal cursor values longer than the limit is read in full up to
        ``MAX_TIE_RUN_FACTOR`` times the limit; a longer run fails the read.

        For ``cdc`` tables with a date cursor, the first read of a table by
        this instance (once per pipeline update) starts ``lookback_seconds``
        before the stored cursor, picking up documents that became searchable
        late. When the window of the stored cursor was already re-read
        (``lookback_for == cursor``), it is re-read only if a document with a
        newer cursor exists: without one the offset would not change, and an
        offset that doesn't change can't carry records. Late documents in that
        window then wait for the first update that moves the cursor, which
        re-reads the window. The window is paged like any other batch:
        ``window_pos`` in the offset is the position inside the window,
        ``lookback_for`` the cursor the window belongs to. An update that
        stops inside the window leaves ``window_from``, so the next window
        re-read also covers the part that update had read.
        """
        first_read = table_name not in self._lookback_done
        self._lookback_done.add(table_name)
        stored_field = start_offset.get("cursor_field")
        if stored_field and stored_field != cursor_field:
            raise ValueError(
                f"'{table_name}' was read with cursor_field '{stored_field}' and now resolves "
                f"to '{cursor_field}'. Run a full refresh, or set the cursor_field table "
                f"option to '{stored_field}'."
            )
        field_type = self._field_type(table_name, cursor_field)
        # Returned unchanged when there is nothing to read: rescaling alone
        # must not move the offset.
        stored_offset = start_offset
        start_offset = _offset_in_units(table_name, start_offset, cursor_field, field_type)
        cursor = start_offset.get("cursor")
        high_watermark = self._high_watermark(table_name, cursor_field)
        if high_watermark is None or (cursor is not None and cursor >= high_watermark):
            logger.info(
                "No new documents in '%s': %s cursor %s, read limit %s",
                table_name, cursor_field, cursor, high_watermark,
            )
            return iter([]), stored_offset
        lookback = (
            self._lookback(table_name, cursor_field, ingestion_type, table_options)
            if first_read
            else 0
        )
        if (
            lookback
            and cursor is not None
            and start_offset.get("window_pos") is None
            and start_offset.get("lookback_for") == cursor
            and not self._has_documents_after(table_name, cursor_field, cursor, high_watermark)
        ):
            logger.info(
                "No new documents in '%s' after %s cursor %s (its lookback window was read)",
                table_name, cursor_field, cursor,
            )
            return iter([]), stored_offset
        lower, lookback_for = _resume_point(start_offset, lookback)
        window_from = start_offset.get("window_from")
        if lookback_for is not None and lookback and start_offset.get("window_pos") is None:
            # this update re-reads a window from its start, owed range included
            self._own_windows.add(table_name)
            window_from = lower
        elif first_read:
            self._own_windows.discard(table_name)

        started = time.monotonic()
        records, last_cursor, stopped_at_limit = self._collect_batch(
            table_name, cursor_field, lower, high_watermark, table_options
        )
        if not records:
            logger.info(
                "No documents in '%s' with %s after %s up to the read limit %s",
                table_name, cursor_field, lower, high_watermark,
            )
            return iter([]), stored_offset
        end_offset: dict[str, Any] = {
            "cursor": last_cursor if cursor is None else max(last_cursor, cursor),
            "cursor_field": cursor_field,
            "cursor_type": field_type,
        }
        if lookback_for is not None:
            end_offset["lookback_for"] = lookback_for
            # ``<=``: a batch that stops right at the window's end must still
            # change the offset, so the next read resumes after the window.
            if stopped_at_limit and last_cursor <= lookback_for:
                end_offset["window_pos"] = last_cursor
            elif table_name in self._own_windows:
                # this update read the whole window from its start
                window_from = None
                self._own_windows.discard(table_name)
        if window_from is not None:
            end_offset["window_from"] = window_from
        if end_offset == start_offset:
            # Re-read records can't travel on an unchanged offset.
            logger.info(
                "Dropping %d re-read documents of '%s': the offset %s would not change",
                len(records), table_name, start_offset,
            )
            return iter([]), stored_offset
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
        field_type = self._field_type(table_name, cursor_field)
        sort = [_cursor_sort(cursor_field, field_type, "asc"), {"_shard_doc": "asc"}]
        query = {"exists": {"field": cursor_field}}
        cursor_names = (
            [name for name, _ in resolve_path(properties, cursor_field, multi_fields=False)]
            if _needs_cursor_column(cursor_field)
            else None
        )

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
                    records.append(_to_record(hit, properties, arrays, cursor_names))
                    last_cursor = value
                if len(hits) < size:
                    return records, last_cursor, False
                search_after = hits[-1]["sort"]
        finally:
            self._close_pit(table_name, pit_id)

    def _high_watermark(self, table_name: str, cursor_field: str) -> Any:
        """Largest cursor sort value this instance reads up to.

        ``date`` / ``date_nanos`` cursors stop at ``_init_time``. Other cursor
        types stop at the largest value present on the first read.

        The limit belongs to the instance, not the offset: ``read_table`` gets
        only the start offset, so it can't tell a replayed micro-batch from the
        first batch of a new update, which must get a new limit. A batch that
        ended at the limit and is replayed by a new instance can therefore
        read documents that arrived in between; the framework logs a warning,
        and the next batch reads them again (upserts for ``cdc``, duplicate
        rows for ``append``; see the README).
        """
        key = (table_name, cursor_field)
        if key in self._high_watermarks:
            return self._high_watermarks[key]
        field_type = self._field_type(table_name, cursor_field)
        if field_type in _UNITS_PER_SECOND:
            value: Any = self._init_time_ms * (_UNITS_PER_SECOND[field_type] // 1000)
        else:
            value = self._edge_cursor(table_name, cursor_field, "desc")
        self._high_watermarks[key] = value
        return value

    def _edge_cursor(
        self, table_name: str, cursor_field: str, order: str, search_after: Any = None
    ) -> Any:
        """Sort value of the first document in ``order`` (after ``search_after``), or None.

        Same rules as the batch reads: no partial results, and only documents
        that have the cursor field.
        """
        body: dict[str, Any] = {
            "size": 1,
            "_source": False,
            "track_total_hits": False,
            "sort": [_cursor_sort(cursor_field, self._field_type(table_name, cursor_field), order)],
            "query": {"exists": {"field": cursor_field}},
        }
        if search_after is not None:
            body["search_after"] = [search_after]
        resp = self._client.post(
            f"/{_path(table_name)}/_search",
            params={"allow_partial_search_results": "false"},
            body=body,
        )
        hits = _hits(resp, table_name)
        return hits[0]["sort"][0] if hits else None

    def _has_documents_after(
        self, table_name: str, cursor_field: str, cursor: Any, high_watermark: Any
    ) -> bool:
        """Whether a document has a cursor value after ``cursor``, up to the read limit."""
        value = self._edge_cursor(table_name, cursor_field, "asc", search_after=cursor)
        return value is not None and value <= high_watermark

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
        return _hits(resp, table_name)

    def _open_pit(self, table_name: str, keep_alive: str) -> str:
        resp = self._client.post(f"/{_path(table_name)}/_pit", params={"keep_alive": keep_alive})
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


def _to_record(
    hit: dict, properties: dict, arrays: frozenset, cursor_names: list[str] | None
) -> dict:
    record = normalize_document(hit.get("_source") or {}, properties, arrays)
    if cursor_names is not None:
        value: Any = record
        for name in cursor_names:
            value = value.get(name) if isinstance(value, dict) else None
        record[CURSOR_COLUMN] = value
    record["_index"] = hit["_index"]
    record["_id"] = hit["_id"]
    return record


def _needs_cursor_column(cursor_field: str | None) -> bool:
    """Object paths and dotted names can't be the pipeline's ``sequence_by`` column."""
    return cursor_field is not None and "." in cursor_field


def _cursor_problem(
    properties: dict, name: str, arrays: frozenset, dates_only: bool
) -> str | None:
    """Why ``name`` can't be the cursor field, or ``None`` if it can.

    A cursor must be a sortable field in ``_source`` with one value per
    document: not a multi-field, not inside a ``nested`` field and not in (or
    below) an ``array_fields`` entry. Default cursors must be dates.
    """
    resolved = resolve_path(properties, name, multi_fields=False)
    if resolved is None:
        return "is not mapped"
    field = resolved[-1][1]
    field_type = field.get("type", "object")
    if field_type not in (DATE_TYPES if dates_only else SORTABLE_CURSOR_TYPES):
        return f"has type '{field_type}'" + (", not a date" if dates_only else "")
    if any(f.get("type") == "nested" for _, f in resolved[:-1]):
        return "is inside a nested field"
    names = [n for n, _ in resolved]
    if name in arrays:
        return "is listed in array_fields"
    ancestors = [".".join(names[:i]) for i in range(1, len(names))]
    listed = next((path for path in ancestors if path in arrays), None)
    if listed:
        return f"is inside '{listed}', which is listed in array_fields"
    if field_type in DATE_TYPES and not has_builtin_date_format(field):
        return f"uses the custom date format '{field.get('format')}'"
    return None


def _lookback_applies(ingestion_type: str, field_type: str | None) -> bool:
    """The lookback re-read is for ``cdc`` tables with a date cursor only."""
    return ingestion_type == "cdc" and field_type in _UNITS_PER_SECOND


def _cursor_sort(cursor_field: str, field_type: str | None, order: str) -> dict:
    """Sort clause for the cursor that also works across indices of an alias.

    ``unmapped_type`` lets indices that don't map the field sort (their
    documents are filtered out by ``exists``); ``numeric_type`` makes indices
    that map it with different numeric or date types sort as one.
    """
    spec: dict[str, Any] = {"order": order}
    if field_type:
        spec["unmapped_type"] = field_type
    if field_type in _SORT_NUMERIC_TYPE:
        spec["numeric_type"] = _SORT_NUMERIC_TYPE[field_type]
    return {cursor_field: spec}


def _resume_point(start_offset: dict, lookback: Any) -> tuple[Any, Any]:
    """Sort value to resume after, and the cursor whose lookback window is being read."""
    cursor = start_offset.get("cursor")
    if cursor is None:
        return None, None
    if start_offset.get("window_pos") is not None:
        return start_offset["window_pos"], start_offset.get("lookback_for", cursor)
    if lookback:
        # an earlier window that no update re-read in full starts at window_from
        window_from = start_offset.get("window_from")
        lower = cursor - lookback
        return (lower if window_from is None else min(lower, window_from)), cursor
    return cursor, None


# Offset keys that hold cursor sort values.
_CURSOR_VALUE_KEYS = ("cursor", "lookback_for", "window_pos", "window_from")


def _offset_in_units(
    table_name: str, offset: dict, cursor_field: str, field_type: str | None
) -> dict:
    """The offset with its cursor values in the sort units of ``field_type``.

    An alias or data stream whose backing indices map the cursor as ``date``
    and ``date_nanos`` sorts it as ``date_nanos``, so a new backing index can
    turn an epoch-millis cursor into an epoch-nanos one. Millis convert to
    nanos exactly. Nanos can't be truncated to millis without skipping or
    repeating documents of that millisecond, so that change fails instead.
    """
    stored = offset.get("cursor_type")
    if stored is None or stored == field_type:
        return offset
    if stored not in _UNITS_PER_SECOND and field_type not in _UNITS_PER_SECOND:
        return offset  # numeric widening, e.g. long to double: same values
    if stored == "date" and field_type == "date_nanos":
        factor = _UNITS_PER_SECOND["date_nanos"] // _UNITS_PER_SECOND["date"]
        rescaled = {
            key: value * factor if key in _CURSOR_VALUE_KEYS and value is not None else value
            for key, value in offset.items()
        }
        rescaled["cursor_type"] = field_type
        return rescaled
    raise ValueError(
        f"The cursor_field '{cursor_field}' of '{table_name}' was read as '{stored}' and is "
        f"now mapped as '{field_type}', so the stored cursor is in other units. Run a full "
        "refresh of the table."
    )


def _hits(resp: dict, table_name: str) -> list[dict]:
    """The hits of a search response, failing on shard failures or a malformed body.

    A body without ``hits.hits`` must not read as zero documents: a snapshot
    table would then be emptied.
    """
    _raise_on_shard_failures(resp, table_name)
    hits = (resp.get("hits") or {}).get("hits") if isinstance(resp, dict) else None
    if not isinstance(hits, list):
        raise RuntimeError(
            f"Search on '{table_name}' returned no 'hits.hits' list; not treating the "
            "response as empty."
        )
    return hits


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
    size = _positive_int(table_options, "page_size", DEFAULT_PAGE_SIZE)
    if size > MAX_PAGE_SIZE:
        raise ValueError(
            f"Table option 'page_size' must be at most {MAX_PAGE_SIZE} (the Elasticsearch "
            f"search window), got '{table_options.get('page_size')}'"
        )
    return size


def _keep_alive(table_options: dict[str, str]) -> str:
    value = str(table_options.get("pit_keep_alive") or DEFAULT_PIT_KEEP_ALIVE).strip()
    if not _TIME_VALUE.fullmatch(value):
        raise ValueError(
            "Table option 'pit_keep_alive' must be a positive Elasticsearch time value "
            f"such as '30s', '1m' or '5m', got '{table_options.get('pit_keep_alive')}'"
        )
    return value


# Elasticsearch time units (REST API conventions, "Time units").
_TIME_VALUE = re.compile(r"[1-9]\d*(d|h|m|s|ms|micros|nanos)")


def _bool_option(options: dict[str, str], key: str, default: bool) -> bool:
    raw = options.get(key)
    if raw is None or str(raw).strip() == "":
        return default
    text = str(raw).strip().lower()
    if text not in ("true", "false"):
        raise ValueError(f"Option '{key}' must be 'true' or 'false', got '{raw}'")
    return text == "true"


def _path(table_name: str) -> str:
    """Table name as one URL path segment (``%`` and other reserved characters escaped)."""
    return quote(table_name, safe="")
