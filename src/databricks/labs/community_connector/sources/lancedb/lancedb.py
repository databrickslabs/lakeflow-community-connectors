"""Lakeflow community connector for LanceDB Cloud.

LanceDB Cloud exposes a vector-first REST API.  Tables are user-defined and
fully dynamic, so this connector discovers them at runtime:

| Step                | Endpoint                                   |
|---------------------|--------------------------------------------|
| ``list_tables``     | ``GET /v1/table/`` (page_token paginated)  |
| ``get_table_schema``| ``POST /v1/table/{name}/describe/``        |
| ``read_table``      | ``POST /v1/table/{name}/query/`` (Arrow IPC)|

Authentication is an ``x-api-key`` header; the project name and region are
encoded into the host (``https://{project}.{region}.api.lancedb.com``).

Read model
----------
Every read is a plain table scan on the query endpoint: an empty
``"vector": {}`` makes LanceDB skip the vector search and return rows in
storage (``_rowid``) order, with ``k`` as the page size.  Pages are fetched by
keyset on ``_rowid`` (``_rowid > <last id of the previous page>``), so the
order cannot shift between pages the way an ``offset`` over a similarity
ranking can.  Every query also pins the table ``version`` read from
``describe`` the first time this connector instance touches the table, so a
whole run reads one consistent snapshot and rows written after the run started
are not seen until the next run (the upper bound that lets
``Trigger.AvailableNow`` stop on a table that receives writes all the time).
Responses arrive as Apache Arrow IPC (file format; the stream format is also
accepted).

Ingestion mode (opt-in via the ``ingestion_type`` table option)
---------------------------------------------------------------
* ``snapshot`` (default) — full scan; empty offset ``{}``; the whole table is
  re-read on every run.  Merge key ``_rowid`` unless ``primary_keys`` is set.
* ``cdc`` — upserts on a user ``primary_keys``, incremental on a user
  ``cursor_field``.  See :meth:`_read_incremental`.
* ``append`` — insert-only, incremental on a user ``cursor_field``; no
  primary key.  See :meth:`_read_incremental`.

``cdc_with_deletes`` is **not** supported — LanceDB exposes no delete/change
feed.

Why ``_rowid`` is not an incremental key
----------------------------------------
``_rowid`` is LanceDB's row *address* (``fragment_id << 32 | offset``; a row
in the second fragment has id ``4294967296``).  An update rewrites the row and
compaction rewrites whole fragments, and both give the row a new id.  It is
therefore unique within a table version — good enough as the ``snapshot``
merge key, where a changed id is a delete plus an insert in the next snapshot —
but it cannot be the ``cdc`` merge key (an update would leave the old version
behind as a duplicate) or the ``append`` watermark (compaction would push old
rows above it).

Partitioned streaming
---------------------
The connector implements ``SupportsPartitionedStream``, so each streaming batch
is the window ``(start, end]`` that ``latest_offset`` chose, read by
``read_partition`` on an executor at the table version pinned on the driver.
A replay re-reads exactly that window.  (The generic simple reader replays a
range through ``readBetweenOffsets``, which returns only the first batch after
``start`` — on Databricks that dropped every batch after the first.)  There is
one partition per batch: LanceDB offers no row-count endpoint or range query to
split a scan, and publishes no rate limits, so parallel reads would not help.
"""

import heapq
import io
import json
import time
from datetime import date, datetime, timezone
from typing import Iterator, Sequence
from urllib.parse import quote

import pyarrow as pa  # pylint: disable=import-error  # not in the CI pylint lock
import requests
from pyspark.sql.types import LongType, StructField, StructType
from requests.exceptions import RequestException

from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsPartitionedStream,
)
from databricks.labs.community_connector.sources.lancedb.lancedb_schemas import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_MAX_RECORDS,
    DEFAULT_TIMEOUT,
    INITIAL_BACKOFF,
    LIST_TABLES_LIMIT,
    MAX_BATCH_SIZE,
    MAX_RETRIES,
    MAX_RETRY_AFTER,
    RETRIABLE_STATUS_CODES,
    ROW_ID_COLUMN,
    TABLE_OPTION_KEYS,
    VALID_INGESTION_TYPES,
    arrow_type_to_spark_type,
)


class LancedbLakeflowConnect(LakeflowConnect, SupportsPartitionedStream):
    """LakeflowConnect implementation for LanceDB Cloud.

    Implements :class:`SupportsPartitionedStream` so a streaming batch is the
    stored window ``(start, end]`` (see :meth:`get_partitions`): replaying a
    batch re-reads exactly that window instead of going through the generic
    reader's ``readBetweenOffsets``, which returns only the first batch after
    ``start`` and so drops rows when Spark replays a range that spans several
    ``max_records_per_batch`` batches.
    """

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._api_key = options.get("api_key")
        project = options.get("project_name")
        region = options.get("region")
        if not self._api_key or not project or not region:
            raise ValueError(
                "LanceDB connector requires 'api_key', 'project_name', and 'region' in options"
            )
        self._project = self._sanitize_identifier(project)
        self._region = self._sanitize_identifier(region)
        self._base_url = f"https://{self._project}.{self._region}.api.lancedb.com"
        # Table options that arrived with the constructor options (managed
        # ingestion sends them pipeline-wide); see :meth:`_table_options`.
        # Upper bound for timestamp / date cursors: rows stamped after this
        # instance was created are left for a later run (see :meth:`_next_cut`),
        # so an ``AvailableNow`` stream ends even if a writer back- or
        # future-dates rows.  The pinned table version bounds every cursor type.
        self._init_time = datetime.now(timezone.utc)
        self._default_table_options = {
            key: options[key] for key in TABLE_OPTION_KEYS if options.get(key) not in (None, "")
        }

        # Created on first request; dropped on pickling (see __getstate__).
        self._session: requests.Session | None = None
        # Successful ``describe`` answers per table.  The cached ``version``
        # pins every later query of that table in this instance (see module
        # docstring); a failed describe raises and is not cached.
        self._describe_cache: dict[str, dict] = {}

    def _table_options(self, table_options: dict[str, str] | None) -> dict[str, str]:
        """Return ``table_options`` with missing table-option keys filled from
        the constructor options.

        A managed ingestion pipeline sends each table's
        ``community_connector_options`` as pipeline-wide Spark options, so they
        reach the connector's constructor, but its metadata read passes no
        ``tableConfigs`` and ``read_table_metadata`` gets ``{}``.  Without this
        fallback every table would plan as ``snapshot``.  A key set in
        ``table_options`` always wins.  Because the server merges options across
        tables, a pipeline whose tables need different options must use one
        table per pipeline.
        """
        return {**self._default_table_options, **(table_options or {})}

    def __getstate__(self) -> dict:
        """Drop the HTTP session so the connector pickles cleanly to executors."""
        state = self.__dict__.copy()
        state["_session"] = None
        return state

    # ----- HTTP -----------------------------------------------------------

    def _get_session(self) -> requests.Session:
        if self._session is None:
            self._session = requests.Session()
            self._session.headers.update(
                {
                    "x-api-key": self._api_key,
                    "Content-Type": "application/json",
                }
            )
        return self._session

    def _request_with_retry(
        self,
        method: str,
        path: str,
        json_data: dict | None = None,
        params: dict | None = None,
    ) -> requests.Response:
        """Issue an API request, retrying transient errors with backoff."""
        url = f"{self._base_url}{path}"
        backoff = INITIAL_BACKOFF
        resp = None
        last_exc: RequestException | None = None
        for attempt in range(MAX_RETRIES):
            try:
                resp = self._get_session().request(
                    method,
                    url,
                    json=json_data,
                    params=params,
                    timeout=DEFAULT_TIMEOUT,
                )
            except RequestException as exc:
                last_exc = exc
            else:
                if resp.status_code not in RETRIABLE_STATUS_CODES:
                    return resp
            if attempt < MAX_RETRIES - 1:
                sleep_for = backoff
                if resp is not None:
                    retry_after = resp.headers.get("Retry-After", "").strip()
                    if retry_after:
                        try:
                            sleep_for = max(sleep_for, min(float(retry_after), MAX_RETRY_AFTER))
                        except ValueError:
                            pass
                time.sleep(sleep_for)
                backoff *= 2
        if resp is None and last_exc is not None:
            raise RuntimeError(
                f"LanceDB request failed after {MAX_RETRIES} attempts for {path}: {last_exc}"
            ) from last_exc
        return resp

    @staticmethod
    def _raise_for_status(resp: requests.Response, action: str) -> None:
        """Raise a descriptive error for any non-200 answer."""
        if resp.status_code == 200:
            return
        hint = ""
        if resp.status_code in (401, 403):
            hint = " Check the 'api_key', 'project_name' and 'region' connection parameters."
        raise RuntimeError(
            f"LanceDB {action} failed: HTTP {resp.status_code} {resp.text[:500]}{hint}"
        )

    # ----- interface ------------------------------------------------------

    def list_tables(self) -> list[str]:
        """Discover tables via ``GET /v1/table/`` (page_token paginated)."""
        names: list[str] = []
        params = {"limit": LIST_TABLES_LIMIT}
        while True:
            resp = self._request_with_retry("GET", "/v1/table/", params=params)
            self._raise_for_status(resp, "list tables")
            body = resp.json()
            page = self._extract_table_names(body)
            names.extend(page)
            page_token = body.get("page_token") if isinstance(body, dict) else None
            # The service echoes the last name as page_token even on the final
            # page, so a short page also ends the listing.
            if not page_token or len(page) < LIST_TABLES_LIMIT:
                break
            params = {"limit": LIST_TABLES_LIMIT, "page_token": page_token}
        return names

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        """Derive the Spark schema from ``POST /v1/table/{name}/describe/``.

        When a ``columns`` table option is set, the schema is projected to those
        columns plus the columns the mode needs (see :meth:`_projection`), so it
        matches the records ``read_table`` returns.  ``_rowid`` (``LongType``) is
        always included.  A ``primary_keys`` or ``cursor_field`` naming a column
        the table does not have raises ``ValueError``.
        """
        table_options = self._table_options(table_options)
        schema = self._schema_from_describe(self._describe(table_name))
        if not schema.fields:
            raise RuntimeError(f"LanceDB describe returned no columns for table '{table_name}'")
        present = set(schema.fieldNames()) | {ROW_ID_COLUMN}
        missing = [c for c in self._required_columns(table_options) if c not in present]
        if missing:
            raise ValueError(
                f"LanceDB table '{table_name}' has no column(s) {missing} named by "
                "the 'primary_keys' / 'cursor_field' table options."
            )
        columns = self._projection(table_options)
        if columns:
            wanted = set(columns)
            schema = StructType([f for f in schema.fields if f.name in wanted])
        return self._with_row_id_field(schema)

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        """Report ingestion metadata for the mode selected by ``ingestion_type``.

        * ``snapshot`` (default) — ``primary_keys`` from the option, else
          ``["_rowid"]``; no cursor.
        * ``cdc`` — requires ``cursor_field`` and ``primary_keys``.
        * ``append`` — requires ``cursor_field``; no primary key.
        """
        table_options = self._table_options(table_options)
        self._sanitize_identifier(table_name)
        ingestion_type = self._ingestion_type_option(table_options)
        if ingestion_type == "snapshot":
            return {
                "primary_keys": self._primary_keys_option(table_options) or [ROW_ID_COLUMN],
                "cursor_field": None,
                "ingestion_type": "snapshot",
            }
        cursor_field = self._require_cursor_field(table_options, ingestion_type)
        if ingestion_type == "append":
            return {
                "primary_keys": [],
                "cursor_field": cursor_field,
                "ingestion_type": "append",
            }
        return {
            "primary_keys": self._require_cdc_primary_keys(table_options),
            "cursor_field": cursor_field,
            "ingestion_type": "cdc",
        }

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read one batch, routed by the ``ingestion_type`` table option."""
        table_options = self._table_options(table_options)
        ingestion_type = self._ingestion_type_option(table_options)
        if ingestion_type == "snapshot":
            return self._scan(table_name, table_options), {}
        cursor_field = self._require_cursor_field(table_options, ingestion_type)
        if ingestion_type == "cdc":
            self._require_cdc_primary_keys(table_options)
        return self._read_incremental(table_name, start_offset, table_options, cursor_field)

    def _read_incremental(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
        cursor_field: str,
    ) -> tuple[Iterator[dict], dict]:
        """One ``cdc`` / ``append`` microbatch on ``cursor_field`` (simple reader).

        The batch is the window ``since < cursor <= until`` with ``until`` from
        :meth:`_next_cut`; the partitioned reader builds the same window from
        :meth:`latest_offset` and :meth:`read_partition`.  When nothing is newer
        than ``since``, the batch is empty and the offset is unchanged, so
        ``Trigger.AvailableNow`` stops.
        """
        since = start_offset.get("cursor") if start_offset else None
        until = self._next_cut(table_name, table_options, cursor_field, since)
        if until is None:
            return iter([]), start_offset or {}
        window = self._cursor_window(table_name, cursor_field, since, until)
        return self._scan(table_name, table_options, extra_filter=window), {"cursor": until}

    def _next_cut(
        self,
        table_name: str,
        table_options: dict[str, str],
        cursor_field: str,
        since,
    ):
        """Return the upper bound of the next batch after ``since``, or ``None``.

        LanceDB's query API cannot sort, so this scans only ``cursor_field`` for
        rows with ``cursor > since`` and keeps the ``max_records_per_batch``
        smallest values (``heapq``, so memory stays O(max_records) however many
        rows match).  The largest of them is the bound.  The window
        ``since < cursor <= bound`` then holds every row that shares the bound,
        so the next batch's strict ``>`` cannot skip any of them.  Timestamp and
        date bounds are returned as ISO 8601 strings (JSON-serializable).  Rows
        with a null cursor never match a range filter and are not read.

        Late rows: a row written after a batch, with a cursor value at or below
        that batch's stored bound, is never read, because the next batch asks
        only for ``cursor > bound``.  ``cursor_field`` must therefore only grow
        for new and changed rows (e.g. a server-set ``updated_at``, or an id
        from a sequence); a client clock that lags, or a back-dated value, can
        lose rows.
        """
        kind = self._temporal_kind(table_name, cursor_field)
        cap = self._init_cap(kind)
        if cap is not None and since is not None and self._at_or_past(since, cap):
            return None  # caught up to _init_time: no batch until a later run
        lower = self._cursor_clause(cursor_field, ">", since, kind) if since is not None else None
        upper = self._cursor_clause(cursor_field, "<=", cap, kind) if cap is not None else None
        cursor_values = (
            row.get(cursor_field)
            # Rows here hold only the cursor and ``_rowid``, so page at the
            # API maximum rather than the user's ``batch_size`` (sized for full
            # rows, e.g. with embeddings): a large backfill needs far fewer calls.
            for row in self._scan(
                table_name,
                table_options,
                extra_filter=self._and_filters(lower, upper),
                columns=[cursor_field],
                batch_size=MAX_BATCH_SIZE,
            )
        )
        smallest = heapq.nsmallest(
            self._max_records_option(table_options),
            (v for v in cursor_values if v is not None),
        )
        return self._normalize_cursor(smallest[-1]) if smallest else None

    def _cursor_window(self, table_name: str, cursor_field: str, since, until) -> str:
        """The server-side filter ``since < cursor <= until`` (no lower bound if
        ``since`` is ``None``)."""
        kind = self._temporal_kind(table_name, cursor_field)
        return self._and_filters(
            self._cursor_clause(cursor_field, ">", since, kind) if since is not None else None,
            self._cursor_clause(cursor_field, "<=", until, kind),
        )

    # ----- partitioned streaming (SupportsPartitionedStream) ----------------

    def latest_offset(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
    ) -> dict:
        """End offset of the next batch after ``start_offset``.

        * ``cdc`` / ``append`` — ``{"cursor": <bound>}`` from :meth:`_next_cut`,
          which reads only the cursor column (LanceDB cannot sort or aggregate,
          so this is the cheapest way to find a bounded batch).  When nothing is
          newer, ``start_offset`` comes back unchanged (``{"cursor": None}`` on
          an empty table), so ``Trigger.AvailableNow`` stops; the pinned table
          version bounds a run on a table that keeps growing.
        * ``snapshot`` — ``{"version": <pinned table version>}``: one batch for
          the whole table, then the same offset again.
        """
        table_options = self._table_options(table_options)
        ingestion_type = self._ingestion_type_option(table_options)
        if ingestion_type == "snapshot":
            return {"version": self._table_version(table_name) or 0}
        cursor_field = self._require_cursor_field(table_options, ingestion_type)
        if ingestion_type == "cdc":
            self._require_cdc_primary_keys(table_options)
        since = (start_offset or {}).get("cursor")
        until = self._next_cut(table_name, table_options, cursor_field, since)
        if until is None:
            return start_offset or {"cursor": None}
        return {"cursor": until}

    def get_partitions(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
        end_offset: dict | None = None,
    ) -> Sequence[dict]:
        """Partition descriptors for a batch read or a streaming batch.

        LanceDB offers no cheap row count or range query to split a scan, so
        there is one partition per batch.  It carries the table ``version``
        pinned on the driver, so every executor (and any replay) reads the same
        snapshot.

        * Batch read (no offsets): the whole table.
        * Streaming, ``start == end``: no partitions.
        * Streaming ``snapshot``: the whole table.
        * Streaming ``cdc`` / ``append``: the window ``(start.cursor, end.cursor]``.
        """
        table_options = self._table_options(table_options)
        version = self._table_version(table_name)
        if start_offset is None and end_offset is None:
            return [{"version": version}]
        if (start_offset or {}) == (end_offset or {}):
            return []
        if self._ingestion_type_option(table_options) == "snapshot":
            return [{"version": version}]
        until = (end_offset or {}).get("cursor")
        if until is None:
            return []
        return [
            {
                "since": (start_offset or {}).get("cursor"),
                "until": until,
                "version": version,
            }
        ]

    def read_partition(
        self, table_name: str, partition: dict, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """Read one partition from :meth:`get_partitions` (runs on executors)."""
        table_options = self._table_options(table_options)
        version = partition.get("version")
        if "until" not in partition:
            return self._scan(table_name, table_options, version=version)
        ingestion_type = self._ingestion_type_option(table_options)
        cursor_field = self._require_cursor_field(table_options, ingestion_type)
        window = self._cursor_window(
            table_name, cursor_field, partition.get("since"), partition["until"]
        )
        return self._scan(table_name, table_options, extra_filter=window, version=version)

    # ----- describe / schema ----------------------------------------------

    def _describe(self, table_name: str) -> dict:
        """Return the (cached) ``describe`` answer for ``table_name``."""
        cached = self._describe_cache.get(table_name)
        if cached is not None:
            return cached
        safe = self._sanitize_identifier(table_name)
        resp = self._request_with_retry("POST", f"/v1/table/{quote(safe)}/describe/", json_data={})
        self._raise_for_status(resp, f"describe table '{table_name}'")
        body = resp.json()
        if not isinstance(body, dict):
            raise RuntimeError(
                f"LanceDB describe for table '{table_name}' returned an "
                f"unexpected body: {str(body)[:200]}"
            )
        self._describe_cache[table_name] = body
        return body

    def _temporal_kind(self, table_name: str, column: str) -> str | None:
        """Return ``"timestamp"`` / ``"date"`` for a temporal column, else ``None``.

        Read from the cached ``describe``; the type arrives as a string such as
        ``timestamp:us:UTC`` or as a ``{"type": "timestamp", ...}`` object.
        """
        schema = self._describe(table_name).get("schema")
        fields = schema.get("fields") if isinstance(schema, dict) else None
        for field in fields if isinstance(fields, list) else []:
            if not isinstance(field, dict) or field.get("name") != column:
                continue
            arrow_type = field.get("type")
            if isinstance(arrow_type, dict):
                arrow_type = arrow_type.get("type")
            name = str(arrow_type or "").lower()
            for kind in ("timestamp", "date"):
                if name.startswith(kind):
                    return kind
        return None

    def _table_version(self, table_name: str) -> int | None:
        version = self._describe(table_name).get("version")
        return version if isinstance(version, int) else None

    @staticmethod
    def _with_row_id_field(schema: StructType) -> StructType:
        """Return ``schema`` with a ``LongType`` ``_rowid`` field appended if absent."""
        if any(field.name == ROW_ID_COLUMN for field in schema.fields):
            return schema
        return StructType(
            list(schema.fields) + [StructField(ROW_ID_COLUMN, LongType(), nullable=False)]
        )

    @staticmethod
    def _schema_from_describe(body: dict) -> StructType:
        """Build a Spark schema from a ``describe`` answer (empty if no fields)."""
        schema = body.get("schema")
        fields = schema.get("fields") if isinstance(schema, dict) else None
        if not isinstance(fields, list):
            return StructType([])
        return StructType(
            [
                StructField(
                    field.get("name", ""),
                    arrow_type_to_spark_type(field.get("type", {})),
                    field.get("nullable", True),
                )
                for field in fields
                if isinstance(field, dict)
            ]
        )

    # ----- query / scan ---------------------------------------------------

    def _scan(
        self,
        table_name: str,
        table_options: dict[str, str],
        extra_filter: str | None = None,
        columns: list[str] | None = None,
        version: int | None = None,
        batch_size: int | None = None,
    ) -> Iterator[dict]:
        """Yield every row matching the filters, paged by keyset on ``_rowid``.

        ``extra_filter`` is AND-combined with the user ``filter_expression``.
        ``columns`` overrides the projection from :meth:`_projection` (the
        incremental modes' first pass reads only the cursor column).  ``_rowid``
        is always returned.  ``version`` overrides the pinned table version (a
        partition carries the version its driver planned with).  ``batch_size``
        overrides the ``batch_size`` option (the cursor-only pass pages at
        ``MAX_BATCH_SIZE``).

        Options, the table name and the table version are resolved here, before
        the first row is requested, so an unknown table or a bad option raises
        from ``read_table`` itself rather than on first iteration.
        """
        safe = self._sanitize_identifier(table_name)
        if columns is None:
            columns = self._projection(table_options)
        return self._iter_pages(
            table_name,
            endpoint=f"/v1/table/{quote(safe)}/query/",
            base_filter=self._and_filters(table_options.get("filter_expression"), extra_filter),
            columns=columns,
            batch_size=batch_size or self._batch_size_option(table_options),
            version=version if version is not None else self._table_version(table_name),
        )

    def _iter_pages(
        self,
        table_name: str,
        *,
        endpoint: str,
        base_filter: str | None,
        columns: list[str] | None,
        batch_size: int,
        version: int | None,
    ) -> Iterator[dict]:
        """Page through a plain scan by keyset on ``_rowid``, verifying it.

        The query API has no ORDER BY.  A plain scan (``"vector": {}``) returns
        rows in storage order, which is ``_rowid`` order (``fragment_id << 32 |
        offset``); verified on LanceDB Cloud for 49,484 rows across 21 fragments
        with deletions and updated rows, at page sizes from 1 to 10,000.  The
        connector does not rely on that silently:

        * every page must be strictly increasing in ``_rowid`` and start above
          the previous page's last id, checked before its rows are yielded;
        * after the last page, the number of rows yielded must equal
          ``count_rows`` for the same filter at the same pinned version.

        Either violation raises ``RuntimeError`` rather than skipping rows.
        """
        last_rowid = None
        yielded = 0
        while True:
            page_filter = self._and_filters(
                base_filter,
                f"{ROW_ID_COLUMN} > {last_rowid}" if last_rowid is not None else None,
            )
            payload: dict = {"vector": {}, "k": batch_size, "with_row_id": True}
            if version is not None:
                payload["version"] = version
            if page_filter:
                payload["filter"] = page_filter
            if columns:
                payload["columns"] = {"column_names": columns}

            resp = self._request_with_retry("POST", endpoint, json_data=payload)
            self._raise_for_status(resp, f"query table '{table_name}'")
            rows = self._project_columns(self._parse_arrow(resp.content), columns)
            last_rowid = self._check_page_order(table_name, rows, last_rowid)
            yield from rows
            yielded += len(rows)
            if len(rows) < batch_size:
                break
        self._check_scan_complete(table_name, base_filter, version, yielded)

    @staticmethod
    def _check_page_order(table_name: str, rows: list[dict], last_rowid) -> int | None:
        """Return the page's last ``_rowid`` after checking keyset order."""
        previous = last_rowid
        for row in rows:
            rowid = row.get(ROW_ID_COLUMN)
            if rowid is None or (previous is not None and rowid <= previous):
                raise RuntimeError(
                    f"LanceDB query for '{table_name}' returned rows out of "
                    f"'{ROW_ID_COLUMN}' order ({rowid} after {previous}); keyset "
                    "paging would skip rows, so the read is stopped."
                )
            previous = rowid
        return previous

    def _check_scan_complete(
        self, table_name: str, base_filter: str | None, version: int | None, yielded: int
    ) -> None:
        """Compare a finished scan with ``count_rows`` at the same version."""
        if version is None:
            return  # no pinned snapshot to count against
        body: dict = {"version": version}
        if base_filter:
            body["predicate"] = base_filter
        safe = self._sanitize_identifier(table_name)
        resp = self._request_with_retry(
            "POST", f"/v1/table/{quote(safe)}/count_rows/", json_data=body
        )
        self._raise_for_status(resp, f"count rows of table '{table_name}'")
        expected = resp.json()
        if isinstance(expected, int) and expected != yielded:
            raise RuntimeError(
                f"LanceDB scan of '{table_name}' at version {version} returned "
                f"{yielded} rows but count_rows reports {expected}; the read is "
                "stopped rather than skipping rows."
            )

    @staticmethod
    def _parse_arrow(content: bytes) -> list[dict]:
        """Decode an Arrow IPC answer: file format (what the service sends) or stream."""
        if not content:
            return []
        try:
            table = pa.ipc.open_file(io.BytesIO(content)).read_all()
        except (pa.ArrowInvalid, OSError, ValueError):
            table = pa.ipc.open_stream(io.BytesIO(content)).read_all()
        return table.to_pylist()

    @staticmethod
    def _project_columns(rows: list[dict], columns: list[str] | None) -> list[dict]:
        """Re-filter rows to the requested columns, always keeping ``_rowid``.

        A no-op when the server already projected; guards against API versions
        that ignore the ``columns`` projection.
        """
        if not columns:
            return rows
        wanted = set(columns) | {ROW_ID_COLUMN}
        if rows and all(key in wanted for key in rows[0].keys()):
            return rows
        return [{k: v for k, v in row.items() if k in wanted} for row in rows]

    # ----- options helpers ------------------------------------------------

    def _batch_size_option(self, table_options: dict[str, str]) -> int:
        raw = table_options.get("batch_size", str(DEFAULT_BATCH_SIZE))
        try:
            value = int(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"LanceDB option 'batch_size' must be an integer; got {raw!r}"
            ) from exc
        if not 1 <= value <= MAX_BATCH_SIZE:
            raise ValueError(
                f"LanceDB option 'batch_size' must be between 1 and {MAX_BATCH_SIZE}; got {value}"
            )
        return value

    def _columns_option(self, table_options: dict[str, str]) -> list[str] | None:
        """Parse the ``columns`` projection option (JSON array, or a single name)."""
        return self._parse_name_list(table_options.get("columns"), "columns")

    def _required_columns(self, table_options: dict[str, str]) -> list[str]:
        """Columns the ingestion mode needs in every record.

        ``primary_keys`` for ``snapshot`` / ``cdc`` (``append`` has no key) and
        ``cursor_field`` for ``cdc`` / ``append``.  ``_rowid`` is handled
        separately: it is always requested and always kept.
        """
        ingestion_type = self._ingestion_type_option(table_options)
        required: list[str] = []
        if ingestion_type in ("snapshot", "cdc"):
            required += self._primary_keys_option(table_options) or []
        if ingestion_type in ("cdc", "append"):
            raw = table_options.get("cursor_field")
            if raw:
                required.append(self._validate_name(raw, "cursor_field"))
        return [c for c in dict.fromkeys(required) if c != ROW_ID_COLUMN]

    def _projection(self, table_options: dict[str, str]) -> list[str] | None:
        """The ``columns`` option plus the mode's required columns, or ``None``.

        A projection that left out the primary key or the cursor would produce
        records the pipeline cannot merge or checkpoint, so those columns are
        added rather than dropped.
        """
        columns = self._columns_option(table_options)
        if not columns:
            return None
        return list(dict.fromkeys(columns + self._required_columns(table_options)))

    def _primary_keys_option(self, table_options: dict[str, str]) -> list[str] | None:
        """Parse the optional ``primary_keys`` option (JSON array, or a name)."""
        return self._parse_name_list(table_options.get("primary_keys"), "primary_keys")

    def _require_cdc_primary_keys(self, table_options: dict[str, str]) -> list[str]:
        primary_keys = self._primary_keys_option(table_options)
        if not primary_keys:
            raise ValueError(
                "LanceDB 'ingestion_type=cdc' requires a 'primary_keys' table option "
                "naming a column that identifies a row across updates. '_rowid' "
                "cannot be used: it is a row address that changes when a row is "
                "updated or compacted."
            )
        return primary_keys

    @staticmethod
    def _require_cursor_field(table_options: dict[str, str], ingestion_type: str) -> str:
        """Return the validated ``cursor_field`` option, raising if it is unset."""
        raw = table_options.get("cursor_field")
        if raw is None or raw == "":
            raise ValueError(
                f"LanceDB 'ingestion_type={ingestion_type}' requires a "
                "'cursor_field' table option naming an orderable column (e.g. a "
                "timestamp or an increasing id)."
            )
        return LancedbLakeflowConnect._validate_name(raw, "cursor_field")

    @staticmethod
    def _ingestion_type_option(table_options: dict[str, str]) -> str:
        """Return the ``ingestion_type`` option (default ``snapshot``)."""
        raw = (table_options.get("ingestion_type") or "snapshot").strip().lower()
        if raw not in VALID_INGESTION_TYPES:
            raise ValueError(
                f"Invalid 'ingestion_type': {raw!r}. Must be one of {list(VALID_INGESTION_TYPES)}."
            )
        return raw

    def _max_records_option(self, table_options: dict[str, str]) -> int:
        raw = table_options.get("max_records_per_batch", str(DEFAULT_MAX_RECORDS))
        try:
            value = int(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"LanceDB option 'max_records_per_batch' must be an integer; got {raw!r}"
            ) from exc
        if value < 1:
            raise ValueError(
                f"LanceDB option 'max_records_per_batch' must be at least 1; got {value}"
            )
        return value

    @staticmethod
    def _parse_name_list(raw, option_name: str) -> list[str] | None:
        """Parse a name-list option (JSON array, list, or a single name).

        Validates each name (alphanumeric, underscore, dot) to prevent injection
        into the query.  Returns ``None`` when unset or empty.
        """
        if raw is None:
            return None
        if isinstance(raw, list):
            value = raw
        else:
            try:
                value = json.loads(raw)
            except (TypeError, json.JSONDecodeError):
                value = [raw]
            if not isinstance(value, list):
                value = [value]

        names = [LancedbLakeflowConnect._validate_name(name, option_name) for name in value]
        return names or None

    @staticmethod
    def _validate_name(name, option_name: str) -> str:
        """Validate a single column/field name for safe query interpolation."""
        if not isinstance(name, str):
            raise ValueError(f"LanceDB option {option_name!r} must contain column name strings")
        if not name.replace("_", "").replace(".", "").isalnum():
            raise ValueError(
                f"Invalid name in {option_name!r}: {name!r}. Only alphanumeric, "
                "underscore, and dot are allowed."
            )
        return name

    # ----- filter / cursor helpers ----------------------------------------

    @staticmethod
    def _and_filters(*clauses: str | None) -> str | None:
        """AND-combine the non-empty clauses (parenthesized when there are several)."""
        parts = [c for c in clauses if c]
        if len(parts) <= 1:
            return parts[0] if parts else None
        return " AND ".join(f"({c})" for c in parts)

    @staticmethod
    def _cursor_clause(cursor_field: str, op: str, value, kind: str | None) -> str:
        return f"{cursor_field} {op} {LancedbLakeflowConnect._format_cursor_value(value, kind)}"

    def _init_cap(self, kind: str | None):
        """The ``_init_time`` bound for a ``timestamp`` or ``date`` cursor, else ``None``.

        Numeric and string cursors have no wall-clock meaning; the pinned table
        version is their bound.
        """
        if kind == "timestamp":
            return self._init_time
        if kind == "date":
            return self._init_time.date()
        return None

    @staticmethod
    def _at_or_past(since, cap) -> bool:
        """Whether a stored cursor offset (ISO string or value) is ``>= cap``."""
        try:
            if isinstance(cap, datetime):
                value = (
                    since
                    if isinstance(since, datetime)
                    else datetime.fromisoformat(str(since).replace("Z", "+00:00"))
                )
                if value.tzinfo is None:
                    value = value.replace(tzinfo=timezone.utc)
                return value >= cap
            value = since if isinstance(since, date) else date.fromisoformat(str(since)[:10])
            return value >= cap
        except ValueError:
            return False  # not a temporal offset: let the server-side filter decide

    @staticmethod
    def _format_cursor_value(value, kind: str | None = None) -> str:
        """Format a cursor value as a Lance SQL literal.

        The service does not convert a quoted string to a number, timestamp or
        date (``could not convert to literal of type ...``), so numbers are
        emitted bare and temporal columns (``kind``) get a typed literal such as
        ``timestamp '2024-01-18T14:06:20+00:00'``.  Other values are
        single-quoted with embedded quotes escaped.
        """
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (int, float)):
            return str(value)
        escaped = str(LancedbLakeflowConnect._normalize_cursor(value)).replace("'", "''")
        return f"{kind} '{escaped}'" if kind else f"'{escaped}'"

    @staticmethod
    def _normalize_cursor(value):
        """Return a JSON-serializable cursor value for the offset.

        Arrow timestamps and dates decode to ``datetime`` / ``date``; they are
        stored as ISO 8601 strings, which the service converts back to the
        column type in the next batch's filter.
        """
        if isinstance(value, (date, datetime)):
            return value.isoformat()
        return value

    @staticmethod
    def _extract_table_names(body) -> list[str]:
        """Extract table names from a List Tables response (bare or wrapped).

        An answer in any other shape raises rather than reading as "no tables".
        """
        tables = body.get("tables") if isinstance(body, dict) else body
        if not isinstance(tables, list):
            raise RuntimeError(
                "LanceDB list tables returned an unexpected body: expected a list of "
                f"tables or an object with a 'tables' list, got {type(body).__name__}"
                + (f" with keys {sorted(body)[:10]}" if isinstance(body, dict) else "")
            )
        names = []
        for entry in tables:
            name = entry.get("name") if isinstance(entry, dict) else entry
            if not isinstance(name, str):
                raise RuntimeError(
                    f"LanceDB list tables returned an entry that is not a table name: {entry!r}"
                )
            names.append(name)
        return names

    @staticmethod
    def _sanitize_identifier(identifier: str) -> str:
        """Reject identifiers with characters unsafe for URL/host interpolation."""
        if not identifier or not identifier.replace("-", "").replace("_", "").isalnum():
            raise ValueError(
                f"Invalid identifier: {identifier!r}. Only alphanumeric, hyphen, and "
                "underscore are allowed."
            )
        return identifier
