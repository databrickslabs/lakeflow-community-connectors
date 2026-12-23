"""Energy Quantified Lakeflow connector.

Wraps the public Energy Quantified REST API (https://app.energyquantified.com/api)
behind a single ``LakeflowConnect`` implementation.

The connector exposes six tables drawn from EQ's curve-centric data
model.  Five of them are curve-scoped (``curve_name`` for one curve, or
``curve_names`` for a JSON list of curves; the offset keeps one entry per
curve under ``"curves"``); three use range queries that map naturally
to partitioned reads:

    +-------------+------------+----------+-----------------------------+
    | Table       | Ingestion  | Cursor   | Partitioned?                |
    +-------------+------------+----------+-----------------------------+
    | curves      | snapshot   | -        | No (single page sequence)   |
    | timeseries  | cdc        | datetime*| Yes (begin/end range)       |
    | instances   | append     | issued   | No (cursor walk-backward)   |
    | periods     | snapshot   | -        | No (one request per curve)  |
    | ohlc        | append     | traded_at| Yes (begin/end range)       |
    | srmc        | append     | date     | Yes (begin/end range)       |
    +-------------+------------+----------+-----------------------------+

    * The read range follows this field; the CDC sequence column
      (``cursor_field``) of ``timeseries`` is ``fetched_at``, the time the
      row was read.

For partitioned tables the connector implements
``SupportsPartitionedStream`` so Spark can split a date range across
executors.  ``is_partitioned`` returns ``False`` for ``curves``,
``instances`` and ``periods`` so the framework falls back to
``simpleStreamReader`` for those three.

``periods`` is a snapshot because Energy Quantified cuts each period at
the request's ``begin`` / ``end``: a windowed read would split one
period into several rows with different ``begin`` keys.

See ``energy_quantified_api_doc.md`` for full endpoint details, the
``+`` encoding quirk for curve names, EQ's ``Europe/Gas_Day`` synthetic
timezone, and other per-table notes.
"""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterator, NamedTuple

import requests
from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsPartitionedStream,
)

# pylint: disable-next=line-too-long
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_schemas import (
    API_BASE_URL,
    DEFAULT_CURVES_PAGE_SIZE,
    DEFAULT_FORWARD_DAYS,
    DEFAULT_INITIAL_LOOKBACK_DAYS,
    DEFAULT_INSTANCES_LIMIT,
    DEFAULT_INSTANCES_MAX_RECORDS,
    DEFAULT_LOOKBACK_DAYS,
    DEFAULT_PARTITION_DAYS,
    DEFAULT_RANGE_MAX_RECORDS,
    DEFAULT_TAG_MAX_AGE_DAYS,
    FORWARD_TABLES,
    INSTANCES_PUBLISH_MARGIN_DAYS,
    LOOKBACK_TABLES,
    MAX_CURVES_PAGE_SIZE,
    MAX_FORWARD_DAYS,
    MAX_INSTANCES_LIMIT,
    MIN_CURVES_PAGE_SIZE,
    OHLC_HISTORY_PROBE_DAYS,
    PARTITIONED_TABLES,
    RANGE_TABLE_TIME_FIELDS,
    SUPPORTED_TABLES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)
# pylint: disable-next=line-too-long
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_responses import (
    explode_instance_response,
    explode_ohlc_response,
    explode_periods_response,
    explode_srmc_response,
    explode_timeseries_response,
    normalise_curve,
)
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_utils import (
    RateLimiter,
    api_get,
    bucket_windows,
    days_ago_iso_date,
    encode_curve_name,
    frequency_bucket,
    is_date_only,
    parse_bounded_int_option,
    parse_iso_date_or_datetime,
    parse_max_records,
    require_option,
    resolve_curve_names,
    to_eq_datetime,
    to_iso_date,
    to_iso_datetime,
)


_LOG = logging.getLogger(__name__)

# EQ issue times have one-second resolution; used to turn inclusive
# ``issued-at-*`` bounds into exclusive ones.
_ISSUED_STEP = timedelta(seconds=1)


def _parse_issued(value: str | None) -> datetime | None:
    """Parse an EQ ``issued`` value to an aware UTC datetime.

    EQ may return ``issued`` with a local offset (``+02:00``), so
    values must be compared as datetimes, never as text.
    ``parse_iso_date_or_datetime`` always returns an aware value.
    """
    parsed = parse_iso_date_or_datetime(value)
    return None if parsed is None else parsed.astimezone(timezone.utc)


class _InstancesWalk(NamedTuple):
    """Result of one backward walk through an ``instances`` window."""

    records: list[dict]
    cut_at: datetime | None
    newest_by_tag: dict[str, datetime]


def _merge_marks(*marks: dict[str, datetime]) -> dict[str, datetime]:
    """Merge per-tag marks, keeping the newest issue time for each tag."""
    merged: dict[str, datetime] = {}
    for mark in marks:
        for tag, issued in mark.items():
            merged[tag] = max(issued, merged.get(tag, issued))
    return merged


def _parse_marks(raw: dict[str, str] | None) -> dict[str, datetime]:
    """Parse a ``{tag: issued}`` offset map, raising on a bad value."""
    marks: dict[str, datetime] = {}
    for tag, value in (raw or {}).items():
        parsed = _parse_issued(value)
        if parsed is None:
            raise ValueError(f"Invalid instances offset mark for tag {tag!r}: {value!r}")
        marks[tag] = parsed
    return marks


def _format_marks(marks: dict[str, datetime]) -> dict[str, str]:
    return {tag: to_eq_datetime(issued) for tag, issued in sorted(marks.items())}


def _at_or_after(value: str | None, cap: datetime | None) -> bool:
    """Return whether a record time is at or after ``cap``.

    Unparseable or missing values are kept (``False``) rather than
    silently dropped.
    """
    parsed = parse_iso_date_or_datetime(value)
    return parsed is not None and cap is not None and parsed >= cap


def _raise_if_issue_time_is_full(issued: datetime, page: list) -> None:
    """Raise when ``issued`` fills a whole ``MAX_INSTANCES_LIMIT`` page.

    The API returns at most that many instances per request, so with a
    full page at one issue time more tags may exist that can never be
    reached.  Moving on to older issue times would lose them silently.
    """
    count = sum(
        1
        for ts_obj in page
        if _parse_issued((ts_obj.get("instance") or {}).get("issued")) == issued
    )
    if count < MAX_INSTANCES_LIMIT:
        return
    raise RuntimeError(
        f"{count} or more instances share issue time {issued}, the most one Energy "
        "Quantified request returns, so any others cannot be read; the instances sync "
        "stops instead of skipping them. Narrow the tags read with the 'tags' or "
        "'exclude_tags' table option."
    )


def _curve_offsets(offset: dict | None) -> dict[str, dict]:
    """The per-curve entries of an offset (``{"curves": {curve: {...}}}``)."""
    return dict((offset or {}).get("curves") or {})


def _read_each_curve(
    curves: list[str],
    start_offset: dict | None,
    max_records: int | None,
    read_curve: Callable[[str, dict | None, int | None], tuple[list[dict], dict | None]],
) -> tuple[Iterator[dict], dict]:
    """Read ``curves`` in order on the driver, sharing one ``max_records`` budget.

    ``read_curve(curve, saved entry, budget)`` returns the curve's rows
    and its next entry (``None`` or ``{}`` for none).  Stops once the
    budget is used; the remaining curves keep their entries for the next
    batch.  Entries of curves no longer configured are kept, so a curve
    removed and later re-added resumes where it stopped.  Returns the
    start offset unchanged when no entry moved.
    """
    saved = _curve_offsets(start_offset)
    records: list[dict] = []
    entries = dict(saved)
    for curve in curves:
        budget = None if max_records is None else max_records - len(records)
        if budget is not None and budget <= 0:
            break
        rows, entry = read_curve(curve, saved.get(curve), budget)
        records.extend(rows)
        if entry:
            entries[curve] = entry
    next_offset = {"curves": entries} if entries else {}
    if next_offset == (start_offset or {}):
        return iter([]), start_offset or {}
    return iter(records), next_offset


def _curve_options(table_options: dict[str, str], curve: str) -> dict[str, str]:
    """``table_options`` for one curve: ``curve_name`` set, ``curve_names`` removed."""
    options = {k: v for k, v in table_options.items() if k != "curve_names"}
    return {**options, "curve_name": curve}


class EnergyQuantifiedLakeflowConnect(LakeflowConnect, SupportsPartitionedStream):
    """LakeflowConnect implementation for Energy Quantified.

    Connection options:
        api_key (required, secret) — Energy Quantified API key, sent
            as the ``X-API-Key`` header on every request.

    Per-table options (read from ``table_options`` per call):
        curve_name (required for non-``curves`` tables)
            Exact curve identifier; URL-encoded into the path.
        period (required for ``srmc``; optional for ``ohlc``)
            Contract period — ``month`` / ``quarter`` / ``year`` /
            ``week`` / ``day``.
        front (required for ``srmc`` unless ``delivery`` is provided;
            optional for ``ohlc``)
            Front contract number (1 = front month, 2 = next, ...).
        delivery (optional for ``ohlc`` / ``srmc``)
            Specific delivery date.  Mutually exclusive with
            ``front`` on ``srmc``.
        frequency (optional for ``timeseries``)
            Aggregation frequency override (``H``, ``P1D``, ...).
        timezone (optional)
            Timezone for returned datetimes.  Defaults to ``UTC``.
        start_date / end_date (optional)
            Date range for range-query tables.  Falls back to
            ``now() - 30d`` and ``now()`` respectively.  ``start_date``
            also bounds the first ``instances`` sync by issue date.
        curve_name / curve_names
            The curve a curve-scoped table reads, or a JSON list of
            curves (exactly one of the two).  Each curve keeps its own
            cursor in the offset, so a curve added later backfills from
            ``start_date`` on its own.
        lookback_days (optional)
            Cursor lookback for the ``timeseries`` CDC table
            (default 7).  Re-reads recent days on every run
            (each new connector instance) to catch revisions.
        forward_days (optional)
            ``timeseries`` and ``periods``: also read this many days
            after today (default 0) on every run, for
            curves with future values (weather, scenarios).
        partition_days (optional)
            Per-partition window size for the partitioned range
            tables (not ``periods``, read in one request).  Default
            30 days; tune to balance executor parallelism against
            request count.
        max_records_per_batch (optional)
            Admission-control cap on records returned per call, for
            ``instances`` (default 50,000; ``0`` removes it) and for
            range tables on the single-driver path (``read_table``,
            default 50,000).  Batches are cut only between whole instances /
            windows.  Partitioned reads ignore it; their batch size is
            set by ``partition_days``.
    """

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)

        api_key = options.get("api_key")
        if not api_key:
            raise ValueError("Energy Quantified connector requires 'api_key'")

        self._session = requests.Session()
        self._session.headers.update(
            {
                "X-API-Key": api_key,
                "Accept": "application/json",
            }
        )
        self._rate_limiter = RateLimiter()

        # Init-time cap.  Append / CDC tables clamp their returned
        # cursor to this value so Trigger.AvailableNow converges even
        # when the source is continuously publishing new data.  A
        # subsequent trigger creates a fresh instance with a newer
        # ``_init_ts`` and picks up the gap.
        #
        # ``_init_ts`` uses Energy Quantified's space-separated datetime
        # form (e.g. ``2026-05-11 12:00:00+00:00``) because EQ's query
        # parser rejects the canonical ``T``-separated ISO 8601 form on
        # ``issued-at-latest`` / ``issued-at-earliest``.  Records may
        # carry ``issued`` with a local offset, so the connector
        # compares them as datetimes (``_parse_issued``), never as text.
        now = datetime.now(timezone.utc)
        self._init_ts = to_eq_datetime(now)
        self._init_date = to_iso_date(now)

    # ================================================================== #
    # LakeflowConnect interface
    # ================================================================== #

    def list_tables(self) -> list[str]:
        return list(SUPPORTED_TABLES)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(f"Unsupported table: {table_name!r}")
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        if table_name not in TABLE_METADATA:
            raise ValueError(f"Unsupported table: {table_name!r}")
        return TABLE_METADATA[table_name]

    def read_table(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict]:
        if table_name not in SUPPORTED_TABLES:
            raise ValueError(f"Unsupported table: {table_name!r}")
        start_offset = start_offset or {}

        if table_name == "curves":
            return self._read_curves(table_options)
        if table_name == "instances":
            return self._read_instances_curves(start_offset, table_options)
        if table_name == "periods":
            return self._read_periods(table_options)

        # Range-query tables.  They prefer the partitioned path (via
        # ``read_partition``) but must remain usable from the single-
        # driver fallback too: SimpleDataSourceStreamReader is used
        # whenever ``is_partitioned`` returns False, and the framework
        # may also call ``read_table`` directly for batch reads if
        # ``get_partitions`` raises.
        return self._read_range_table(table_name, start_offset, table_options)

    # ================================================================== #
    # SupportsPartitionedStream
    # ================================================================== #

    def is_partitioned(self, table_name: str) -> bool:
        """Return whether this table runs through the partitioned path.

        ``curves`` (paginated catalog), ``instances`` (cursor walk-
        backward) and ``periods`` (snapshot, one request per curve) stay
        on the single-driver path.  The three range-query tables benefit
        from parallel reads.
        """
        return table_name in PARTITIONED_TABLES

    def latest_offset(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
    ) -> dict:
        """Return the end offset of the next microbatch: one cursor per curve.

        Only invoked for partitioned-streaming tables — see
        ``is_partitioned``.  Each curve's cursor is the exclusive end
        date the next microbatch reads up to: ``end_date`` if it is
        before today, else the init date.  A curve with no saved cursor
        whose ``start_date`` is at or after that end is left out, so a
        corrected ``start_date`` still applies on the next run.
        """
        if table_name not in PARTITIONED_TABLES:
            # Defensive — the framework only calls this for
            # partitioned tables.
            return {"cursor": self._init_date}

        saved = _curve_offsets(start_offset)
        # Curves no longer configured keep their entries, so one removed
        # and later re-added resumes where it stopped (as on read_table).
        entries = dict(saved)
        for curve in resolve_curve_names(table_options, table_name):
            has_cursor = bool((saved.get(curve) or {}).get("cursor"))
            if has_cursor or self._resolve_range_start_date(table_options) < self._cursor_end(
                table_options
            ):
                end_entry = self._end_entry(table_name, table_options)
                saved_cursor = (saved.get(curve) or {}).get("cursor")
                if saved_cursor and saved_cursor > end_entry["cursor"]:
                    # A lowered end_date must not move a saved cursor
                    # backward (a later run would re-read and duplicate).
                    continue
                entries[curve] = end_entry
        if not entries:
            return start_offset or {}
        return {"curves": entries}

    def _end_entry(self, table_name: str, table_options: dict[str, str]) -> dict:
        """A curve's entry once its read reaches the cursor end.

        For the CDC table (``timeseries``) whose cursor end is today, it
        also records the run (``as_of``, the init time), so each new run
        re-reads the lookback and ``forward_days`` windows even when the
        cursor date has not moved; within one run the entry is stable, so
        ``Trigger.AvailableNow`` still ends.  An ``end_date`` in the past
        is a fixed range that no longer changes, so its finished entry is
        the same on every run and nothing is read again.
        """
        cursor_end = self._cursor_end(table_options)
        entry = {"cursor": cursor_end}
        if table_name in LOOKBACK_TABLES and cursor_end == self._init_date:
            entry["as_of"] = self._init_ts
        return entry

    def get_partitions(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
        end_offset: dict | None = None,
    ) -> list[dict]:
        """Split the date range of every curve into per-partition windows.

        The framework calls this for every table when the connector
        inherits from ``SupportsPartition`` — ``is_partitioned`` is
        only honoured on the streaming path.  For non-partitioned
        tables we raise ``NotImplementedError`` so the framework's
        per-task proxy falls back to ``read_table`` (it treats any
        exception from ``get_partitions`` as "this table isn't
        partitionable").

        Each partition is one ``{"curve_name", "begin", "end"}`` window,
        built by :meth:`_curve_windows` (shared with ``read_table``).

        ``max_records_per_batch`` deliberately does not apply here:
        each partition is one whole window, and truncating it would
        drop rows the offset has already moved past.  Batch size on
        this path is set by ``partition_days`` (documented in README).
        """
        if table_name not in PARTITIONED_TABLES:
            raise NotImplementedError(f"Table '{table_name}' does not support partitioned reads")

        curves = resolve_curve_names(table_options, table_name)
        partitions: list[dict] = []
        for curve in curves:
            span = self._partition_span(table_options, curve, start_offset, end_offset)
            if span is None:
                continue
            start, end, from_saved = span
            curve_options = _curve_options(table_options, curve)
            if table_name == "ohlc" and not from_saved:
                self._check_ohlc_history(curve_options, start, end)
            partitions.extend(
                {**window, "curve_name": curve}
                for window in self._curve_windows(table_name, table_options, start, end, from_saved)
            )
        return partitions

    def _partition_span(
        self,
        table_options: dict[str, str],
        curve: str,
        start_offset: dict | None,
        end_offset: dict | None,
    ) -> tuple[str, str, bool] | None:
        """``(start, end, from_saved)`` for one curve's partitions, or None.

        Batch mode (no offsets) covers ``start_date`` to the cursor end.
        Streaming covers the saved cursor (or ``start_date``) to the end
        offset's cursor; a curve with no end cursor, or whose saved
        cursor equals it (Spark feeds the prior end back as the start
        when there is nothing new), has nothing to read.  A saved entry
        with the same cursor date but an earlier ``as_of`` (a new run)
        re-reads the lookback and ``forward_days`` windows.
        """
        if start_offset is None and end_offset is None:
            return self._resolve_range_start_date(table_options), self._cursor_end(
                table_options
            ), False
        end_entry = _curve_offsets(end_offset).get(curve) or {}
        saved_entry = _curve_offsets(start_offset).get(curve) or {}
        end, saved = end_entry.get("cursor"), saved_entry.get("cursor")
        if not end or saved_entry == end_entry:
            return None
        if saved:
            # A cursor saved by a batch-limit cut resumes the same read, so
            # it does not re-apply the lookback.
            return saved, end, not saved_entry.get("resume")
        return self._resolve_range_start_date(table_options), end, False

    def _curve_windows(
        self,
        table_name: str,
        table_options: dict[str, str],
        start: str,
        end: str,
        from_saved: bool,
    ) -> list[dict]:
        """The ``begin``/``end`` windows one curve reads, shared by both read paths.

        ``[start, end)`` in ``partition_days`` windows, widened back by
        ``lookback_days`` when ``start`` is a saved cursor of a CDC
        table.  When ``end`` is the init date, the ``forward_days``
        windows after it follow (``timeseries``).

        With a ``timeseries`` ``frequency`` coarser than a day, the API
        returns one row per bucket keyed by its start, and a request
        that begins or ends inside a bucket returns a partial aggregate
        under that key.  So the start (after the lookback) moves back to
        its bucket start and every window edge is a bucket start, which
        also joins the ``forward_days`` windows to the ones before them.
        """
        partition_days = parse_bounded_int_option(
            table_options, "partition_days", DEFAULT_PARTITION_DAYS, minimum=1
        )
        if from_saved and table_name in LOOKBACK_TABLES:
            lookback = parse_bounded_int_option(
                table_options, "lookback_days", DEFAULT_LOOKBACK_DAYS, minimum=0
            )
            start = _subtract_days_iso_date(start, lookback)
        bucket = (
            frequency_bucket(table_options.get("frequency")) if table_name == "timeseries" else None
        )
        if bucket is not None:
            data_end = self._data_end(table_name, table_options) if end == self._init_date else end
            return bucket_windows(start, data_end, partition_days, bucket)
        windows = _split_date_range_into_partitions(start, end, partition_days)
        if end == self._init_date:
            data_end = self._data_end(table_name, table_options)
            windows += _split_date_range_into_partitions(end, data_end, partition_days)
        return windows

    def _forward_days(self, table_name: str, table_options: dict[str, str]) -> int:
        """``forward_days`` for the tables that support it, else 0."""
        days = parse_bounded_int_option(
            table_options,
            "forward_days",
            DEFAULT_FORWARD_DAYS,
            minimum=0,
            maximum=MAX_FORWARD_DAYS,
        )
        return days if table_name in FORWARD_TABLES else 0

    def _cursor_end(self, table_options: dict[str, str]) -> str:
        """The furthest a saved cursor goes: ``end_date`` if before today, else today."""
        return min(self._resolve_end_date(table_options), self._init_date)

    def _data_end(self, table_name: str, table_options: dict[str, str]) -> str:
        """The exclusive end of the data a read keeps.

        The init date, or ``forward_days`` after it for ``timeseries`` /
        ``periods`` (never past an explicit ``end_date``).
        """
        days = self._forward_days(table_name, table_options)
        if not days:
            return self._init_date
        forward = to_iso_date(parse_iso_date_or_datetime(self._init_date) + timedelta(days=days))
        explicit = (table_options.get("end_date") or "").strip()
        return min(explicit, forward) if explicit else forward

    def read_partition(
        self,
        table_name: str,
        partition: dict,
        table_options: dict[str, str],
    ) -> Iterator[dict]:
        """Read records for one partitioned date window of one curve.

        Runs on Spark executors.  ``partition`` carries the curve and the
        ``begin``/``end`` window; any per-table parameters come from
        ``table_options``.
        """
        if table_name not in PARTITIONED_TABLES:
            raise ValueError(f"Table '{table_name}' does not support partitioned reads")
        curve = partition.get("curve_name") or resolve_curve_names(table_options, table_name)[0]
        fetch = self._range_fetcher(table_name)
        rows = fetch(_curve_options(table_options, curve), partition["begin"], partition["end"])
        return iter(self._before_data_end(table_name, table_options, rows))

    def batch_read_follows_offsets(self, table_name: str, table_options: dict[str, str]) -> bool:
        """A batch read of ``instances`` or a range table follows the offsets to the end.

        Otherwise a direct ``spark.read`` that reads through ``read_table``
        (always for ``instances``; for a range table when the framework
        falls back because ``get_partitions`` failed) would stop after
        the first ``max_records_per_batch`` rows.  Every reader returns
        its start offset once nothing is left, so following the offsets
        ends.  Needs framework 0.2.0 or later.
        """
        return table_name == "instances" or table_name in PARTITIONED_TABLES

    def _before_data_end(
        self, table_name: str, table_options: dict[str, str], rows: list[dict]
    ) -> list[dict]:
        """Drop rows at or after the data end (the init date, plus ``forward_days``).

        Shared by the partitioned and single-driver paths so they agree.
        Compared as datetimes: a value with a local offset (e.g.
        ``2026-12-10T00:30:00+01:00``) can sort after the end date as
        text while still being before it in UTC, and vice versa.
        """
        time_field = RANGE_TABLE_TIME_FIELDS[table_name]
        if (table_options.get("timezone") or "UTC").strip().upper() != "UTC":
            # The API reads begin/end in the requested timezone, so its own
            # exclusive ``end`` already bounds the window; a UTC-midnight cut
            # here would drop the hours between UTC and local midnight that
            # the next window (starting at local midnight) never asks for.
            return rows
        end_dt = parse_iso_date_or_datetime(self._data_end(table_name, table_options))
        return [row for row in rows if not _at_or_after(row.get(time_field), end_dt)]

    # ================================================================== #
    # periods — one request per curve (snapshot)
    # ================================================================== #

    def _read_periods(self, table_options: dict[str, str]) -> tuple[Iterator[dict], dict]:
        """Read every curve's periods from ``start_date`` to the data end, once.

        Energy Quantified cuts each period at the request's ``begin`` and
        ``end``.  Windows (or a lookback) would add cuts, and each cut
        piece would become its own row with its own ``begin`` key, so the
        table would hold overlapping pieces of one period.  One request
        per curve cuts a period only at ``start_date`` and the data end.
        No offset is kept: each run reads the whole range again.

        ``start_date`` is required: with the 30-day default, each run
        would replace the table with the last 30 days and delete every
        period that ended before them.  For the same reason a range with
        no days (``start_date`` in the future, or an ``end_date`` at or
        before it) raises instead of reading an empty snapshot.
        """
        curves = resolve_curve_names(table_options, "periods")
        require_option(table_options, "start_date", "periods")
        start = self._resolve_range_start_date(table_options)
        end = self._periods_end(table_options)
        if start >= end:
            raise ValueError(
                f"Table 'periods' has start_date {start!r} at or after the end of the "
                f"read {end!r} (end_date, or today plus forward_days); a snapshot with "
                "no rows would empty the table"
            )
        return self._iter_periods(curves, table_options, start, end), {}

    def _iter_periods(
        self, curves: list[str], table_options: dict[str, str], start: str, end: str
    ) -> Iterator[dict]:
        """Yield each curve's periods, one request (and one curve in memory) at a time."""
        for curve in curves:
            yield from self._fetch_periods(_curve_options(table_options, curve), start, end)

    def _periods_end(self, table_options: dict[str, str]) -> str:
        """The exclusive end of a ``periods`` read.

        An ``end_date`` before today, else today plus ``forward_days``
        (never past an explicit ``end_date``).
        """
        cursor_end = self._cursor_end(table_options)
        if cursor_end != self._init_date:
            return cursor_end
        return self._data_end("periods", table_options)

    # ================================================================== #
    # curves — paginated catalog (snapshot)
    # ================================================================== #

    def _read_curves(self, table_options: dict[str, str]) -> tuple[Iterator[dict], dict]:
        """Read the full curve catalog by page-walking ``/metadata/curves/``.

        EQ's catalog endpoint returns the page as a top-level JSON
        ARRAY; pagination metadata is carried in response *headers*
        (``X-Last-Page``, ``X-Current-Page``, ``X-Page-Size``,
        ``X-Total-Items``).  The connector keeps requesting pages until
        either the current page reaches ``X-Last-Page`` or the response
        is empty.  We fall back to the empty-page sentinel when the
        headers are missing (e.g. an in-process simulator that doesn't
        replicate them) so behaviour stays robust off-prod.
        """
        # EQ rejects page-size outside [MIN, MAX] with a 400, so a value
        # in range is used as is, a larger one is reduced with a warning,
        # and a smaller one is raised to the minimum with a warning.
        page_size = parse_bounded_int_option(
            table_options,
            "page_size",
            DEFAULT_CURVES_PAGE_SIZE,
            minimum=1,
            maximum=MAX_CURVES_PAGE_SIZE,
        )
        if page_size < MIN_CURVES_PAGE_SIZE:
            _LOG.warning(
                "Table option page_size=%d is below the API minimum of %d; using %d",
                page_size,
                MIN_CURVES_PAGE_SIZE,
                MIN_CURVES_PAGE_SIZE,
            )
            page_size = MIN_CURVES_PAGE_SIZE
        params: dict[str, Any] = {"page-size": page_size}

        # Optional catalog filters — pass through verbatim using the
        # hyphenated query param names EQ expects.  Only declared
        # options are forwarded so the connector's external_options
        # allowlist stays tight.
        for opt_key, http_key in (
            ("q", "q"),
            ("area", "area"),
            ("curve_type", "curve-type"),
            ("data_type", "data-type"),
            ("category", "category"),
            ("exact_category", "exact-category"),
            ("commodity", "commodity"),
            ("source", "source"),
            ("frequency", "frequency"),
            ("only_subscribed", "only-subscribed"),
            ("has_place", "has-place"),
        ):
            if opt_key in table_options:
                params[http_key] = table_options[opt_key]

        return self._iter_curves(params, page_size), {}

    def _iter_curves(self, params: dict[str, Any], page_size: int) -> Iterator[dict]:
        """Yield catalog curves one page at a time (one page in memory)."""
        url = f"{API_BASE_URL}/metadata/curves/"
        params = dict(params)
        page = 1
        while True:
            params["page"] = page
            body, headers = api_get(
                self._session,
                url,
                "curves",
                rate_limiter=self._rate_limiter,
                params=params,
                return_headers=True,
            )
            # The catalog returns a flat JSON array (live API and spec).
            if not isinstance(body, list):
                raise RuntimeError(
                    "Energy Quantified curves catalog returned an unexpected response "
                    f"shape ({type(body).__name__}); expected a JSON array"
                )
            page_records = body
            for raw in page_records:
                yield normalise_curve(raw)

            last_page = _header_int(headers.get("X-Last-Page"))
            if not page_records:
                break
            if last_page is not None and page >= last_page:
                break
            if last_page is None and len(page_records) < page_size:
                # No pagination headers (simulator path); short page = done.
                break
            page += 1

    # ================================================================== #
    # instances — cursor walk-backward (append)
    # ================================================================== #

    def _read_instances_curves(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read forecast instances for every curve in turn.

        Each curve keeps its own entry (marks, window) under
        ``"curves"`` and is read by :meth:`_read_instances`.  Curves are
        read in order until ``max_records_per_batch`` (default 50,000)
        is used; the rest keep their entries for the next batch.
        """
        return _read_each_curve(
            resolve_curve_names(table_options, "instances"),
            start_offset,
            parse_max_records(table_options, default=DEFAULT_INSTANCES_MAX_RECORDS),
            lambda curve, entry, budget: self._read_instances(
                curve, entry or {}, table_options, budget
            ),
        )

    def _read_instances(
        self,
        curve_name: str,
        start_offset: dict,
        table_options: dict[str, str],
        max_records: int | None,
    ) -> tuple[list[dict], dict]:
        """Read forecast instances for one curve; return ``(rows, curve entry)``.

        ``/instances/{curve}/`` returns full timeseries data per
        instance, newest first, and pages backward via the inclusive
        ``issued-at-latest`` bound.  Each sync reads up to
        ``window_top`` (the init-time cap) from ``issued``, the oldest
        mark: the ``start_date`` floor on a first sync.

        The offset keeps one high-water mark per tag (``tags``): the
        newest ``issued`` actually read for that tag.  An instance is
        kept only if it is newer than its own tag's mark (tags not seen
        before use ``issued``).  EQ publishes instances some hours after
        their issue time (``created`` trails ``issued`` by about 5
        hours on the live API), and tags of the same issue time are
        published separately, so a later tag at an issue time already
        read for another tag is still picked up by a later sync.

        When ``max_records_per_batch`` (default 50,000) cuts the walk
        short, the offset keeps the same window and marks, records
        ``next_upper`` (the point to resume the backward walk from) and
        carries the newest issue time seen so far per tag as ``highs``.
        The marks only advance once the whole window has been returned.
        """
        since = start_offset.get("issued") or self._instances_floor(table_options)
        resume_upper = start_offset.get("next_upper")
        saved_top = start_offset.get("window_top")
        # A capped walk resumes inside its saved window.  A finished
        # window keeps its top too: if this run's init time is not past
        # it, there is nothing new to read, so return at once.
        window_top = saved_top if resume_upper is not None and saved_top else self._init_ts
        since_dt = _parse_issued(since)
        top_dt = _parse_issued(window_top)
        saved_top_dt = _parse_issued(saved_top) if saved_top else None
        if since_dt is None or top_dt is None or (saved_top and saved_top_dt is None):
            raise ValueError(f"Invalid instances offset: {start_offset!r}")
        if resume_upper is None and saved_top_dt is not None and saved_top_dt >= top_dt:
            return [], start_offset
        marks = _parse_marks(start_offset.get("tags"))
        if resume_upper is None and since_dt >= top_dt:
            return [], start_offset

        limit = parse_bounded_int_option(
            table_options,
            "limit",
            DEFAULT_INSTANCES_LIMIT,
            minimum=1,
            maximum=MAX_INSTANCES_LIMIT,
        )
        walk = self._walk_instances(
            curve_name,
            self._instances_params(table_options, since_dt, limit),
            window=(since_dt, top_dt),
            marks=marks,
            upper=resume_upper or window_top,
            max_records=max_records,
        )
        highs = _merge_marks(_parse_marks(start_offset.get("highs")), walk.newest_by_tag)
        if walk.cut_at is not None:
            offset = {
                "issued": since,
                "window_top": window_top,
                "next_upper": to_eq_datetime(walk.cut_at - _ISSUED_STEP),
                "tags": _format_marks(marks),
                "highs": _format_marks(highs),
            }
            return walk.records, offset
        return self._finish_instances_window(
            start_offset,
            since_dt,
            _merge_marks(marks, highs),
            records=walk.records,
            window_top=window_top,
            max_age=timedelta(days=self._tag_max_age_days(table_options)),
        )

    @staticmethod
    def _tag_max_age_days(table_options: dict[str, str]) -> int:
        return parse_bounded_int_option(
            table_options, "tag_max_age_days", DEFAULT_TAG_MAX_AGE_DAYS, minimum=1
        )

    @staticmethod
    def _finish_instances_window(
        start_offset: dict,
        since_dt: datetime,
        new_marks: dict[str, datetime],
        *,
        records: list[dict],
        window_top: str,
        max_age: timedelta,
    ) -> tuple[list[dict], dict]:
        """Advance the per-tag marks once a whole window has been read.

        ``issued`` becomes the oldest tag mark less a publish margin
        (``INSTANCES_PUBLISH_MARGIN_DAYS``): it is the query's lower
        bound, so every known tag is re-checked from its own mark, and a
        tag first seen at (or just after) the oldest mark's issue time is
        still read; the per-tag marks skip the instances already read in
        that margin.  A
        mark more than ``max_age`` behind the newest one (a tag that
        stopped, or was filtered out with ``tags`` / ``exclude_tags``)
        no longer sets the floor, so the floor never trails by more than
        ``max_age`` plus the margin and syncs don't re-download every
        other tag since then.  Its mark is still kept while it is at or
        after the floor, so its instances in the queried range are not
        emitted again; it is dropped once the floor passes it.  If such a
        tag comes back, it is read from its mark (or the floor) onward.

        ``records`` are the walk's rows and ``window_top`` the window's
        top.  The top is kept in the offset, so the next call of the same run returns at
        once instead of walking the window again.  When the walk found
        nothing new, the offset is returned unchanged, so a run with no
        new instances does not move the offset.
        """
        if new_marks:
            newest = max(new_marks.values())
            fresh = [m for m in new_marks.values() if m >= newest - max_age]
            floor = min(fresh) - timedelta(days=INSTANCES_PUBLISH_MARGIN_DAYS)
            new_marks = {tag: m for tag, m in new_marks.items() if m >= floor}
        else:
            floor = since_dt
        next_offset = {"issued": to_eq_datetime(floor), "tags": _format_marks(new_marks)}
        unchanged = {k: start_offset.get(k) for k in next_offset} == next_offset
        if unchanged and not records:
            return [], start_offset
        return records, {**next_offset, "window_top": window_top}

    def _instances_floor(self, table_options: dict[str, str]) -> str:
        """Return the exclusive lower bound for a first ``instances`` sync.

        Bounds the first walk the same way the range tables are bounded
        (``start_date``, else ``DEFAULT_INITIAL_LOOKBACK_DAYS``) so a
        curve with years of forecasts is not read into memory at once.
        """
        start = parse_iso_date_or_datetime(self._resolve_start_date(table_options))
        if start is None:
            raise ValueError(
                f"Table 'instances' has an invalid start_date: {table_options.get('start_date')!r}"
            )
        return to_eq_datetime(start - _ISSUED_STEP)

    @staticmethod
    def _instances_params(
        table_options: dict[str, str], since_dt: datetime, limit: int
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "limit": limit,
            # ``issued-at-earliest`` is inclusive; the offset is exclusive.
            "issued-at-earliest": to_eq_datetime(since_dt + _ISSUED_STEP),
            "timezone": table_options.get("timezone", "UTC"),
        }
        for opt_key, http_key in (
            ("tags", "tags"),
            ("exclude_tags", "exclude-tags"),
            ("frequency", "frequency"),
        ):
            if opt_key in table_options:
                params[http_key] = table_options[opt_key]
        return params

    def _walk_instances(
        self,
        curve_name: str,
        params: dict[str, Any],
        *,
        window: tuple[datetime, datetime],
        marks: dict[str, datetime],
        upper: str,
        max_records: int | None,
    ) -> _InstancesWalk:
        """Page backward through ``window`` (exclusive low, inclusive high).

        Returns the rows, ``cut_at`` — the oldest issue time that was
        fully read when the cap stopped the walk, or ``None`` when the
        window was drained — and the newest issue time kept per tag.  An
        instance is kept only if it is newer than its tag's mark in
        ``marks`` (or than the window's low end for a new tag).  Batches
        are cut only between distinct issue times so every instance
        sharing an issue time (one per tag) lands in the same batch.

        A capped walk stops at the first older instance on the current
        page; the next batch re-requests from just below ``cut_at``, so
        the rest of that page is fetched again (one extra request per
        capped batch, no duplicate rows).
        """
        url = f"{API_BASE_URL}/instances/{encode_curve_name(curve_name)}/"
        since_dt, top_dt = window
        records: list[dict] = []
        seen: set[tuple[datetime, str]] = set()
        cut_at: datetime | None = None
        newest: dict[str, datetime] = {}

        def fetch(request: dict[str, Any]) -> list:
            body = api_get(
                self._session, url, "instances", rate_limiter=self._rate_limiter, params=request
            )
            if not isinstance(body, list):
                raise RuntimeError(
                    "Energy Quantified instances returned an unexpected response shape "
                    f"({type(body).__name__}); expected a JSON array"
                )
            return body

        def take(ts_obj: dict) -> tuple[datetime | None, bool, bool]:
            """Keep one instance; return ``(issued, is_new, stop_here)``."""
            nonlocal cut_at, newest
            instance = ts_obj.get("instance") or {}
            issued_dt = _parse_issued(instance.get("issued"))
            if issued_dt is None:
                # Its tag's mark cannot be placed, so skipping it would
                # let the marks move past an instance never read.
                raise RuntimeError(
                    f"Energy Quantified returned an instance of {curve_name!r} without a "
                    f"valid 'issued' ({instance.get('issued')!r}); the instances sync stops "
                    "instead of skipping it."
                )
            if cut_at is not None and issued_dt < cut_at:
                return issued_dt, False, True
            tag = instance.get("tag") or ""
            key = (issued_dt, tag)
            if key in seen:
                return issued_dt, False, False
            # Count every unseen instance as progress, even one that is
            # at or below its tag's mark and so is not kept.
            seen.add(key)
            if marks.get(tag, since_dt) < issued_dt <= top_dt:
                newest = _merge_marks(newest, {tag: issued_dt})
                records.extend(explode_instance_response(curve_name, ts_obj))
                if cut_at is None and max_records is not None and len(records) >= max_records:
                    cut_at = issued_dt
            return issued_dt, True, False

        while True:
            page = fetch({**params, "issued-at-latest": upper})
            oldest: datetime | None = None
            new_in_page = 0
            for ts_obj in page:
                issued_dt, is_new, stop_here = take(ts_obj)
                if stop_here:
                    return _InstancesWalk(records, cut_at, newest)
                if issued_dt is not None:
                    oldest = issued_dt if oldest is None else min(oldest, issued_dt)
                new_in_page += is_new
            if len(page) < params["limit"] or oldest is None or oldest <= since_dt:
                return _InstancesWalk(records, None, newest)
            if new_in_page:
                # Re-request ``oldest``: other tags issued then may have
                # fallen past the page edge; ``seen`` drops the repeats.
                upper = to_eq_datetime(oldest)
                continue
            # Nothing new: every instance on the page shares ``oldest`` and
            # was already read.  Read that one issue time at the API maximum
            # to pick up tags past the page edge, then step one second back.
            probe = page if params["limit"] >= MAX_INSTANCES_LIMIT else fetch(
                {
                    **params,
                    "limit": MAX_INSTANCES_LIMIT,
                    "issued-at-earliest": to_eq_datetime(oldest),
                    "issued-at-latest": to_eq_datetime(oldest),
                }
            )
            for ts_obj in probe:
                if take(ts_obj)[2]:
                    return _InstancesWalk(records, cut_at, newest)
            _raise_if_issue_time_is_full(oldest, probe)
            next_upper = oldest - _ISSUED_STEP
            if next_upper >= _parse_issued(upper):
                # The bound did not move: the server is ignoring
                # ``issued-at-latest``.  Raise, so the offset stays where
                # it is instead of moving past instances never read.
                raise RuntimeError(
                    f"Energy Quantified ignored issued-at-latest={upper} for {curve_name!r}; "
                    "stopping the instances walk"
                )
            upper = to_eq_datetime(next_upper)

    # ================================================================== #
    # Range-query readers (timeseries / ohlc / srmc; periods reuses
    # ``_fetch_periods`` for its single request)
    #
    # ``_read_range_curve`` handles the single-driver path: it walks one
    # curve's date range in partition-sized windows and returns
    # ``(rows, entry)``.  The ``_fetch_*`` helpers each read a single
    # window; the partitioned path calls them from read_partition.
    # ================================================================== #

    def _range_fetcher(self, table_name: str):
        """Return the per-window fetcher for a range table."""
        fetchers = {
            "timeseries": self._fetch_timeseries,
            "ohlc": self._fetch_ohlc,
            "srmc": self._fetch_srmc,
        }
        if table_name not in fetchers:
            raise ValueError(f"Table '{table_name}' is not a range-query table")
        return fetchers[table_name]

    def _read_range_table(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict]:
        """Single-driver path for range-query tables: every curve in turn.

        Reads the curves in order, each from its own saved cursor (see
        :meth:`_read_range_curve`), until ``max_records_per_batch``
        (default 50,000) is used; the remaining curves keep their
        cursors for the next batch.
        """
        return _read_each_curve(
            resolve_curve_names(table_options, table_name),
            start_offset,
            parse_max_records(table_options, default=DEFAULT_RANGE_MAX_RECORDS),
            lambda curve, entry, budget: self._read_range_curve(
                table_name, curve, entry, table_options, budget
            ),
        )

    def _read_range_curve(  # pylint: disable=too-many-arguments
        self,
        table_name: str,
        curve: str,
        saved: dict | None,
        table_options: dict[str, str],
        max_records: int | None,
    ) -> tuple[list[dict], dict | None]:
        """Read one curve's windows on the driver; return ``(rows, cursor entry)``.

        Walks the same windows as the partitioned path and returns the
        rows plus the curve's next ``{"cursor": ...}`` (the cursor end,
        or the end of the last whole window when ``max_records`` stopped
        the walk).  The entry is ``None`` when the curve has no cursor
        and nothing to read (``start_date`` at or after the end), so a
        corrected ``start_date`` still applies.
        """
        since: str | None = (saved or {}).get("cursor")
        cursor_end = self._cursor_end(table_options)
        terminal = self._end_entry(table_name, table_options)
        if since and (since > cursor_end or saved == terminal):
            return [], saved
        start = since or self._resolve_range_start_date(table_options)
        if not since and start >= cursor_end:
            return [], None
        curve_options = _curve_options(table_options, curve)
        if table_name == "ohlc" and not since:
            self._check_ohlc_history(curve_options, start, cursor_end)

        fetch = self._range_fetcher(table_name)
        records: list[dict] = []
        cursor_end_dt = parse_iso_date_or_datetime(cursor_end)
        # With a lookback the walk starts behind ``since``; a cut there
        # would return a cursor at or behind the one we resumed from, so
        # the limit may only stop the walk at a window ending past it.
        resume_dt = parse_iso_date_or_datetime(since)
        for window in self._curve_windows(
            table_name, table_options, start, cursor_end, bool(since) and not saved.get("resume")
        ):
            batch = fetch(curve_options, window["begin"], window["end"])
            records.extend(self._before_data_end(table_name, table_options, batch))
            # Check the limit only after the whole window is kept: the
            # cursor moves window by window, so stopping mid-window
            # would move it past rows that were never returned.  The
            # ``forward_days`` windows past the cursor end are not cut.
            window_end_dt = parse_iso_date_or_datetime(window["end"])
            if (
                max_records is not None
                and len(records) >= max_records
                and (resume_dt is None or window_end_dt > resume_dt)
                and window_end_dt < cursor_end_dt
            ):
                # Resume at the end of the last fully returned window.  A
                # batch can exceed the limit by up to one window's rows;
                # lower ``partition_days`` for a tighter bound.
                return records, {"cursor": window["end"], "resume": True}
        return records, terminal

    # ------------------------------------------------------------------ #
    # Per-window fetchers (used by both single-driver and partitioned paths)
    # ------------------------------------------------------------------ #

    def _fetch_timeseries(
        self,
        table_options: dict[str, str],
        begin: str,
        end: str,
    ) -> list[dict]:
        curve_name = require_option(table_options, "curve_name", "timeseries")
        params = self._timeseries_common_params(table_options, begin, end)
        if "aggregation" in table_options:
            params["aggregation"] = table_options["aggregation"]
        if "hour_filter" in table_options:
            params["hour-filter"] = table_options["hour_filter"]
        if "threshold" in table_options:
            params["threshold"] = table_options["threshold"]
        if "threshold_pct" in table_options:
            params["threshold-pct"] = table_options["threshold_pct"]
        url = f"{API_BASE_URL}/timeseries/{encode_curve_name(curve_name)}/"
        body = api_get(
            self._session,
            url,
            "timeseries",
            rate_limiter=self._rate_limiter,
            params=params,
        )
        fetched_at = to_iso_datetime(datetime.now(timezone.utc))
        return [
            {**row, "fetched_at": fetched_at}
            for row in explode_timeseries_response(curve_name, body)
        ]

    def _fetch_ohlc(
        self,
        table_options: dict[str, str],
        begin: str,
        end: str,
    ) -> list[dict]:
        curve_name = require_option(table_options, "curve_name", "ohlc")
        params: dict[str, Any] = {"begin": begin, "end": end}
        if "period" in table_options:
            params["period"] = table_options["period"]
        if "delivery" in table_options:
            params["delivery"] = table_options["delivery"]
        if "front" in table_options:
            params["front"] = table_options["front"]
        if "unit" in table_options:
            params["unit"] = table_options["unit"]
        url = f"{API_BASE_URL}/ohlc/{encode_curve_name(curve_name)}/"
        body = api_get(
            self._session,
            url,
            "ohlc",
            rate_limiter=self._rate_limiter,
            params=params,
        )
        return explode_ohlc_response(curve_name, body)

    def _fetch_srmc(
        self,
        table_options: dict[str, str],
        begin: str,
        end: str,
    ) -> list[dict]:
        curve_name = require_option(table_options, "curve_name", "srmc")
        period = require_option(table_options, "period", "srmc")
        # A blank value counts as unset, as in ``require_option``.
        front = (table_options.get("front") or "").strip()
        delivery = (table_options.get("delivery") or "").strip()
        if not front and not delivery:
            raise ValueError(
                "Table 'srmc' requires either table_options['front'] or table_options['delivery']"
            )
        if front and delivery:
            raise ValueError(
                "Table 'srmc' takes either table_options['front'] or table_options['delivery'], "
                "not both: they select different contracts"
            )

        params: dict[str, Any] = {"begin": begin, "end": end, "period": period}
        if front:
            params["front"] = front
        if delivery:
            params["delivery"] = delivery
        for opt_key, http_key in (
            ("fill", "fill"),
            ("unit", "unit"),
            ("efficiency", "efficiency"),
            # Hyphenated on the wire, as in EQ's own Python client.
            ("carbon_emissions", "carbon-emissions"),
            ("api2_tonne_to_mwh", "api2-tonne-to-mwh"),
            ("gas_therm_to_mwh", "gas-therm-to-mwh"),
            ("carbon_tax_area", "carbon-tax-area"),
        ):
            if opt_key in table_options:
                params[http_key] = table_options[opt_key]

        url = f"{API_BASE_URL}/srmc/{encode_curve_name(curve_name)}/timeseries/"
        body = api_get(
            self._session,
            url,
            "srmc",
            rate_limiter=self._rate_limiter,
            params=params,
        )
        return explode_srmc_response(curve_name, body, table_options)

    def _fetch_periods(
        self,
        table_options: dict[str, str],
        begin: str,
        end: str,
    ) -> list[dict]:
        curve_name = require_option(table_options, "curve_name", "periods")
        params: dict[str, Any] = {
            "begin": begin,
            "end": end,
            "timezone": table_options.get("timezone", "UTC"),
        }
        if "unit" in table_options:
            params["unit"] = table_options["unit"]
        url = f"{API_BASE_URL}/periods/{encode_curve_name(curve_name)}/"
        body = api_get(
            self._session,
            url,
            "periods",
            rate_limiter=self._rate_limiter,
            params=params,
        )
        return explode_periods_response(curve_name, body)

    # ------------------------------------------------------------------ #
    # Param / date resolution helpers
    # ------------------------------------------------------------------ #

    def _timeseries_common_params(
        self,
        table_options: dict[str, str],
        begin: str,
        end: str,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "begin": begin,
            "end": end,
            "timezone": table_options.get("timezone", "UTC"),
        }
        if "frequency" in table_options:
            params["frequency"] = table_options["frequency"]
        if "unit" in table_options:
            params["unit"] = table_options["unit"]
        return params

    def _check_ohlc_history(self, table_options: dict[str, str], start: str, end: str) -> None:
        """Warn when a first ``ohlc`` sync may start before the history.

        Unlike ``/srmc/`` (which returns HTTP 400 for a range outside
        the subscription), ``/ohlc/`` returns an empty 200 — identical to
        a window with no trades.  So on a first sync, probe the first
        ``OHLC_HISTORY_PROBE_DAYS`` after ``start``: a whole week with no
        trades suggests ``start_date`` is outside the available history.
        An illiquid curve can also have a quiet week, so this logs a
        warning and the sync carries on.  Ranges shorter than the probe
        are skipped, since a weekend or holiday can legitimately be empty.
        """
        start_dt = parse_iso_date_or_datetime(start)
        end_dt = parse_iso_date_or_datetime(end)
        if start_dt is None or end_dt is None:
            return
        probe_end_dt = start_dt + timedelta(days=OHLC_HISTORY_PROBE_DAYS)
        if probe_end_dt > end_dt:
            return
        probe_end = to_iso_date(probe_end_dt)
        if self._fetch_ohlc(table_options, start, probe_end):
            return
        _LOG.warning(
            "Table 'ohlc' returned no trades for curve %r in the %d days from start_date %s "
            "to %s. If the curve normally trades, start_date is probably before the history "
            "your Energy Quantified subscription covers (trial/freemium accounts get about "
            "30 days); set a later start_date.",
            table_options.get("curve_name"),
            OHLC_HISTORY_PROBE_DAYS,
            start,
            probe_end,
        )

    def _resolve_start_date(self, table_options: dict[str, str]) -> str:
        """Return ``start_date`` (ISO 8601 date or datetime), default 30 days ago.

        An unparseable value (e.g. ``2024/01/01``) would give no windows,
        so the sync would read nothing and still move the cursor to
        today.  Reject it.
        """
        explicit = (table_options.get("start_date") or "").strip()
        if not explicit:
            return days_ago_iso_date(DEFAULT_INITIAL_LOOKBACK_DAYS)
        if parse_iso_date_or_datetime(explicit) is None:
            raise ValueError(
                f"Table option 'start_date' is not an ISO 8601 date or datetime: {explicit!r}"
            )
        return explicit

    def _resolve_range_start_date(self, table_options: dict[str, str]) -> str:
        """``start_date`` for the range tables: a date, not a datetime.

        Range windows are whole days, so a time of day would be dropped
        (``2024-01-01T00:00:00+01:00`` would be read from 2023-12-31).
        ``instances`` still accepts a datetime (it bounds issue times).
        """
        start = self._resolve_start_date(table_options)
        if not is_date_only(start):
            raise ValueError(
                f"Table option 'start_date' must be a date (YYYY-MM-DD) for range tables, "
                f"got {start!r}. Range reads use whole days."
            )
        return start

    def _resolve_end_date(self, table_options: dict[str, str]) -> str:
        """Return ``end_date`` (exclusive, ``YYYY-MM-DD``), default today.

        Range windows are whole days, so a time of day would be cut to
        midnight and the hours before it never requested.  Reject it.
        """
        explicit = (table_options.get("end_date") or "").strip()
        if not explicit:
            return self._init_date
        if not is_date_only(explicit):
            raise ValueError(
                f"Table option 'end_date' must be a date (YYYY-MM-DD), got {explicit!r}. "
                "Range reads use whole days; to include part of a day, set end_date "
                "to the following day."
            )
        return explicit


# =========================================================================== #
# Pagination headers
# =========================================================================== #


def _header_int(value: Any) -> int | None:
    """Parse a pagination header value (e.g. ``X-Last-Page``) as int."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


# =========================================================================== #
# Date helpers
# =========================================================================== #


def _split_date_range_into_partitions(start: str, end: str, days_per_window: int) -> list[dict]:
    """Split ``[start, end)`` into fixed-size windows.

    Each partition dict has ``begin``/``end`` ISO date strings.
    Returns an empty list if the inputs cannot be parsed or already
    cover an empty range.  EQ uses inclusive ``begin`` / exclusive
    ``end`` for every range endpoint, so window boundaries are
    exact (no overlap, no gap).
    """
    start_dt = parse_iso_date_or_datetime(start)
    end_dt = parse_iso_date_or_datetime(end)
    if not start_dt or not end_dt or start_dt >= end_dt:
        return []

    partitions: list[dict] = []
    cursor = start_dt
    step = timedelta(days=days_per_window)
    while cursor < end_dt:
        window_end = min(cursor + step, end_dt)
        partitions.append({"begin": to_iso_date(cursor), "end": to_iso_date(window_end)})
        cursor = window_end
    return partitions


def _subtract_days_iso_date(value: str, days: int) -> str:
    """Subtract ``days`` from an ISO date / datetime string.

    Returns the original value if it cannot be parsed.  Date-only
    inputs return date-only outputs; datetimes return datetimes.
    """
    parsed = parse_iso_date_or_datetime(value)
    if not parsed:
        return value
    adjusted = parsed - timedelta(days=days)
    if len(value) == 10:
        return to_iso_date(adjusted)
    return to_iso_datetime(adjusted)
