"""ArcGIS Feature Service connector for Lakeflow Connect.

Reads the layers and tables of one ArcGIS Feature Service (ArcGIS Online or
ArcGIS Enterprise) through the ArcGIS REST API.

* **Tables** are discovered from the service root: ``layer_<id>_<name>`` for
  feature layers and ``table_<id>_<name>`` for non-spatial tables.
* **Schemas** come from each layer's ``fields`` list.
* **Ingestion type** depends on the layer:

  - ``cdc`` when editor tracking is on and the layer's dates are in UTC
    (no ``dateFieldsTimeReference``, or one set to UTC). The cursor is the edit date field,
    and the read is a keyset over ``(edit date, OBJECTID)``, so a bulk edit
    that stamps thousands of rows with the same edit date still pages
    through every row.
  - ``append`` otherwise, as a keyset over ``OBJECTID``.

  Neither path uses ``resultOffset``, so layers that do not advertise
  ``supportsPagination`` still read correctly.

* **Termination**: each connector instance fixes an upper bound when it starts
  (the wall-clock time for ``cdc``, the highest ``OBJECTID`` for ``append``).
  Edits that land during a run are picked up by the next run instead of
  keeping the current one busy. A drained ``cdc`` read checkpoints a minute
  before that bound, so the next run reads the last minute again.
"""

from __future__ import annotations

import json
import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator, Optional
from urllib.parse import urlsplit

import requests
from requests.adapters import HTTPAdapter, Retry

from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from databricks.labs.community_connector.interface import LakeflowConnect


# Esri field type -> Spark type. Anything not listed falls back to StringType.
ESRI_TYPE_MAPPING = {
    "esriFieldTypeOID": LongType(),
    "esriFieldTypeBigInteger": LongType(),
    "esriFieldTypeInteger": LongType(),
    "esriFieldTypeSmallInteger": LongType(),
    "esriFieldTypeDouble": DoubleType(),
    "esriFieldTypeSingle": DoubleType(),
    "esriFieldTypeDate": TimestampType(),  # epoch ms, emitted as ISO-8601 UTC
    "esriFieldTypeTimestampOffset": TimestampType(),  # ISO-8601 with offset
    "esriFieldTypeDateOnly": DateType(),  # "YYYY-MM-DD"
    "esriFieldTypeTimeOnly": StringType(),  # "HH:MM:SS"
    "esriFieldTypeString": StringType(),
    "esriFieldTypeGlobalID": StringType(),
    "esriFieldTypeGUID": StringType(),
    "esriFieldTypeXML": StringType(),
    "esriFieldTypeBlob": StringType(),
    "esriFieldTypeRaster": StringType(),
    "esriFieldTypeGeometry": StringType(),
}

# dateFieldsTimeReference values that mean UTC. A layer in another time zone
# stores local times, which the cdc cap (a UTC instant) cannot be compared with.
_UTC_ZONES = frozenset({"utc", "etc/utc", "gmt", "etc/gmt", "coordinated universal time"})

# ArcGIS returns these token errors as HTTP 200 with an ``error`` body.
TOKEN_ERROR_CODES = {
    498: "the token is invalid or expired",
    499: "the service requires a token",
}

RETRY_STATUS_CODES = (429, 500, 502, 503, 504)
_RETRY_WAIT_CAP_S = 60
DEFAULT_PAGE_SIZE = 1000
DEFAULT_MAX_RECORDS_PER_BATCH = 5000
DEFAULT_LOOKBACK_MS = 0

# Width of a cdc bucket. ArcGIS reports edit dates rounded down to a
# granularity that varies by server (1 ms on ArcGIS Online, 1 s on some
# Enterprise servers) while storing them more precisely, so rows are grouped by
# windows this wide, which covers any granularity of one second or finer.
_BUCKET_MS = 1000

# Run start uses the driver clock but edit dates use the ArcGIS server clock, and an
# edit can commit after its stamp, so a drained cdc read checkpoints this far back.
# The re-read is safe because cdc upserts on the primary key.
_SAFETY_LAG_MS = 60_000

logger = logging.getLogger(__name__)

# Orders offsets across the two cdc phases: rows without an edit date first.
_PHASE_RANK = {"nulls": 0, "edits": 1}


# ---------------------------------------------------------------------------
# Option parsing
# ---------------------------------------------------------------------------


def _opt(options: dict, key: str, default: Optional[str] = None) -> Optional[str]:
    """Read an option as a string.

    ``tableConfigs`` values keep their JSON type (``"return_geometry": false``
    arrives as a ``bool``), so every value is normalised here once.
    """
    value = options.get(key)
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _int_opt(options: dict, key: str, default: int, minimum: int = 0) -> int:
    raw = _opt(options, key)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"Option '{key}' must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"Option '{key}' must be >= {minimum}, got {value}")
    return value


def _bool_opt(options: dict, key: str, default: bool) -> bool:
    raw = _opt(options, key)
    if raw is None:
        return default
    lowered = raw.strip().lower()
    if lowered in ("true", "1", "yes"):
        return True
    if lowered in ("false", "0", "no"):
        return False
    raise ValueError(f"Option '{key}' must be true or false, got {raw!r}")


def _parse_start_date(raw: Optional[str]) -> Optional[int]:
    """Parse ``start_date`` as epoch milliseconds or an ISO-8601 date/datetime.

    Naive datetimes are read as UTC. Anything else raises, because silently
    dropping the filter would read the whole layer.
    """
    if raw is None:
        return None
    text = raw.strip()
    if re.fullmatch(r"-?\d+", text):
        return int(text)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            "start_date must be epoch milliseconds or an ISO-8601 date "
            f"(for example 1704067200000 or 2024-01-01), got {raw!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def _offset_int(offset: dict, key: str) -> int:
    value = offset.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"Offset field '{key}' must be an integer, got {value!r}: {offset!r}")
    return value


@dataclass(frozen=True)
class TableSettings:
    """Per-table read options, parsed once per call."""

    where: str
    out_fields: str
    return_geometry: bool
    use_geojson: bool
    out_sr: Optional[str]
    page_size: Optional[int]
    max_records_per_batch: int
    start_date_ms: Optional[int]
    start_objectid: int
    lookback_ms: int

    @classmethod
    def from_options(cls, options: dict) -> "TableSettings":
        geometry_format = (_opt(options, "geometry_format", "geojson") or "").lower()
        if geometry_format not in ("geojson", "esri"):
            raise ValueError(
                f"geometry_format must be 'geojson' or 'esri', got {geometry_format!r}"
            )
        out_sr = _opt(options, "out_sr")
        if out_sr and out_sr.lower() == "native":
            out_sr = None
        return cls(
            where=_opt(options, "where", "1=1"),
            out_fields=_opt(options, "out_fields", "*"),
            return_geometry=_bool_opt(options, "return_geometry", True),
            use_geojson=geometry_format == "geojson",
            out_sr=out_sr,
            page_size=(
                None
                if _opt(options, "page_size") is None
                else _int_opt(options, "page_size", DEFAULT_PAGE_SIZE, minimum=1)
            ),
            max_records_per_batch=_int_opt(
                options, "max_records_per_batch", DEFAULT_MAX_RECORDS_PER_BATCH, minimum=1
            ),
            start_date_ms=_parse_start_date(_opt(options, "start_date")),
            start_objectid=_int_opt(options, "start_objectid", 0),
            lookback_ms=_int_opt(options, "lookback_ms", DEFAULT_LOOKBACK_MS),
        )


# ---------------------------------------------------------------------------
# Date helpers
# ---------------------------------------------------------------------------

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _ms_to_datetime(ms: int) -> datetime:
    return _EPOCH + timedelta(milliseconds=ms)


def _sql_timestamp(ms: int) -> str:
    """Render epoch ms as a standardized-SQL literal, keeping milliseconds.

    Services with ``useStandardizedQueries`` (all of ArcGIS Online and most of
    Enterprise) reject a bare integer compared with a date field.
    """
    dt = _ms_to_datetime(ms)
    return f"TIMESTAMP '{dt:%Y-%m-%d %H:%M:%S}.{dt.microsecond // 1000:03d}'"


def _ms_to_iso(ms: Any) -> Any:
    if isinstance(ms, bool) or not isinstance(ms, (int, float)):
        return ms
    return _ms_to_datetime(int(ms)).isoformat(timespec="milliseconds")


@dataclass(frozen=True)
class _Position:
    """A point in a keyset read. Comparable so a batch can prove progress.

    For "edits", everything edited before ``edit_ms`` is done. ``oid`` None
    means nothing at or after ``edit_ms`` is done; otherwise rows in
    ``[edit_ms, edit_ms + _BUCKET_MS)`` up to that OBJECTID are done.
    """

    phase: str  # "oid" for append; "nulls" or "edits" for cdc
    oid: Optional[int]
    edit_ms: Optional[int] = None

    def key(self) -> tuple:
        edit = -(2**63) if self.edit_ms is None else self.edit_ms
        oid = -1 if self.oid is None else self.oid
        return (_PHASE_RANK.get(self.phase, 0), edit, oid)

    def to_offset(self) -> dict:
        if self.phase == "oid":
            return {"mode": "append", "oid": self.oid}
        if self.phase == "nulls":
            return {"mode": "cdc", "phase": "nulls", "oid": self.oid}
        return {"mode": "cdc", "phase": "edits", "cursor": self.edit_ms, "oid": self.oid}


@dataclass
class _Layer:
    """The layer facts a read needs, resolved from the layer's metadata."""

    layer_id: int
    info: dict
    oid_field: str
    edit_field: Optional[str]
    date_fields: frozenset
    page_size_cap: Optional[int]
    supports_pagination: bool
    geometry_column: Optional[str]


def _adapter_retries(response: requests.Response) -> int:
    """How many times the session's adapter already retried this request."""
    return len(getattr(getattr(response.raw, "retries", None), "history", None) or ())


class _CappedRetry(Retry):
    """urllib3 1.26, still allowed by ``requests>=2.31``, does not cap ``Retry-After``,
    so ``Retry-After: 3600`` could hold one request for hours."""

    def get_retry_after(self, response):
        wait = super().get_retry_after(response)
        return None if wait is None else min(wait, _RETRY_WAIT_CAP_S)

    def sleep(self, response=None):
        wait = self.get_retry_after(response) if response is not None else None
        if wait is None:
            wait = self.get_backoff_time()
        last = self.history[-1] if self.history else None
        logger.warning(
            "ArcGIS request to %s failed (%s); retrying in %s s (%s retries left)",
            last.url.split("?")[0] if last and last.url else "the service",
            f"HTTP {last.status}" if last and last.status else (last.error if last else "error"),
            wait,
            self.total,
        )
        super().sleep(response)


# ---------------------------------------------------------------------------
# Connector
# ---------------------------------------------------------------------------


class ArcgisLakeflowConnect(LakeflowConnect):
    """Lakeflow connector for the layers and tables of an ArcGIS Feature Service."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        # The URL and token come only from the connection. Table options are
        # never consulted for them, so a pipeline author cannot redirect the
        # connection's token to another host.
        service_url = (options.get("service_url") or "").strip().rstrip("/")
        if not service_url:
            raise ValueError(
                "ArcGIS connector requires the 'service_url' connection parameter, e.g. "
                "https://services.arcgis.com/<org>/arcgis/rest/services/<name>/FeatureServer"
            )
        self._service_url = service_url
        self._timeout = _int_opt(options, "timeout", 30, minimum=1)
        self._max_retries = _int_opt(options, "max_retries", 5)

        self._session = requests.Session()
        self._session.headers["Accept"] = "application/json"
        token = (options.get("token") or "").strip()
        if token:
            if re.search(r"[\s\x00-\x1f\x7f]", token):
                raise ValueError(
                    "ArcGIS 'token' contains whitespace or control characters. "
                    "Check the connection's token value."
                )
            if urlsplit(service_url).scheme != "https":
                raise ValueError(
                    "ArcGIS 'service_url' must use https when a 'token' is set, so the token "
                    f"is not sent in clear text: {service_url}"
                )
            # A header keeps the token out of URLs, proxy logs and exception text.
            self._session.headers["X-Esri-Authorization"] = f"Bearer {token}"
        retry = _CappedRetry(
            total=self._max_retries,
            backoff_factor=1,
            status_forcelist=RETRY_STATUS_CODES,
            allowed_methods=frozenset({"GET"}),
            respect_retry_after_header=True,
            raise_on_status=False,
        )
        self._retry = retry
        self._adapter = HTTPAdapter(max_retries=retry)
        for scheme in ("https", "http"):
            self._session.mount(f"{scheme}://", self._adapter)

        # Upper bounds fixed for the life of this instance (one trigger).
        self._init_time = int(datetime.now(timezone.utc).timestamp() * 1000)
        self._drained_checkpoint = self._init_time - _SAFETY_LAG_MS
        self._drained_position = _Position("edits", None, self._drained_checkpoint)
        self._oid_ceilings: dict[int, Optional[int]] = {}
        self._lookback_applied: set[str] = set()

        self._service_info: Optional[dict] = None
        self._layer_cache: dict[int, _Layer] = {}

    # ------------------------------------------------------------------
    # LakeflowConnect interface
    # ------------------------------------------------------------------

    def list_tables(self) -> list[str]:
        return list(self._table_ids())

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        layer = self._layer(table_name)
        settings = TableSettings.from_options(table_options)
        # Only the OBJECTID is reliably non-null. ArcGIS "nullable": false is an
        # editing rule, not a data guarantee: Shape__Area / Shape__Length are
        # declared non-nullable yet are null for features without geometry.
        fields = [
            StructField(
                f["name"],
                ESRI_TYPE_MAPPING.get(f.get("type"), StringType()),
                f["name"] != layer.oid_field,
            )
            for f in layer.info.get("fields", [])
        ]
        if layer.geometry_column and settings.return_geometry:
            fields.append(StructField(layer.geometry_column, StringType(), True))
        return StructType(fields)

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        layer = self._layer(table_name)
        if layer.edit_field:
            return {
                "primary_keys": [layer.oid_field],
                "cursor_field": layer.edit_field,
                "ingestion_type": "cdc",
            }
        return {
            "primary_keys": [layer.oid_field],
            "cursor_field": layer.oid_field,
            "ingestion_type": "append",
        }

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        layer = self._layer(table_name)
        settings = TableSettings.from_options(table_options)
        mode = "cdc" if layer.edit_field else "append"
        if start_offset:
            stored = start_offset.get("mode")
            if stored != mode:
                raise ValueError(
                    f"ArcGIS table {table_name!r} was last read as {stored} and is now {mode}, "
                    "because the layer's editor tracking or the time zone of its dates "
                    "(dateFieldsTimeReference) changed. Run a full refresh of this table."
                )
        if mode == "cdc":
            return self._read_cdc(table_name, layer, settings, start_offset or {})
        return self._read_append(layer, settings, start_offset or {})

    # ------------------------------------------------------------------
    # Read paths
    # ------------------------------------------------------------------

    def _read_append(
        self, layer: _Layer, settings: TableSettings, start_offset: dict
    ) -> tuple[Iterator[dict], dict]:
        """Keyset read over OBJECTID, capped at the highest OBJECTID seen at start."""
        if start_offset:
            start = _Position("oid", _offset_int(start_offset, "oid"))
        else:
            start = _Position("oid", settings.start_objectid)

        ceiling = self._oid_ceiling(layer, settings)
        if ceiling is None or start.oid >= ceiling:
            return iter([]), start_offset or start.to_offset()

        oid = layer.oid_field
        records, end, _ = self._drain(
            layer,
            settings,
            start=start,
            where_for=lambda p: (
                f"({settings.where}) AND {oid} > {p.oid} AND {oid} <= {ceiling}"
            ),
            order_by=f"{oid} ASC",
            advance=lambda p, rec: _Position("oid", rec[oid]),
        )
        if not records:
            return iter([]), start_offset or start.to_offset()
        return iter(records), end.to_offset()

    def _read_cdc(
        self, table_name: str, layer: _Layer, settings: TableSettings, start_offset: dict
    ) -> tuple[Iterator[dict], dict]:
        """Keyset read over (edit date, OBJECTID), capped at the instance start time.

        The offset is exact: ``{"mode": "cdc", "phase": "edits", "cursor": <ms>,
        "oid": <id or null>}`` (see ``_Position``). Dates are only compared with
        ``>=`` / ``<``, never ``=``: ArcGIS stores edit dates more precisely than
        its JSON reports them, so equality on a reported value can match nothing.
        Each run queries edits before its own start time, and a drained read
        checkpoints ``_SAFETY_LAG_MS`` before that start, so the next run reads
        the last minute again. A first run without ``start_date`` also reads rows
        whose edit date is null (data loaded before editor tracking was enabled)
        in an initial ``"nulls"`` phase.

        ``lookback_ms`` (off by default) re-reads a window before the
        checkpoint once per connector instance, on its first call for the
        table, to catch edits stored with an older timestamp (offline sync
        that preserves client edit times).
        """
        start = self._cdc_start(start_offset, settings)
        read_from = start
        lookback = (
            start.phase == "edits"
            and start.edit_ms is not None
            and settings.lookback_ms > 0
            and table_name not in self._lookback_applied
        )
        if lookback:
            read_from = _Position("edits", None, start.edit_ms - settings.lookback_ms)
        elif start == self._drained_position:
            # Only a drained read returns this position, so every other one
            # reads on, and a run always ends at the drained checkpoint.
            return iter([]), start_offset
        self._lookback_applied.add(table_name)

        records: list[dict] = []
        end = read_from
        if end.phase == "nulls":
            oid = layer.oid_field
            records, end, drained = self._drain(
                layer,
                settings,
                start=end,
                where_for=lambda p: (
                    f"({settings.where}) AND {layer.edit_field} IS NULL AND {oid} > {p.oid}"
                ),
                order_by=f"{oid} ASC",
                advance=lambda p, rec: _Position("nulls", rec[oid]),
            )
            if drained:
                end = _Position("edits", None)
        if end.phase == "edits":
            end = self._read_edits(layer, settings, end, start, records)

        if end.key() != start.key():
            return iter(records), end.to_offset()
        # Nothing new: the same offset ends the trigger.
        return iter([]), start_offset or start.to_offset()

    def _cdc_start(self, start_offset: dict, settings: TableSettings) -> _Position:
        if not start_offset:
            if settings.start_date_ms is not None:
                return _Position("edits", None, settings.start_date_ms)
            return _Position("nulls", -1)
        phase = start_offset.get("phase")
        if phase == "nulls":
            return _Position("nulls", _offset_int(start_offset, "oid"))
        if phase == "edits":
            cursor = start_offset.get("cursor")
            oid = start_offset.get("oid")
            return _Position(
                "edits",
                None if oid is None else _offset_int(start_offset, "oid"),
                None if cursor is None else _offset_int(start_offset, "cursor"),
            )
        raise ValueError(f"Unrecognised ArcGIS cdc offset: {start_offset!r}")

    def _read_edits(
        self,
        layer: _Layer,
        settings: TableSettings,
        pos: _Position,
        floor: _Position,
        records: list[dict],
    ) -> _Position:
        """Read edited rows into ``records`` from ``pos``; return the position reached.

        Two query shapes alternate:

        * **scan** (``pos.oid`` is None): rows edited at or after ``pos.edit_ms``,
          by edit date. If the page is cut off, its last reported time ``r``
          may continue on the next page, so rows reported at ``r`` are dropped
          and ``[r, r + _BUCKET_MS)`` is read as a bucket. Every earlier
          reported time on the page is complete.
        * **bucket**: rows in ``[pos.edit_ms, pos.edit_ms + _BUCKET_MS)`` with a
          higher OBJECTID, ordered by OBJECTID alone. Rows that share a
          reported time can differ below it, so only OBJECTID gives a stable
          order there.
        """
        edit, oid = layer.edit_field, layer.oid_field
        cap = f"{edit} < {_sql_timestamp(self._init_time)}"
        scope = f"({settings.where})"
        if settings.start_date_ms is not None:
            # A checkpoint can sit before start_date (the drained checkpoint
            # trails the run start), so the bound goes on every query.
            scope += f" AND {edit} >= {_sql_timestamp(settings.start_date_ms)}"
        while not (len(records) >= settings.max_records_per_batch and pos.key() != floor.key()):
            if pos.oid is not None:
                where = (
                    f"{scope} AND {edit} >= {_sql_timestamp(pos.edit_ms)}"
                    f" AND {edit} < {_sql_timestamp(pos.edit_ms + _BUCKET_MS)}"
                    f" AND {oid} > {pos.oid} AND {cap}"
                )
                features, more = self._query_page(
                    layer, settings, where, f"{oid} ASC",
                    settings.max_records_per_batch - len(records),
                )
                for feature in features:
                    attributes = self._attributes(feature)
                    if attributes[oid] <= pos.oid:
                        raise RuntimeError(
                            f"ArcGIS layer {layer.layer_id} returned OBJECTID {attributes[oid]} "
                            f"after {pos.oid}; the service may be ignoring 'where' or "
                            "'orderByFields'"
                        )
                    pos = _Position("edits", attributes[oid], pos.edit_ms)
                    records.append(self._to_record(layer, settings, feature, attributes))
                if not more:
                    pos = _Position("edits", None, pos.edit_ms + _BUCKET_MS)
                continue

            lower = (
                f"{edit} >= {_sql_timestamp(pos.edit_ms)}"
                if pos.edit_ms is not None
                else f"{edit} IS NOT NULL"
            )
            features, more = self._query_page(
                layer, settings, f"{scope} AND {lower} AND {cap}",
                f"{edit} ASC, {oid} ASC", settings.max_records_per_batch - len(records),
            )
            if not features:
                return self._drained_position
            # A cut-off page re-reads its last reported time as a bucket, so a
            # backfill costs about two requests per page.
            rows = [(feature, self._attributes(feature)) for feature in features]
            last_ms = rows[-1][1][edit]
            if pos.edit_ms is not None and last_ms + _BUCKET_MS <= pos.edit_ms:
                raise RuntimeError(
                    f"ArcGIS layer {layer.layer_id} reports {edit} more coarsely than "
                    f"{_BUCKET_MS} ms, which this connector cannot page through exactly"
                )
            for feature, attributes in rows:
                if not more or attributes[edit] < last_ms:
                    records.append(self._to_record(layer, settings, feature, attributes))
            if not more:
                return self._drained_position
            pos = _Position("edits", -1, last_ms)
        return pos

    @staticmethod
    def _attributes(feature: dict) -> dict:
        attributes = feature.get("properties")
        return attributes if attributes is not None else (feature.get("attributes") or {})

    def _drain(  # pylint: disable=too-many-arguments
        self,
        layer: _Layer,
        settings: TableSettings,
        *,
        start: _Position,
        where_for,
        order_by: str,
        advance,
    ) -> tuple[list[dict], _Position, bool]:
        """Page through a keyset until the batch is full or the source is drained.

        A batch stops at ``max_records_per_batch`` only at a position other than
        ``start``, so a full batch never hands back the offset it started from,
        which would end the trigger with rows unread.
        """
        pos = start
        records: list[dict] = []
        while True:
            if len(records) >= settings.max_records_per_batch and pos.key() != start.key():
                return records, pos, False
            page_start = pos
            features, more = self._query_page(
                layer, settings, where_for(pos), order_by,
                settings.max_records_per_batch - len(records),
            )
            for feature in features:
                attributes = self._attributes(feature)
                pos = advance(pos, attributes)
                records.append(self._to_record(layer, settings, feature, attributes))
            if features and pos.key() <= page_start.key():
                raise RuntimeError(
                    f"ArcGIS layer {layer.layer_id} returned rows that do not advance the "
                    f"keyset past {page_start.to_offset()}; the service may be ignoring "
                    "'where' or 'orderByFields'"
                )
            if not more:
                return records, pos, True

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    def _query_page(  # pylint: disable=too-many-arguments
        self, layer: _Layer, settings: TableSettings, where: str, order_by: str, rows_left: int
    ) -> tuple[list[dict], bool]:
        """Run one ``/query`` call. Returns ``(features, more_available)``."""
        page_size = settings.page_size or layer.page_size_cap or DEFAULT_PAGE_SIZE
        if layer.page_size_cap:
            page_size = min(page_size, layer.page_size_cap)
        if rows_left > 0:
            page_size = min(page_size, rows_left)
        params = {
            "where": where,
            "outFields": self._out_fields(layer, settings),
            "orderByFields": order_by,
            "returnGeometry": "true" if settings.return_geometry else "false",
            "f": "geojson" if settings.use_geojson else "json",
        }
        if layer.supports_pagination:
            params["resultRecordCount"] = page_size
        if settings.out_sr:
            params["outSR"] = settings.out_sr
        body = self._get_json(f"{self._service_url}/{layer.layer_id}/query", params)
        features = body.get("features") or []
        # Esri JSON puts the flag at the top level; GeoJSON puts it under
        # "properties". Check both.
        exceeded = bool(
            body.get("exceededTransferLimit")
            or (body.get("properties") or {}).get("exceededTransferLimit")
        )
        more = bool(features) and (exceeded or len(features) >= page_size)
        return features, more

    def _get_json(self, url: str, params: Optional[dict] = None) -> dict:
        """GET ``url`` with ``f=json`` defaults and turn every failure into a clear error.

        HTTP 429 and 5xx are retried by the session's adapter. ArcGIS also reports
        server errors such as a query timeout as HTTP 200 with ``{"error": {"code": 504}}``,
        which the adapter cannot see, so those codes are retried here. Both kinds of
        retry spend one ``max_retries`` budget per call. Redirects are not followed:
        the token header would go with them to whatever host the ``Location`` names.
        """
        query = {"f": "json", **(params or {})}
        retries_left, attempt = self._max_retries, 0
        while True:
            self._adapter.max_retries = self._retry.new(total=retries_left)
            try:
                response = self._session.get(
                    url, params=query, timeout=self._timeout, allow_redirects=False
                )
            except requests.RequestException as exc:
                raise RuntimeError(f"ArcGIS request to {url} failed: {exc}") from exc
            retries_left -= _adapter_retries(response)
            if response.is_redirect:
                raise RuntimeError(
                    f"ArcGIS request to {url} was redirected (HTTP {response.status_code}) to "
                    f"{response.headers.get('Location')}. Set the connection's 'service_url' to "
                    "the final address."
                )
            if response.status_code != 200:
                raise RuntimeError(
                    f"ArcGIS request to {url} failed: HTTP {response.status_code} "
                    f"{response.text[:500]}"
                )
            try:
                body = response.json()
            except ValueError as exc:
                raise RuntimeError(f"ArcGIS returned a non-JSON response from {url}") from exc
            error = body.get("error") if isinstance(body, dict) else None
            if not error:
                return body
            code = error.get("code")
            if code in RETRY_STATUS_CODES and retries_left > 0:
                wait = min(2**attempt, _RETRY_WAIT_CAP_S)
                retries_left, attempt = retries_left - 1, attempt + 1
                logger.warning(
                    "ArcGIS request to %s failed (error %s); retrying in %s s (%s retries left)",
                    url, code, wait, retries_left,
                )
                time.sleep(wait)
                continue
            if code in TOKEN_ERROR_CODES:
                raise PermissionError(
                    f"ArcGIS rejected the request to {url}: {TOKEN_ERROR_CODES[code]} "
                    f"({code} {error.get('message')}). Update the connection's 'token'."
                )
            details = "; ".join(str(d) for d in error.get("details") or [])
            raise RuntimeError(
                f"ArcGIS error from {url}: {code} {error.get('message')}"
                + (f" ({details})" if details else "")
            )

    # ------------------------------------------------------------------
    # Metadata
    # ------------------------------------------------------------------

    def _table_ids(self) -> dict[str, int]:
        """Map every table name to its layer id, in service order."""
        if self._service_info is None:
            self._service_info = self._get_json(self._service_url)
        names: dict[str, int] = {}
        for prefix, key in (("layer", "layers"), ("table", "tables")):
            for entry in self._service_info.get(key) or []:
                if entry.get("type") == "Group Layer":
                    continue  # group layers hold no features of their own
                layer_id = entry.get("id")
                safe = self._sanitize_name(entry.get("name") or "")
                names[f"{prefix}_{layer_id}_{safe}"] = int(layer_id)
        return names

    def _layer(self, table_name: str) -> _Layer:
        ids = self._table_ids()
        layer_id = ids.get(table_name)
        if layer_id is None:
            # A table name carries the layer name, which can be renamed in ArcGIS.
            # The id cannot, so a known id with any (or no) name suffix still matches.
            match = re.fullmatch(r"(layer|table)_(\d+)(?:_.*)?", table_name)
            prefix = f"{match[1]}_{match[2]}" if match else None
            if prefix and any(n == prefix or n.startswith(prefix + "_") for n in ids):
                layer_id = int(match[2])
        if layer_id is None:
            raise ValueError(f"Unknown ArcGIS table {table_name!r}. Available: {sorted(ids)}")
        if layer_id not in self._layer_cache:
            info = self._get_json(f"{self._service_url}/{layer_id}")
            self._layer_cache[layer_id] = self._resolve_layer(layer_id, info)
        return self._layer_cache[layer_id]

    @staticmethod
    def _resolve_layer(layer_id: int, info: dict) -> _Layer:
        fields = info.get("fields") or []
        oid_field = info.get("objectIdField") or next(
            (f["name"] for f in fields if f.get("type") == "esriFieldTypeOID"), None
        )
        if not oid_field:
            raise ValueError(f"ArcGIS layer {layer_id} has no OBJECTID field")
        date_fields = frozenset(f["name"] for f in fields if f.get("type") == "esriFieldTypeDate")

        # cdc needs editor tracking's edit date, which the server sets on every
        # insert and update, recorded in UTC.
        edit_field = (info.get("editFieldsInfo") or {}).get("editDateField")
        time_ref = info.get("dateFieldsTimeReference") or {}
        zone = (time_ref.get("timeZoneIANA") or time_ref.get("timeZone") or "UTC").lower()
        if edit_field not in date_fields or zone not in _UTC_ZONES:
            edit_field = None

        capabilities = info.get("advancedQueryCapabilities") or {}
        if capabilities.get("supportsOrderBy") is False:
            raise ValueError(
                f"ArcGIS layer {layer_id} does not support orderByFields, which this "
                "connector needs to page through the layer in a stable order"
            )
        supports_pagination = bool(
            capabilities.get("supportsPagination", info.get("supportsPagination", False))
        )
        names = {f.get("name", "").lower() for f in fields}
        return _Layer(
            layer_id=layer_id,
            info=info,
            oid_field=oid_field,
            edit_field=edit_field,
            date_fields=date_fields,
            page_size_cap=info.get("maxRecordCount") or None,
            supports_pagination=supports_pagination,
            geometry_column=(
                ("geometry" if "geometry" not in names else "_geometry")
                if info.get("geometryType")
                else None
            ),
        )

    def _oid_ceiling(self, layer: _Layer, settings: TableSettings) -> Optional[int]:
        """Highest OBJECTID matching ``where``, fixed on first use per instance."""
        if layer.layer_id not in self._oid_ceilings:
            params = {
                "where": settings.where,
                "outFields": layer.oid_field,
                "orderByFields": f"{layer.oid_field} DESC",
                "returnGeometry": "false",
            }
            if layer.supports_pagination:
                params["resultRecordCount"] = 1
            body = self._get_json(f"{self._service_url}/{layer.layer_id}/query", params)
            features = body.get("features") or []
            top = (features[0].get("attributes") or {}) if features else {}
            self._oid_ceilings[layer.layer_id] = top.get(layer.oid_field)
        return self._oid_ceilings[layer.layer_id]

    # ------------------------------------------------------------------
    # Record shaping
    # ------------------------------------------------------------------

    @staticmethod
    def _out_fields(layer: _Layer, settings: TableSettings) -> str:
        """The requested fields, plus the key and cursor columns the read needs."""
        if settings.out_fields.strip() == "*":
            return "*"
        wanted = [f.strip() for f in settings.out_fields.split(",") if f.strip()]
        for required in (layer.oid_field, layer.edit_field):
            if required and required not in wanted:
                wanted.append(required)
        return ",".join(wanted)

    @staticmethod
    def _to_record(
        layer: _Layer, settings: TableSettings, feature: dict, attributes: dict
    ) -> dict[str, Any]:
        record = {
            name: (_ms_to_iso(value) if name in layer.date_fields else value)
            for name, value in attributes.items()
        }
        if settings.return_geometry and layer.geometry_column:
            geometry = feature.get("geometry")
            record[layer.geometry_column] = (
                json.dumps(geometry) if geometry is not None else None
            )
        return record

    @staticmethod
    def _sanitize_name(name: str) -> str:
        """Lower-case a layer name into a table identifier."""
        sanitized = re.sub(r"[^a-zA-Z0-9]+", "_", name).strip("_")
        return sanitized.lower() if sanitized else "unnamed"
