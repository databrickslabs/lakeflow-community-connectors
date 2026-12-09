"""ArcGIS Feature Service connector for Lakeflow Connect.

Reads the layers and tables of one ArcGIS Feature Service (ArcGIS Online or
ArcGIS Enterprise) through the ArcGIS REST API.

* **Tables** are discovered from the service root: ``layer_<id>_<name>`` for
  feature layers and ``table_<id>_<name>`` for non-spatial tables.
* **Schemas** come from each layer's ``fields`` list.
* **Ingestion type** depends on the layer:

  - ``cdc`` when editor tracking is on. The cursor is the edit date field,
    and the read is a keyset over ``(edit date, OBJECTID)``, so a bulk edit
    that stamps thousands of rows with the same edit date still pages
    through every row.
  - ``append`` otherwise, as a keyset over ``OBJECTID``.

  Neither path uses ``resultOffset``, so layers that do not advertise
  ``supportsPagination`` still read correctly.

* **Termination**: each connector instance fixes an upper bound when it starts
  (the wall-clock time for ``cdc``, the highest ``OBJECTID`` for ``append``).
  Edits that land during a run are picked up by the next run instead of
  keeping the current one busy.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator, Optional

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

# Used as the cdc cursor when the layer has a date field with one of these
# names but does not declare editFieldsInfo.
EDIT_DATE_FALLBACK_NAMES = ("last_edited_date", "lasteditdate", "edit_date", "modified_date")

# ArcGIS returns these token errors as HTTP 200 with an ``error`` body.
TOKEN_ERROR_CODES = {
    498: "the token is invalid or expired",
    499: "the service requires a token",
}

RETRY_STATUS_CODES = (429, 500, 502, 503, 504)
DEFAULT_PAGE_SIZE = 1000
DEFAULT_MAX_RECORDS_PER_BATCH = 5000
DEFAULT_LOOKBACK_MS = 0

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
    page_size: int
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
            page_size=_int_opt(options, "page_size", DEFAULT_PAGE_SIZE, minimum=1),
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
    """A point in a keyset read. Comparable so a batch can prove progress."""

    phase: str  # "oid" for append; "nulls" or "edits" for cdc
    oid: int
    edit_ms: Optional[int] = None

    def key(self) -> tuple:
        edit = -(2**63) if self.edit_ms is None else self.edit_ms
        return (_PHASE_RANK.get(self.phase, 0), edit, self.oid)

    def to_offset(self) -> dict:
        if self.phase == "oid":
            return {"oid": self.oid}
        if self.phase == "nulls":
            return {"phase": "nulls", "oid": self.oid}
        return {"phase": "edits", "cursor": self.edit_ms, "oid": self.oid}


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

        self._session = requests.Session()
        self._session.headers["Accept"] = "application/json"
        token = options.get("token")
        if token:
            # A header keeps the token out of URLs, proxy logs and exception text.
            self._session.headers["X-Esri-Authorization"] = f"Bearer {token}"
        retry = Retry(
            total=_int_opt(options, "max_retries", 5),
            backoff_factor=1,
            status_forcelist=RETRY_STATUS_CODES,
            allowed_methods=frozenset({"GET"}),
            respect_retry_after_header=True,
            raise_on_status=False,
        )
        self._session.mount("https://", HTTPAdapter(max_retries=retry))

        # Upper bounds fixed for the life of this instance (one trigger).
        self._init_time = int(datetime.now(timezone.utc).timestamp() * 1000)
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
        if layer.info.get("geometryType") and settings.return_geometry:
            fields.append(StructField(self._geometry_column(layer), StringType(), True))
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
        if layer.edit_field:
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
        records, end = self._drain(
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

        The offset is exact: ``{"phase": "edits", "cursor": <ms>, "oid": <id>}``.
        A first run without ``start_date`` also reads rows whose edit date is
        null (data loaded before editor tracking was enabled) in an initial
        ``"nulls"`` phase.

        ``lookback_ms`` (off by default) re-reads a window before the
        checkpoint once per connector instance, on its first call for the
        table, to catch edits stored with an older timestamp (offline sync
        that preserves client edit times). Applying it once per instance,
        rather than to every offset, keeps the offsets convergent even when
        the window holds more rows than one batch.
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
            read_from = _Position("edits", -1, start.edit_ms - settings.lookback_ms)
        elif start.edit_ms is not None and start.edit_ms >= self._init_time:
            # Caught up to this run's start: later edits belong to the next run.
            return iter([]), start_offset
        self._lookback_applied.add(table_name)

        records, end = self._drain(
            layer,
            settings,
            start=read_from,
            progress_floor=start,
            where_for=lambda p: self._cdc_where(layer, settings, p),
            order_by=f"{layer.edit_field} ASC, {layer.oid_field} ASC",
            advance=lambda p, rec: self._cdc_advance(layer, p, rec),
            next_phase=lambda p: _Position("edits", -1) if p.phase == "nulls" else None,
        )
        if end.key() > start.key():
            return iter(records), end.to_offset()
        if lookback and records:
            # The window re-read rows but found nothing past the checkpoint.
            # Spark drops a batch whose end offset equals its start, so tag
            # the offset with this instance's start time to commit the
            # re-read rows. The next call (no lookback) returns it unchanged.
            return iter(records), {**start.to_offset(), "lookback_at": self._init_time}
        # Nothing new: the same offset ends the trigger.
        return iter([]), start_offset or start.to_offset()

    def _cdc_start(self, start_offset: dict, settings: TableSettings) -> _Position:
        if not start_offset:
            if settings.start_date_ms is not None:
                # "edit >= start_date" expressed as a position just before it.
                return _Position("edits", -1, settings.start_date_ms)
            return _Position("nulls", -1)
        phase = start_offset.get("phase")
        if phase == "nulls":
            return _Position("nulls", _offset_int(start_offset, "oid"))
        if phase == "edits":
            cursor = start_offset.get("cursor")
            if cursor is not None:
                cursor = _offset_int(start_offset, "cursor")
            return _Position("edits", _offset_int(start_offset, "oid"), cursor)
        raise ValueError(f"Unrecognised ArcGIS cdc offset: {start_offset!r}")

    def _cdc_where(self, layer: _Layer, settings: TableSettings, pos: _Position) -> str:
        edit, oid = layer.edit_field, layer.oid_field
        if pos.phase == "nulls":
            return f"({settings.where}) AND {edit} IS NULL AND {oid} > {pos.oid}"
        cap = f"{edit} <= {_sql_timestamp(self._init_time)}"
        if pos.edit_ms is None:
            return f"({settings.where}) AND {edit} IS NOT NULL AND {cap}"
        ts = _sql_timestamp(pos.edit_ms)
        return (
            f"({settings.where}) AND (({edit} > {ts}) OR ({edit} = {ts} AND {oid} > {pos.oid}))"
            f" AND {cap}"
        )

    @staticmethod
    def _cdc_advance(layer: _Layer, pos: _Position, rec: dict) -> _Position:
        if pos.phase == "nulls":
            return _Position("nulls", rec[layer.oid_field])
        return _Position("edits", rec[layer.oid_field], rec[layer.edit_field])

    def _drain(  # pylint: disable=too-many-arguments
        self,
        layer: _Layer,
        settings: TableSettings,
        *,
        start: _Position,
        where_for,
        order_by: str,
        advance,
        progress_floor: Optional[_Position] = None,
        next_phase=None,
    ) -> tuple[list[dict], _Position]:
        """Page through a keyset until the batch is full or the source is drained.

        A batch stops at ``max_records_per_batch`` only once it has moved past
        ``progress_floor`` (the checkpoint), so a call never returns a full
        batch that ends at or before where it started. Returns
        ``(records, last position)``.
        """
        floor = progress_floor or start
        pos = start
        records: list[dict] = []
        while True:
            if len(records) >= settings.max_records_per_batch and pos.key() > floor.key():
                return records, pos
            page_start = pos
            features, more = self._query_page(layer, settings, where_for(pos), order_by)
            for feature in features:
                attributes = feature.get("properties")
                if attributes is None:
                    attributes = feature.get("attributes") or {}
                pos = advance(pos, attributes)
                records.append(self._to_record(layer, settings, feature, attributes))
            if features and pos.key() <= page_start.key():
                raise RuntimeError(
                    f"ArcGIS layer {layer.layer_id} returned rows that do not advance the "
                    f"keyset past {page_start.to_offset()}; the service may be ignoring "
                    "'where' or 'orderByFields'"
                )
            if not more:
                following = next_phase(pos) if next_phase else None
                if following is None:
                    return records, pos
                pos = following

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    def _query_page(
        self, layer: _Layer, settings: TableSettings, where: str, order_by: str
    ) -> tuple[list[dict], bool]:
        """Run one ``/query`` call. Returns ``(features, more_available)``."""
        page_size = settings.page_size
        if layer.page_size_cap:
            page_size = min(page_size, layer.page_size_cap)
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
        """GET ``url`` with ``f=json`` defaults and turn every failure into a clear error."""
        query = {"f": "json", **(params or {})}
        try:
            response = self._session.get(url, params=query, timeout=self._timeout)
        except requests.RequestException as exc:
            raise RuntimeError(f"ArcGIS request to {url} failed: {exc}") from exc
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
        if error:
            code = error.get("code")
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
        return body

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
        layer_id = self._table_ids().get(table_name)
        if layer_id is None:
            raise ValueError(
                f"Unknown ArcGIS table {table_name!r}. Available: {sorted(self._table_ids())}"
            )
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

        edit_field = (info.get("editFieldsInfo") or {}).get("editDateField")
        if edit_field not in date_fields:
            edit_field = next(
                (n for n in date_fields if n.lower() in EDIT_DATE_FALLBACK_NAMES), None
            )

        capabilities = info.get("advancedQueryCapabilities") or {}
        if capabilities.get("supportsOrderBy") is False:
            raise ValueError(
                f"ArcGIS layer {layer_id} does not support orderByFields, which this "
                "connector needs to page through the layer in a stable order"
            )
        supports_pagination = bool(
            capabilities.get("supportsPagination", info.get("supportsPagination", False))
        )
        return _Layer(
            layer_id=layer_id,
            info=info,
            oid_field=oid_field,
            edit_field=edit_field,
            date_fields=date_fields,
            page_size_cap=info.get("maxRecordCount") or None,
            supports_pagination=supports_pagination,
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
    def _geometry_column(layer: _Layer) -> str:
        names = {f.get("name", "").lower() for f in layer.info.get("fields", [])}
        return "geometry" if "geometry" not in names else "_geometry"

    def _to_record(
        self, layer: _Layer, settings: TableSettings, feature: dict, attributes: dict
    ) -> dict[str, Any]:
        record = {
            name: (_ms_to_iso(value) if name in layer.date_fields else value)
            for name, value in attributes.items()
        }
        if settings.return_geometry and layer.info.get("geometryType"):
            geometry = feature.get("geometry")
            record[self._geometry_column(layer)] = (
                json.dumps(geometry) if geometry is not None else None
            )
        return record

    @staticmethod
    def _sanitize_name(name: str) -> str:
        """Lower-case a layer name into a table identifier."""
        sanitized = re.sub(r"[^a-zA-Z0-9]+", "_", name).strip("_")
        return sanitized.lower() if sanitized else "unnamed"
