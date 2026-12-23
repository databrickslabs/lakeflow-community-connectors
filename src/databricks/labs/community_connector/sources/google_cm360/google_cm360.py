"""Lakeflow connector for Google Campaign Manager 360 daily and period reports."""

import calendar
import logging
import time
from dataclasses import dataclass, replace as dataclass_replace
from datetime import date, datetime, timedelta
from functools import partial
from typing import Iterator

from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.google_cm360.google_cm360_client import (
    _build_profile_metadata,
    _HTTP_TIMEOUT_SECONDS,
    _parse_delivery_country_codes,
    _parse_iso_date,
    _parse_read_options,
    _parse_report_csv,
    _poll_until_available,
    _require_report_time_zone,
    _required_numeric_id,
    _RETRIABLE_STATUS_CODES,
    _RETRY_STATUS_KEYS,
    _snapshot_timeout,
    _TABLE_OPTION_NAMES,
    _telemetry_kwargs,
    AD_REPORT_TABLE_NAME,
    Cm360ApiError,
    Cm360AuthenticationError,
    Cm360Client,
    Cm360ConfigurationError,
    Cm360DataError,
    Cm360ReportError,
    Cm360SnapshotTimeout,
    DELIVERY_COUNTRY_NAMES,
    PERIOD_REACH_TABLE_NAME,
    PLACEMENT_REPORT_TABLE_NAME,
    ProfileMetadata,
    REACH_REPORT_TABLE_NAME,
    ReadOptions,
    ReadState,
    RequestTelemetry,
)
from databricks.labs.community_connector.sources.google_cm360.google_cm360_period import (
    _build_period_reach_report,
    _campaign_period,
    PeriodReportMixin,
)
from databricks.labs.community_connector.sources.google_cm360.google_cm360_period_stream import (
    PERIOD_STREAM_TABLE,
    PeriodReachStreamMixin,
)
from databricks.labs.community_connector.sources.google_cm360.google_cm360_schemas import (
    AD_REPORT_DAILY_METADATA,
    AD_REPORT_DAILY_SCHEMA,
    AD_REPORT_PLACEMENT_DAILY_METADATA,
    AD_REPORT_PLACEMENT_DAILY_SCHEMA,
    DIMENSION_API_NAMES,
    FIELD_SPECS,
    METRIC_API_NAMES,
    PERIOD_REACH_FIELD_SPECS,
    PLACEMENT_DIMENSION_API_NAMES,
    PLACEMENT_FIELD_SPECS,
    PLACEMENT_METRIC_API_NAMES,
    REACH_DIMENSION_API_NAMES,
    REACH_FIELD_SPECS,
    REACH_METRIC_API_NAMES,
    REACH_REPORT_DAILY_METADATA,
    REACH_REPORT_DAILY_SCHEMA,
    REACH_REPORT_PERIOD_INCREMENTAL_METADATA,
    REACH_REPORT_PERIOD_INCREMENTAL_SCHEMA,
    REACH_REPORT_PERIOD_METADATA,
    REACH_REPORT_PERIOD_SCHEMA,
)


# Re-exported so callers and tests can keep importing these names from this module.
__all__ = [
    "Cm360ApiError",
    "Cm360AuthenticationError",
    "Cm360Client",
    "Cm360ConfigurationError",
    "Cm360DataError",
    "Cm360ReportError",
    "Cm360SnapshotTimeout",
    "GoogleCm360LakeflowConnect",
    "ProfileMetadata",
    "ReadState",
    "RequestTelemetry",
    "_HTTP_TIMEOUT_SECONDS",
    "_RETRIABLE_STATUS_CODES",
    "_RETRY_STATUS_KEYS",
    "_TABLE_OPTION_NAMES",
    "_build_period_reach_report",
    "_build_profile_metadata",
    "_campaign_period",
    "_parse_delivery_country_codes",
    "_parse_read_options",
    "_parse_report_csv",
    "_poll_until_available",
    "_snapshot_timeout",
]

logger = logging.getLogger(__name__)

# Every temporary report this connector creates is named with this prefix.
_TEMPORARY_REPORT_PREFIX = "lakeflow-google-cm360-"

# A report is at most 45 minutes old while a read uses it, so one older than a
# day was left behind by a task that was killed before its cleanup ran.
_STALE_REPORT_AGE_SECONDS = 24 * 60 * 60


@dataclass(frozen=True)
class DailyReportShape:
    name_prefix: str
    report_type: str
    dimension_names: tuple
    metric_names: tuple
    supports_delivery_country: bool = True

AD_REPORT_SHAPE = DailyReportShape(
    "lakeflow-google-cm360", "STANDARD", tuple(DIMENSION_API_NAMES), tuple(METRIC_API_NAMES))

REACH_REPORT_SHAPE = DailyReportShape(
    "lakeflow-google-cm360-reach", "REACH",
    tuple(REACH_DIMENSION_API_NAMES), tuple(REACH_METRIC_API_NAMES))

PLACEMENT_REPORT_SHAPE = DailyReportShape(
    "lakeflow-google-cm360-placement", "STANDARD",
    tuple(PLACEMENT_DIMENSION_API_NAMES), tuple(PLACEMENT_METRIC_API_NAMES),
    supports_delivery_country=False)

def _build_daily_report(
    shape: DailyReportShape,
    report_date: date,
    advertiser_ids: tuple[str, ...],
    delivery_country_id: str | None = None,
) -> dict:
    """Build the exact one-day report used for validation and insertion."""
    if delivery_country_id is not None and not shape.supports_delivery_country:
        raise Cm360ConfigurationError(
            f"{PLACEMENT_REPORT_TABLE_NAME} does not support a delivery-country filter")
    day = report_date.isoformat()
    criteria = {
        "dateRange": {"startDate": day, "endDate": day},
        "dimensions": [{"name": name} for name in shape.dimension_names],
        "metricNames": list(shape.metric_names),
    }
    filters = [{"dimensionName": "advertiser", "id": item} for item in advertiser_ids]
    if delivery_country_id is not None:
        filters.append({"dimensionName": "country", "id": delivery_country_id})
    if filters:
        criteria["dimensionFilters"] = filters
    criteria_key = "reachCriteria" if shape.report_type == "REACH" else "criteria"
    return {"name": f"{shape.name_prefix}-{day}", "type": shape.report_type,
            "format": "CSV", criteria_key: criteria}

_build_report_definition = partial(_build_daily_report, AD_REPORT_SHAPE)

_build_reach_report_definition = partial(_build_daily_report, REACH_REPORT_SHAPE)

_build_placement_report_definition = partial(_build_daily_report, PLACEMENT_REPORT_SHAPE)

@dataclass(frozen=True)
class TableContract:
    schema: StructType
    metadata: dict
    field_specs: tuple
    report_builder: object
    supports_delivery_country: bool = True

TABLE_CONTRACTS = {
    AD_REPORT_TABLE_NAME: TableContract(
        AD_REPORT_DAILY_SCHEMA,
        AD_REPORT_DAILY_METADATA,
        FIELD_SPECS,
        _build_report_definition,
    ),
    REACH_REPORT_TABLE_NAME: TableContract(
        REACH_REPORT_DAILY_SCHEMA,
        REACH_REPORT_DAILY_METADATA,
        REACH_FIELD_SPECS,
        _build_reach_report_definition,
    ),
    PLACEMENT_REPORT_TABLE_NAME: TableContract(
        AD_REPORT_PLACEMENT_DAILY_SCHEMA,
        AD_REPORT_PLACEMENT_DAILY_METADATA,
        PLACEMENT_FIELD_SPECS,
        _build_placement_report_definition,
        supports_delivery_country=False,
    ),
    PERIOD_REACH_TABLE_NAME: TableContract(
        REACH_REPORT_PERIOD_SCHEMA,
        REACH_REPORT_PERIOD_METADATA,
        PERIOD_REACH_FIELD_SPECS,
        _build_period_reach_report,
    ),
    PERIOD_STREAM_TABLE: TableContract(
        REACH_REPORT_PERIOD_INCREMENTAL_SCHEMA,
        REACH_REPORT_PERIOD_INCREMENTAL_METADATA,
        PERIOD_REACH_FIELD_SPECS,
        _build_period_reach_report,
    ),
}

def _subtract_calendar_months(value: date, months: int) -> date:
    """Subtract calendar months, clamping the day to the target month's end."""

    if months < 0:
        raise ValueError("months must be non-negative")
    zero_based_month = value.year * 12 + value.month - 1 - months
    target_year, target_month_index = divmod(zero_based_month, 12)
    target_month = target_month_index + 1
    target_day = min(value.day, calendar.monthrange(target_year, target_month)[1])
    return date(target_year, target_month, target_day)

def _initial_start(options: ReadOptions, upper_bound: date) -> date:
    if options.sync_start_date is not None:
        return options.sync_start_date
    return _subtract_calendar_months(upper_bound, options.initial_lookback_months)

def _resolve_read_state(
    start_offset: dict | None, options: ReadOptions, upper_bound: date
) -> ReadState:
    """Resolve a first load, completed checkpoint, or in-progress checkpoint."""

    effective_upper_bound = options.sync_end_date or upper_bound
    if effective_upper_bound > upper_bound:
        raise ValueError("sync_end_date cannot be after the latest complete reporting date")
    initial_start = _initial_start(options, effective_upper_bound)
    if options.sync_end_date is not None and effective_upper_bound < initial_start:
        raise ValueError("sync_end_date cannot be before the effective sync_start_date")
    if not start_offset:
        return ReadState(None, initial_start, effective_upper_bound, initial_start)

    keys = set(start_offset)
    if keys in ({"high_watermark"}, {"high_watermark", "upper_bound"}):
        high_watermark = _parse_iso_date(start_offset["high_watermark"], "offset high_watermark")
        replay_start = high_watermark - timedelta(days=options.lookback_window_days - 1)
        # The initial_lookback_months floor moves forward every day, so applying it
        # here would skip the days after a long pause. Only a fixed, user-chosen
        # sync_start_date limits a replay.
        if options.sync_start_date is not None:
            replay_start = max(options.sync_start_date, replay_start)
        return ReadState(
            high_watermark=high_watermark,
            next_date=replay_start,
            upper_bound=effective_upper_bound,
            initial_start=initial_start,
        )

    expected_keys = {"high_watermark", "next_date", "upper_bound", "initial_start"}
    if keys != expected_keys:
        raise ValueError(
            "offset must be empty, completed with high_watermark, or contain all "
            "in-progress state fields"
        )

    raw_high_watermark = start_offset["high_watermark"]
    high_watermark = (
        None
        if raw_high_watermark is None
        else _parse_iso_date(raw_high_watermark, "offset high_watermark")
    )
    stored_upper_bound = _parse_iso_date(start_offset["upper_bound"], "offset upper_bound")
    if options.sync_end_date is not None and effective_upper_bound < stored_upper_bound:
        raise ValueError("sync_end_date cannot regress an in-progress upper_bound")
    return ReadState(
        high_watermark=high_watermark,
        next_date=_parse_iso_date(start_offset["next_date"], "offset next_date"),
        upper_bound=(
            effective_upper_bound if options.sync_end_date is not None else stored_upper_bound
        ),
        initial_start=_parse_iso_date(start_offset["initial_start"], "offset initial_start"),
    )

def _next_offset(state: ReadState, telemetry: RequestTelemetry | None = None) -> dict[str, object]:
    """Serialize in-progress read state without changing the high-water mark."""

    offset = {
        "high_watermark": (
            state.high_watermark.isoformat() if state.high_watermark is not None else None
        ),
        "next_date": state.next_date.isoformat(),
        "upper_bound": state.upper_bound.isoformat(),
        "initial_start": state.initial_start.isoformat(),
    }
    if telemetry is not None:
        offset["request_telemetry"] = telemetry.as_dict()
    return offset

def _completed_offset(
    state: ReadState, telemetry: RequestTelemetry | None = None
) -> dict[str, object]:
    high_watermark = max(state.high_watermark or state.upper_bound, state.upper_bound)
    offset = {
        "high_watermark": high_watermark.isoformat(),
        "upper_bound": state.upper_bound.isoformat(),
    }
    if telemetry is not None:
        offset["request_telemetry"] = telemetry.as_dict()
    return offset

def _completed_at(state_offset: dict | None, upper_bound: date) -> bool:
    """Whether a completed offset already replayed the lookback window up to upper_bound."""
    if not state_offset or "next_date" in state_offset or "upper_bound" not in state_offset:
        return False
    return _parse_iso_date(state_offset["upper_bound"], "offset upper_bound") == upper_bound

def _is_old_temporary_report(report: dict, cutoff_ms: float) -> bool:
    """Whether a listed report is this connector's and was last modified before cutoff_ms."""
    name = report.get("name")
    modified = report.get("lastModifiedTime")
    if not isinstance(name, str) or not name.startswith(_TEMPORARY_REPORT_PREFIX):
        return False
    if not isinstance(modified, str) or not modified.isdigit():
        return False
    return int(modified) <= cutoff_ms and report.get("id") not in (None, "")

def _read_telemetry(
    start_offset: dict | None, enabled: bool
) -> tuple[dict | None, RequestTelemetry | None]:
    if not start_offset or "request_telemetry" not in start_offset:
        return start_offset, RequestTelemetry() if enabled else None
    state_offset = {key: value for key, value in start_offset.items() if key != "request_telemetry"}
    if not enabled:
        # Drop the counters and keep the read position, so the option can be turned off.
        return state_offset, None
    telemetry = RequestTelemetry.from_dict(start_offset["request_telemetry"])
    if "next_date" not in state_offset:
        telemetry = RequestTelemetry()
    return state_offset, telemetry

class GoogleCm360LakeflowConnect(PeriodReportMixin, PeriodReachStreamMixin, LakeflowConnect):
    """Expose fixed CM360 daily performance and reach contracts."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        access_token = options.get("access_token")
        profile_id = options.get("profile_id")
        if not isinstance(access_token, str) or not access_token:
            raise ValueError("access_token is required")
        if not isinstance(profile_id, str) or not profile_id.isdigit():
            raise ValueError("profile_id must contain digits only")
        self._access_token = access_token
        self._created_at = time.time()
        self._profile_id = profile_id
        self._upper_bounds: dict[str, date] = {}
        self._terminal_offsets: dict[str, dict] = {}
        self._preflight_complete_tables: set[str] = set()
        self._profile_metadata_by_table: dict[str, ProfileMetadata] = {}
        self._delivery_country_codes: dict[str, str | None] = {}
        self._delivery_country_ids: dict[str, str | None] = {}
        self._client_instance: Cm360Client | None = None
        self._stale_reports_swept = False

    @property
    def _client(self) -> Cm360Client:
        if self._client_instance is None:
            self._client_instance = Cm360Client(self._access_token, self._profile_id)
        return self._client_instance

    @property
    def _snapshot_deadline(self) -> float | None:
        return self._client._snapshot_deadline

    @staticmethod
    def _resolve_delivery_country_id(response: dict, country_code: str) -> str:
        def fail(reason: str) -> None:
            raise Cm360ConfigurationError(
                f"CM360 country dimension lookup did not return one exact result (reason={reason})"
            )

        country_name = DELIVERY_COUNTRY_NAMES[country_code]
        items = response.get("items")
        if response.get("nextPageToken") not in (None, ""):
            fail("paginated")
        if not isinstance(items, list):
            fail("items_missing")
        if len(items) != 1:
            fail(f"item_count_{len(items)}")
        if not isinstance(items[0], dict):
            fail("item_not_object")
        item = items[0]
        if item.get("dimensionName") != "country":
            fail("dimension_name_mismatch")
        if item.get("value") != country_name:
            fail("value_mismatch")
        if item.get("matchType", "EXACT") != "EXACT":
            fail("match_type_mismatch")
        return _required_numeric_id(item, "id", "country dimension lookup")

    def _validate_preflight(
        self,
        table_name: str,
        report: dict,
        telemetry: RequestTelemetry | None = None,
    ) -> None:
        if table_name in self._preflight_complete_tables:
            return
        profile = self._client.get_profile(**_telemetry_kwargs(telemetry))
        metadata = _build_profile_metadata(profile)
        self._client.query_compatible_fields(report, **_telemetry_kwargs(telemetry))
        self._profile_metadata_by_table[table_name] = metadata
        self._delivery_country_codes[table_name] = None
        self._delivery_country_ids[table_name] = None
        self._preflight_complete_tables.add(table_name)

    def _prepare_report(
        self,
        table_name: str,
        report_date: date,
        options: ReadOptions,
        upper_bound: date,
        telemetry: RequestTelemetry | None = None,
    ) -> dict:
        report_builder = TABLE_CONTRACTS[table_name].report_builder
        country_code = options.delivery_country_codes[0] if options.delivery_country_codes else None
        if country_code is None:
            report = report_builder(report_date, options.advertiser_ids)
            if (
                table_name in self._preflight_complete_tables
                and self._delivery_country_codes[table_name] is not None
            ):
                raise Cm360ConfigurationError(
                    "delivery_country_codes cannot change within one connector update"
                )
            self._validate_preflight(table_name, report, telemetry)
            return report

        if table_name in self._preflight_complete_tables:
            if country_code != self._delivery_country_codes[table_name]:
                raise Cm360ConfigurationError(
                    "delivery_country_codes cannot change within one connector update"
                )
            return report_builder(
                report_date,
                options.advertiser_ids,
                self._delivery_country_ids[table_name],
            )

        profile = self._client.get_profile(**_telemetry_kwargs(telemetry))
        metadata = _build_profile_metadata(profile)
        country_name = DELIVERY_COUNTRY_NAMES[country_code]
        response = self._client.query_dimension_values(
            "country",
            country_name,
            _initial_start(options, upper_bound),
            upper_bound,
            **_telemetry_kwargs(telemetry),
        )
        delivery_country_id = self._resolve_delivery_country_id(response, country_code)

        report = report_builder(
            report_date,
            options.advertiser_ids,
            delivery_country_id,
        )
        self._client.query_compatible_fields(report, **_telemetry_kwargs(telemetry))
        self._profile_metadata_by_table[table_name] = metadata
        self._delivery_country_codes[table_name] = country_code
        self._delivery_country_ids[table_name] = delivery_country_id
        self._preflight_complete_tables.add(table_name)
        return report

    def _sweep_stale_reports(self, telemetry: RequestTelemetry | None = None) -> None:
        """Delete this connector's temporary reports older than a day, once per instance.

        Best effort: a failed list or delete logs a warning and never fails the read.
        Deletes run one at a time, because Google advises against concurrent writes.
        """
        if self._stale_reports_swept:
            return
        self._stale_reports_swept = True
        cutoff_ms = (time.time() - _STALE_REPORT_AGE_SECONDS) * 1000
        try:
            reports = self._client.list_reports(**_telemetry_kwargs(telemetry))
        except Exception as error:  # pylint: disable=broad-exception-caught
            logger.warning(
                "CM360 old temporary report cleanup skipped profile_id=%s error=%s",
                self._profile_id, type(error).__name__,
            )
            return
        for report in reports:
            if not _is_old_temporary_report(report, cutoff_ms):
                continue
            report_id = report["id"]
            try:
                self._client.delete_report(str(report_id), **_telemetry_kwargs(telemetry))
                logger.info(
                    "CM360 deleted old temporary report report_id=%s profile_id=%s",
                    report_id, self._profile_id,
                )
            except Exception as error:  # pylint: disable=broad-exception-caught
                logger.warning(
                    "CM360 old temporary report cleanup failed report_id=%s profile_id=%s "
                    "error=%s; delete the report in CM360 if it remains",
                    report_id, self._profile_id, type(error).__name__,
                )

    def _execute_daily_report(
        self,
        table_name: str,
        report_date: date,
        options: ReadOptions,
        telemetry: RequestTelemetry | None,
        upper_bound: date,
    ) -> list[dict]:
        self._sweep_stale_reports(telemetry)
        report = self._prepare_report(
            table_name,
            report_date,
            options,
            upper_bound,
            telemetry,
        )
        profile_metadata = self._profile_metadata_by_table.get(table_name)
        if profile_metadata is None:
            raise Cm360ConfigurationError("CM360 profile metadata was not initialized")

        report_id = self._client.insert_report(report, **_telemetry_kwargs(telemetry))
        cleanup_succeeded = False
        try:
            file_id = self._client.run_report(report_id, **_telemetry_kwargs(telemetry))
            file_resource = _poll_until_available(self._client, report_id, file_id, telemetry)
            csv_text = self._client.download_file(
                report_id, file_id, **_telemetry_kwargs(telemetry)
            )
            _require_report_time_zone(
                csv_text, options.reporting_timezone, allow_missing=True)
            rows = _parse_report_csv(
                csv_text,
                profile_id=self._profile_id,
                expected_report_date=report_date,
                profile_metadata=profile_metadata,
                file_last_modified_at=file_resource.get("lastModifiedTime", ""),
                expected_delivery_country=(
                    DELIVERY_COUNTRY_NAMES[options.delivery_country_codes[0]]
                    if options.delivery_country_codes
                    else None
                ),
                field_specs=TABLE_CONTRACTS[table_name].field_specs,
                key_fields=tuple(
                    key
                    for key in TABLE_CONTRACTS[table_name].metadata["primary_keys"]
                    if key not in ("profile_id", "report_date")
                ),
            )
        finally:
            try:
                self._client.delete_report(report_id, **_telemetry_kwargs(telemetry))
                cleanup_succeeded = True
            except Exception:  # pylint: disable=broad-exception-caught
                logger.warning(
                    "CM360 temporary report cleanup failed report_id=%s profile_id=%s "
                    "report_date=%s; delete the report in CM360 if it remains",
                    report_id, self._profile_id, report_date,
                )
        if telemetry is not None and cleanup_succeeded:
            telemetry.increment("daily_reports_completed")
        return rows

    @staticmethod
    def _validate_table(table_name: str) -> None:
        if table_name not in TABLE_CONTRACTS:
            raise ValueError(
                f"Table {table_name!r} is not supported. "
                f"Supported tables: {list(TABLE_CONTRACTS)!r}"
            )

    def list_tables(self) -> list[str]:
        return list(TABLE_CONTRACTS)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        del table_options
        self._validate_table(table_name)
        return TABLE_CONTRACTS[table_name].schema

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        del table_options
        self._validate_table(table_name)
        metadata = TABLE_CONTRACTS[table_name].metadata
        return {
            **metadata,
            "primary_keys": list(metadata["primary_keys"]),
        }

    def read_table(
        self,
        table_name: str,
        start_offset: dict | None,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        options = _parse_read_options(table_options)
        if table_name == PERIOD_STREAM_TABLE:
            raise Cm360ConfigurationError("Incremental period reach requires partitioned streaming")
        if table_name == PERIOD_REACH_TABLE_NAME:
            return self._read_period_snapshot(table_options)
        if (
            options.delivery_country_codes
            and not TABLE_CONTRACTS[table_name].supports_delivery_country
        ):
            # Connector options are shared by all objects of a pipeline. A table
            # without a country dimension ignores the pipeline's country filter.
            options = dataclass_replace(options, delivery_country_codes=())
        if (
            table_name in self._terminal_offsets
            and start_offset == self._terminal_offsets[table_name]
        ):
            return iter([]), start_offset
        state_offset, telemetry = _read_telemetry(start_offset, options.emit_request_telemetry)
        upper_bound = self._upper_bounds.setdefault(
            table_name,
            datetime.now(options.reporting_timezone).date() - timedelta(days=1),
        )

        state = _resolve_read_state(state_offset, options, upper_bound)
        if _completed_at(state_offset, state.upper_bound):
            # No new day has completed since the last replay; rerunning the same
            # lookback reports would only cost API calls.
            self._terminal_offsets[table_name] = start_offset
            return iter([]), start_offset
        if state.next_date > state.upper_bound:
            completed_offset = _completed_offset(state, telemetry)
            self._terminal_offsets[table_name] = completed_offset
            return iter([]), completed_offset

        rows = self._execute_daily_report(
            table_name, state.next_date, options, telemetry, state.upper_bound
        )
        if len(rows) > options.daily_row_warning_threshold:
            logger.warning(
                "CM360 daily report exceeds daily_row_warning_threshold profile_id=%s "
                "report_date=%s count=%s threshold=%s",
                self._profile_id,
                state.next_date,
                len(rows),
                options.daily_row_warning_threshold,
            )

        if state.next_date == state.upper_bound:
            completed_offset = _completed_offset(state, telemetry)
            self._terminal_offsets[table_name] = completed_offset
            return iter(rows), completed_offset

        next_state = ReadState(
            high_watermark=state.high_watermark,
            next_date=state.next_date + timedelta(days=1),
            upper_bound=state.upper_bound,
            initial_start=state.initial_start,
        )
        return iter(rows), _next_offset(next_state, telemetry)
