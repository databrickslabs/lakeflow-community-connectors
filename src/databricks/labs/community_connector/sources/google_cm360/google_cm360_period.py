"""Native campaign-period reach exports shared by both period tables."""

import csv
import io
import logging
import time
from contextlib import nullcontext
from datetime import date, datetime, timedelta

from databricks.labs.community_connector.sources.google_cm360.google_cm360_client import (
    _build_profile_metadata,
    _CLEANUP_TIMEOUT_SECONDS,
    _parse_iso_date,
    _parse_read_options,
    _parse_report_csv,
    _poll_until_available,
    _require_report_time_zone,
    _snapshot_timeout,
    _SNAPSHOT_TIMEOUT_SECONDS,
    Cm360ApiError,
    Cm360ConfigurationError,
    Cm360DataError,
    Cm360ReportError,
    DELIVERY_COUNTRY_NAMES,
    NOT_REFRESHED,
    PERIOD_REACH_TABLE_NAME,
    ProfileMetadata,
    ReadOptions,
)
from databricks.labs.community_connector.sources.google_cm360.google_cm360_period_stream import (
    _KEYS as PERIOD_STREAM_KEYS,
    PERIOD_STREAM_TABLE,
)
from databricks.labs.community_connector.sources.google_cm360.google_cm360_schemas import (
    CAMPAIGN_PERIOD_FIELD_SPECS,
    PERIOD_REACH_FIELD_SPECS,
    REACH_DIMENSION_API_NAMES,
    REACH_METRIC_API_NAMES,
)


logger = logging.getLogger(__name__)


def _campaign_period(start: str | None, end: str | None, cutoff: date) -> tuple:
    """Use completed duration, never campaign age or a rolling window."""
    if start is None:
        return None, None, "UNPROVEN_START"
    lower = _parse_iso_date(start, "campaign_start_date")
    scheduled_end = _parse_iso_date(end, "campaign_end_date") if end else None
    if scheduled_end is not None and scheduled_end < lower:
        raise Cm360DataError("Campaign period ends before its start")
    if lower > cutoff:
        return None, None, "START_AFTER_CUTOFF"
    upper = min(scheduled_end, cutoff) if scheduled_end is not None else cutoff
    return lower, upper, "WINDOW_LIMIT" if (upper - lower).days + 1 > 92 else "COMPLETE"


def _report_shape(report: dict) -> tuple:
    """What the compatible-fields check depends on: field names, not dates or filter IDs."""
    criteria = report.get("reachCriteria") or report.get("criteria") or {}
    return (
        report.get("type"),
        tuple(d["name"] for d in criteria.get("dimensions", [])),
        tuple(criteria.get("metricNames", [])),
        tuple(sorted({f["dimensionName"] for f in criteria.get("dimensionFilters", [])})),
    )


def _build_period_reach_report(start: date, end: date, campaign_id: str, country_id: str) -> dict:
    return {
        "name": f"lakeflow-google-cm360-period-{campaign_id}",
        "type": "REACH",
        "format": "CSV",
        "reachCriteria": {
            "dateRange": {"startDate": start.isoformat(), "endDate": end.isoformat()},
            "dimensions": [{"name": n} for n in REACH_DIMENSION_API_NAMES if n != "date"],
            "metricNames": list(REACH_METRIC_API_NAMES),
            "dimensionFilters": [
                {"dimensionName": "campaign", "id": campaign_id},
                {"dimensionName": "country", "id": country_id},
            ],
        },
    }


class PeriodReportMixin:
    """Period-reach exports shared by the snapshot and the incremental table.

    Host: GoogleCm360LakeflowConnect, which provides _client, _profile_id,
    _snapshot_deadline and _created_at."""

    def _period_export(self, report: dict, options: ReadOptions, fields: tuple) -> list[dict]:
        # One check per report shape and read covers every reach group of that shape.
        checked = self.__dict__.setdefault("_period_checked_shapes", set())
        if _report_shape(report) not in checked:
            logger.info("CM360 period report step=validate")
            self._client.query_compatible_fields(report)
            checked.add(_report_shape(report))
        logger.info("CM360 period report step=create")
        report_id = self._client.insert_report(report)
        try:
            logger.info("CM360 period report step=run")
            file_id = self._client.run_report(report_id)
            logger.info("CM360 period report step=poll")
            resource = _poll_until_available(
                self._client, report_id, file_id, None, self._snapshot_deadline
            )
            logger.info("CM360 period report step=download")
            text = self._client.download_file(report_id, file_id)
            logger.info("CM360 period report step=parse")
            _require_report_time_zone(text, options.reporting_timezone)
            csv_rows = list(csv.reader(io.StringIO(text)))
            native_range = next(
                (r[1] for r in csv_rows if len(r) == 2 and r[0] == "Date Range"), None
            )
            bounds = (report.get("reachCriteria") or report.get("criteria"))["dateRange"]
            expected_range = " - ".join(
                date.fromisoformat(bounds[key]).strftime("%d/%m/%Y")
                for key in ("startDate", "endDate")
            )
            if native_range != expected_range:
                raise Cm360DataError("CM360 CSV period differs from the requested period")
            if not any(row and row[0] == "Grand Total:" and "---" in row[1:] for row in csv_rows):
                raise Cm360DataError("CM360 period export is incomplete: missing native footer")
            return _parse_report_csv(
                text,
                profile_id=self._profile_id,
                expected_report_date=options.sync_end_date,
                profile_metadata=self._period_profile_metadata,
                file_last_modified_at=resource.get("lastModifiedTime", ""),
                expected_delivery_country=DELIVERY_COUNTRY_NAMES[options.delivery_country_codes[0]],
                field_specs=fields,
            )
        finally:
            self._delete_period_report(report_id)

    def _delete_period_report(self, report_id: str) -> None:
        """Delete with its own short budget so an expired deadline cannot orphan it."""
        client = self._client
        bound = (client.deadline(_CLEANUP_TIMEOUT_SECONDS)
                 if client._snapshot_deadline is not None else nullcontext())
        with bound:
            try:
                client.delete_report(report_id)
            except Exception:  # pylint: disable=broad-exception-caught
                logger.warning(
                    "CM360 period temporary report cleanup failed report_id=%s; "
                    "delete the report in CM360 if it remains", report_id,
                )

    def _period_campaigns(self, options: ReadOptions) -> list[dict]:
        logger.info("CM360 period metadata step=profile")
        self._period_profile_metadata = _build_profile_metadata(self._client.get_profile())
        logger.info("CM360 period metadata step=country")
        response = self._client.query_dimension_values(
            "country",
            DELIVERY_COUNTRY_NAMES[options.delivery_country_codes[0]],
            options.sync_start_date,
            options.sync_end_date,
        )
        self._period_country_id = self._resolve_delivery_country_id(
            response, options.delivery_country_codes[0]
        )
        report = {
            "name": "lakeflow-google-cm360-period-metadata",
            "type": "STANDARD",
            "format": "CSV",
            "criteria": {
                "dateRange": {
                    "startDate": options.sync_start_date.isoformat(),
                    "endDate": options.sync_end_date.isoformat(),
                },
                "dimensions": [
                    {"name": f.api_name}
                    for f in CAMPAIGN_PERIOD_FIELD_SPECS
                    if f.api_name != "impressions"
                ],
                "metricNames": ["impressions"],
                "dimensionFilters": [
                    {"dimensionName": "country", "id": self._period_country_id},
                    *[{"dimensionName": "advertiser", "id": i} for i in options.advertiser_ids],
                ],
            },
        }
        return self._period_export(report, options, CAMPAIGN_PERIOD_FIELD_SPECS)

    def _period_campaign_row(self, campaign: dict, options: ReadOptions) -> dict:
        try:
            lower, upper, coverage = _campaign_period(
                campaign["campaign_start_date"],
                campaign["campaign_end_date"],
                options.sync_end_date,
            )
        except ValueError as error:
            raise Cm360DataError(
                f"{error}; campaign_id={campaign['campaign_id']} "
                f"start={campaign['campaign_start_date']} end={campaign['campaign_end_date']} "
                f"cutoff={options.sync_end_date}"
            ) from error
        row = {k: v for k, v in campaign.items() if k not in {"report_date", "impressions"}}
        row.update(
            {
                "period_start": lower.isoformat() if lower else None,
                "period_end": upper.isoformat() if upper else None,
                "source_cutoff_date": options.sync_end_date.isoformat(),
                "metadata_anchor": options.sync_start_date.isoformat(),
                "reporting_timezone": str(options.reporting_timezone),
                "coverage_status": coverage,
                "unique_reach_impression_reach": None,
            }
        )
        return row

    def _period_campaign_rows(self, campaigns: list[dict], options: ReadOptions) -> list[dict]:
        rows = [self._period_campaign_row(campaign, options) for campaign in campaigns]
        for campaign, row in zip(campaigns, rows):
            # A frozen checkpoint row keeps the refresh decision made at discovery.
            if (
                campaign.get("coverage_status") == NOT_REFRESHED
                and row["coverage_status"] == "COMPLETE"
            ):
                row["coverage_status"] = NOT_REFRESHED
        groups: dict[tuple[str, str], list[dict]] = {}
        for row in rows:
            if row.get("coverage_status") == "COMPLETE":
                groups.setdefault((row["period_start"], row["period_end"]), []).append(row)
        for group_number, ((lower, upper), group) in enumerate(groups.items(), 1):
            _snapshot_timeout(self._snapshot_deadline)
            logger.info("CM360 reach group started group=%d total=%d", group_number, len(groups))
            expected = {row["campaign_id"]: row for row in group}
            if len(expected) != len(group):
                raise Cm360DataError("CM360 metadata returned duplicate campaigns")
            report = _build_period_reach_report(
                date.fromisoformat(lower), date.fromisoformat(upper),
                group[0]["campaign_id"], self._period_country_id,
            )
            # CM360 ORs filters of the same dimension. Campaign remains an output
            # dimension: each value is native campaign reach, never a group total.
            report["reachCriteria"]["dimensionFilters"].extend(
                {"dimensionName": "campaign", "id": row["campaign_id"]} for row in group[1:]
            )
            values = self._period_export(report, options, PERIOD_REACH_FIELD_SPECS)
            seen = set()
            for value in values:
                key = value["campaign_id"]
                if key not in expected or value["advertiser_id"] != expected[key]["advertiser_id"]:
                    raise Cm360DataError("CM360 period report returned an unexpected campaign")
                if key in seen:
                    raise Cm360DataError("CM360 period report returned a duplicate campaign")
                seen.add(key)
                for field_name in (
                    "unique_reach_impression_reach",
                    "report_file_last_modified_at",
                ):
                    expected[key][field_name] = value[field_name]
            self._period_groups_completed += 1
            logger.info("CM360 reach group completed group=%d total=%d", group_number, len(groups))
        return rows

    @staticmethod
    def _period_options(table_options, table_name):
        """Validate the options both period tables need, one named check at a time."""
        options = _parse_read_options(table_options)
        if options.sync_start_date is None:
            raise Cm360ConfigurationError(
                f"{table_name} requires sync_start_date (YYYY-MM-DD), "
                "the campaign discovery anchor")
        if options.sync_end_date is None:
            raise Cm360ConfigurationError(
                f"{table_name} requires sync_end_date (YYYY-MM-DD), "
                "the last complete reporting day")
        if not options.delivery_country_codes:
            raise Cm360ConfigurationError(
                f'{table_name} requires delivery_country_codes with one of US, DE or CH, '
                'e.g. ["US"]')
        if options.sync_start_date > options.sync_end_date:
            raise Cm360ConfigurationError(
                f"{table_name}: sync_start_date={options.sync_start_date} is after "
                f"sync_end_date={options.sync_end_date}")
        today = datetime.now(options.reporting_timezone).date()
        if options.sync_end_date >= today:
            raise Cm360ConfigurationError(
                f"{table_name}: sync_end_date={options.sync_end_date} is not a completed day in "
                f"reporting_timezone={options.reporting_timezone}; use "
                f"{today - timedelta(days=1)} or earlier")
        return options

    def _period_stream_options(self, table_options):
        return self._period_options(table_options, PERIOD_STREAM_TABLE)

    def _period_stream_discover(self, options, previous=None):
        campaigns = self._period_campaigns(options)
        rows = [self._period_campaign_row(row, options) for row in campaigns]
        if options.refresh_ended_within_days is not None and previous is not None:
            # Native reach of a long-ended campaign no longer changes: keep the
            # campaign in the cutoff's membership but request no reach report.
            # Freeze only a campaign that the previous completed cutoff already held
            # with a final value for the same whole period (COMPLETE, or carried
            # forward as NOT_REFRESHED) and that was already past the window then.
            # A campaign seen for the first time, one whose period changed, and every
            # campaign after an ingestion gap get one real report first. The first
            # cutoff of a stream refreshes everything.
            # The option is deliberately not part of the checkpoint identity: the
            # decision is frozen in the manifest and a change applies from the
            # next cutoff, so an unfinished checkpoint is never invalidated.
            window = timedelta(days=options.refresh_ended_within_days)
            oldest_end = min(options.sync_end_date,
                             date.fromisoformat(previous["cutoff"])) - window
            final = {
                tuple(row[k] for k in PERIOD_STREAM_KEYS): (row["period_start"], row["period_end"])
                for row in previous["rows"]
                if row["coverage_status"] in {"COMPLETE", NOT_REFRESHED}
            }
            for row in rows:
                if (row["coverage_status"] == "COMPLETE"
                        and date.fromisoformat(row["period_end"]) < oldest_end
                        and final.get(tuple(row[k] for k in PERIOD_STREAM_KEYS))
                        == (row["period_start"], row["period_end"])):
                    row["coverage_status"] = NOT_REFRESHED
        return rows, self._period_profile_metadata.as_row(), self._period_country_id

    def _period_stream_export(self, campaigns, options, manifest):
        self._period_profile_metadata = ProfileMetadata(**manifest["profile"])
        self._period_country_id = manifest["country_id"]
        self._period_groups_completed = 0
        shared = {**manifest["profile"],
                  "report_file_last_modified_at": manifest["file_last_modified_at"]}
        return self._period_campaign_rows([{**shared, **row} for row in campaigns], options)

    def _read_period_snapshot(self, table_options):
        """Read reach_report_period whole: no partial snapshot is ever returned."""
        options = _parse_read_options(table_options)
        if options.refresh_ended_within_days is not None:
            # Snapshot semantics would replace stored reach with an empty value.
            raise Cm360ConfigurationError(
                "refresh_ended_within_days is supported only by "
                f"{PERIOD_STREAM_TABLE}"
            )
        options = self._period_options(table_options, PERIOD_REACH_TABLE_NAME)
        self._sweep_stale_reports()
        # The framework reads once and discards offsets. Materialize the whole
        # snapshot before returning; a late failure cannot publish a prefix.
        started = time.monotonic()
        phase = "metadata"
        self._period_groups_completed = 0
        self._period_checked_shapes = set()
        with self._client.deadline(_SNAPSHOT_TIMEOUT_SECONDS):
            try:
                logger.info("CM360 snapshot started phase=metadata")
                campaigns = self._period_campaigns(options)
                _snapshot_timeout(self._snapshot_deadline)
                phase = "campaign_reach"
                logger.info(
                    "CM360 snapshot phase=campaign_reach campaigns=%d", len(campaigns))
                rows = self._period_campaign_rows(campaigns, options)
                _snapshot_timeout(self._snapshot_deadline)
                logger.info("CM360 snapshot completed elapsed_seconds=%.3f",
                            time.monotonic() - started)
            except (Cm360ApiError, Cm360ReportError) as error:
                raise type(error)(
                    f"CM360 period snapshot failed phase={phase} "
                    f"elapsed_seconds={int(time.monotonic() - started)} "
                    f"connector_age_seconds={int(time.time() - self._created_at)} "
                    f"completed_reach_groups={self._period_groups_completed}: {error}"
                ) from error
        return iter(rows), {}
