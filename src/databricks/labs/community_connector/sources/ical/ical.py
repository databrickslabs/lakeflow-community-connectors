"""iCalendar (RFC 5545) feed connector.

Three snapshot tables, each read from one calendar URL given by the ``calendar_url``
table option:

* ``events``: one row per VEVENT as published (masters and RECURRENCE-ID overrides).
* ``occurrences``: recurring events expanded over a window around the read time.
* ``calendars``: one row describing the calendar.

A feed is always a complete document, so every table is a snapshot. The framework
replaces the table with what each read returns, which is also how removed events
disappear. Conditional GET is not used: a 304 would have to be turned into a full
snapshot, and a stale copy is worse than a fresh download.
"""

import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator, Optional
from urllib.parse import urlsplit

from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.ical._calendar import (
    CalendarIntegrityError,
    Window,
    calendar_row,
    check_snapshot_safe,
    event_row,
    occurrence_rows,
    parse_calendar,
)
from databricks.labs.community_connector.sources.ical._http import (
    CalendarHttp,
    HttpSettings,
    origin_of,
)
from databricks.labs.community_connector.sources.ical._parser import ICalendarError
from databricks.labs.community_connector.sources.ical._schemas import (
    CALENDARS_SCHEMA,
    EVENTS_SCHEMA,
    OCCURRENCES_SCHEMA,
)

logger = logging.getLogger(__name__)

TABLE_EVENTS = "events"
TABLE_OCCURRENCES = "occurrences"
TABLE_CALENDARS = "calendars"
SUPPORTED_TABLES = [TABLE_EVENTS, TABLE_OCCURRENCES, TABLE_CALENDARS]

PRIMARY_KEYS = {
    TABLE_EVENTS: ["calendar_key", "uid", "recurrence_id"],
    TABLE_OCCURRENCES: ["calendar_key", "uid", "recurrence_id"],
    TABLE_CALENDARS: ["calendar_key"],
}
SCHEMAS = {
    TABLE_EVENTS: EVENTS_SCHEMA,
    TABLE_OCCURRENCES: OCCURRENCES_SCHEMA,
    TABLE_CALENDARS: CALENDARS_SCHEMA,
}

DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_USER_AGENT = "lakeflow-ical-connector/0.1"
DEFAULT_MAX_CALENDAR_BYTES = 20 * 1024 * 1024
DEFAULT_EXPAND_PAST_DAYS = 30
DEFAULT_EXPAND_FUTURE_DAYS = 365
DEFAULT_MAX_OCCURRENCES_PER_EVENT = 1000
MAX_EXPAND_DAYS = 36500
# Each retry can wait up to two minutes, so an unbounded count can hang a read for hours.
MAX_RETRIES = 10
AUTH_TYPES = frozenset({"none", "basic", "bearer"})


class _TableSettings:
    """Table options, parsed once per read."""

    def __init__(self, table_options: dict[str, str]) -> None:
        self.calendar_url = _calendar_url_option(table_options)
        self.calendar_key = calendar_key(self.calendar_url)
        self.max_calendar_bytes = _int_option(
            table_options, "max_calendar_bytes", DEFAULT_MAX_CALENDAR_BYTES, minimum=1
        )
        # Bounded so the window stays inside datetime's range (about 8,000 years a side).
        self.expand_past_days = _int_option(
            table_options, "expand_past_days", DEFAULT_EXPAND_PAST_DAYS,
            minimum=0, maximum=MAX_EXPAND_DAYS,
        )
        self.expand_future_days = _int_option(
            table_options, "expand_future_days", DEFAULT_EXPAND_FUTURE_DAYS,
            minimum=0, maximum=MAX_EXPAND_DAYS,
        )
        self.max_occurrences_per_event = _int_option(
            table_options,
            "max_occurrences_per_event",
            DEFAULT_MAX_OCCURRENCES_PER_EVENT,
            minimum=1,
        )
        # Opt-ins: by default a damaged feed or an empty one fails the read.
        self.allow_partial_calendar = _bool_option(table_options, "allow_partial_calendar")
        self.allow_empty_calendar = _bool_option(table_options, "allow_empty_calendar")


class IcalLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for iCalendar (.ics) feeds."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._auth_type = _enum_option(options, "auth_type", AUTH_TYPES, "none")
        self._username = options.get("username")
        self._password = options.get("password")
        self._token = options.get("token")
        if self._auth_type == "basic" and (not self._username or self._password is None):
            raise ValueError("auth_type 'basic' requires the 'username' and 'password' options.")
        if self._auth_type == "bearer" and not self._token:
            raise ValueError("auth_type 'bearer' requires the 'token' option.")
        extra_headers = _extra_headers_option(options.get("extra_headers"))
        self._credential_origin = _base_origin_option(
            options, self._auth_type, bool(extra_headers)
        )
        self._http_settings = HttpSettings(
            auth_type=self._auth_type,
            username=self._username,
            password=self._password,
            token=self._token,
            user_agent=options.get("user_agent") or DEFAULT_USER_AGENT,
            timeout_seconds=_positive_float_option(
                options, "timeout_seconds", DEFAULT_TIMEOUT_SECONDS
            ),
            max_retries=_int_option(
                options, "max_retries", DEFAULT_MAX_RETRIES, minimum=0, maximum=MAX_RETRIES
            ),
            extra_headers=tuple(extra_headers.items()),
            credential_origin=self._credential_origin,
        )
        self._http: Optional[CalendarHttp] = None

    def __getstate__(self) -> dict:
        # Spark pickles the reader; a live HTTP session is not worth shipping. It is
        # rebuilt lazily on the executor from the picklable settings.
        state = self.__dict__.copy()
        state["_http"] = None
        return state

    @property
    def _client(self) -> CalendarHttp:
        if self._http is None:
            self._http = CalendarHttp(self._http_settings)
        return self._http

    # ------------------------------------------------------------------
    # LakeflowConnect interface
    # ------------------------------------------------------------------

    def list_tables(self) -> list[str]:
        return list(SUPPORTED_TABLES)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        self._table_settings(table_options)
        return SCHEMAS[table_name]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        self._table_settings(table_options)
        return {"primary_keys": list(PRIMARY_KEYS[table_name]), "ingestion_type": "snapshot"}

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Download and parse the calendar, then return every row of the table.

        Snapshot tables are read in one call, and the offset is always empty. Any
        download or parse failure raises, and so does a feed whose snapshot would delete
        rows it still contains (see allow_partial_calendar and allow_empty_calendar).
        """
        self._validate_table(table_name)
        settings = self._table_settings(table_options)
        calendar = self._load_calendar(settings)

        if table_name == TABLE_CALENDARS:
            rows = [calendar_row(calendar, settings.calendar_key)]
        elif table_name == TABLE_EVENTS:
            rows = [event_row(event, settings.calendar_key) for event in calendar.events]
        else:
            now = datetime.now(timezone.utc)
            window = Window(
                start=now - timedelta(days=settings.expand_past_days),
                end=now + timedelta(days=settings.expand_future_days),
            )
            problems: list = []
            rows = occurrence_rows(
                calendar,
                settings.calendar_key,
                window,
                settings.max_occurrences_per_event,
                problems,
            )
            _log_expansion_problems(problems, settings.calendar_key)
        rows = _unique_by_key(rows, PRIMARY_KEYS[table_name], settings.calendar_key)
        # Every clean read logs its size, so a feed that shrank shows up before the
        # snapshot deletes the rows it no longer has.
        logger.info(
            "calendar_key %s table %s: %d VEVENT(s), %d row(s), content sha256 %s",
            settings.calendar_key,
            table_name,
            calendar.vevent_count,
            len(rows),
            calendar.content_sha256,
        )
        return iter(rows), {}

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _table_settings(self, table_options: dict[str, str]) -> _TableSettings:
        settings = _TableSettings(table_options)
        _check_calendar_origin(settings, self._credential_origin)
        return settings

    def _load_calendar(self, settings: _TableSettings):
        download = self._client.get_bytes(
            settings.calendar_url, settings.calendar_key, settings.max_calendar_bytes
        )
        try:
            calendar = parse_calendar(download.body, download.charset)
        except ICalendarError as exc:
            # An HTML login page or error page returns HTTP 200 and would otherwise
            # look like an empty calendar, which a snapshot would turn into a delete.
            raise ValueError(
                f"calendar_key {settings.calendar_key} did not return an iCalendar "
                f"document: {exc}"
            ) from None
        check_snapshot_safe(
            calendar,
            settings.calendar_key,
            settings.allow_partial_calendar,
            settings.allow_empty_calendar,
        )
        if _has_integrity_notes(calendar):
            logger.warning(
                "calendar_key %s: skipped %d malformed line(s), %d rejected event(s), "
                "%d damaged component(s), %d duplicate event(s); %d unresolved timezone(s); "
                "text decoded as %s%s",
                settings.calendar_key,
                calendar.skipped_lines,
                calendar.rejected_events,
                calendar.damaged_components,
                calendar.duplicate_events,
                len(calendar.unresolved_timezones),
                calendar.charset,
                " by fallback, accented characters may be wrong"
                if calendar.charset_fallback else "",
            )
        return calendar

    def _validate_table(self, table_name: str) -> None:
        if table_name not in SUPPORTED_TABLES:
            raise ValueError(
                f"Table '{table_name}' is not supported. Supported tables: {SUPPORTED_TABLES}"
            )


def _log_expansion_problems(problems: list, calendar_key_value: str) -> None:
    """Count series whose rule could not be expanded, or that hit the per-event cap."""
    failed = {uid for uid, kind in problems if kind == "failed"}
    truncated = {uid for uid, kind in problems if kind == "truncated"}
    if failed or truncated:
        logger.warning(
            "calendar_key %s: %d series could not be expanded and %d truncated at "
            "max_occurrences_per_event; see expansion_error",
            calendar_key_value,
            len(failed),
            len(truncated),
        )


def _has_integrity_notes(calendar) -> bool:
    """Whether the read dropped, repaired or could not fully interpret any content."""
    counts = (
        calendar.skipped_lines,
        calendar.rejected_events,
        calendar.damaged_components,
        calendar.duplicate_events,
    )
    return any(counts) or bool(calendar.unresolved_timezones) or calendar.charset_fallback


def _check_calendar_origin(settings: _TableSettings, credential_origin: Optional[tuple]) -> None:
    """Refuse a calendar on another origin than base_url when credentials are configured."""
    if credential_origin is None or origin_of(settings.calendar_url) == credential_origin:
        return
    host = urlsplit(settings.calendar_url).hostname
    raise ValueError(
        "Table option 'calendar_url' must have the same origin as base_url when auth_type or "
        "extra_headers is set, because credentials are sent only to base_url. "
        f"calendar_key {settings.calendar_key} is on host {host!r}, and base_url is "
        f"{_describe_origin(credential_origin)}."
    )


def calendar_key(calendar_url: str) -> str:
    """Stable key for a calendar URL. A digest keeps secret tokens out of the table."""
    return hashlib.sha256(calendar_url.encode("utf-8")).hexdigest()[:32]


def _unique_by_key(rows: list, key_fields: list, calendar_key_value: str) -> list:
    """Return the rows unchanged, or raise when two share a primary key.

    Duplicates are settled upstream (one event per UID and RECURRENCE-ID, one row per
    instance). A duplicate here means a keying bug, and dropping a row would delete it
    from the snapshot without a trace.
    """
    seen: set = set()
    for row in rows:
        key = tuple(row[name] for name in key_fields)
        if key in seen:
            raise CalendarIntegrityError(
                f"calendar_key {calendar_key_value}: two rows share the primary key {key}. "
                "This is a keying bug in the connector; the read is refused rather than "
                "dropping a row."
            )
        seen.add(key)
    return rows


# ----------------------------------------------------------------------
# Option parsing
# ----------------------------------------------------------------------


def _calendar_url_option(table_options: Optional[dict[str, str]]) -> str:
    raw = (table_options or {}).get("calendar_url", "")
    value = raw.strip() if isinstance(raw, str) else ""
    if not value:
        raise ValueError(
            "Table option 'calendar_url' is required: set it to the calendar's http(s) "
            "or webcal:// URL."
        )
    if value[:9].lower() == "webcal://":
        value = "https://" + value[9:]
    parts = urlsplit(value)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        # The value is not echoed: calendar URLs are often secrets.
        raise ValueError(
            "Table option 'calendar_url' must be an absolute http(s) or webcal:// URL "
            "(value not shown because it may be a secret)."
        )
    return value


def _base_origin_option(options: dict, auth_type: str, has_extra_headers: bool) -> Optional[tuple]:
    """Origin that receives the credentials and extra_headers, or None when there are none.

    Without credentials any calendar URL is allowed, so base_url is optional.
    """
    secrets = auth_type != "none" or has_extra_headers
    raw = (options.get("base_url") or "").strip()
    if not raw:
        if secrets:
            raise ValueError(
                "Option 'base_url' is required when auth_type or extra_headers is set: it names "
                "the host that receives the credentials and extra_headers."
            )
        return None
    parts = urlsplit(raw)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(
            "Option 'base_url' must be an absolute URL, for example https://calendar.example.com."
        )
    if secrets and parts.scheme != "https":
        raise ValueError("Option 'base_url' must be https when auth_type or extra_headers is set.")
    return origin_of(raw) if secrets else None


def _describe_origin(origin: tuple) -> str:
    scheme, host, port = origin
    return f"{scheme}://{host}" + (f":{port}" if port else "")


def _enum_option(options: dict[str, str], name: str, allowed: frozenset, default: str) -> str:
    value = (options.get(name) or default).strip().lower()
    if value not in allowed:
        raise ValueError(f"Option '{name}' must be one of {sorted(allowed)}, got {value!r}.")
    return value


def _bool_option(options: dict[str, Any], name: str) -> bool:
    raw = options.get(name)
    if raw is None or str(raw).strip() == "":
        return False
    value = str(raw).strip().lower()
    if value not in ("true", "false"):
        raise ValueError(f"Option '{name}' must be 'true' or 'false', got {raw!r}.")
    return value == "true"


def _int_option(
    options: dict[str, Any],
    name: str,
    default: int,
    minimum: int,
    maximum: Optional[int] = None,
) -> int:
    raw = options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(str(raw).strip())
    except ValueError:
        raise ValueError(f"Option '{name}' must be an integer, got {raw!r}.") from None
    if value < minimum:
        raise ValueError(f"Option '{name}' must be at least {minimum}, got {value}.")
    if maximum is not None and value > maximum:
        raise ValueError(f"Option '{name}' must be at most {maximum}, got {value}.")
    return value


def _positive_float_option(options: dict[str, str], name: str, default: float) -> float:
    raw = options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = float(str(raw).strip())
    except ValueError:
        raise ValueError(f"Option '{name}' must be a number, got {raw!r}.") from None
    if value <= 0:
        raise ValueError(f"Option '{name}' must be greater than 0, got {value}.")
    return value


def _extra_headers_option(raw: Optional[str]) -> dict[str, str]:
    if raw is None or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        # The value may hold a credential, so it is not echoed in the message.
        raise ValueError("Option 'extra_headers' must be a JSON object of string values.") from None
    if not isinstance(parsed, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in parsed.items()
    ):
        raise ValueError("Option 'extra_headers' must be a JSON object of string values.")
    return parsed
