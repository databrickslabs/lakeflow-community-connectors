"""VCALENDAR to rows: events, calendar metadata and expanded occurrences.

Masters and RECURRENCE-ID overrides are separate rows in ``events``, as published.
``occurrences`` expands recurring masters over a window and applies the overrides,
EXDATE and RDATE to that expansion.

Keys are normalised against the series they belong to. A DATE on a timed series names
the instance that starts at the series' time on that date, and a floating value is read
in the series' zone (DTSTART's TZID, else the calendar zone). Every row is then a
function of the feed content, not of when it was read.
"""

import hashlib
import json
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, tzinfo
from math import ceil
from typing import Optional

from databricks.labs.community_connector.sources.ical._parser import (
    KEYING_PROPERTIES,
    UTC,
    Component,
    ICalendarError,
    Temporal,
    canonical_id,
    cal_address,
    count_damaged,
    decode_body,
    parse_content_line,
    parse_document,
    parse_duration,
    parse_geo,
    parse_non_negative_int,
    parse_temporal,
    parse_utc_timestamp,
    resolve_zone,
    split_text_list,
    to_utc,
    unescape_text,
    unfold,
)
from databricks.labs.community_connector.sources.ical._recurrence import (
    RecurrenceError,
    iter_starts,
    parse_rrule,
)

logger = logging.getLogger(__name__)

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# Instances this far past the window end are not needed; the margin absorbs
# wall-clock vs UTC ordering around DST transitions.
WINDOW_MARGIN = timedelta(days=2)


@dataclass
class VEvent:
    uid: str
    dtstart: Temporal
    dtend: Optional[Temporal] = None
    duration: Optional[timedelta] = None
    recurrence_id: Optional[Temporal] = None
    rrule: Optional[str] = None
    rdates: list = field(default_factory=list)
    exdates: list = field(default_factory=list)
    summary: Optional[str] = None
    description: Optional[str] = None
    location: Optional[str] = None
    url: Optional[str] = None
    status: Optional[str] = None
    transp: Optional[str] = None
    klass: Optional[str] = None
    categories: list = field(default_factory=list)
    organizer: Optional[dict] = None
    attendees: list = field(default_factory=list)
    sequence: Optional[int] = None
    created: Optional[datetime] = None
    last_modified: Optional[datetime] = None
    dtstamp: Optional[datetime] = None
    geo: Optional[tuple] = None
    alarms: list = field(default_factory=list)
    extra: dict = field(default_factory=dict)
    # Set by _normalise: the canonical RECURRENCE-ID key, the keys of EXDATE and RDATE,
    # and the zone that floating values of this event's series are read in.
    key_rid: str = ""
    exdate_keys: list = field(default_factory=list)
    rdate_keys: list = field(default_factory=list)
    series_zone: Optional[tzinfo] = None


@dataclass
class Calendar:
    name: Optional[str]
    description: Optional[str]
    timezone: Optional[str]
    prodid: Optional[str]
    version: Optional[str]
    method: Optional[str]
    refresh_interval: Optional[str]
    events: list
    skipped_lines: int
    rejected_events: int
    damaged_components: int
    vevent_count: int
    duplicate_events: int
    unresolved_timezones: list
    content_sha256: str
    charset: str
    charset_fallback: bool


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime


class CalendarIntegrityError(ValueError):
    """Reading this feed as a snapshot would delete rows the feed still contains."""


# ----------------------------------------------------------------------
# Parsing
# ----------------------------------------------------------------------


def parse_calendar(body: bytes, declared_charset: Optional[str] = None) -> Calendar:
    text, charset, fallback = decode_body(body, declared_charset)
    text = text.removeprefix("﻿")
    _require_calendar_start(text)
    root, skipped_lines = parse_document(text)
    calendars = root.components("VCALENDAR")
    if not calendars:
        raise ICalendarError("document has no VCALENDAR component")
    # A body cut off mid-download still parses, and a snapshot would then delete
    # every event after the cut. A complete feed always closes its VCALENDAR.
    if not all(calendar.closed for calendar in calendars):
        raise ICalendarError("document is truncated: VCALENDAR has no END:VCALENDAR")
    head = calendars[0]

    zone_name = _text(head, "X-WR-TIMEZONE")
    default_zone = (resolve_zone(zone_name) if zone_name else None) or UTC

    vevents = [event for calendar in calendars for event in calendar.components("VEVENT")]
    built, rejected, damaged_vevents = [], 0, 0
    for component in vevents:
        if not component.closed:
            # Damaged: counted by count_damaged, and its content is not trusted.
            continue
        if KEYING_PROPERTIES.intersection(component.skipped):
            # A malformed RECURRENCE-ID (or DTSTART, RRULE, ...) would turn an override
            # into a second master, or move an instance; keeping the rest would be wrong.
            damaged_vevents += 1
            continue
        event = _build_event_or_none(component, default_zone)
        if event is None:
            rejected += 1
        else:
            built.append(event)
    events, duplicates, unkeyable = _normalise(built, default_zone)
    rejected += unkeyable

    return Calendar(
        name=_text(head, "X-WR-CALNAME") or _text(head, "NAME"),
        description=_text(head, "X-WR-CALDESC") or _text(head, "DESCRIPTION"),
        timezone=zone_name,
        prodid=_text(head, "PRODID"),
        version=_text(head, "VERSION"),
        method=_text(head, "METHOD"),
        refresh_interval=_raw(head, "REFRESH-INTERVAL"),
        events=events,
        skipped_lines=skipped_lines,
        rejected_events=rejected,
        damaged_components=count_damaged(root) + damaged_vevents,
        vevent_count=len(vevents),
        duplicate_events=duplicates,
        unresolved_timezones=_unresolved_zones(zone_name, built),
        content_sha256=hashlib.sha256(body).hexdigest(),
        charset=charset,
        charset_fallback=fallback,
    )


def _build_event_or_none(component: Component, zone: tzinfo) -> Optional[VEvent]:
    """Build an event, or reject it when one of its times cannot be placed in UTC.

    Times near year 1 or 9999 overflow when converted. That must reject one event, not
    fail the read, because ``allow_partial_calendar`` is meant to cover exactly this.
    """
    try:
        event = _build_event(component, zone)
        if event is not None:
            for value in _event_times(event):
                to_utc(value, zone)
            # The row adds the span to the start, which can overflow on its own.
            _timing(event.dtstart, _span(event, zone), zone)
    except OverflowError:
        return None
    return event


def _event_times(event: VEvent) -> list:
    # Instance keys (RECURRENCE-ID, EXDATE, RDATE) are checked in the series zone by
    # _normalise, which is the zone they are actually converted in.
    times = [event.dtstart, event.dtend]
    return [value for value in times if value is not None and not value.is_date]


def _require_calendar_start(text: str) -> None:
    lines = unfold(text)
    first = parse_content_line(lines[0]) if lines else None
    if first is None or first.name != "BEGIN" or first.value.strip().upper() != "VCALENDAR":
        raise ICalendarError("document does not start with BEGIN:VCALENDAR")


def check_snapshot_safe(
    calendar: Calendar, calendar_key: str, allow_partial: bool, allow_empty: bool
) -> None:
    """Refuse a read whose snapshot would delete rows the feed still has.

    Partial and empty results are only ingested when the table option says so.
    """
    damaged, rejected = calendar.damaged_components, calendar.rejected_events
    if (damaged or rejected) and not allow_partial:
        raise CalendarIntegrityError(
            f"calendar_key {calendar_key}: the feed has {damaged} damaged component(s) and "
            f"{rejected} event(s) that could not be read. A snapshot would delete their rows. "
            "Fix the feed, or set the table option allow_partial_calendar to 'true' to "
            "ingest the rest of it."
        )
    if not calendar.events and not allow_empty:
        if calendar.vevent_count == 0:
            detail = "it contains no VEVENT components"
        else:
            detail = f"none of its {calendar.vevent_count} VEVENT component(s) could be read"
        raise CalendarIntegrityError(
            f"calendar_key {calendar_key} has no events to ingest: {detail}. A snapshot would "
            "delete every row. Set the table option allow_empty_calendar to 'true' if the feed "
            "can really be empty."
        )


def _text(component: Component, name: str) -> Optional[str]:
    line = component.first(name)
    if line is None:
        return None
    value = unescape_text(line.value).strip()
    return value or None


def _raw(component: Component, name: str) -> Optional[str]:
    line = component.first(name)
    if line is None or not line.value.strip():
        return None
    return line.value.strip()


def _temporal_list(lines: list) -> list:
    """Values of RDATE / EXDATE lines. A PERIOD keeps only its start."""
    values = []
    for line in lines:
        for piece in line.value.split(","):
            parsed = parse_temporal(piece.strip().split("/")[0], line.params)
            if parsed is not None:
                values.append(parsed)
    return values


def _bool_param(params: dict, name: str) -> Optional[bool]:
    raw = params.get(name)
    if raw is None:
        return None
    return raw.strip().upper() == "TRUE"


def _people(lines: list) -> list:
    people = []
    for line in lines:
        email = cal_address(line.value)
        people.append(
            {
                "cn": line.params.get("CN") or None,
                "email": email,
                "role": line.params.get("ROLE") or None,
                "partstat": line.params.get("PARTSTAT") or None,
                "rsvp": _bool_param(line.params, "RSVP"),
            }
        )
    return people


def _build_event(component: Component, zone: tzinfo) -> Optional[VEvent]:
    uid = _text(component, "UID")
    dtstart_line = component.first("DTSTART")
    if not uid or dtstart_line is None:
        return None
    dtstart = parse_temporal(dtstart_line.value, dtstart_line.params)
    if dtstart is None:
        return None

    recurrence_id = None
    rid_line = component.first("RECURRENCE-ID")
    if rid_line is not None:
        recurrence_id = parse_temporal(rid_line.value, rid_line.params)
        if recurrence_id is None:
            return None

    dtend_line = component.first("DTEND")
    dtend = parse_temporal(dtend_line.value, dtend_line.params) if dtend_line else None
    duration_line = component.first("DURATION")
    duration = parse_duration(duration_line.value) if duration_line else None
    if duration_line is not None and duration is None:
        # Without its end the event would look complete with the wrong length.
        return None
    rrule_line = component.first("RRULE")

    geo_line = component.first("GEO")
    sequence_line = component.first("SEQUENCE")
    organizer_line = component.first("ORGANIZER")
    organizer = None
    if organizer_line is not None and cal_address(organizer_line.value):
        organizer = {
            "cn": organizer_line.params.get("CN") or None,
            "email": cal_address(organizer_line.value),
        }

    categories = []
    for line in component.all("CATEGORIES"):
        categories.extend(split_text_list(line.value))

    return VEvent(
        uid=uid,
        dtstart=dtstart,
        dtend=dtend,
        duration=duration,
        recurrence_id=recurrence_id,
        rrule=rrule_line.value.strip() if rrule_line else None,
        rdates=_temporal_list(component.all("RDATE")),
        exdates=_temporal_list(component.all("EXDATE")),
        summary=_text(component, "SUMMARY"),
        description=_text(component, "DESCRIPTION"),
        location=_text(component, "LOCATION"),
        url=_raw(component, "URL"),
        status=(_text(component, "STATUS") or "").upper() or None,
        transp=(_text(component, "TRANSP") or "").upper() or None,
        klass=(_text(component, "CLASS") or "").upper() or None,
        categories=categories,
        organizer=organizer,
        attendees=_people(component.all("ATTENDEE")),
        sequence=parse_non_negative_int(sequence_line.value) if sequence_line else None,
        created=_utc_line(component, "CREATED", zone),
        last_modified=_utc_line(component, "LAST-MODIFIED", zone),
        dtstamp=_utc_line(component, "DTSTAMP", zone),
        geo=parse_geo(geo_line.value) if geo_line else None,
        alarms=[_alarm(alarm) for alarm in component.components("VALARM")],
        extra=_extra_properties(component),
    )


def _utc_line(component: Component, name: str, zone: tzinfo) -> Optional[datetime]:
    line = component.first(name)
    return parse_utc_timestamp(line.value, line.params, zone) if line else None


def _alarm(component: Component) -> dict:
    return {
        "action": _raw(component, "ACTION"),
        "trigger": _raw(component, "TRIGGER"),
        "description": _text(component, "DESCRIPTION"),
    }


def _extra_properties(component: Component) -> dict:
    """Unknown X- properties, first occurrence wins. Kept as JSON for the raw column."""
    extra: dict = {}
    for line in component.lines:
        if line.name.startswith("X-") and line.name not in extra:
            extra[line.name] = unescape_text(line.value)
    return extra


def _unresolved_zones(zone_name: Optional[str], events: list) -> list:
    """TZIDs and the calendar zone that do not resolve; those times fall back to a zone."""
    names = {zone_name} if zone_name else set()
    for event in events:
        values = [event.dtstart, event.dtend, event.recurrence_id, *event.rdates, *event.exdates]
        names.update(value.tzid for value in values if value is not None and value.tzid)
    return sorted(name for name in names if resolve_zone(name) is None)


# ----------------------------------------------------------------------
# Series normalisation: canonical keys and one row per (UID, instance)
# ----------------------------------------------------------------------


def _zone_of(start: Temporal, default_zone: tzinfo) -> tzinfo:
    """The zone of a series: UTC for a UTC DTSTART, else its TZID, else the calendar zone."""
    if start.is_utc:
        return UTC
    return (resolve_zone(start.tzid) if start.tzid else None) or default_zone


def _as_instance(value: Temporal, series_start: Temporal) -> Temporal:
    """Express a DATE or DATE-TIME as the same kind of value as the series' DTSTART.

    A DATE on a timed series is the instance at the series' start time on that date.
    A timed value on an all-day series is its date as written.
    """
    if value.is_date == series_start.is_date:
        return value
    if series_start.is_date:
        return Temporal(True, datetime.combine(value.wall.date(), datetime.min.time()), None, False)
    return Temporal(
        False,
        datetime.combine(value.wall.date(), series_start.wall.time()),
        series_start.tzid,
        series_start.is_utc,
    )


def _instance_key(value: Temporal, series_start: Optional[Temporal], zone: tzinfo) -> str:
    if series_start is None:
        return canonical_id(value, zone)
    return canonical_id(_as_instance(value, series_start), zone)


def _set_keys(event: VEvent, series_start: Optional[Temporal], default_zone: tzinfo) -> None:
    """Fill the canonical keys of an event relative to its series."""
    zone = _zone_of(series_start or event.dtstart, default_zone)
    event.series_zone = zone
    event.key_rid = (
        _instance_key(event.recurrence_id, series_start, zone) if event.recurrence_id else ""
    )
    anchor = series_start or event.dtstart
    event.exdate_keys = [_instance_key(value, anchor, zone) for value in event.exdates]
    event.rdate_keys = [_instance_key(value, anchor, zone) for value in event.rdates]


def _normalise(candidates: list, default_zone: tzinfo) -> tuple:
    """Keys every event, then keeps one event per (UID, RECURRENCE-ID).

    Masters are settled first, so each override is keyed against its master's DTSTART
    and zone. Ties on SEQUENCE and LAST-MODIFIED (or DTSTAMP) keep the later copy in
    the feed. An event whose keys overflow is dropped and counted; a master that
    overflows takes its overrides with it, since they cannot be keyed against it.
    """
    masters, master_duplicates = _dedupe(
        [event for event in candidates if event.recurrence_id is None]
    )
    unkeyable = 0
    keyed_masters, unkeyable_uids = [], set()
    for master in masters:
        if _key(master, master.dtstart, default_zone):
            keyed_masters.append(master)
        else:
            unkeyable += 1
            unkeyable_uids.add(master.uid)
    master_by_uid = {master.uid: master for master in keyed_masters}
    keyed_overrides = []
    for override in (event for event in candidates if event.recurrence_id is not None):
        if override.uid in unkeyable_uids:
            unkeyable += 1
            continue
        master = master_by_uid.get(override.uid)
        if _key(override, master.dtstart if master else None, default_zone):
            keyed_overrides.append(override)
        else:
            unkeyable += 1
    kept_overrides, override_duplicates = _dedupe(keyed_overrides)
    return (
        keyed_masters + kept_overrides,
        master_duplicates + override_duplicates,
        unkeyable,
    )


def _key(event: VEvent, series_start: Optional[Temporal], default_zone: tzinfo) -> bool:
    """Set the event's keys and check its row times in the series zone.

    Both are converted in that zone, so an overflow in either must reject the event here;
    once rows are built, the read has no way to drop one event and keep the others.
    """
    try:
        _set_keys(event, series_start, default_zone)
        zone = event.series_zone
        _timing(event.dtstart, _span(event, zone), zone)
    except OverflowError:
        return False
    return True


def _dedupe(events: list) -> tuple:
    chosen: dict = {}
    duplicates = 0
    for event in events:
        key = (event.uid, event.key_rid)
        if key not in chosen:
            chosen[key] = event
            continue
        duplicates += 1
        if _revision(event) >= _revision(chosen[key]):
            chosen[key] = event
    return list(chosen.values()), duplicates


def _revision(event: VEvent) -> tuple:
    sequence = event.sequence if event.sequence is not None else -1
    return sequence, event.last_modified or event.dtstamp or EPOCH


# ----------------------------------------------------------------------
# Timing
# ----------------------------------------------------------------------


def _span(event: VEvent, zone: tzinfo) -> timedelta:
    """Length of the event: DTEND - DTSTART, else DURATION, else zero (or one day)."""
    start = event.dtstart
    if start.is_date:
        if event.dtend is not None and event.dtend.is_date:
            return max(event.dtend.wall - start.wall, timedelta(0))
        if event.duration is not None:
            return timedelta(days=max(ceil(event.duration.total_seconds() / 86400), 0))
        return timedelta(days=1)
    if event.dtend is not None and not event.dtend.is_date:
        return max(to_utc(event.dtend, zone) - to_utc(start, zone), timedelta(0))
    return max(event.duration or timedelta(0), timedelta(0))


def _timing(start: Temporal, span: timedelta, zone: tzinfo) -> dict:
    if start.is_date:
        start_date = start.wall.date()
        return {
            "is_all_day": True,
            "start_at": None,
            "end_at": None,
            "start_date": start_date.isoformat(),
            "end_date": (start_date + timedelta(days=span.days)).isoformat(),
            "duration_seconds": span.days * 86400,
        }
    start_at = to_utc(start, zone)
    return {
        "is_all_day": False,
        "start_at": start_at.isoformat(),
        "end_at": (start_at + span).isoformat(),
        "start_date": None,
        "end_date": None,
        "duration_seconds": int(span.total_seconds()),
    }


def _iso(value: Optional[datetime]) -> Optional[str]:
    return value.isoformat() if value is not None else None


# ----------------------------------------------------------------------
# Rows
# ----------------------------------------------------------------------


def calendar_row(calendar: Calendar, calendar_key: str) -> dict:
    """One row per calendar. Its counters let an operator alert on skipped content."""
    return {
        "calendar_key": calendar_key,
        "name": calendar.name,
        "description": calendar.description,
        "timezone": calendar.timezone,
        "prodid": calendar.prodid,
        "version": calendar.version,
        "method": calendar.method,
        "refresh_interval": calendar.refresh_interval,
        "event_count": len(calendar.events),
        "content_sha256": calendar.content_sha256,
        "charset": calendar.charset,
        "charset_fallback": calendar.charset_fallback,
        "rejected_events": calendar.rejected_events,
        "damaged_components": calendar.damaged_components,
        "skipped_lines": calendar.skipped_lines,
        "duplicate_events": calendar.duplicate_events,
        "unresolved_timezones": calendar.unresolved_timezones,
    }


def event_row(event: VEvent, calendar_key: str) -> dict:
    zone = event.series_zone
    span = _span(event, zone)
    return {
        "calendar_key": calendar_key,
        "uid": event.uid,
        "recurrence_id": event.key_rid,
        "summary": event.summary,
        "description": event.description,
        "location": event.location,
        "status": event.status,
        "transp": event.transp,
        "class": event.klass,
        "categories": event.categories,
        "organizer": event.organizer,
        "attendees": event.attendees,
        "url": event.url,
        **_timing(event.dtstart, span, zone),
        "tzid": event.dtstart.tzid,
        "rrule": event.rrule,
        "rdates": event.rdate_keys,
        "exdates": event.exdate_keys,
        "sequence": event.sequence,
        "created_at": _iso(event.created),
        "last_modified_at": _iso(event.last_modified),
        "dtstamp": _iso(event.dtstamp),
        "geo": {"lat": event.geo[0], "lon": event.geo[1]} if event.geo else None,
        "alarms": event.alarms,
        "raw_properties": json.dumps(event.extra, sort_keys=True) if event.extra else None,
    }


def _overlaps(start: Temporal, span: timedelta, window: Window, zone: tzinfo) -> bool:
    start_utc = to_utc(start, zone)
    return start_utc < window.end and start_utc + span >= window.start


def _occurrence(
    event: VEvent,
    start: Temporal,
    span: timedelta,
    recurrence_id: str,
    is_override: bool,
    expansion_error: Optional[str],
    calendar_key: str,
    zone: tzinfo,
) -> dict:
    return {
        "calendar_key": calendar_key,
        "uid": event.uid,
        "recurrence_id": recurrence_id,
        "is_override": is_override,
        "is_cancelled": event.status == "CANCELLED",
        **_timing(start, span, zone),
        "summary": event.summary,
        "description": event.description,
        "location": event.location,
        "url": event.url,
        "status": event.status,
        "expansion_error": expansion_error,
    }


def occurrence_rows(
    calendar: Calendar,
    calendar_key: str,
    window: Window,
    max_per_event: int,
    problems: list,
) -> list:
    """Overrides and expanded instances of recurring events that overlap the window.

    Each series that could not be expanded, or was truncated, appends (UID, kind) to
    ``problems`` whether or not any of its rows fall inside the window.
    """
    overrides: dict = defaultdict(list)
    masters = []
    for event in calendar.events:
        if event.recurrence_id is not None:
            overrides[event.uid].append(event)
        elif event.rrule or event.rdates:
            masters.append(event)

    rows: list = []
    override_rows: dict = defaultdict(list)
    for event in calendar.events:
        if event.recurrence_id is None:
            continue
        zone = event.series_zone
        span = _span(event, zone)
        if _overlaps(event.dtstart, span, window, zone):
            row = _occurrence(
                event, event.dtstart, span, event.key_rid, True, None, calendar_key, zone,
            )
            rows.append(row)
            override_rows[event.uid].append(row)

    for master in masters:
        rows.extend(
            _series_rows(
                master,
                overrides.get(master.uid, []),
                override_rows.get(master.uid, []),
                window,
                max_per_event,
                calendar_key,
                problems,
            )
        )
    return rows


def _series_rows(
    master: VEvent,
    overrides: list,
    override_rows: list,
    window: Window,
    max_per_event: int,
    calendar_key: str,
    problems: list,
) -> list:
    zone = master.series_zone
    span = _span(master, zone)
    overridden = {override.key_rid for override in overrides}
    excluded = set(master.exdate_keys) | overridden
    try:
        rows, truncated = _expand(master, span, excluded, window, max_per_event, calendar_key)
    except (RecurrenceError, OverflowError) as exc:
        # Report the rule on the master instance alone rather than drop the series. An
        # override of that instance replaces it, so the master's row is left out.
        message = (
            str(exc)
            if isinstance(exc, RecurrenceError)
            else "series dates are outside the range this connector can represent"
        )
        problems.append((master.uid, "failed"))
        for row in override_rows:
            row["expansion_error"] = message
        # One marker row per failed series, even when its DTSTART is outside the window,
        # so the series is never absent from the snapshot without a trace.
        instance = _instance_key(master.dtstart, None, zone)
        if instance in overridden:
            return []
        return [
            _occurrence(master, master.dtstart, span, instance, False, message, calendar_key,
                        zone)
        ]
    if truncated:
        message = f"truncated at max_occurrences_per_event={max_per_event}"
        problems.append((master.uid, "truncated"))
        for row in rows:
            row["expansion_error"] = message
    logger.debug("expanded %d occurrence(s) for a series in %s", len(rows), calendar_key)
    return rows


def _expand(
    master: VEvent,
    span: timedelta,
    excluded: set,
    window: Window,
    max_per_event: int,
    calendar_key: str,
) -> tuple:
    zone = master.series_zone
    rule = parse_rrule(master.rrule) if master.rrule else None
    until = None
    if rule is not None and rule.until is not None:
        # A floating UNTIL is read in the series' zone, like its DTSTART.
        until = parse_temporal(rule.until, {})
        if until is None:
            raise RecurrenceError("RRULE UNTIL is malformed")
    if rule is None:
        starts = iter([master.dtstart.wall])
    else:
        # Wall-clock bound: an instance can start up to one span plus the margin before
        # the window and still overlap it, and the zone offset is covered by the margin.
        not_before = window.start.replace(tzinfo=None) - span - WINDOW_MARGIN
        starts = iter_starts(
            rule, master.dtstart.wall, master.dtstart.is_date, not_before=not_before
        )

    rows, seen, truncated = [], set(), False
    end_limit = window.end + WINDOW_MARGIN
    for wall in starts:
        # No TZID on a candidate: its wall time is already in the series zone, which is
        # passed separately. Leaving it off skips a zone lookup for every instance.
        candidate = Temporal(master.dtstart.is_date, wall, None, master.dtstart.is_utc)
        if _after_until(candidate, until, zone) or to_utc(candidate, zone) >= end_limit:
            break
        candidate_id = canonical_id(candidate, zone)
        seen.add(candidate_id)
        truncated = _take(
            master, candidate, span, candidate_id, excluded, window, max_per_event, rows,
            zone, calendar_key,
        )
        if truncated:
            break
    if not truncated:
        for value, key in zip(master.rdates, master.rdate_keys):
            if key in seen:
                continue
            seen.add(key)
            instance = _as_instance(value, master.dtstart)
            truncated = _take(
                master, instance, span, key, excluded, window, max_per_event, rows,
                zone, calendar_key,
            )
            if truncated:
                break
    return rows, truncated


def _take(
    master: VEvent,
    start: Temporal,
    span: timedelta,
    candidate_id: str,
    excluded: set,
    window: Window,
    max_per_event: int,
    rows: list,
    zone: tzinfo,
    calendar_key: str,
) -> bool:
    """Append the instance if it is in the window. Returns True when the cap is hit."""
    if candidate_id in excluded or not _overlaps(start, span, window, zone):
        return False
    if len(rows) >= max_per_event:
        return True
    rows.append(_occurrence(master, start, span, candidate_id, False, None, calendar_key, zone))
    return False


def _after_until(candidate: Temporal, until: Optional[Temporal], zone: tzinfo) -> bool:
    if until is None:
        return False
    if candidate.is_date or until.is_date:
        return candidate.wall.date() > until.wall.date()
    return to_utc(candidate, zone) > to_utc(until, zone)
