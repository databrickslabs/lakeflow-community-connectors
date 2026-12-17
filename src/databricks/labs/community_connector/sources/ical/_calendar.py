"""VCALENDAR to rows: events, calendar metadata and expanded occurrences.

Masters and RECURRENCE-ID overrides are separate rows in ``events``, as published.
``occurrences`` expands recurring masters over a window and applies the overrides,
EXDATE and RDATE to that expansion.
"""

import json
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, tzinfo
from math import ceil
from typing import Optional

from databricks.labs.community_connector.sources.ical._parser import (
    UTC,
    Component,
    ICalendarError,
    Temporal,
    canonical_id,
    cal_address,
    parse_document,
    parse_duration,
    parse_geo,
    parse_positive_int,
    parse_temporal,
    parse_utc_timestamp,
    resolve_zone,
    split_text_list,
    to_utc,
    unescape_text,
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


@dataclass
class Calendar:
    name: Optional[str]
    description: Optional[str]
    timezone: Optional[str]
    prodid: Optional[str]
    version: Optional[str]
    method: Optional[str]
    refresh_interval: Optional[str]
    default_zone: tzinfo
    events: list
    skipped_lines: int
    skipped_components: int
    duplicate_events: int


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime


# ----------------------------------------------------------------------
# Parsing
# ----------------------------------------------------------------------


def parse_calendar(text: str) -> Calendar:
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

    events, dropped = [], 0
    for calendar in calendars:
        for component in calendar.components("VEVENT"):
            event = _build_event(component, default_zone)
            if event is None:
                dropped += 1
            else:
                events.append(event)
    events, duplicates = _dedupe(events, default_zone)

    return Calendar(
        name=_text(head, "X-WR-CALNAME") or _text(head, "NAME"),
        description=_text(head, "X-WR-CALDESC") or _text(head, "DESCRIPTION"),
        timezone=zone_name,
        prodid=_text(head, "PRODID"),
        version=_text(head, "VERSION"),
        method=_text(head, "METHOD"),
        refresh_interval=_raw(head, "REFRESH-INTERVAL"),
        default_zone=default_zone,
        events=events,
        skipped_lines=skipped_lines,
        skipped_components=dropped,
        duplicate_events=duplicates,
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
        sequence=parse_positive_int(sequence_line.value) if sequence_line else None,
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


def _event_key(event: VEvent, zone: tzinfo) -> tuple:
    rid = canonical_id(event.recurrence_id, zone) if event.recurrence_id else ""
    return event.uid, rid


def _dedupe(events: list, zone: tzinfo) -> tuple:
    """Keep one event per (UID, RECURRENCE-ID): the highest SEQUENCE, then latest update."""
    chosen: dict = {}
    duplicates = 0
    for event in events:
        key = _event_key(event, zone)
        if key not in chosen:
            chosen[key] = event
            continue
        duplicates += 1
        if _revision(event) > _revision(chosen[key]):
            chosen[key] = event
    return list(chosen.values()), duplicates


def _revision(event: VEvent) -> tuple:
    sequence = event.sequence if event.sequence is not None else -1
    return sequence, event.last_modified or EPOCH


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


def calendar_row(calendar: Calendar, calendar_key: str, fetched_at: datetime) -> dict:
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
        "fetched_at": fetched_at.isoformat(),
    }


def event_row(event: VEvent, calendar_key: str, zone: tzinfo, fetched_at: datetime) -> dict:
    span = _span(event, zone)
    return {
        "calendar_key": calendar_key,
        "uid": event.uid,
        "recurrence_id": canonical_id(event.recurrence_id, zone) if event.recurrence_id else "",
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
        "rdates": [canonical_id(value, zone) for value in event.rdates],
        "exdates": [canonical_id(value, zone) for value in event.exdates],
        "sequence": event.sequence,
        "created_at": _iso(event.created),
        "last_modified_at": _iso(event.last_modified),
        "dtstamp": _iso(event.dtstamp),
        "geo": {"lat": event.geo[0], "lon": event.geo[1]} if event.geo else None,
        "alarms": event.alarms,
        "raw_properties": json.dumps(event.extra, sort_keys=True) if event.extra else None,
        "fetched_at": fetched_at.isoformat(),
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
    context: tuple,
) -> dict:
    calendar_key, zone, fetched_at = context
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
        "fetched_at": fetched_at.isoformat(),
    }


def occurrence_rows(
    calendar: Calendar,
    calendar_key: str,
    window: Window,
    max_per_event: int,
    fetched_at: datetime,
) -> list:
    """Overrides and expanded instances of recurring events that overlap the window."""
    zone = calendar.default_zone
    context = (calendar_key, zone, fetched_at)
    overrides: dict = defaultdict(list)
    masters = []
    rows = []
    for event in calendar.events:
        if event.recurrence_id is not None:
            overrides[event.uid].append(event)
        elif event.rrule or event.rdates:
            masters.append(event)

    for event in calendar.events:
        if event.recurrence_id is None:
            continue
        span = _span(event, zone)
        if _overlaps(event.dtstart, span, window, zone):
            rows.append(
                _occurrence(
                    event, event.dtstart, span,
                    canonical_id(event.recurrence_id, zone), True, None, context,
                )
            )

    for master in masters:
        rows.extend(
            _series_rows(master, overrides.get(master.uid, []), window, max_per_event, context)
        )
    return rows


def _series_rows(
    master: VEvent,
    overrides: list,
    window: Window,
    max_per_event: int,
    context: tuple,
) -> list:
    calendar_key, zone, _ = context
    span = _span(master, zone)
    overridden = {canonical_id(o.recurrence_id, zone) for o in overrides}
    excluded = {canonical_id(value, zone) for value in master.exdates} | overridden
    try:
        rows, truncated = _expand(master, span, excluded, window, max_per_event, context)
    except RecurrenceError as exc:
        # Report the rule on the master instance alone rather than drop the series.
        if not _overlaps(master.dtstart, span, window, zone):
            return []
        return [
            _occurrence(
                master, master.dtstart, span, canonical_id(master.dtstart, zone),
                False, str(exc), context,
            )
        ]
    if truncated:
        message = f"truncated at max_occurrences_per_event={max_per_event}"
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
    context: tuple,
) -> tuple:
    zone = context[1]
    rule = parse_rrule(master.rrule) if master.rrule else None
    until = None
    if rule is not None and rule.until:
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
        candidate = Temporal(
            master.dtstart.is_date, wall, master.dtstart.tzid, master.dtstart.is_utc
        )
        if _after_until(candidate, until, zone) or to_utc(candidate, zone) >= end_limit:
            break
        candidate_id = canonical_id(candidate, zone)
        seen.add(candidate_id)
        truncated = _take(
            master, candidate, span, candidate_id, excluded, window, max_per_event, rows, context
        )
        if truncated:
            break
    if not truncated:
        for value in master.rdates:
            candidate_id = canonical_id(value, zone)
            if candidate_id in seen:
                continue
            seen.add(candidate_id)
            truncated = _take(
                master, value, span, candidate_id, excluded, window, max_per_event, rows, context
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
    context: tuple,
) -> bool:
    """Append the instance if it is in the window. Returns True when the cap is hit."""
    zone = context[1]
    if candidate_id in excluded or not _overlaps(start, span, window, zone):
        return False
    if len(rows) >= max_per_event:
        return True
    rows.append(_occurrence(master, start, span, candidate_id, False, None, context))
    return False


def _after_until(candidate: Temporal, until: Optional[Temporal], zone: tzinfo) -> bool:
    if until is None:
        return False
    if candidate.is_date or until.is_date:
        return candidate.wall.date() > until.wall.date()
    return to_utc(candidate, zone) > to_utc(until, zone)
