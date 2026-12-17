"""RFC 5545 reader: unfolding, content lines, components and value types.

Stdlib only. The reader is lenient where published feeds are not well formed:
malformed content lines are counted and skipped, unknown properties and components
are ignored. A document without a VCALENDAR is an error, never an empty result.
"""

import codecs
import math
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone, tzinfo
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

UTC = timezone.utc

# Where each component may appear. When one of these begins while a component that
# is not an allowed parent is still open, that component is left unclosed (and counted
# as damaged), so an unclosed VEVENT cannot swallow the events after it.
_ALLOWED_PARENTS = {
    "VCALENDAR": frozenset({"ROOT"}),
    "VEVENT": frozenset({"VCALENDAR"}),
    "VTODO": frozenset({"VCALENDAR"}),
    "VJOURNAL": frozenset({"VCALENDAR"}),
    "VFREEBUSY": frozenset({"VCALENDAR"}),
    "VTIMEZONE": frozenset({"VCALENDAR"}),
    "VALARM": frozenset({"VEVENT", "VTODO"}),
    "STANDARD": frozenset({"VTIMEZONE"}),
    "DAYLIGHT": frozenset({"VTIMEZONE"}),
}
_BYTE_ORDER_MARKS = (
    (codecs.BOM_UTF8, "utf-8-sig", "utf-8"),
    (codecs.BOM_UTF16_LE, "utf-16", "utf-16"),
    (codecs.BOM_UTF16_BE, "utf-16", "utf-16"),
)

# Outlook and other Windows clients write these names instead of IANA zone ids.
# Only common names are mapped; anything else falls back to the calendar's zone.
WINDOWS_ZONES = {
    "UTC": "UTC",
    "GMT Standard Time": "Europe/London",
    "W. Europe Standard Time": "Europe/Berlin",
    "Romance Standard Time": "Europe/Paris",
    "Central European Standard Time": "Europe/Warsaw",
    "E. Europe Standard Time": "Europe/Bucharest",
    "FLE Standard Time": "Europe/Kiev",
    "Russian Standard Time": "Europe/Moscow",
    "India Standard Time": "Asia/Kolkata",
    "China Standard Time": "Asia/Shanghai",
    "Tokyo Standard Time": "Asia/Tokyo",
    "AUS Eastern Standard Time": "Australia/Sydney",
    "E. Australia Standard Time": "Australia/Brisbane",
    "New Zealand Standard Time": "Pacific/Auckland",
    "Eastern Standard Time": "America/New_York",
    "Central Standard Time": "America/Chicago",
    "Mountain Standard Time": "America/Denver",
    "US Mountain Standard Time": "America/Phoenix",
    "Pacific Standard Time": "America/Los_Angeles",
    "Alaskan Standard Time": "America/Anchorage",
    "Hawaiian Standard Time": "Pacific/Honolulu",
    "Atlantic Standard Time": "America/Halifax",
    "E. South America Standard Time": "America/Sao_Paulo",
    "Argentina Standard Time": "America/Buenos_Aires",
    "SA Pacific Standard Time": "America/Bogota",
    "Mexico Standard Time": "America/Mexico_City",
    "Israel Standard Time": "Asia/Jerusalem",
    "Arabian Standard Time": "Asia/Dubai",
    "Singapore Standard Time": "Asia/Singapore",
    "Korea Standard Time": "Asia/Seoul",
    "Central Europe Standard Time": "Europe/Budapest",
    "GTB Standard Time": "Europe/Bucharest",
    "Turkey Standard Time": "Europe/Istanbul",
    "Egypt Standard Time": "Africa/Cairo",
    "South Africa Standard Time": "Africa/Johannesburg",
    "W. Central Africa Standard Time": "Africa/Lagos",
    "Greenwich Standard Time": "Atlantic/Reykjavik",
    "Azores Standard Time": "Atlantic/Azores",
    "Afghanistan Standard Time": "Asia/Kabul",
    "Pakistan Standard Time": "Asia/Karachi",
    "Sri Lanka Standard Time": "Asia/Colombo",
    "Nepal Standard Time": "Asia/Kathmandu",
    "Ekaterinburg Standard Time": "Asia/Yekaterinburg",
    "SE Asia Standard Time": "Asia/Bangkok",
    "Taipei Standard Time": "Asia/Taipei",
    "W. Australia Standard Time": "Australia/Perth",
    "AUS Central Standard Time": "Australia/Darwin",
    "Cen. Australia Standard Time": "Australia/Adelaide",
    "Tasmania Standard Time": "Australia/Hobart",
    "Dateline Standard Time": "Etc/GMT+12",
    "Canada Central Standard Time": "America/Regina",
    "Newfoundland Standard Time": "America/St_Johns",
    "Central America Standard Time": "America/Guatemala",
    "Venezuela Standard Time": "America/Caracas",
    "Pacific SA Standard Time": "America/Santiago",
}

_DATE_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})$")
_DATETIME_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})(Z?)$")
_DURATION_RE = re.compile(
    r"^([+-])?P(?:(\d+)W)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$"
)
_TEXT_ESCAPES = {"\\": "\\", ";": ";", ",": ",", "n": "\n", "N": "\n"}


class ICalendarError(ValueError):
    """The document is not an iCalendar feed."""


@dataclass
class ContentLine:
    name: str
    params: dict  # upper-case parameter name -> raw value, outer quotes removed
    value: str  # raw value, still escaped


@dataclass
class Component:
    name: str
    lines: list = field(default_factory=list)
    children: list = field(default_factory=list)
    closed: bool = False  # True once its END line was read
    skipped: list = field(default_factory=list)  # property names of malformed lines inside

    def first(self, name: str) -> Optional[ContentLine]:
        for line in self.lines:
            if line.name == name:
                return line
        return None

    def all(self, name: str) -> list:
        return [line for line in self.lines if line.name == name]

    def components(self, name: str) -> list:
        return [child for child in self.children if child.name == name]


@dataclass(frozen=True)
class Temporal:
    """A DATE, a floating / TZID-local DATE-TIME, or a UTC DATE-TIME.

    ``wall`` is the wall-clock value as written (midnight for a DATE). It is only
    turned into an instant by :func:`to_utc`, which needs the zone.
    """

    is_date: bool
    wall: datetime
    tzid: Optional[str]
    is_utc: bool


def unfold(text: str) -> list:
    """Join continuation lines (CRLF followed by a space or tab) and split on line ends.

    Pieces are joined once per logical line: appending to a string per continuation is
    quadratic, and a long inline attachment has thousands of them.
    """
    pieces: list = []
    for raw in re.split(r"\r\n|\r|\n", text):
        if raw[:1] in (" ", "\t") and pieces:
            pieces[-1].append(raw[1:])
        elif raw.strip():
            pieces.append([raw])
    return ["".join(parts) for parts in pieces]


def _split_head_value(line: str) -> tuple:
    """Split ``name;params:value`` at the first colon outside a quoted parameter."""
    quoted = False
    for index, char in enumerate(line):
        if char == '"':
            quoted = not quoted
        elif char == ":" and not quoted:
            return line[:index], line[index + 1 :]
    return None, None


def _split_unquoted(text: str, separator: str) -> list:
    pieces, buf, quoted = [], [], False
    for char in text:
        if char == '"':
            quoted = not quoted
        elif char == separator and not quoted:
            pieces.append("".join(buf))
            buf = []
            continue
        buf.append(char)
    pieces.append("".join(buf))
    return pieces


def parse_content_line(line: str) -> Optional[ContentLine]:
    head, value = _split_head_value(line)
    if head is None:
        return None
    pieces = _split_unquoted(head, ";")
    name = pieces[0].strip().upper()
    if not name:
        return None
    params = {}
    for piece in pieces[1:]:
        key, equals, raw = piece.partition("=")
        if equals and key.strip():
            params[key.strip().upper()] = raw.strip().strip('"')
    return ContentLine(name=name, params=params, value=value)


# Properties whose value decides which event a VEVENT is, or when it occurs. A malformed
# line for any other property (a raw newline in DESCRIPTION, say) changes nothing that a
# snapshot keys on, so the event is kept.
IDENTITY_PROPERTIES = frozenset({
    "UID", "RECURRENCE-ID", "DTSTART", "DTEND", "DURATION", "RRULE", "RDATE", "EXDATE",
    "SEQUENCE", "LAST-MODIFIED", "DTSTAMP", "STATUS",
})


def _leading_name(line: str) -> str:
    """The property name at the start of a line, even when the rest of it is malformed."""
    return re.split(r'[;:"]', line, maxsplit=1)[0].strip().upper()


def parse_document(text: str) -> tuple:
    """Return ``(root, skipped_lines)``. ``root`` holds the top-level components.

    A component whose END never arrives keeps ``closed=False``. Use
    :func:`count_damaged` to find those, rather than trusting the tree shape.
    """
    root = Component(name="ROOT")
    stack = [root]
    skipped = 0
    for line in unfold(text):
        parsed = parse_content_line(line)
        if parsed is None:
            skipped += 1
            stack[-1].skipped.append(_leading_name(line))
            continue
        if parsed.name == "BEGIN":
            name = parsed.value.strip().upper()
            parents = _ALLOWED_PARENTS.get(name)
            # Pop only when an allowed parent is open. Otherwise the component is nested
            # where it appeared, and popping would close an enclosing VCALENDAR.
            if parents is not None and any(open_.name in parents for open_ in stack[1:]):
                while stack[-1].name not in parents:
                    stack.pop()
            component = Component(name=name)
            stack[-1].children.append(component)
            stack.append(component)
        elif parsed.name == "END":
            name = parsed.value.strip().upper()
            for depth in range(len(stack) - 1, 0, -1):
                if stack[depth].name == name:
                    stack[depth].closed = True
                    del stack[depth:]
                    break
            else:
                skipped += 1
                # An END with no open match means its BEGIN was garbled or lost, so the
                # component's properties landed on an enclosing one and the component is
                # gone. Record it as damaged; count_damaged reports root-level entries.
                if name in _ALLOWED_PARENTS and name != "VCALENDAR":
                    root.children.append(Component(name=name, closed=False))
        else:
            stack[-1].lines.append(parsed)
    return root, skipped


def count_damaged(root: Component) -> int:
    """Components that were never closed, plus allowed components outside any VCALENDAR.

    Both leave events out of the feed without any other sign, so each one counts once.
    """
    damaged = 0
    pending = []
    for child in root.children:
        if child.name in _ALLOWED_PARENTS and child.name != "VCALENDAR":
            damaged += 1
        else:
            pending.append(child)
    while pending:
        node = pending.pop()
        if not node.closed:
            damaged += 1
        pending.extend(node.children)
    return damaged


def _codec_name(charset: str) -> Optional[str]:
    try:
        return codecs.lookup(charset.strip().strip('"')).name
    except LookupError:
        return None


def _strict_decode(body: bytes, codec: str, source: str) -> str:
    try:
        return body.decode(codec)
    except UnicodeDecodeError:
        raise ICalendarError(f"body is not valid text in the {source}") from None


def decode_body(body: bytes, declared_charset: Optional[str]) -> tuple:
    """Decode a calendar body as ``(text, charset, fallback)``.

    Order: the charset the server declared, then a byte-order mark, then strict UTF-8.
    A declared charset or a BOM that does not decode is an error, not a guess. Only a
    body that is neither declared nor UTF-8 is guessed as cp1252, then latin-1 (which
    never fails); ``fallback`` is then True, because accented characters may be wrong.
    """
    if declared_charset:
        codec = _codec_name(declared_charset)
        if codec is not None:
            text = _strict_decode(body, codec, f"declared charset {declared_charset!r}")
            return text, codec, False
    for mark, codec, label in _BYTE_ORDER_MARKS:
        if body.startswith(mark):
            return _strict_decode(body, codec, "byte-order mark"), label, False
    try:
        return body.decode("utf-8"), "utf-8", False
    except UnicodeDecodeError:
        pass
    try:
        return body.decode("cp1252"), "cp1252", True
    except UnicodeDecodeError:
        return body.decode("latin-1"), "latin-1", True


def unescape_text(value: str) -> str:
    """Undo TEXT escaping: backslash, semicolon, comma and newline."""
    out, index = [], 0
    while index < len(value):
        char = value[index]
        if char == "\\" and index + 1 < len(value) and value[index + 1] in _TEXT_ESCAPES:
            out.append(_TEXT_ESCAPES[value[index + 1]])
            index += 2
        else:
            out.append(char)
            index += 1
    return "".join(out)


def split_text_list(value: str) -> list:
    """Split a multi-valued TEXT property (CATEGORIES) on unescaped commas."""
    pieces, buf, index = [], [], 0
    while index < len(value):
        char = value[index]
        if char == "\\" and index + 1 < len(value):
            buf.append(value[index : index + 2])
            index += 2
            continue
        if char == ",":
            pieces.append("".join(buf))
            buf = []
        else:
            buf.append(char)
        index += 1
    pieces.append("".join(buf))
    return [unescape_text(piece) for piece in pieces if piece.strip()]


def parse_temporal(value: str, params: dict) -> Optional[Temporal]:
    text = value.strip()
    if _DATE_RE.match(text) and params.get("VALUE", "").upper() != "DATE-TIME":
        year, month, day = (int(part) for part in _DATE_RE.match(text).groups())
        try:
            return Temporal(True, datetime(year, month, day), None, False)
        except ValueError:
            return None
    match = _DATETIME_RE.match(text)
    if not match:
        return None
    try:
        wall = datetime(*(int(part) for part in match.groups()[:6]))
    except ValueError:
        return None
    is_utc = match.group(7) == "Z"
    tzid = None if is_utc else (params.get("TZID") or None)
    return Temporal(False, wall, tzid, is_utc)


def resolve_zone(tzid: str) -> Optional[tzinfo]:
    """The zone for a TZID, or None when it is unknown.

    Accepts IANA ids, Windows names and the ``/vendor/Europe/Berlin`` form some
    old clients emit (the trailing segments are tried in turn).
    """
    name = tzid.strip().strip('"')
    name = WINDOWS_ZONES.get(name, name)
    parts = name.split("/")
    for start in range(len(parts)):
        candidate = "/".join(parts[start:])
        try:
            return ZoneInfo(candidate)
        except (ZoneInfoNotFoundError, ValueError):
            continue
    return None


def to_utc(value: Temporal, default_zone: tzinfo) -> datetime:
    """Aware UTC instant. Floating times and unknown TZIDs use ``default_zone``."""
    if value.is_utc:
        return value.wall.replace(tzinfo=UTC)
    zone = (resolve_zone(value.tzid) if value.tzid else None) or default_zone
    return value.wall.replace(tzinfo=zone).astimezone(UTC)


def canonical_id(value: Temporal, default_zone: tzinfo) -> str:
    """Stable text form used for RECURRENCE-ID, EXDATE and RDATE values.

    DATE stays ``YYYY-MM-DD``; date-times become UTC ``YYYY-MM-DDTHH:MM:SSZ``, so the
    same instant written in different zones compares equal.
    """
    if value.is_date:
        return value.wall.date().isoformat()
    return to_utc(value, default_zone).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_duration(value: str) -> Optional[timedelta]:
    match = _DURATION_RE.match(value.strip())
    if not match or not any(match.groups()[1:]):
        return None
    sign, weeks, days, hours, minutes, seconds = match.groups()
    try:
        total = timedelta(
            weeks=int(weeks or 0),
            days=int(days or 0),
            hours=int(hours or 0),
            minutes=int(minutes or 0),
            seconds=int(seconds or 0),
        )
    except OverflowError:
        return None
    return -total if sign == "-" else total


def cal_address(value: str) -> Optional[str]:
    """Strip the ``mailto:`` scheme from a CAL-ADDRESS value."""
    text = value.strip()
    if text.lower().startswith("mailto:"):
        text = text[7:]
    return text or None


def parse_utc_timestamp(value: str, params: dict, default_zone: tzinfo) -> Optional[datetime]:
    parsed = parse_temporal(value, params)
    if parsed is None or parsed.is_date:
        return None
    return to_utc(parsed, default_zone)


def parse_non_negative_int(value: str) -> Optional[int]:
    try:
        number = int(value.strip())
    except ValueError:
        return None
    return number if number >= 0 else None


def parse_geo(value: str) -> Optional[tuple]:
    parts = value.split(";")
    if len(parts) != 2:
        return None
    try:
        lat, lon = float(parts[0]), float(parts[1])
    except ValueError:
        return None
    if not (math.isfinite(lat) and math.isfinite(lon)):
        return None
    return lat, lon
