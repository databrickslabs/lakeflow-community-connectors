"""RRULE expansion for the common subset of RFC 5545 recurrence rules.

Supported: FREQ DAILY/WEEKLY/MONTHLY/YEARLY, INTERVAL, COUNT, UNTIL, BYDAY (with
ordinals in MONTHLY and YEARLY), BYMONTHDAY, BYMONTH, BYSETPOS and WKST. Anything
else raises :class:`RecurrenceError`, and the caller reports that on the row.

Instances are generated in wall-clock time of DTSTART, as the RFC specifies, and
converted to instants by the caller. Generation is lazy so an open-ended rule costs
only as much as the requested window.
"""

import itertools
import re
from calendar import monthrange
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Iterator, Optional

# Candidate days examined per rule before giving up. A rule that never matches (for
# example BYMONTHDAY=30 with BYMONTH=2) would otherwise loop forever.
MAX_EVALUATED_DAYS = 400_000

_KNOWN_PARTS = frozenset(
    {
        "FREQ", "UNTIL", "COUNT", "INTERVAL", "BYDAY", "BYMONTHDAY", "BYMONTH",
        "BYSETPOS", "WKST", "BYHOUR", "BYMINUTE", "BYSECOND",
    }
)
_TIME_PARTS = ("BYHOUR", "BYMINUTE", "BYSECOND")
_FREQS = frozenset({"DAILY", "WEEKLY", "MONTHLY", "YEARLY"})
_WEEKDAYS = {"MO": 0, "TU": 1, "WE": 2, "TH": 3, "FR": 4, "SA": 5, "SU": 6}
_BYDAY_RE = re.compile(r"^([+-]?\d{1,2})?(MO|TU|WE|TH|FR|SA|SU)$")


class RecurrenceError(ValueError):
    """The rule is malformed or uses a part this connector does not expand."""


@dataclass(frozen=True)
class RRule:
    freq: str
    interval: int
    count: Optional[int]
    until: Optional[str]
    byday: tuple  # ((ordinal or None, weekday index), ...)
    bymonthday: tuple
    bymonth: tuple
    bysetpos: tuple
    wkst: int
    time_parts: tuple  # BYHOUR / BYMINUTE / BYSECOND present; invalid unless DTSTART is a DATE


def _int_in(text: str, low: int, high: int, name: str) -> int:
    try:
        number = int(text)
    except ValueError:
        raise RecurrenceError(f"RRULE {name} must be an integer, got {text!r}") from None
    if not low <= number <= high:
        raise RecurrenceError(f"RRULE {name} must be between {low} and {high}, got {number}")
    return number


def _parse_byday(token: str) -> tuple:
    match = _BYDAY_RE.match(token.strip().upper())
    if not match:
        raise RecurrenceError(f"RRULE BYDAY has an unsupported value {token!r}")
    ordinal_text, day = match.groups()
    ordinal = None
    if ordinal_text:
        ordinal = _int_in(ordinal_text.lstrip("+"), -53, 53, "BYDAY ordinal")
        if ordinal == 0:
            raise RecurrenceError("RRULE BYDAY ordinal must not be 0")
    return ordinal, _WEEKDAYS[day]


def parse_rrule(text: str) -> RRule:
    parts: dict = {}
    for piece in text.strip().split(";"):
        key, equals, raw = piece.partition("=")
        key = key.strip().upper()
        if not equals or not key:
            raise RecurrenceError(f"malformed RRULE part {piece!r}")
        if key in parts:
            raise RecurrenceError(f"RRULE part {key} appears more than once")
        parts[key] = raw.strip()

    for key in parts:
        if key not in _KNOWN_PARTS:
            raise RecurrenceError(f"unsupported RRULE part {key}")
    freq = parts.get("FREQ", "").upper()
    if freq not in _FREQS:
        raise RecurrenceError(f"unsupported RRULE FREQ {freq or '(missing)'}")
    if "COUNT" in parts and "UNTIL" in parts:
        raise RecurrenceError("RRULE must not have both COUNT and UNTIL")

    return RRule(
        freq=freq,
        interval=_int_in(parts.get("INTERVAL", "1"), 1, 100_000, "INTERVAL"),
        count=_int_in(parts["COUNT"], 1, 10_000_000, "COUNT") if "COUNT" in parts else None,
        until=parts.get("UNTIL"),
        byday=tuple(_parse_byday(t) for t in parts.get("BYDAY", "").split(",") if t.strip()),
        bymonthday=_nonzero_ints(parts.get("BYMONTHDAY"), -31, 31, "BYMONTHDAY"),
        bymonth=tuple(_int_in(t, 1, 12, "BYMONTH") for t in _csv(parts.get("BYMONTH"))),
        bysetpos=_nonzero_ints(parts.get("BYSETPOS"), -366, 366, "BYSETPOS"),
        wkst=_parse_wkst(parts.get("WKST", "MO")),
        time_parts=tuple(p for p in _TIME_PARTS if p in parts),
    )


def _nonzero_ints(raw: Optional[str], low: int, high: int, name: str) -> tuple:
    values = tuple(_int_in(t, low, high, name) for t in _csv(raw))
    if 0 in values:
        raise RecurrenceError(f"RRULE {name} must not contain 0")
    return values


def _parse_wkst(text: str) -> int:
    day = text.strip().upper()
    if day not in _WEEKDAYS:
        raise RecurrenceError(f"RRULE WKST has an unsupported value {text!r}")
    return _WEEKDAYS[day]


def _csv(raw: Optional[str]) -> list:
    return [piece.strip() for piece in raw.split(",") if piece.strip()] if raw else []


def _effective(rule: RRule, start: date) -> tuple:
    """Apply the RFC defaults for parts the rule leaves out."""
    byday, bymonthday, bymonth = rule.byday, rule.bymonthday, rule.bymonth
    if rule.freq == "WEEKLY" and not byday:
        byday = ((None, start.weekday()),)
    if rule.freq in ("MONTHLY", "YEARLY") and not bymonthday and not byday:
        bymonthday = (start.day,)
    if rule.freq == "YEARLY" and not bymonth and not rule.bymonthday and not rule.byday:
        bymonth = (start.month,)
    return byday, bymonthday, bymonth


def _period_days(rule: RRule, start: date, week_start: date, k: int) -> list:
    """Every day in the k-th period, ascending. Periods are counted from DTSTART."""
    step = rule.interval * k
    if rule.freq == "DAILY":
        return [start + timedelta(days=step)]
    if rule.freq == "WEEKLY":
        first = week_start + timedelta(weeks=step)
        return [first + timedelta(days=offset) for offset in range(7)]
    if rule.freq == "MONTHLY":
        index = start.year * 12 + (start.month - 1) + step
        year, month = divmod(index, 12)
        days_in = monthrange(year, month + 1)[1]
        return [date(year, month + 1, day) for day in range(1, days_in + 1)]
    year = start.year + step
    if year > date.max.year:
        return []
    return [date(year, 1, 1) + timedelta(days=offset) for offset in range(_days_in_year(year))]


def _days_in_year(year: int) -> int:
    return 366 if monthrange(year, 2)[1] == 29 else 365


def _ordinal_matches(day: date, rule: RRule, ordinal: Optional[int]) -> bool:
    """Whether the day is the ordinal-th matching weekday within its scope."""
    if ordinal is None:
        return True
    if rule.freq == "MONTHLY" or (rule.freq == "YEARLY" and rule.bymonth):
        size = monthrange(day.year, day.month)[1]
        position = day.day
    else:
        size = _days_in_year(day.year)
        position = day.timetuple().tm_yday
    if ordinal > 0:
        return (position - 1) // 7 + 1 == ordinal
    return (size - position) // 7 + 1 == -ordinal


def _day_matches(day: date, rule: RRule, byday: tuple, bymonthday: tuple, bymonth: tuple) -> bool:
    if bymonth and day.month not in bymonth:
        return False
    if bymonthday:
        size = monthrange(day.year, day.month)[1]
        if not any(
            day.day == value or (value < 0 and day.day == size + value + 1)
            for value in bymonthday
        ):
            return False
    if byday:
        return any(
            weekday == day.weekday() and _ordinal_matches(day, rule, ordinal)
            for ordinal, weekday in byday
        )
    return True


def _apply_setpos(matched: list, positions: tuple) -> list:
    chosen = set()
    for position in positions:
        index = position - 1 if position > 0 else len(matched) + position
        if 0 <= index < len(matched):
            chosen.add(index)
    return [matched[index] for index in sorted(chosen)]


def _first_period(rule: RRule, start: date, not_before: date) -> int:
    """Index of the period that reaches ``not_before``, one period early for safety.

    Periods are counted from DTSTART, so skipping earlier ones changes nothing that
    is produced. Only valid without COUNT, which needs every earlier instance counted.
    """
    if rule.freq == "DAILY":
        elapsed = (not_before - start).days
    elif rule.freq == "WEEKLY":
        week_start = start - timedelta(days=(start.weekday() - rule.wkst) % 7)
        not_before_week = not_before - timedelta(days=(not_before.weekday() - rule.wkst) % 7)
        elapsed = (not_before_week - week_start).days // 7
    elif rule.freq == "MONTHLY":
        elapsed = (not_before.year * 12 + not_before.month) - (start.year * 12 + start.month)
    else:
        elapsed = not_before.year - start.year
    return max(0, elapsed // rule.interval - 1)


def _candidate_days(rule: RRule, start: date, first_period: int = 0) -> Iterator[date]:
    byday, bymonthday, bymonth = _effective(rule, start)
    effective = RRule(
        freq=rule.freq,
        interval=rule.interval,
        count=rule.count,
        until=rule.until,
        byday=byday,
        bymonthday=bymonthday,
        bymonth=bymonth,
        bysetpos=rule.bysetpos,
        wkst=rule.wkst,
        time_parts=rule.time_parts,
    )
    week_start = start - timedelta(days=(start.weekday() - rule.wkst) % 7)
    evaluated = 0
    for k in itertools.count(first_period):
        try:
            days = _period_days(effective, start, week_start, k)
        except (ValueError, OverflowError):
            # The next period is past date.max, so no later instance is representable.
            return
        if not days:
            return
        evaluated += len(days)
        if evaluated > MAX_EVALUATED_DAYS:
            raise RecurrenceError("RRULE expansion limit reached before the window ended")
        matched = [d for d in days if _day_matches(d, effective, byday, bymonthday, bymonth)]
        if rule.bysetpos:
            matched = _apply_setpos(matched, rule.bysetpos)
        yield from matched


def iter_starts(
    rule: RRule,
    dtstart: datetime,
    is_date: bool,
    not_before: Optional[datetime] = None,
) -> Iterator[datetime]:
    """Wall-clock instances in ascending order, starting with DTSTART itself.

    DTSTART always counts as the first instance, even when the rule would not
    produce it (RFC 5545). COUNT includes it. The caller stops the iterator at the
    end of its window or at UNTIL.

    With ``not_before`` and no COUNT, instances before it may be skipped, so a series
    that started long ago does not cost time proportional to its age. Instances
    from about one period before ``not_before`` on are still produced.
    """
    if rule.time_parts and not is_date:
        raise RecurrenceError(f"unsupported RRULE part {rule.time_parts[0]} for a date-time")
    if rule.freq in ("DAILY", "WEEKLY") and any(ordinal for ordinal, _ in rule.byday):
        raise RecurrenceError(f"RRULE BYDAY ordinals are not valid with FREQ={rule.freq}")

    first_period = 0
    if not_before is not None and rule.count is None:
        first_period = _first_period(rule, dtstart.date(), not_before.date())
    yield dtstart
    count = 1
    for day in _candidate_days(rule, dtstart.date(), first_period):
        instance = datetime.combine(day, dtstart.time())
        if instance <= dtstart:
            continue
        if rule.count is not None and count >= rule.count:
            return
        count += 1
        yield instance
