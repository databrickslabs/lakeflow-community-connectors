"""Helpers for the MongoDB connector: value encoding, option parsing, offsets."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Optional

if TYPE_CHECKING:
    from bson.timestamp import Timestamp

# bson and pymongo are imported inside the functions that use them, never at
# module level. The merged single-file source is pickled by value, and in
# managed ingestion it is unpickled in a Python worker that has only the
# serverless base packages, not the pipeline's dependencies: a module-level
# reference to a bson name would fail there with "No module named 'bson'".
# See tests/unit/sources/mongodb/test_mongodb_no_driver_worker.py.

# Canonical Extended JSON keeps every BSON type distinguishable (Int64 vs
# Int32, Decimal128, Binary subtype, ...). It is used for the primary key and
# for offsets, where an exact, reversible encoding matters.
CANONICAL = "canonical"
# Relaxed Extended JSON reads naturally (numbers stay numbers, dates become
# {"$date": "2024-01-01T00:00:00Z"}) and is what we put into the document column.
RELAXED = "relaxed"

# Offsets are stored in the streaming checkpoint, so their keys are a stored
# format: renaming or removing a key, or changing what one means, needs a bump
# of OFFSET_VERSION (old checkpoints are then refused with "run a full refresh").
#
# Every offset: ``v`` (OFFSET_VERSION), ``ns`` ("<db>.<collection>"),
# ``phase`` ("snapshot" or "stream") and ``token`` (resume token, hex, or None).
# phase "snapshot" (initial load, paged by _id):
#   ``last_id``  canonical Extended JSON of the last _id read, None before page 1
#   ``snap_at``  epoch seconds at which the snapshot started (the rows' as-of time)
# phase "stream" (change events after ``token``):
#   ``until``             token of the event of this flow that ends the batch read
#                         from this offset: it holds the events in (token, until] (at
#                         most max_records_per_batch when it was planned; always read
#                         to the end), so reading from the same offset
#                         again returns the same events. Absent: no events (the read
#                         looks for the next ones)
#   ``at``                time (epoch seconds) at which ``token`` was last current
#   ``idle``              True when the batch that ended at this offset had no events
#   ``start_at``, ``start_at_inc``  cluster time to start from while ``token`` is None
#   ``lookback``          True for a delete-flow start ``delete_lookback_seconds`` back
#   ``snapshot_last_id``  last _id of the final snapshot page (to replay that page)
#   ``snap_at``           as in phase "snapshot", kept from the snapshot
# 2: stream batches bounded by ``until`` (offsets of version 1 had no window).
OFFSET_VERSION = 2

_JSON_OPTIONS: dict = {}


def _json_options(mode: str):
    options = _JSON_OPTIONS.get(mode)
    if options is None:
        from bson.json_util import JSONMode, JSONOptions

        json_mode = JSONMode.CANONICAL if mode == CANONICAL else JSONMode.RELAXED
        options = JSONOptions(json_mode=json_mode, tz_aware=True, tzinfo=timezone.utc)
        _JSON_OPTIONS[mode] = options
    return options


def bson_timestamp(time_: int, inc: int) -> Timestamp:
    """A BSON ``Timestamp`` (cluster time)."""
    from bson.timestamp import Timestamp as _Timestamp

    return _Timestamp(time_, inc)


def decode_errors() -> tuple:
    """Exceptions PyMongo raises for undecodable BSON or invalid UTF-8."""
    from bson.errors import InvalidBSON

    return (InvalidBSON, UnicodeDecodeError)


def dumps(value: Any, mode: str = RELAXED) -> str:
    """Serialize a BSON value to Extended JSON without escaping non-ASCII text.

    ``ensure_ascii=False`` keeps multibyte text (Japanese, emoji, combining
    characters) as literal UTF-8 instead of ``\\uXXXX`` escapes, so the
    string column is readable and byte-for-byte equal to the source text.
    """
    from bson import json_util

    return json_util.dumps(value, json_options=_json_options(mode), ensure_ascii=False,
                           separators=(",", ":"))


def loads(text: str, mode: str = CANONICAL) -> Any:
    """Parse Extended JSON produced by :func:`dumps`."""
    from bson import json_util

    return json_util.loads(text, json_options=_json_options(mode))


def encode_id(value: Any) -> str:
    """Encode a document ``_id`` into a string primary key.

    - ``ObjectId`` (the default ``_id`` type) becomes its 24-char hex string.
    - Every other type becomes canonical Extended JSON. A string ``_id`` is
      therefore JSON-quoted (``"abc"``), so it can never collide with an
      ObjectId hex string. Numbers keep their BSON type
      (``{"$numberInt": "7"}``), which is stable because MongoDB returns an
      ``_id`` with the type it was stored with.
    """
    from bson import ObjectId

    if isinstance(value, ObjectId):
        return str(value)
    return dumps(value, CANONICAL)


def decode_id(text: str) -> Any:
    """Inverse of :func:`encode_id`."""
    from bson import ObjectId

    if len(text) == 24 and ObjectId.is_valid(text) and not text.startswith('"'):
        return ObjectId(text)
    return loads(text, CANONICAL)


def timestamp_to_datetime(ts: Optional[Timestamp]) -> Optional[datetime]:
    """Convert a BSON ``Timestamp`` (cluster time) to an aware UTC datetime."""
    if ts is None:
        return None
    return datetime.fromtimestamp(ts.time, tz=timezone.utc)


def to_utc(dt: Optional[datetime]) -> Optional[datetime]:
    """Normalize a datetime returned by PyMongo to aware UTC."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def token_data(token: Optional[dict]) -> Optional[str]:
    """Return the hex ``_data`` of a resume token (ordered with :func:`token_after`)."""
    if not token:
        return None
    data = token.get("_data")
    if not isinstance(data, str):
        raise ValueError(f"unsupported resume token format: {token!r}")
    return data


def _token_version(data: str) -> Optional[str]:
    """The encoded token version: ``_data`` starts with "82" and the 8-byte cluster time,
    then the version as a KeyString integer ("2B" and its value)."""
    if len(data) >= 22 and data.startswith("82") and data[18:20] == "2B":
        return data[20:22]
    return None


def token_after(a: Optional[str], b: Optional[str]) -> bool:
    """Whether resume token ``a`` comes after ``b`` in the change stream.

    The connector orders resume tokens by comparing their hex ``_data`` strings.
    The MongoDB documentation does not state this as a contract; the server source
    does (``src/mongo/db/pipeline/resume_token.h``): ``_data`` is the hex of a
    KeyString "encoded such that string comparisons provide the correct ordering
    of tokens", ordered by cluster time first, and at one cluster time a
    high-water-mark token sorts before an event token. Tokens differ in length (a
    high-water mark is short, an event's length depends on its documentKey); the
    hex keeps the KeyString's bytewise order, so the comparison still holds.
    ``test_resume_token_strings_sort_in_stream_order`` pins this with real tokens of
    five lengths, and a live test checks it against a server.

    The token version is encoded right after the cluster time, before the token
    type, and the same source treats tokens of different versions as unordered
    beyond their cluster time. A MongoDB upgrade can change the version while an
    offset still holds older tokens, so tokens of different versions (or of a
    layout this does not recognise) are compared by cluster time only: one at the
    same cluster time is never "after".
    """
    if a is None or b is None:
        return False
    version_a, version_b = _token_version(a), _token_version(b)
    if version_a is not None and version_a == version_b:
        return a > b
    return a[:18] > b[:18]


def tokens_ordered(a: str, b: str) -> bool:
    """Whether :func:`token_after` can order ``a`` and ``b`` at all: False only for
    tokens of different versions (or an unknown layout) at the same cluster time."""
    return a == b or token_after(a, b) or token_after(b, a)


def parse_bool(value: Optional[str], default: bool) -> bool:
    if value is None or value == "":
        return default
    lowered = str(value).strip().lower()
    if lowered in ("true", "1", "yes", "y"):
        return True
    if lowered in ("false", "0", "no", "n"):
        return False
    raise ValueError(f"expected a boolean, got {value!r}")


def parse_int(value: Optional[str], default: int, name: str, minimum: int = 1,
              maximum: Optional[int] = None) -> int:
    if value is None or value == "":
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"option '{name}' must be an integer, got {value!r}") from exc
    if parsed < minimum:
        raise ValueError(f"option '{name}' must be >= {minimum}, got {parsed}")
    if maximum is not None and parsed > maximum:
        raise ValueError(f"option '{name}' must be <= {maximum}, got {parsed}")
    return parsed


def parse_choice(value: Optional[str], default: str, name: str, choices: tuple[str, ...]) -> str:
    if value is None or value == "":
        return default
    if value not in choices:
        raise ValueError(f"option '{name}' must be one of {', '.join(choices)}; got {value!r}")
    return value
