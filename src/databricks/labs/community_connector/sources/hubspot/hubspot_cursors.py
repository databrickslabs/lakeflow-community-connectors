"""Cursor and page bookkeeping for HubSpot CRM object reads.

Pure helpers shared by the connector's read paths: search request bodies,
search-cap detection, snapshot and archive page validation, and the mutable
cursor state of one incremental search read. Nothing here performs I/O; the
connector owns every HTTP request and every pause between pages.
"""

import hashlib
import json
import shutil
import sqlite3
import tempfile
import weakref
from datetime import datetime, timezone

HUBSPOT_SEARCH_PAGE_LIMIT = 100
HUBSPOT_SEARCH_RESULT_CAP = 10_000


def _search_cap_timestamp(records, after):
    if not str(after).isdigit() or int(after) < HUBSPOT_SEARCH_RESULT_CAP:
        return None
    if not records:
        raise RuntimeError("HubSpot search cap page has no timestamp boundary")
    updated = records[-1].get("updatedAt")
    if not updated:
        raise RuntimeError("HubSpot search cap record lacks an updatedAt value")
    return updated


def _validate_snapshot_page(records, after, snapshot_ids, snapshot_cursors):
    if not records and after is not None:
        raise RuntimeError("Empty HubSpot snapshot page has pagination")
    if after is not None:
        cursor = str(after)
        if cursor in snapshot_cursors:
            raise RuntimeError("HubSpot snapshot pagination cursor repeated")
        snapshot_cursors.add(cursor)
    for record in records:
        if not isinstance(record, dict):
            raise RuntimeError("Malformed HubSpot snapshot record")
        identity = record.get("id")
        if (
            isinstance(identity, bool)
            or not isinstance(identity, (str, int))
            or not str(identity).strip()
            or record.get("archived", False) is not False
        ):
            raise RuntimeError("Malformed HubSpot active snapshot identity")
        identity = str(identity)
        if identity in snapshot_ids:
            raise RuntimeError("Duplicate HubSpot snapshot identity")
        snapshot_ids.add(identity)


def _epoch_ms(timestamp: str) -> int:
    return int(datetime.fromisoformat(timestamp.replace("Z", "+00:00")).timestamp() * 1000)


def _search_body(
    cursor_property_field: str,
    start_offset: dict,
    boundary: tuple | None,
    limit: int,
    property_names: list | None,
) -> dict:
    """Build the object-search body for one incremental page.

    Without a boundary the search walks the cursor property upward from the
    checkpoint. With a ``(timestamp, id)`` boundary it pages one timestamp by
    object ID, which is how a timestamp tie larger than a page is drained.
    Like v0.1.0 there is no upper bound: records modified after the
    connector started are returned too (the offset is capped at init time).
    """
    last_updated = start_offset.get("updatedAt", "1970-01-01T00:00:00.000Z")

    # Convert to milliseconds for HubSpot
    try:
        last_updated_ms = _epoch_ms(last_updated)
    except:
        last_updated_ms = 0

    if boundary is None:
        filter_groups = [{"filters": [
            {
                "propertyName": cursor_property_field,
                "operator": "GT" if start_offset.get("updatedAt") else "GTE",
                "value": str(last_updated_ms),
            },
        ]}]
        sorts = [{"propertyName": cursor_property_field, "direction": "ASCENDING"}]
    else:
        boundary_updated, boundary_id = boundary
        filters = [
            {
                "propertyName": cursor_property_field,
                "operator": "EQ",
                "value": str(_epoch_ms(boundary_updated)),
            },
        ]
        if boundary_id is not None:
            filters.insert(1, {
                "propertyName": "hs_object_id",
                "operator": "GT",
                "value": boundary_id,
            })
        filter_groups = [{"filters": filters}]
        sorts = [{"propertyName": "hs_object_id", "direction": "ASCENDING"}]

    return {
        "filterGroups": filter_groups,
        "sorts": sorts,
        "limit": limit,
        "properties": property_names or [],
    }


def _archive_time(value):
    if not isinstance(value, str):
        raise RuntimeError("Malformed HubSpot archive timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise RuntimeError("Malformed HubSpot archive timestamp") from exc
    if parsed.tzinfo is None:
        raise RuntimeError("Malformed HubSpot archive timestamp timezone")
    return parsed.astimezone(timezone.utc)


def _archived_record_identity(record, seen, checkpoint):
    """Return ``(identity, archivedAt)`` for a new archive record past the checkpoint.

    Returns ``None`` for a record archived at or before the checkpoint, or an
    exact repeat of one already seen; a repeat with different content fails
    the read. Like v0.1.0 there is no upper bound: records archived after the
    connector started are included (the offset is capped at init time).
    """
    if not isinstance(record, dict) or record.get("archived") is not True:
        raise RuntimeError("Malformed HubSpot archive record")
    raw_id = record.get("id")
    if (
        isinstance(raw_id, bool)
        or not isinstance(raw_id, (str, int))
        or not str(raw_id).strip()
    ):
        raise RuntimeError("Malformed HubSpot archive identity")
    identity = str(raw_id)
    archived = _archive_time(record.get("archivedAt"))
    if checkpoint is not None and archived <= checkpoint:
        return None
    record_hash = hashlib.sha256(
        json.dumps(
            record, sort_keys=True, separators=(",", ":"), default=str
        ).encode("utf-8")
    ).hexdigest()
    previous = seen.execute(
        "SELECT row_hash FROM ids WHERE identity = ?", (identity,)
    ).fetchone()
    if previous is not None:
        if previous[0] != record_hash:
            raise RuntimeError(
                "Conflicting duplicate HubSpot archive identity"
            )
        return None
    seen.execute(
        "INSERT INTO ids VALUES (?, ?)", (identity, record_hash)
    )
    return identity, archived


class HubspotArchiveSpool:
    """On-disk archive window: dedupe state, seen cursors and payloads.

    HubSpot lists archives in ID order, not ``archivedAt`` order, so a batch
    can only be cut after every retained archive after the checkpoint has
    been scanned; only the published offset is capped at init_ts. The
    window lives in a temporary SQLite file, never in memory;
    rows are streamed back one at a time in ``(archivedAt, id)`` order.
    """

    _ORDER = "ORDER BY archived, numeric IS NULL, numeric, identity"

    def __init__(self) -> None:
        # The spool outlives read_table_deletes (rows stream afterwards), so
        # close() removes the directory instead of a with-block.
        self._directory = tempfile.mkdtemp(prefix="hubspot-archive-")
        # Also clean up if the row stream is dropped without being consumed.
        self._cleanup = weakref.finalize(self, shutil.rmtree, self._directory, True)
        self.seen = sqlite3.connect(f"{self._directory}/seen.sqlite3")
        self.seen.execute("CREATE TABLE ids (identity TEXT PRIMARY KEY, row_hash TEXT)")
        self.seen.execute("CREATE TABLE cursors (cursor TEXT PRIMARY KEY)")
        self.seen.execute(
            "CREATE TABLE window (archived TEXT, numeric INTEGER, identity TEXT, payload TEXT)"
        )

    def add(self, archived: str, record: dict) -> None:
        identity = record["id"]
        numeric = int(identity) if identity.isdigit() and len(identity) < 19 else None
        self.seen.execute(
            "INSERT INTO window VALUES (?, ?, ?, ?)",
            (archived, numeric, identity, json.dumps(record, separators=(",", ":"))),
        )

    def cutoff(self, max_records) -> str | None:
        """The last ``archivedAt`` to emit: the whole window, or the first
        ``max_records`` rows extended to the end of their ``archivedAt`` group
        (so a strict ``archivedAt > checkpoint`` resume skips nothing)."""
        if max_records is None:
            return self.seen.execute("SELECT MAX(archived) FROM window").fetchone()[0]
        row = self.seen.execute(
            f"SELECT archived FROM window {self._ORDER} LIMIT 1 OFFSET ?",
            (max_records - 1,),
        ).fetchone()
        if row is not None:
            return row[0]
        return self.seen.execute("SELECT MAX(archived) FROM window").fetchone()[0]

    def rows(self, cutoff: str):
        """Yield ``(archivedAt, record)`` up to ``cutoff``, then clean up."""
        try:
            cursor = self.seen.execute(
                f"SELECT archived, payload FROM window WHERE archived <= ? {self._ORDER}",
                (cutoff,),
            )
            for archived, payload in cursor:
                yield archived, json.loads(payload)
        finally:
            self.close()

    def close(self) -> None:
        self.seen.close()
        self._cleanup()


def _remember_archive_cursor(seen, next_after) -> None:
    cursor = str(next_after)
    try:
        seen.execute("INSERT INTO cursors VALUES (?)", (cursor,))
    except sqlite3.IntegrityError:
        raise RuntimeError(
            "HubSpot archive pagination cursor repeated"
        ) from None


class HubspotIncrementalScan:
    """Cursor state of one read: checkpoint, tie boundary and buffered rows.

    ``boundary`` is ``(timestamp, last_id)`` while a timestamp tie is paged
    by object ID, and ``None`` while the search walks timestamps upward.
    """

    def __init__(self, checkpoint, boundary, request_offset, max_records):
        self.checkpoint = checkpoint
        self.boundary = boundary
        self.request_offset = request_offset
        self.tie_from_offset = boundary is not None
        self.latest_updated = checkpoint
        self.max_records = max_records
        self.raw_records = []
        self.after = None

    def full(self) -> bool:
        return self.max_records is not None and len(self.raw_records) >= self.max_records

    def page_limit(self) -> int:
        if self.boundary is not None and self.max_records is not None:
            return max(
                1, min(HUBSPOT_SEARCH_PAGE_LIMIT, self.max_records - len(self.raw_records))
            )
        return HUBSPOT_SEARCH_PAGE_LIMIT

    def observe(self, records) -> None:
        """Advance ``latest_updated`` over records' ``updatedAt`` values."""
        for record in records:
            updated_at = record.get("updatedAt")
            if updated_at and (not self.latest_updated or updated_at > self.latest_updated):
                self.latest_updated = updated_at

    def finish_tie(self) -> None:
        """The tie timestamp is drained: resume the walk just past it."""
        self.checkpoint = self.boundary[0]
        self.request_offset = {"updatedAt": self.checkpoint}
        self.boundary = None
        self.tie_from_offset = False

    def accept_tie_page(self, records):
        """Return ``(records, last_id, search_cap)`` for a tie page.

        At the search result cap the boundary moves to the page's last ID
        and paging restarts from it. A tie that no longer lies past the
        checkpoint carries no new rows.
        """
        tie_page_last_id = None
        if records:
            identity = records[-1].get("id")
            if identity is None or isinstance(identity, bool):
                raise RuntimeError(
                    "HubSpot timestamp tie record lacks an ID"
                )
            tie_page_last_id = str(identity)
        tie_search_cap = (
            str(self.after).isdigit() and int(self.after) >= HUBSPOT_SEARCH_RESULT_CAP
        )
        if tie_search_cap:
            if tie_page_last_id is None:
                raise RuntimeError(
                    "HubSpot timestamp tie cap page has no ID boundary"
                )
            self.boundary = (self.boundary[0], tie_page_last_id)
            self.after = None
        if not self.tie_from_offset and self.checkpoint and (
            self.boundary[0] <= self.checkpoint
        ):
            records = []
        return records, tie_page_last_id, tie_search_cap

    def accept_search_page(self, records):
        """Return ``(records, cap_timestamp)`` for a timestamp-walk page.

        At the search result cap, every row at the cap timestamp is dropped
        from the buffer and the page, and that timestamp is re-read as a tie.
        """
        cap_timestamp = _search_cap_timestamp(records, self.after)
        if self.checkpoint:
            records = [
                record
                for record in records
                if (record.get("updatedAt") or "") > self.checkpoint
            ]
        if cap_timestamp is not None:
            if not self.checkpoint or cap_timestamp > self.checkpoint:
                # The tie re-read below returns these rows again. Rows at the
                # checkpoint itself came from the completed checkpoint drain
                # and are kept.
                self.raw_records = [
                    record for record in self.raw_records
                    if (record.get("updatedAt") or "") != cap_timestamp
                ]
            records = [
                record for record in records
                if (record.get("updatedAt") or "") != cap_timestamp
            ]
            self.boundary = (cap_timestamp, None)
            self.request_offset = {"updatedAt": cap_timestamp}
            self.after = None
            self.latest_updated = self.checkpoint
            self.observe(self.raw_records + records)
            self.tie_from_offset = False
        return records, cap_timestamp

    def empty_page(self, tie_query, tie_search_cap, cap_timestamp):
        """Return ``(continue_read, pause_first)`` after a page with no rows."""
        if tie_query:
            if self.after is None and not tie_search_cap:
                self.finish_tie()
                if not self.latest_updated or self.checkpoint > self.latest_updated:
                    self.latest_updated = self.checkpoint
                return True, False
            return True, bool(self.after)
        if cap_timestamp is not None:
            return True, False
        return bool(self.after), bool(self.after)

    def overflows(self, records) -> bool:
        """A full buffer stops before a page that starts a newer timestamp."""
        return bool(
            self.full()
            and self.latest_updated
            and (records[0].get("updatedAt") or "") > self.latest_updated
        )

    def advance(self, tie_query, tie_page_last_id, tie_search_cap, cap_timestamp) -> bool:
        """Move cursors after a page is buffered; ``False`` ends the read."""
        if tie_query:
            if self.full():
                # Stop inside the tie with an ID keyset, even when this page
                # drained it: the next read resumes after the last ID instead
                # of re-draining the whole tie (which, with GTE checkpoints,
                # could never make progress past a tie larger than the cap).
                if tie_page_last_id is None:
                    raise RuntimeError(
                        "HubSpot timestamp tie page has no ID boundary"
                    )
                self.boundary = (self.boundary[0], tie_page_last_id)
                self.after = None
                return False
            if self.after is None and not tie_search_cap:
                self.finish_tie()
            return True
        if cap_timestamp is None and self.after is None:
            return False
        return not (self.full() and self.after is None and cap_timestamp is None)
