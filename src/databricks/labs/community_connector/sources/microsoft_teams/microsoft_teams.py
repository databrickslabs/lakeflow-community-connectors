import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Iterator, Any
from concurrent.futures import ThreadPoolExecutor, as_completed

from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.microsoft_teams.microsoft_teams_schemas import (
    TABLE_SCHEMAS,
    TABLE_METADATA,
    SUPPORTED_TABLES,
)
from databricks.labs.community_connector.sources.microsoft_teams.microsoft_teams_utils import (
    MicrosoftGraphClient,
    fetch_all_team_ids,
    fetch_all_channel_ids,
    fetch_all_message_ids,
    serialize_complex_fields,
    parse_int_option,
    apply_lookback,
    compute_next_cursor,
    get_cursor_from_offset,
    resolve_team_ids,
    resolve_team_channel_pairs,
)

logger = logging.getLogger(__name__)

# Fields that need JSON serialization in team records
_TEAM_SETTINGS_FIELDS = [
    "memberSettings", "guestSettings",
    "messagingSettings", "funSettings",
]

# Fields that need JSON serialization in message/reply records
_MESSAGE_COMPLEX_FIELDS = [
    "policyViolation", "eventDetail", "messageHistory",
]


def _build_deleted_record(
    record_id: str, team_id: str, channel_id: str,
) -> dict[str, Any]:
    """Build a record representing a deleted entity."""
    return {
        "id": record_id,
        "team_id": team_id,
        "channel_id": channel_id,
        "_deleted": True,
        "lastModifiedDateTime": (
            datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        ),
    }


def _resolve_message_triples(
    client: MicrosoftGraphClient,
    pairs: list[tuple[str, str]],
    table_options: dict[str, str],
    max_pages: int,
) -> list[tuple[str, str, str]]:
    """Resolve (team_id, channel_id, message_id) triples."""
    message_id = table_options.get("message_id")
    fetch_all = (
        table_options.get("fetch_all_messages", "").lower() == "true"
    )

    if not message_id and not fetch_all:
        raise ValueError(
            "table_options for 'message_replies' must include "
            "either 'message_id' or 'fetch_all_messages=true'"
        )

    triples = []
    for tid, cid in pairs:
        if fetch_all:
            msg_ids = fetch_all_message_ids(
                client, tid, cid, max_pages,
            )
            if not msg_ids:
                continue
        else:
            msg_ids = [message_id]
        for mid in msg_ids:
            triples.append((tid, cid, mid))
    return triples


class MicrosoftTeamsLakeflowConnect(LakeflowConnect):
    def __init__(self, options: dict[str, str]) -> None:
        """
        Initialize Microsoft Teams connector with OAuth 2.0 credentials.

        Required options (stored in UC Connection properties):
          - tenant_id: Azure AD tenant ID
          - client_id: Application (client) ID
          - client_secret: Client secret value
        """
        self._client = MicrosoftGraphClient(
            tenant_id=options.get("tenant_id"),
            client_id=options.get("client_id"),
            client_secret=options.get("client_secret"),
        )
        self._init_time = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    def list_tables(self) -> list[str]:
        return SUPPORTED_TABLES

    def get_table_schema(
        self, table_name: str, table_options: dict[str, str]
    ) -> StructType:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Unsupported table: {table_name}. "
                f"Supported tables: {SUPPORTED_TABLES}"
            )
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(
        self, table_name: str, table_options: dict[str, str]
    ) -> dict:
        if table_name not in TABLE_METADATA:
            raise ValueError(
                f"Unsupported table: {table_name}. "
                f"Supported tables: {SUPPORTED_TABLES}"
            )

        config = TABLE_METADATA[table_name]
        metadata = {
            "primary_keys": config["primary_keys"],
            "ingestion_type": config["ingestion_type"],
        }
        if "cursor_field" in config:
            metadata["cursor_field"] = config["cursor_field"]
        return metadata

    def read_table(
        self, table_name: str, start_offset: dict,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict]:
        if table_name not in TABLE_SCHEMAS:
            raise ValueError(
                f"Unsupported table: {table_name}. "
                f"Supported tables: {SUPPORTED_TABLES}"
            )

        table_readers = {
            "teams": self._read_teams,
            "channels": self._read_channels,
            "messages": self._read_messages,
            "members": self._read_members,
            "message_replies": self._read_message_replies,
        }

        reader = table_readers.get(table_name)
        if reader is None:
            raise ValueError(
                f"No reader for table: {table_name}"
            )
        return reader(start_offset, table_options)

    @staticmethod
    def _parse_ts(ts: str | None) -> datetime | None:
        """Parse an ISO 8601 timestamp to an aware datetime, or None on failure.

        Uses datetime comparison rather than lexical string compare so that
        timestamps with differing fractional-second precision (e.g.
        ``...:00Z`` vs ``...:00.123Z`` vs ``...:00.123456Z``) compare by
        wall-clock time.  Graph API ``lastModifiedDateTime`` typically
        carries millisecond precision while ``_init_time`` is built from
        ``datetime.now()`` with microsecond precision — lexical compare
        would misorder these.
        """
        if not ts:
            return None
        try:
            return datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            return None

    def _compute_next_offset(
        self,
        next_cursor: str | None,
        current_cursor: str | None,
        start_offset: dict | None,
        records: list,
    ) -> dict:
        """Decide the offset to return from a legacy CDC read.

        Caps the cursor at ``_init_time`` so a single trigger run only
        drains data that existed when the connector was instantiated.
        Also guards against backward movement: when ``apply_lookback``
        widens the ``since`` filter, the API may return only records
        older than ``current_cursor`` and produce a regressing
        ``next_cursor``; in that case the offset is held at
        ``current_cursor``.
        """
        if not records and start_offset:
            return start_offset

        if not next_cursor:
            return start_offset if start_offset else {}

        next_dt = self._parse_ts(next_cursor)
        init_dt = self._parse_ts(self._init_time)
        current_dt = self._parse_ts(current_cursor)

        if next_dt is not None and init_dt is not None and next_dt > init_dt:
            next_cursor = self._init_time
            next_dt = init_dt

        if current_dt is not None and next_dt is not None and next_dt < current_dt:
            next_cursor = current_cursor
            next_dt = current_dt

        if next_cursor == current_cursor:
            return start_offset if start_offset else {"cursor": next_cursor}

        return {"cursor": next_cursor}

    @classmethod
    def _resolve_cdc_batch(
        cls, records: list, start_offset: dict | None, next_offset: dict,
        init_time: str | None = None,
    ) -> tuple[Iterator[dict], dict]:
        """Build the (records, offset) result of a legacy CDC read.

        Spark fails a micro-batch that has records but ends at the offset it
        started from (``SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE``). A re-read
        inside the ``lookback_seconds`` window can end up there: every record it
        returns is at or before the checkpoint cursor, so the cursor does not
        move. Those records overlap the previous batch, so the batch is returned
        empty and the offset is kept.

        Limits: the check compares offsets, not records. A new record carrying
        exactly the checkpoint cursor is also dropped, and is emitted again only
        once a later record moves the cursor. A read that starts with no offset
        is never emptied, so it can still end at an unchanged offset.
        """
        stalled = bool(start_offset) and next_offset == start_offset
        init_dt = cls._parse_ts(init_time)
        newer_than_init = (
            sum(
                1 for r in records
                if (dt := cls._parse_ts(r.get("lastModifiedDateTime"))) is not None
                and init_dt is not None and dt > init_dt
            )
            if stalled and init_dt is not None and next_offset.get("cursor") == init_time
            else 0
        )
        if stalled and newer_than_init:
            logger.warning(
                "Teams CDC read found %d record(s) newer than the connector's start "
                "time %s. The cursor is held at the start time, so this batch is "
                "returned empty. A run that starts after these records reads them; "
                "a long-running query reads them only after it restarts. Schedule "
                "these tables as triggered runs and not as a continuous stream.",
                newer_than_init, init_time,
            )
        elif stalled and records:
            logger.warning(
                "Teams CDC read found %d record(s) at or before the checkpoint cursor %s "
                "and the offset did not advance, so the batch is returned empty. This "
                "is expected when a re-read overlaps the previous batch. If it repeats "
                "in a long-running query, records newer than the connector's start "
                "time wait for the next triggered run: schedule these tables as "
                "triggered runs and not as a continuous stream.",
                len(records), next_offset.get("cursor"),
            )
        return (iter([]) if stalled else iter(records)), next_offset

    # ================================================================
    # Table-Specific Read Methods
    # ================================================================

    def _read_teams(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read teams table (snapshot mode)."""
        top = parse_int_option(table_options, "top", 50)
        top = max(1, min(top, 999))
        max_pages = parse_int_option(
            table_options, "max_pages_per_batch", 100,
        )

        endpoint = TABLE_METADATA["teams"]["endpoint"]
        url = f"{self._client.base_url}/{endpoint}"
        params = {"$top": top}

        records: list[dict[str, Any]] = []
        pages_fetched = 0
        next_url: str | None = url

        while next_url and pages_fetched < max_pages:
            if pages_fetched == 0:
                data = self._client.make_request(
                    url, params=params,
                )
            else:
                data = self._client.make_request(next_url)

            for team in data.get("value", []):
                record: dict[str, Any] = dict(team)
                serialize_complex_fields(
                    record, _TEAM_SETTINGS_FIELDS,
                )
                records.append(record)

            next_url = data.get("@odata.nextLink")
            pages_fetched += 1
            if next_url:
                time.sleep(0.1)

        return iter(records), {}

    def _read_channels(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read channels table (snapshot mode)."""
        max_pages = parse_int_option(
            table_options, "max_pages_per_batch", 100,
        )
        team_ids = resolve_team_ids(
            self._client, table_options, "channels", max_pages,
        )

        records: list[dict[str, Any]] = []

        for current_team_id in team_ids:
            base = self._client.base_url
            url = f"{base}/teams/{current_team_id}/channels"
            pages_fetched = 0
            next_url: str | None = url

            while next_url and pages_fetched < max_pages:
                try:
                    if pages_fetched == 0:
                        data = self._client.make_request(
                            url, params={},
                        )
                    else:
                        data = self._client.make_request(
                            next_url,
                        )

                    for channel in data.get("value", []):
                        record: dict[str, Any] = dict(channel)
                        record["team_id"] = current_team_id
                        records.append(record)

                    next_url = data.get("@odata.nextLink")
                    pages_fetched += 1
                    if next_url:
                        time.sleep(0.1)

                except Exception as e:
                    if ("404" not in str(e)
                            and "403" not in str(e)):
                        raise
                    break

        return iter(records), {}

    def _read_members(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read members table (snapshot mode)."""
        max_pages = parse_int_option(
            table_options, "max_pages_per_batch", 100,
        )
        team_ids = resolve_team_ids(
            self._client, table_options, "members", max_pages,
        )

        records: list[dict[str, Any]] = []

        for current_team_id in team_ids:
            base = self._client.base_url
            url = f"{base}/teams/{current_team_id}/members"
            pages_fetched = 0
            next_url: str | None = url

            while next_url and pages_fetched < max_pages:
                try:
                    if pages_fetched == 0:
                        data = self._client.make_request(
                            url, params={},
                        )
                    else:
                        data = self._client.make_request(
                            next_url,
                        )

                    for member in data.get("value", []):
                        record: dict[str, Any] = dict(member)
                        record["team_id"] = current_team_id
                        records.append(record)

                    next_url = data.get("@odata.nextLink")
                    pages_fetched += 1
                    if next_url:
                        time.sleep(0.1)

                except Exception as e:
                    if ("404" not in str(e)
                            and "403" not in str(e)):
                        raise
                    break

        return iter(records), {}

    def _read_messages(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read messages - routes to Delta API or legacy."""
        use_delta = (
            table_options.get("use_delta_api", "true").lower()
            == "true"
        )
        if use_delta:
            return self._read_messages_delta(
                start_offset, table_options,
            )
        return self._read_messages_legacy(
            start_offset, table_options,
        )

    def _read_messages_delta(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read messages using Microsoft Graph Delta API."""
        max_pages = parse_int_option(
            table_options, "max_pages_per_batch", 100,
        )
        max_records = parse_int_option(
            table_options, "max_records_per_batch", 0,
        )
        pairs = resolve_team_channel_pairs(
            self._client, table_options, "messages", max_pages,
        )

        records = []
        # Seed with prior deltaLinks so channels we skip (because the cap was
        # hit) keep their pre-existing cursor and resume on the next microbatch.
        prior_links = (
            start_offset.get("deltaLinks", {})
            if start_offset and isinstance(start_offset, dict)
            else {}
        )
        delta_links = dict(prior_links)

        for team_id, channel_id in pairs:
            if 0 < max_records <= len(records):
                break
            try:
                ch_recs, ch_key, ch_delta = (
                    self._fetch_channel_delta(
                        team_id, channel_id,
                        start_offset, max_pages,
                    )
                )
                records.extend(ch_recs)
                if ch_delta:
                    delta_links[ch_key] = ch_delta
            except Exception as e:
                if ("404" not in str(e)
                        and "403" not in str(e)):
                    raise

        next_offset = (
            {"deltaLinks": delta_links} if delta_links else {}
        )
        return iter(records), next_offset

    def _fetch_channel_delta(
        self, team_id, channel_id, start_offset, max_pages,
    ):
        """Fetch delta messages for a single channel."""
        channel_key = f"{team_id}/{channel_id}"

        prev_delta_link = None
        if start_offset and isinstance(start_offset, dict):
            prev_delta_link = start_offset.get(
                "deltaLinks", {},
            ).get(channel_key)

        base = self._client.base_url
        url = prev_delta_link or (
            f"{base}/teams/{team_id}"
            f"/channels/{channel_id}/messages/delta"
        )

        records = []
        new_delta_link = None
        pages_fetched = 0

        while url and pages_fetched < max_pages:
            data = self._client.make_request(url)

            for msg in data.get("value", []):
                if "@removed" in msg:
                    record = _build_deleted_record(
                        msg["id"], team_id, channel_id,
                    )
                else:
                    record = dict(msg)
                    record["team_id"] = team_id
                    record["channel_id"] = channel_id
                    serialize_complex_fields(
                        record, _MESSAGE_COMPLEX_FIELDS,
                    )
                records.append(record)

            new_link = data.get("@odata.deltaLink")
            if new_link:
                new_delta_link = new_link
                break

            url = data.get("@odata.nextLink")
            pages_fetched += 1
            if url:
                time.sleep(0.1)

        # Graph rotates @odata.deltaLink on every response, even when no
        # messages changed, so the new link alone is not a progress signal.
        # If we had a prior cursor and produced no records, return the prior
        # link unchanged so AvailableNow sees end_offset == start_offset and
        # terminates.
        if prev_delta_link is not None and not records:
            return records, channel_key, prev_delta_link

        return records, channel_key, new_delta_link

    def _read_messages_legacy(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read messages with client-side timestamp filtering."""
        top = parse_int_option(table_options, "top", 50)
        top = max(1, min(top, 50))
        max_pages = parse_int_option(
            table_options, "max_pages_per_batch", 100,
        )
        lookback_seconds = parse_int_option(
            table_options, "lookback_seconds", 300,
        )
        cursor = get_cursor_from_offset(
            start_offset, table_options,
        )
        pairs = resolve_team_channel_pairs(
            self._client, table_options, "messages", max_pages,
        )

        since = apply_lookback(cursor, lookback_seconds)
        records: list[dict[str, Any]] = []
        max_modified: str | None = None
        fetch_params = {
            "cursor": since, "top": top,
            "max_pages": max_pages,
        }

        for team_id, channel_id in pairs:
            ch_recs, ch_max = self._fetch_channel_messages(
                team_id, channel_id, fetch_params,
            )
            records.extend(ch_recs)
            if ch_max:
                if not max_modified or ch_max > max_modified:
                    max_modified = ch_max

        next_cursor = compute_next_cursor(max_modified, cursor)
        next_offset = self._compute_next_offset(
            next_cursor, cursor, start_offset, records,
        )
        return self._resolve_cdc_batch(
            records, start_offset, next_offset, self._init_time,
        )

    def _fetch_channel_messages(
        self, team_id, channel_id, fetch_params,
    ):
        """Fetch messages for a channel with cursor filtering."""
        cursor = fetch_params["cursor"]
        top = fetch_params["top"]
        max_pages = fetch_params["max_pages"]

        base = self._client.base_url
        url = (
            f"{base}/teams/{team_id}"
            f"/channels/{channel_id}/messages"
        )
        params = {"$top": top}
        records = []
        max_modified = None
        pages_fetched = 0
        next_url = url

        try:
            while next_url and pages_fetched < max_pages:
                if pages_fetched == 0:
                    data = self._client.make_request(
                        url, params=params,
                    )
                else:
                    data = self._client.make_request(next_url)

                for msg in data.get("value", []):
                    modified = msg.get(
                        "lastModifiedDateTime",
                    )
                    if cursor and modified and modified < cursor:
                        continue

                    record = dict(msg)
                    record["team_id"] = team_id
                    record["channel_id"] = channel_id
                    serialize_complex_fields(
                        record, _MESSAGE_COMPLEX_FIELDS,
                    )
                    records.append(record)

                    if modified:
                        if (not max_modified
                                or modified > max_modified):
                            max_modified = modified

                next_url = data.get("@odata.nextLink")
                pages_fetched += 1
                if next_url:
                    time.sleep(0.1)

        except Exception as e:
            if "404" not in str(e) and "403" not in str(e):
                raise
            logger.warning(
                "Skipping messages of team %s channel %s: %s", team_id, channel_id, e,
            )

        return records, max_modified

    def _read_message_replies(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read message replies - routes to Delta or legacy."""
        use_delta = (
            table_options.get("use_delta_api", "false").lower()
            == "true"
        )
        if use_delta:
            return self._read_message_replies_delta(
                start_offset, table_options,
            )
        return self._read_message_replies_legacy(
            start_offset, table_options,
        )

    def _read_message_replies_delta(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read message replies using Microsoft Graph Delta API."""
        max_pages = parse_int_option(
            table_options, "max_pages_per_batch", 100,
        )
        max_records = parse_int_option(
            table_options, "max_records_per_batch", 0,
        )
        pairs = resolve_team_channel_pairs(
            self._client, table_options,
            "message_replies", max_pages,
        )
        triples = _resolve_message_triples(
            self._client, pairs, table_options, max_pages,
        )

        records: list[dict[str, Any]] = []
        # Seed with prior deltaLinks so messages we skip (cap hit) keep their
        # cursor and resume on the next microbatch.
        prior_links = (
            start_offset.get("deltaLinks", {})
            if start_offset and isinstance(start_offset, dict)
            else {}
        )
        delta_links = dict(prior_links)

        for tid, cid, mid in triples:
            if 0 < max_records <= len(records):
                break
            try:
                r, key, delta = self._fetch_reply_delta(
                    (tid, cid, mid), start_offset, max_pages,
                )
                records.extend(r)
                if delta:
                    delta_links[key] = delta
            except Exception as e:
                if ("404" not in str(e)
                        and "403" not in str(e)):
                    raise

        next_offset = (
            {"deltaLinks": delta_links} if delta_links else {}
        )
        return iter(records), next_offset

    def _fetch_reply_delta(
        self, message_triple, start_offset, max_pages,
    ):
        """Fetch delta replies for a single message."""
        team_id, channel_id, message_id = message_triple
        message_key = (
            f"{team_id}/{channel_id}/{message_id}"
        )

        prev_delta_link = (
            start_offset.get("deltaLinks", {}).get(message_key)
            if start_offset
            else None
        )

        base = self._client.base_url
        url = prev_delta_link or (
            f"{base}/teams/{team_id}/channels/"
            f"{channel_id}/messages/{message_id}"
            f"/replies/delta"
        )

        records = []
        new_delta_link = None
        pages_fetched = 0

        while url and pages_fetched < max_pages:
            data = self._client.make_request(url)

            for reply in data.get("value", []):
                if "@removed" in reply:
                    record = _build_deleted_record(
                        reply["id"], team_id, channel_id,
                    )
                    record["parent_message_id"] = message_id
                else:
                    record = dict(reply)
                    record["parent_message_id"] = message_id
                    record["team_id"] = team_id
                    record["channel_id"] = channel_id
                    serialize_complex_fields(
                        record, _MESSAGE_COMPLEX_FIELDS,
                    )
                records.append(record)

            new_link = data.get("@odata.deltaLink")
            if new_link:
                new_delta_link = new_link
                break

            url = data.get("@odata.nextLink")
            pages_fetched += 1
            if url:
                time.sleep(0.1)

        # See _fetch_channel_delta: Graph rotates @odata.deltaLink on every
        # response. Without this guard, a quiet thread would never converge.
        if prev_delta_link is not None and not records:
            return records, message_key, prev_delta_link

        return records, message_key, new_delta_link

    def _read_message_replies_legacy(  # pylint: disable=too-many-locals
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Read message replies with timestamp filtering."""
        top = parse_int_option(table_options, "top", 50)
        top = max(1, min(top, 50))
        max_pages = parse_int_option(
            table_options, "max_pages_per_batch", 100,
        )
        lookback_seconds = parse_int_option(
            table_options, "lookback_seconds", 300,
        )
        cursor = get_cursor_from_offset(
            start_offset, table_options,
        )
        pairs = resolve_team_channel_pairs(
            self._client, table_options,
            "message_replies", max_pages,
        )
        triples = _resolve_message_triples(
            self._client, pairs, table_options, max_pages,
        )
        max_workers = parse_int_option(
            table_options, "max_concurrent_threads", 10,
        )
        since = apply_lookback(cursor, lookback_seconds)
        fetch_params = {
            "cursor": since, "top": top,
            "max_pages": max_pages,
        }

        records: list[dict[str, Any]] = []
        max_modified: str | None = None

        with ThreadPoolExecutor(max_workers=max_workers) as ex:
            futures = {
                ex.submit(
                    self._fetch_replies_for_message,
                    tid, cid, mid, fetch_params,
                ): (tid, cid, mid)
                for tid, cid, mid in triples
            }

            for future in as_completed(futures):
                try:
                    reply_recs, reply_max = future.result()
                    records.extend(reply_recs)

                    if reply_max:
                        if (not max_modified
                                or reply_max > max_modified):
                            max_modified = reply_max

                except Exception as e:
                    if ("404" not in str(e)
                            and "403" not in str(e)):
                        raise
                    tid, cid, mid = futures[future]
                    logger.warning(
                        "Skipping replies of team %s channel %s message %s: %s",
                        tid, cid, mid, e,
                    )

        next_cursor = compute_next_cursor(max_modified, cursor)
        next_offset = self._compute_next_offset(
            next_cursor, cursor, start_offset, records,
        )
        return self._resolve_cdc_batch(
            records, start_offset, next_offset, self._init_time,
        )

    def _fetch_replies_for_message(
        self, team_id, channel_id, message_id, fetch_params,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """Fetch replies for a single message (parallel exec)."""
        cursor = fetch_params["cursor"]
        top = fetch_params["top"]
        max_pages = fetch_params["max_pages"]

        records: list[dict[str, Any]] = []
        max_modified: str | None = None

        base = self._client.base_url
        url = (
            f"{base}/teams/{team_id}/channels/{channel_id}"
            f"/messages/{message_id}/replies"
        )
        params = {"$top": top}
        pages_fetched = 0
        next_url: str | None = url

        try:
            while next_url and pages_fetched < max_pages:
                if pages_fetched == 0:
                    data = self._client.make_request(
                        url, params=params,
                    )
                else:
                    data = self._client.make_request(next_url)

                for reply in data.get("value", []):
                    modified = reply.get(
                        "lastModifiedDateTime",
                    )
                    if cursor and modified and modified < cursor:
                        continue

                    record: dict[str, Any] = dict(reply)
                    record["parent_message_id"] = message_id
                    record["team_id"] = team_id
                    record["channel_id"] = channel_id
                    serialize_complex_fields(
                        record, _MESSAGE_COMPLEX_FIELDS,
                    )
                    records.append(record)

                    if modified:
                        if (not max_modified
                                or modified > max_modified):
                            max_modified = modified

                next_url = data.get("@odata.nextLink")
                pages_fetched += 1
                if next_url:
                    time.sleep(0.1)

        except Exception as e:
            if "404" not in str(e):
                raise
            logger.warning(
                "Skipping replies of team %s channel %s message %s: %s",
                team_id, channel_id, message_id, e,
            )

        return records, max_modified
