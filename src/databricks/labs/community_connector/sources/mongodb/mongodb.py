"""MongoDB connector: initial snapshot + change stream CDC (with deletes).

One table per collection. The initial load pages through the collection by
``_id``; the change stream then picks up from a resume token taken *before*
the snapshot started, so nothing that changes during the snapshot is lost.
Rows carry the change stream resume token as the ordering key, which lets the
pipeline's ``apply_changes`` resolve snapshot rows, updates and deletes that
arrive out of order (for example, the separate delete flow).

See README.md for configuration, required MongoDB privileges and limits.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Iterator, Optional

from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect, SupportsNamespaces
from databricks.labs.community_connector.sources.mongodb.mongodb_auth import MongoClientFactory
from databricks.labs.community_connector.sources.mongodb.mongodb_schemas import (
    CURSOR_FIELD,
    DOCUMENT_FORMATS,
    PRIMARY_KEY,
    table_schema,
)
from databricks.labs.community_connector.sources.mongodb.mongodb_utils import (
    CANONICAL,
    parse_bool,
    OFFSET_VERSION,
    bson_timestamp,
    decode_errors,
    dumps,
    encode_id,
    loads,
    parse_choice,
    parse_int,
    timestamp_to_datetime,
    to_utc,
    token_after,
    token_data,
    tokens_ordered,
)

if TYPE_CHECKING:
    from bson.timestamp import Timestamp

LOGGER = logging.getLogger(__name__)

INGESTION_TYPES = ("cdc_with_deletes", "cdc", "append", "snapshot")
START_MODES = ("snapshot", "latest", "timestamp")
FULL_DOCUMENT_MODES = ("updateLookup", "whenAvailable", "required")
SYSTEM_DATABASES = ("admin", "config", "local")

# Change stream events that end the stream for a collection. They are always
# matched so the connector fails loudly instead of silently stopping.
TERMINAL_EVENTS = ("drop", "rename", "dropDatabase", "invalidate")
UPSERT_EVENTS = ("insert", "update", "replace")
DELETE_EVENTS = ("delete",)

DEFAULT_MAX_RECORDS_PER_BATCH = 10_000
DEFAULT_SNAPSHOT_BATCH_SIZE = 10_000
DEFAULT_MAX_AWAIT_MS = 1_000
# Below the client's default socketTimeoutMS (mongodb_auth.DEFAULT_SOCKET_TIMEOUT_MS).
MAX_AWAIT_MS = 60_000
DEFAULT_DELETE_LOOKBACK_SECONDS = 86_400
DEFAULT_IDLE_ADVANCE_SECONDS = 300
CLOCK_SKEW_SECONDS = 5
MIN_LOOKBACK_SECONDS = 60
SNAPSHOT_SEQUENCE = "0"
# A read of a planned batch fails (and Spark retries the batch) only when the
# change stream makes no progress for this long: no event and no move of the
# post-batch resume token. A long oplog scan on a busy cluster keeps going.
NO_PROGRESS_TIMEOUT_SECONDS = 300
MAX_INCREMENT = 2**32 - 1

# MongoDB server error codes
CHANGE_STREAM_HISTORY_LOST = 286
CHANGE_STREAM_FATAL_ERROR = 280
CHANGE_STREAM_NOT_SUPPORTED = 40573  # standalone server

TABLE_OPTION_KEYS = (
    "database",
    "collection",
    "ingestion_type",
    "start_mode",
    "start_at_operation_time",
    "full_document",
    "document_format",
    "max_records_per_batch",
    "snapshot_batch_size",
    "max_await_time_ms",
    "delete_lookback_seconds",
    "idle_advance_seconds",
    "assume_unique_id",
)


class _TableConfig:  # pylint: disable=too-many-instance-attributes,too-few-public-methods
    """Validated per-table options."""

    def __init__(self, connector: "MongodbLakeflowConnect", table_name: str,
                 table_options: dict[str, str]):
        opts = {**connector.default_table_options, **(table_options or {})}
        database = opts.get("database") or connector.default_database
        # ``collection`` lets the table name be an ASCII alias. The pipeline
        # builds view names from the table name, and those must be plain
        # identifiers, so collections with multibyte or special characters in
        # their name are ingested as source_table=<alias> + collection=<name>.
        collection = opts.get("collection") or table_name
        if not database:
            # Fall back to "<db>.<collection>" only when no database is configured.
            # Collection names may contain dots, so the explicit option is preferred.
            if opts.get("collection"):
                raise ValueError(
                    f"table '{table_name}': set the 'database' table option (or the "
                    "'database' connection parameter) when 'collection' is set"
                )
            if "." not in table_name:
                raise ValueError(
                    f"table '{table_name}': set the 'database' table option (or the "
                    "'database' connection parameter), or name the table '<database>.<collection>'"
                )
            database, collection = table_name.split(".", 1)
        self.database = database
        self.collection = collection
        self.namespace = f"{database}.{collection}"
        self.ingestion_type = parse_choice(
            opts.get("ingestion_type"), "cdc_with_deletes", "ingestion_type", INGESTION_TYPES
        )
        self.start_mode = parse_choice(
            opts.get("start_mode"), "snapshot", "start_mode", START_MODES
        )
        self.start_at_operation_time = opts.get("start_at_operation_time")
        if self.start_mode == "timestamp" and not self.start_at_operation_time:
            raise ValueError(
                "start_mode=timestamp requires 'start_at_operation_time' (epoch seconds)"
            )
        self.full_document = parse_choice(
            opts.get("full_document"), "updateLookup", "full_document", FULL_DOCUMENT_MODES
        )
        # ingestion_type=snapshot is applied with apply_changes_from_snapshot,
        # which compares whole rows, and VARIANT values cannot be compared
        # ("<=> does not support ordering on type VARIANT"). So the document
        # is a string there.
        snapshot = self.ingestion_type == "snapshot"
        self.document_format = parse_choice(
            opts.get("document_format"), "string" if snapshot else "variant", "document_format",
            DOCUMENT_FORMATS
        )
        if snapshot and self.document_format == "variant":
            raise ValueError(
                "ingestion_type=snapshot needs document_format=string: the snapshot is applied "
                "by comparing whole rows, and VARIANT values cannot be compared"
            )
        self.max_records = parse_int(
            opts.get("max_records_per_batch"), DEFAULT_MAX_RECORDS_PER_BATCH,
            "max_records_per_batch"
        )
        self.snapshot_batch_size = parse_int(
            opts.get("snapshot_batch_size"), DEFAULT_SNAPSHOT_BATCH_SIZE, "snapshot_batch_size"
        )
        self.max_await_ms = parse_int(
            opts.get("max_await_time_ms"), DEFAULT_MAX_AWAIT_MS, "max_await_time_ms",
            maximum=MAX_AWAIT_MS
        )
        self.delete_lookback = parse_int(
            opts.get("delete_lookback_seconds"), DEFAULT_DELETE_LOOKBACK_SECONDS,
            "delete_lookback_seconds", minimum=0
        )
        self.assume_unique_id = parse_bool(opts.get("assume_unique_id"), False)
        self.idle_advance = parse_int(
            opts.get("idle_advance_seconds"), DEFAULT_IDLE_ADVANCE_SECONDS,
            "idle_advance_seconds", minimum=0
        )


class _Progress:
    """Tracks whether a change stream read still moves forward.

    Progress is a position beyond the furthest one seen so far (an event's
    token, or the post-batch resume token of an empty batch). A token that
    goes back, repeats or is missing is not progress.
    """

    def __init__(self, start_token: Optional[str]) -> None:
        self._furthest = start_token
        self._at = time.monotonic()
        self._unordered = False  # whether the last progress was an unordered token

    def _seen(self, token: Optional[str]) -> None:
        if token is None:
            return
        if self._furthest is None or token_after(token, self._furthest):
            # Only a later cluster time allows another unordered step: within one
            # cluster time, tokens of two versions could otherwise take turns.
            later_time = self._furthest is None or token[:18] > self._furthest[:18]
            self._furthest, self._at = token, time.monotonic()
            self._unordered = self._unordered and not later_time
        elif not tokens_ordered(token, self._furthest) and not self._unordered:
            # A token of another version at the same cluster time cannot be ordered
            # against the furthest one. Once, it counts as progress (the version
            # switch) and becomes the new reference; two such tokens that alternate
            # do not keep resetting the clock.
            self._furthest, self._at, self._unordered = token, time.monotonic(), True

    def event(self, token: str) -> None:
        self._seen(token)

    def empty_batch(self, stream) -> Optional[str]:
        """After an empty batch: None to keep polling, else why the read must stop."""
        if not stream.alive:
            return "its change stream was closed"
        self._seen(token_data(stream.resume_token))
        if time.monotonic() - self._at >= NO_PROGRESS_TIMEOUT_SECONDS:
            return f"it made no progress for {NO_PROGRESS_TIMEOUT_SECONDS} seconds"
        return None


class MongodbLakeflowConnect(LakeflowConnect, SupportsNamespaces):
    """Lakeflow Connect implementation for MongoDB (replica sets and sharded clusters)."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._factory = MongoClientFactory(options)
        self.default_database = options.get("database") or None
        self.default_table_options = {
            k: v for k, v in options.items() if k in TABLE_OPTION_KEYS and k != "database"
        }
        self._client = None
        # Upper bound (cluster time) for change events read in the current
        # trigger, per (namespace, flow). See _read_stream.
        # Per flow: the resume token at the start of this reader's trigger.
        self._cap_tokens: dict[tuple[str, str], str] = {}
        self._known: set[str] = set()
        # Whether the last empty poll of a flow moved the token (see _empty_poll).
        self._idle_advanced: dict[tuple[str, str], bool] = {}

    # The connector is pickled to Python workers: never ship a live client.
    def __getstate__(self):
        state = self.__dict__.copy()
        state["_client"] = None
        state["_cap_tokens"] = {}
        state["_known"] = set()
        state["_idle_advanced"] = {}
        return state

    # ------------------------------------------------------------------ client

    def _get_client(self, refresh: bool = True):
        """The client; with ``refresh``, first replace it if its AWS keys expire soon.

        Pass ``refresh=False`` while a cursor or change stream of the current
        client is open: closing the client would break it. Keys are refreshed
        ``aws_refresh_margin_seconds`` before they expire, so the next batch
        that opens a cursor replaces the client in time.
        """
        if not refresh and self._client is not None:
            return self._client
        if self._client is not None and self._factory.credentials_expire_soon():
            # New temporary AWS keys: the old client keeps authenticated sockets,
            # but any reconnect would fail once the keys expire.
            self._client.close()
            self._client = None
        if self._client is None:
            self._client = self._factory.create()
        return self._client

    def _collection(self, cfg: _TableConfig, refresh: bool = True):
        from pymongo import ReadPreference  # pylint: disable=import-outside-toplevel
        from pymongo.read_concern import ReadConcern  # pylint: disable=import-outside-toplevel

        # Majority reads on the primary, whatever the connection string says:
        # a snapshot or lookup must not return a write that a failover can still
        # roll back (the change stream would never report its removal), and must
        # not come from a secondary that lags behind the snapshot's start token
        # (a document missed there would never be read again).
        return self._get_client(refresh)[cfg.database].get_collection(
            cfg.collection, read_concern=ReadConcern("majority"),
            read_preference=ReadPreference.PRIMARY,
        )

    @staticmethod
    def _now() -> Timestamp:
        """The current time as a cluster-time bound.

        Taken from the local clock rather than from the server: some managed
        tiers (for example Atlas shared clusters) do not return
        ``operationTime``. The value only bounds how far one trigger reads and
        where the delete flow starts. It is rounded up and padded by
        ``CLOCK_SKEW_SECONDS`` so that every change made before the trigger
        started is read in that trigger, even if the server clock runs ahead.
        """
        return bson_timestamp(int(time.time()) + 1 + CLOCK_SKEW_SECONDS, 0)

    # --------------------------------------------------------------- catalog

    def list_namespaces(self, prefix: Optional[list[str]] = None) -> list[list[str]]:
        if prefix:
            return []  # databases have no child namespaces
        if self.default_database:
            return [[self.default_database]]
        names = self._get_client().list_database_names()
        return [[n] for n in names if n not in SYSTEM_DATABASES]

    def list_tables_in_namespace(self, namespace: list[str]) -> list[str]:
        if len(namespace) != 1:
            return []
        return self._list_collections(namespace[0])

    def _list_collections(self, database: str) -> list[str]:
        db = self._get_client()[database]
        # Views and time series collections cannot be watched by a change stream.
        cursor = db.list_collections(filter={"type": "collection"}, authorizedCollections=True,
                                     nameOnly=True)
        return sorted(c["name"] for c in cursor if not c["name"].startswith("system."))

    def list_tables(self) -> list[str]:
        if self.default_database:
            return self._list_collections(self.default_database)
        tables = []
        for (database,) in self.list_namespaces():
            tables.extend(f"{database}.{c}" for c in self._list_collections(database))
        return tables

    def _config(self, table_name: str, table_options: dict[str, str]) -> _TableConfig:
        cfg = _TableConfig(self, table_name, table_options)
        if cfg.namespace not in self._known:
            found = list(self._get_client()[cfg.database].list_collections(
                filter={"name": cfg.collection}, authorizedCollections=True, nameOnly=True))
            if not found:
                raise ValueError(
                    f"collection '{cfg.collection}' does not exist in database '{cfg.database}' "
                    "(or the user is not allowed to list it)"
                )
            if found[0].get("type", "collection") != "collection":
                raise ValueError(
                    f"'{cfg.namespace}' is a {found[0].get('type')}; only regular collections "
                    "have a change stream"
                )
            self._reject_sharded(cfg)
            self._known.add(cfg.namespace)
        return cfg

    def _reject_sharded(self, cfg: _TableConfig) -> None:
        """Refuse sharded collections unless ``_id`` is declared unique.

        On a collection sharded by a key other than ``_id``, ``_id`` is only
        unique per shard, so ``_id`` paging and the ``_id`` primary key could
        merge different documents. When ``_id`` is unique across the
        collection (for example generated ObjectIds, or ``_id`` as the shard
        key), reading through mongos is correct: ``find().sort(_id)`` merges
        the shards in ``_id`` order and the change stream merges them in
        cluster-time order. ``assume_unique_id=true`` declares that.
        """
        if cfg.assume_unique_id:
            return
        if self._is_sharded(cfg):
            raise ValueError(
                f"'{cfg.namespace}' is a sharded collection. _id is only unique per shard unless "
                "it is the shard key, and this connector keys rows by _id. If _id is unique "
                "across the collection (for example generated ObjectIds), set the table option "
                "assume_unique_id=true and connect through mongos."
            )

    def _is_sharded(self, cfg: _TableConfig) -> bool:
        """Whether the collection is sharded; False when the server does not let us tell.

        ``$collStats`` cannot answer this: it returns one document per shard,
        and its ``shard`` field is present for unsharded collections on a
        sharded cluster too. ``$listClusterCatalog`` (8.0.10+) is documented as
        unsupported and unstable. So: only a mongos can have sharded
        collections; there, ``config.collections`` lists them (entries marked
        ``unsplittable`` are tracked unsharded collections, 8.0+). The
        deprecated ``collStats`` command, which reports ``sharded``, is the
        fallback when the user may not read the config database.
        """
        import pymongo.errors  # pylint: disable=import-outside-toplevel

        client = self._get_client()
        try:
            if client.admin.command("hello").get("msg") != "isdbgrid":
                return False  # a replica set or standalone server
        except pymongo.errors.OperationFailure:
            pass
        try:
            entry = client["config"]["collections"].find_one(
                {"_id": cfg.namespace}, {"unsplittable": 1, "dropped": 1})
            return bool(entry) and not entry.get("unsplittable") and not entry.get("dropped")
        except pymongo.errors.OperationFailure:
            pass
        try:
            stats = client[cfg.database].command("collStats", cfg.collection)
        except pymongo.errors.OperationFailure:
            # Not allowed to tell; the README states the limitation.
            LOGGER.warning(
                "Could not check whether %s is sharded (no read access to config.collections "
                "and collStats was refused); reading it as an unsharded collection.",
                cfg.namespace)
            return False
        return bool(stats.get("sharded"))

    def _static_config(self, table_name: str, table_options: dict[str, str]) -> _TableConfig:
        """The table config for answers that depend only on the options.

        The schema and the table metadata are fixed by the options. Where
        PyMongo is installed, the collection is checked as well (unknown
        tables fail here). Managed ingestion asks for both in Python processes
        that have only the serverless base packages, not the pipeline's
        dependencies: ``schema()`` while the graph loads, and the metadata as a
        batch read on an executor (see mongodb_utils). There the check is
        skipped; the change-stream reads, which run where the dependencies
        are installed, check the collection again.
        """
        try:
            import pymongo  # pylint: disable=import-outside-toplevel,unused-import  # noqa: F401
        except ImportError:
            return _TableConfig(self, table_name, table_options)
        return self._config(table_name, table_options)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        return table_schema(self._static_config(table_name, table_options).document_format)

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        cfg = self._static_config(table_name, table_options)
        if cfg.ingestion_type == "append":
            return {"cursor_field": CURSOR_FIELD, "ingestion_type": "append"}
        return {
            "primary_keys": [PRIMARY_KEY],
            "cursor_field": CURSOR_FIELD,
            "ingestion_type": cfg.ingestion_type,
        }

    # ------------------------------------------------------------------ reads

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        cfg = self._config(table_name, table_options)
        if cfg.ingestion_type == "snapshot":
            return self._read_full_snapshot(cfg), None
        flow, events = self._flow_events(cfg, deletes=False)
        return self._read_incremental(cfg, start_offset or {}, flow, events)

    def read_table_deletes(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        cfg = self._config(table_name, table_options)
        flow, events = self._flow_events(cfg, deletes=True)
        return self._read_incremental(cfg, start_offset or {}, flow, events)

    def read_table_range(self, table_name: str, start_offset: dict, end_offset: dict,
                         table_options: dict[str, str], deletes: bool = False) -> Iterator[dict]:
        """Re-read exactly the batch ``(start_offset, end_offset]``.

        Used by the stream reader of :class:`MongodbDataSource` (``__init__.py``)
        when Spark replays a batch that was planned but not committed (after a
        restart). Change events would come out the same without it: a batch is
        bounded by the ``until`` token in its start offset, so the generic
        reader's ``read(start_offset)`` returns the same events. What this adds
        is the replay of a snapshot page by its ``_id`` range.

        Only the wheel path uses this: ``register(spark, "mongodb")`` loads the
        merged single-file source, which registers the generic ``LakeflowSource``,
        so replays there go through the generic reader (see the README, Limitations).
        """
        cfg = self._config(table_name, table_options)
        if cfg.ingestion_type == "snapshot":
            return self._read_full_snapshot(cfg)
        flow, events = self._flow_events(cfg, deletes=deletes)
        records, _ = self._read_incremental(cfg, start_offset or {}, flow, events, end=end_offset)
        return records

    @staticmethod
    def _flow_events(cfg: _TableConfig, deletes: bool) -> tuple[str, tuple[str, ...]]:
        """The flow name and the change events it reads (also used by replays)."""
        if deletes:
            return "delete", DELETE_EVENTS
        return "upsert", UPSERT_EVENTS + (DELETE_EVENTS if cfg.ingestion_type == "append" else ())

    def _read_incremental(self, cfg: _TableConfig, start: dict, flow: str,
                          events: tuple[str, ...],
                          end: Optional[dict] = None) -> tuple[Iterator[dict], dict]:
        if not start:
            if end is not None:
                # Replay of the first batch: it read the first snapshot page
                # from the token in its end offset (upsert flow, snapshot mode).
                self._check_offset(cfg, end)
                first = self._first_snapshot_start(cfg, flow, end)
                if first is None:
                    return iter([]), end
                return self._read_snapshot_page(cfg, first, end)
            initial = self._initial_offset(cfg, flow)
            if initial["phase"] == "snapshot":
                # Read the first page right away instead of returning an
                # empty first batch.
                return self._read_snapshot_page(cfg, initial)
            return iter([]), initial
        self._check_offset(cfg, start)
        if start["phase"] == "snapshot":
            return self._read_snapshot_page(cfg, start, end)
        return self._read_stream(cfg, start, flow, events, end)

    def _first_snapshot_start(self, cfg: _TableConfig, flow: str, end: dict) -> Optional[dict]:
        """The start offset the first batch used internally, rebuilt from its end."""
        # Decided from the offset alone: the table options may have changed
        # (e.g. start_mode) since the batch was planned.
        if flow != "upsert" or not end.get("token"):
            return None
        if end.get("phase") != "snapshot" and "snapshot_last_id" not in end:
            return None
        return self._offset(cfg, "snapshot", end["token"], last_id=None,
                            snap_at=end.get("snap_at"))

    def _check_offset(self, cfg: _TableConfig, offset: dict) -> None:
        if offset.get("v") != OFFSET_VERSION:
            raise ValueError(f"unsupported offset version in {offset!r}; run a full refresh")
        if offset.get("ns") != cfg.namespace:
            raise ValueError(
                f"offset belongs to '{offset.get('ns')}' but the table now reads '{cfg.namespace}'. "
                "Changing the source collection of a table needs a full refresh."
            )

    def _offset(self, cfg: _TableConfig, phase: str, token: str, **extra: Any) -> dict:
        if phase == "stream":
            # The time the token was last known to be current: an idle poll
            # moves the token forward only idle_advance_seconds after it.
            extra.setdefault("at", self._now().time)
        return {"v": OFFSET_VERSION, "ns": cfg.namespace, "phase": phase, "token": token, **extra}

    def _current_token(self, cfg: _TableConfig) -> str:
        """A resume token for 'now', without consuming any event.

        The stream matches nothing, so the token returned is the server's
        post-batch resume token: every change up to it has been scanned and
        none was skipped by consuming it here.
        """
        import pymongo.errors  # pylint: disable=import-outside-toplevel

        try:
            with self._collection(cfg).watch(pipeline=[{"$match": {"_lakeflow_never": True}}],
                                             max_await_time_ms=1) as stream:
                stream.try_next()
                return token_data(stream.resume_token)
        except pymongo.errors.OperationFailure as exc:
            if exc.code == CHANGE_STREAM_NOT_SUPPORTED:
                raise RuntimeError(
                    "Change streams need a replica set or a sharded cluster; standalone servers "
                    "are not supported. Use ingestion_type=snapshot for a standalone server."
                ) from exc
            raise

    def _initial_offset(self, cfg: _TableConfig, flow: str) -> dict:
        if cfg.start_mode == "timestamp":
            # Resolved by the first stream read (start_at_operation_time).
            start_at = int(float(cfg.start_at_operation_time))
            return self._offset(cfg, "stream", None, start_at=start_at)
        if flow == "delete":
            # The delete flow is a separate stream that starts slightly after the
            # upsert flow takes its snapshot token. Start it a little in the past:
            # deletes older than the snapshot carry a smaller sequence than the
            # snapshot rows, so apply_changes ignores them, and none in the gap
            # between the two flows is lost.
            if cfg.delete_lookback == 0:
                return self._offset(cfg, "stream", self._current_token(cfg))
            now = self._now()
            start_at = max(now.time - cfg.delete_lookback, 1)
            return self._offset(cfg, "stream", None, start_at=start_at,
                                lookback=True)
        token = self._current_token(cfg)
        if cfg.start_mode == "latest":
            return self._offset(cfg, "stream", token)
        # The snapshot's start time is kept in the offsets so that every
        # snapshot row carries the same "as of" time, also on a replay.
        return self._offset(cfg, "snapshot", token, last_id=None, snap_at=int(time.time()))

    def _read_snapshot_page(self, cfg: _TableConfig, start: dict,
                            end: Optional[dict] = None) -> tuple[Iterator[dict], dict]:
        limit = min(cfg.max_records, cfg.snapshot_batch_size)
        conditions = []
        if start.get("last_id") is not None:
            last = loads(start["last_id"], CANONICAL)
            # $expr compares across BSON types in MongoDB's sort order, so a
            # collection whose _id mixes ObjectId, strings and numbers is paged
            # without skipping a type (a plain {$gt} only matches the same type).
            conditions.append({"$gt": ["$_id", {"$literal": last}]})
        if end is not None:
            # Replay: stop at the last _id of the original page (also for the
            # final page, whose end offset is already in the stream phase).
            end_id = (end.get("last_id") if end.get("phase") == "snapshot"
                      else end.get("snapshot_last_id"))
            if end_id is None:
                return iter([]), end
            conditions.append({"$lte": ["$_id", {"$literal": loads(end_id, CANONICAL)}]})
            limit = 0
        query = {"$expr": {"$and": conditions}} if conditions else {}
        docs = self._guard_decode(
            cfg, lambda: list(self._collection(cfg).find(query).sort("_id", 1).limit(limit))
        )
        snap_at = start.get("snap_at")
        if end is not None:
            return iter([self._snapshot_row(cfg, d, start["token"], snap_at) for d in docs]), end
        rows = [self._snapshot_row(cfg, d, start["token"], snap_at) for d in docs]
        if len(docs) < limit:
            # Snapshot done: stream from the token taken before the snapshot began.
            # The last _id is kept so that a replay of this page can stop there.
            final_id = dumps(docs[-1]["_id"], CANONICAL) if docs else start.get("last_id")
            return iter(rows), self._offset(cfg, "stream", start["token"],
                                            snapshot_last_id=final_id, snap_at=snap_at)
        last_id = dumps(docs[-1]["_id"], CANONICAL)
        return iter(rows), self._offset(cfg, "snapshot", start["token"], last_id=last_id,
                                        snap_at=snap_at)

    def _read_full_snapshot(self, cfg: _TableConfig) -> Iterator[dict]:
        # apply_changes_from_snapshot does not order by _cdc_sequence, and this
        # mode must work without change streams (standalone servers, users
        # without the changeStream privilege), so no resume token is taken.
        # apply_changes_from_snapshot also compares whole rows, so the rows of an
        # unchanged document must be equal on every read: no snapshot time.
        token = SNAPSHOT_SEQUENCE
        snap_at = None
        cursor = self._collection(cfg).find({}).sort("_id", 1).batch_size(cfg.snapshot_batch_size)
        try:
            for doc in cursor:
                yield self._snapshot_row(cfg, doc, token, snap_at)
        except decode_errors() as exc:
            raise self._decode_error(cfg, exc) from exc

    def _snapshot_row(self, cfg: _TableConfig, doc: dict, token: str,
                      snap_at: Optional[int]) -> dict:
        # Snapshot rows have no change event. In the snapshot phase of the
        # incremental types their times are the time the snapshot started (the
        # document is as of that time or later); with ingestion_type=snapshot
        # they are null, so that the rows of unchanged documents stay equal.
        as_of = datetime.fromtimestamp(snap_at, tz=timezone.utc) if snap_at else None
        return {
            "_id": encode_id(doc["_id"]),
            "document": dumps(doc),
            "_cdc_operation": "snapshot",
            "_cdc_sequence": token,
            "_cdc_cluster_time": as_of,
            "_cdc_wall_time": as_of,
            "_cdc_namespace": cfg.namespace,
        }

    def _read_stream(self, cfg: _TableConfig, start: dict, flow: str,
                     events: tuple[str, ...],
                     end: Optional[dict] = None) -> tuple[Iterator[dict], dict]:
        """Read one micro-batch of change events after ``start``.

        With ``end`` (a replay of a batch that was planned but not committed),
        read exactly the events up to and including ``end``, so the replayed
        batch has the same rows as the original one.
        """
        import pymongo.errors  # pylint: disable=import-outside-toplevel

        if end is not None and (end.get("phase") != "stream" or not end.get("token")
                                or end.get("idle") or end.get("token") == start.get("token")):
            return iter([]), end  # the batch had no events
        cap_key = (cfg.namespace, flow)
        if end is not None:
            return self._replay_stream(cfg, start, flow, events, end)
        cap = self._cap_tokens.get(cap_key)
        if cap is None:
            # Read only changes that existed when this trigger started, so that
            # Trigger.AvailableNow terminates even under constant writes.
            cap = self._cap_tokens[cap_key] = self._current_token(cfg)
        # The batch read from ``start`` holds the events of this flow in
        # (token, until]. ``until`` is the token of an event of this flow that
        # existed when the offset was made (found by reading ahead at most
        # max_records_per_batch events), so reading from ``start`` again (the
        # generic reader's replay) returns the same events, and the window ends
        # when that event is read. The window is always read to its end: the
        # batch size option may have changed since the batch was planned.
        until = start.get("until")
        token = start.get("token")
        # Done only when the start is known to be at or past the end: tokens that
        # cannot be ordered (other version, same cluster time) leave a window to read.
        reached = until is None or (token is not None
                                    and (token == until or token_after(token, until)))

        rows: list[dict] = []
        last_token: Optional[str] = None
        ahead: list[str] = []  # tokens of the events after the window, up to the cap
        past_cap = False
        pbrt: Optional[str] = None
        progress = _Progress(token)
        try:
            with self._collection(cfg).watch(**self._watch_kwargs(cfg, start, flow, events)) \
                    as stream:
                while not reached:
                    event = stream.try_next()
                    if event is None:
                        reached = self._window_scanned(stream, until, progress, cfg, flow)
                        continue  # the server is still scanning the oplog
                    event_token = token_data(event["_id"])
                    progress.event(event_token)
                    self._check_ordered(cfg, flow, event_token, until)
                    if token_after(event_token, until):  # the end event is gone (rare)
                        reached = True
                        past_cap = not self._look_ahead_event(event_token, cap, ahead)
                        break
                    self._raise_if_terminal(cfg, event)
                    last_token = event_token
                    row = self._change_row(cfg, event, flow)
                    if row is not None:
                        rows.append(row)
                    reached = event_token == until
                if reached:
                    # Find the end of the next window: the events that follow, up to
                    # the cap and at most one batch. This only decides how far the
                    # next batch reads; stopping early only delays changes.
                    past_cap, pbrt = self._look_ahead(stream, cfg, cap, ahead, past_cap)
        except pymongo.errors.OperationFailure as exc:
            return iter([]), self._stream_failure(cfg, start, flow, exc)
        except decode_errors() as exc:
            raise self._decode_error(cfg, exc) from exc

        if last_token is not None:
            self._idle_advanced[cap_key] = False
            return iter(rows), self._offset(cfg, "stream", last_token,
                                            until=ahead[-1] if ahead else None)
        if ahead:
            # Nothing of this flow in the window, and changes up to the cap follow:
            # an empty batch that sets the window to them.
            self._idle_advanced[cap_key] = False
            # A position given as a time stays a time until its first event is read.
            # (Not ``lookback``: the start is known to be in the oplog now, and losing
            # it while a window is planned must fail, not move the start.)
            extra = {k: v for k, v in start.items() if k in ("start_at", "start_at_inc")}
            return iter([]), self._offset(cfg, "stream", token, until=ahead[-1], idle=True,
                                          **extra)
        return self._empty_poll(cfg, start, cap_key, not past_cap, pbrt)

    @staticmethod
    def _check_ordered(cfg: _TableConfig, flow: str, event_token: str, end_token: str) -> None:
        """Fail when an event cannot be placed before or after the end of its batch.

        That happens only when a MongoDB upgrade changed the resume token version
        within one cluster time (for example inside a transaction) while a batch
        was planned: the batch's end cannot be found again, and reading on could
        return events of the next batch.
        """
        if not tokens_ordered(event_token, end_token):
            raise RuntimeError(
                f"The change stream of {cfg.namespace} ({flow} flow) returned an event that "
                "cannot be ordered against the end of its batch: the resume token version "
                "changed (a MongoDB upgrade) within one cluster time. Run a full refresh of "
                "this table."
            )

    @staticmethod
    def _window_scanned(stream, until: str, progress: _Progress, cfg: _TableConfig,
                        flow: str) -> bool:
        """After an empty batch inside a window: whether the window is complete."""
        if token_after(token_data(stream.resume_token), until):
            # Scanned past the end without returning the end event (it no longer
            # matches this flow): every event of the window has been returned.
            return True
        stop = progress.empty_batch(stream)
        if stop:
            # Returning fewer events than the window holds would make a replay
            # return more; fail so that the batch is retried.
            raise RuntimeError(
                f"Reading {cfg.namespace} ({flow} flow) stopped before the end of its batch: "
                f"{stop}. The batch will be retried."
            )
        return False

    def _look_ahead(self, stream, cfg: _TableConfig, cap: str, ahead: list[str],
                    past_cap: bool) -> tuple[bool, Optional[str]]:
        """Collect the tokens of the events after the window, up to the cap and one batch."""
        pbrt: Optional[str] = None
        stalled_at: Optional[str] = None
        while not past_cap and len(ahead) < cfg.max_records:
            event = stream.try_next()
            if event is None:
                pbrt = token_data(stream.resume_token)
                if (pbrt is None or pbrt == cap or token_after(pbrt, cap) or pbrt == stalled_at
                        or not stream.alive):
                    break  # up to the cap, or no progress: the end of the oplog for now
                stalled_at = pbrt
                continue
            past_cap = not self._look_ahead_event(token_data(event["_id"]), cap, ahead)
        return past_cap, pbrt

    @staticmethod
    def _look_ahead_event(event_token: str, cap: str, ahead: list[str]) -> bool:
        """Record an event after the window; False when it is newer than the cap."""
        if token_after(event_token, cap):
            return False
        ahead.append(event_token)
        return True

    def _replay_stream(self, cfg: _TableConfig, start: dict, flow: str,
                       events: tuple[str, ...], end: dict) -> tuple[Iterator[dict], dict]:
        """Read exactly the events up to and including ``end`` (a replayed batch)."""
        import pymongo.errors  # pylint: disable=import-outside-toplevel

        rows: list[dict] = []
        reached_end = False
        stop: Optional[str] = None
        progress = _Progress(start.get("token"))
        try:
            with self._collection(cfg).watch(**self._watch_kwargs(cfg, start, flow, events)) \
                    as stream:
                while True:
                    event = stream.try_next()
                    if event is None:
                        if token_after(token_data(stream.resume_token), end["token"]):
                            reached_end = True  # scanned past `end`: every event up to it is read
                            break
                        stop = progress.empty_batch(stream)
                        if stop is None:
                            # An empty batch only means the server is still
                            # scanning; the events up to `end` exist, keep polling.
                            continue
                        break
                    token = token_data(event["_id"])
                    progress.event(token)
                    self._check_ordered(cfg, flow, token, end["token"])
                    if token_after(token, end["token"]):
                        reached_end = True  # `end` itself matched no event of this flow
                        break
                    self._raise_if_terminal(cfg, event)
                    row = self._change_row(cfg, event, flow)
                    if row is not None:
                        rows.append(row)
                    if token == end["token"]:
                        reached_end = True
                        break
        except pymongo.errors.OperationFailure as exc:
            return iter([]), self._stream_failure(cfg, start, flow, exc, replay=True)
        except decode_errors() as exc:
            raise self._decode_error(cfg, exc) from exc
        if not reached_end:
            # Returning a partial batch would let Spark commit `end` and skip the
            # rest of it; fail so that the batch is replayed again.
            raise RuntimeError(
                f"Replaying a batch of {cfg.namespace} ({flow} flow) stopped before its end "
                f"offset: {stop}. The batch will be retried."
            )
        return iter(rows), end

    def _stream_failure(self, cfg: _TableConfig, start: dict, flow: str, exc: Exception,
                        replay: bool = False) -> dict:
        """Handle a change stream error: a new start for the delete flow, or raise.

        A replay never moves its start: that would return an empty batch that
        Spark could commit, dropping the events of the original batch.
        """
        code = getattr(exc, "code", None)
        if (code == CHANGE_STREAM_HISTORY_LOST and not replay and not start.get("token")
                and start.get("lookback") and not start.get("until")):
            return self._oldest_available_start(cfg, start, flow)
        if code in (CHANGE_STREAM_HISTORY_LOST, CHANGE_STREAM_FATAL_ERROR):
            raise RuntimeError(
                f"The change stream position of {cfg.namespace} ({flow} flow) is no longer in "
                "the oplog (the pipeline was stopped longer than the oplog window). Run a full "
                "refresh of this table to take a new snapshot, and consider a larger oplog."
            ) from exc
        raise exc

    @staticmethod
    def _watch_kwargs(cfg: _TableConfig, start: dict, flow: str,
                      events: tuple[str, ...]) -> dict[str, Any]:
        pipeline = [{"$match": {"operationType": {"$in": list(events + TERMINAL_EVENTS)}}}]
        kwargs: dict[str, Any] = {
            "pipeline": pipeline,
            "max_await_time_ms": cfg.max_await_ms,
            "batch_size": min(cfg.max_records, 1000),
        }
        if start.get("token"):
            kwargs["resume_after"] = {"_data": start["token"]}
        else:
            kwargs["start_at_operation_time"] = bson_timestamp(int(start["start_at"]),
                                                          int(start.get("start_at_inc", 0)))
        if flow == "upsert":
            kwargs["full_document"] = cfg.full_document
        return kwargs

    def _empty_poll(self, cfg: _TableConfig, start: dict, cap_key: tuple[str, str],
                    drained: bool, pbrt: Optional[str]) -> tuple[Iterator[dict], dict]:
        """No event of this flow up to the cap: decide the offset to report."""
        # Take a new cap on the next poll (continuous mode) and report "no more
        # data" for this one.
        now = self._now()
        self._cap_tokens.pop(cap_key, None)
        if not (drained and pbrt):
            return iter([]), start
        if not start.get("token"):
            # A position given as a time is turned into a token once it is read.
            return iter([]), self._offset(cfg, "stream", pbrt, at=now.time, idle=True)
        # On an idle collection, move the stored token forward every
        # idle_advance_seconds so that it does not fall behind the oplog window.
        # Never on two polls in a row of this reader: the poll after an advance
        # returns the same offset, which ends Trigger.AvailableNow.
        idle_for = now.time - start.get("at", 0)
        advanced_last_poll = self._idle_advanced.get(cap_key, False)
        self._idle_advanced[cap_key] = False
        if (cfg.idle_advance and not advanced_last_poll and token_after(pbrt, start["token"])
                and idle_for >= cfg.idle_advance):
            self._idle_advanced[cap_key] = True
            return iter([]), self._offset(cfg, "stream", pbrt, at=now.time, idle=True)
        return iter([]), start

    def _readable_from(self, cfg: _TableConfig, ts: Timestamp) -> bool:
        """Whether a change stream can start at cluster time ``ts``."""
        import pymongo.errors  # pylint: disable=import-outside-toplevel

        try:
            with self._collection(cfg).watch(start_at_operation_time=ts,
                                             pipeline=[{"$match": {"_lakeflow_never": True}}],
                                             max_await_time_ms=1) as stream:
                stream.try_next()
            return True
        except pymongo.errors.OperationFailure as exc:
            if exc.code != CHANGE_STREAM_HISTORY_LOST:
                raise
            return False

    def _oldest_available_start(self, cfg: _TableConfig, start: dict, flow: str) -> dict:
        """The look-back start is older than the oplog: find the oldest start that works.

        Jumping to "now" would skip deletes that are still in the oplog, so the
        oldest readable cluster time is found by bisection between the failed
        start and now: first the second, then the increment within it (the
        oplog can start in the middle of a second). Fails when the oplog holds
        less than ``MIN_LOOKBACK_SECONDS``.
        """
        low, high = int(start["start_at"]), self._now().time
        while high - low > 1:
            mid = (low + high) // 2
            if self._readable_from(cfg, bson_timestamp(mid, 0)):
                high = mid
            else:
                low = mid
        start_ts = bson_timestamp(high, 0)
        # Second `low` failed at increment 0; the oplog may still hold its tail.
        if self._readable_from(cfg, bson_timestamp(low, MAX_INCREMENT)):
            bad, good = 0, MAX_INCREMENT
            while good - bad > 1:
                mid = (bad + good) // 2
                if self._readable_from(cfg, bson_timestamp(low, mid)):
                    good = mid
                else:
                    bad = mid
            start_ts = bson_timestamp(low, good)
        if self._now().time - start_ts.time < MIN_LOOKBACK_SECONDS:
            raise RuntimeError(
                f"The oplog of {cfg.namespace} does not reach back even {MIN_LOOKBACK_SECONDS} "
                f"seconds, so the {flow} flow cannot start without missing changes."
            )
        LOGGER.warning(
            "The %s flow of %s was to start %s seconds back, but the oplog starts later; "
            "starting at the oldest readable cluster time %s instead.",
            flow, cfg.namespace, self._now().time - int(start["start_at"]), start_ts)
        return self._offset(cfg, "stream", None, start_at=start_ts.time, start_at_inc=start_ts.inc)

    @staticmethod
    def _raise_if_terminal(cfg: _TableConfig, event: dict) -> None:
        op = event.get("operationType")
        if op in TERMINAL_EVENTS:
            raise RuntimeError(
                f"The change stream of {cfg.namespace} ended with a '{op}' event (the collection "
                "was dropped or renamed). Run a full refresh after the collection is recreated."
            )

    def _change_row(self, cfg: _TableConfig, event: dict, flow: str) -> Optional[dict]:
        op = event["operationType"]
        key = event.get("documentKey") or {}
        if "_id" not in key:
            return None
        document = None
        if op != "delete":
            full = event.get("fullDocument")
            if full is None and cfg.full_document != "updateLookup" and flow == "upsert":
                # whenAvailable: the post-image can be missing (for example expired
                # by expireAfterSeconds). Fall back to the current document rather
                # than dropping the change; `required` makes the server fail instead.
                # The change stream of this client is still open: do not
                # replace the client here (see _get_client).
                full = self._collection(cfg, refresh=False).find_one({"_id": key["_id"]})
            if full is not None:
                document = dumps(full)
            elif cfg.ingestion_type != "append":
                # updateLookup found nothing: the document was deleted after this
                # update. The delete event that follows removes the row.
                return None
            # In append mode the event is kept as a change-log entry; the
            # document is null because it no longer exists.
        return {
            "_id": encode_id(key["_id"]),
            "document": document if flow == "upsert" else None,
            "_cdc_operation": op,
            "_cdc_sequence": token_data(event["_id"]),
            "_cdc_cluster_time": timestamp_to_datetime(event.get("clusterTime")),
            "_cdc_wall_time": to_utc(event.get("wallTime")),
            "_cdc_namespace": cfg.namespace,
        }

    def _guard_decode(self, cfg: _TableConfig, fn):
        try:
            return fn()
        except decode_errors() as exc:
            raise self._decode_error(cfg, exc) from exc

    @staticmethod
    def _decode_error(cfg: _TableConfig, exc: Exception) -> RuntimeError:
        return RuntimeError(
            f"A document in {cfg.namespace} contains a string that is not valid UTF-8 ({exc}). "
            "Fix the data, or set the connection parameter unicode_decode_error_handler=replace "
            "to ingest it with U+FFFD replacement characters."
        )
