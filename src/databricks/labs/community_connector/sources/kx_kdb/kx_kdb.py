"""Lakeflow community connector for KX KDB HDB files."""

from __future__ import annotations

import logging
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor
from itertools import chain
from pathlib import Path
from typing import Iterator, Sequence

from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsPartitionedStream,
)
from databricks.labs.community_connector.sources.kx_kdb.filesystem import (
    discover_table_partitions,
    discover_tables,
    hdb_child_path,
    latest_table_partition,
    normalize_partition_date,
    partition_last_modified,
    resolve_table_directory_name,
    scan_partition_table,
    table_partition_exists,
)
from databricks.labs.community_connector.sources.kx_kdb.runtime import (
    KDBX_LICENSE_FILE_PATH_OPTION,
    KDBX_LICENSE_KIND_OPTION,
    KDBX_OFFLINE_BUNDLE_PATH_OPTION,
    KDBX_OFFLINE_BUNDLE_SHA256_OPTION,
    UNSUPPORTED_BOOTSTRAP_OPTIONS,
    build_runtime_config,
)
from databricks.labs.community_connector.sources.kx_kdb.schema import (
    columns_to_spark_schema,
    infer_schema_from_partition,
)
from databricks.labs.community_connector.sources.kx_kdb.sym_reader import (
    PartitionShape,
    probe_partition_shape,
    read_kdb_row_range,
    read_partition_shape,
)

logger = logging.getLogger(__name__)

DEFAULT_MAX_DATES_PER_BATCH = 1000
DEFAULT_MAX_TASKS_PER_BATCH = 5000
DEFAULT_MAX_ROWS_PER_TASK = 1_000_000
# Each date probe is a few FUSE round trips; threads overlap them.
_PROBE_THREADS = 16
_MISSING_COLUMN_POLICIES = ("fail", "null")
_MISSING_TABLE_POLICIES = ("fail", "skip")
# An incomplete newest date whose files have not changed for this long is
# logged as a warning: its writer has probably stopped.
_STALE_DATE_SECONDS = 24 * 60 * 60
# The connection parameters in connector_spec.yaml. A managed pipeline lets a
# table option fill one that the connection leaves unset, and merged options
# cannot show where a key came from. read_table_metadata rejects them where it
# gets the table options alone (ingest.py pipelines).
_CONNECTION_OPTIONS = (
    "hdb_root_path",
    "license_volume_path",
    KDBX_LICENSE_FILE_PATH_OPTION,
    KDBX_LICENSE_KIND_OPTION,
    KDBX_OFFLINE_BUNDLE_PATH_OPTION,
    KDBX_OFFLINE_BUNDLE_SHA256_OPTION,
    "discovery_sample_dates",
)


class KxKdbLakeflowConnect(LakeflowConnect, SupportsPartitionedStream):
    """Read immutable KDB HDB date partitions through the Lakeflow connector APIs.

    Connection and table options arrive merged in ``options`` and in every
    read call, so those calls cannot tell where a key came from. On managed
    ingestion a value set on the connection wins over a table option of the
    same name, but a table option can fill a connection option that the
    connection leaves unset. ``read_table_metadata`` rejects connection and
    bootstrap keys when it receives table options alone, as in ``ingest.py``
    pipelines. KDB-X setup also reads only files inside the Unity Catalog
    Volume of
    ``license_volume_path`` and rejects unsupported bootstrap keys (see
    ``build_runtime_config``).
    """

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.hdb_root_path = self._required_absolute_path_option("hdb_root_path")
        self._required_absolute_path_option("license_volume_path")
        # The runtime config is built on the driver and travels with the
        # serialized connector object to executors.
        self.runtime_config = build_runtime_config(self.options)
        self.discovery_sample_dates = _int_option(
            self.options, "discovery_sample_dates", 0, minimum=0
        )
        self._schema_cache: dict[str, StructType] = {}
        self._column_cache: dict[str, list[dict]] = {}
        self._table_dir_cache: dict[str, str] = {}
        self._shape_cache: dict[tuple[str, str, bool], PartitionShape] = {}
        self._unread_columns_logged: set[str] = set()

    def list_tables(self) -> list[str]:
        return discover_tables(self.hdb_root_path, self.discovery_sample_dates)

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table_options(table_options)
        cache_key = table_name.lower()
        if cache_key not in self._schema_cache:
            self._schema_cache[cache_key] = columns_to_spark_schema(
                self._column_defs(table_name, table_options)
            )
        return self._schema_cache[cache_key]

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        # Options are case-insensitive (pyspark.sql.datasource), so compare in lower case.
        reserved = {key.lower() for key in (*_CONNECTION_OPTIONS, *UNSUPPORTED_BOOTSTRAP_OPTIONS)}
        connection_keys = sorted(key for key in table_options if str(key).lower() in reserved)
        if connection_keys:
            raise ValueError(
                f"Table {table_name!r} sets connection options {connection_keys} in its "
                "table options. Set them on the Unity Catalog connection instead."
            )
        self._actual_table_name(table_name)
        self._validate_table_options(table_options)
        return {"primary_keys": None, "cursor_field": None, "ingestion_type": "append"}

    def read_table(
        self,
        table_name: str,
        start_offset: dict | None,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict | None]:
        if start_offset is None:
            # A batch read, not a micro-batch: read every complete date.
            partitions = self.get_partitions(table_name, table_options)
            end_offset = {"date_partition": partitions[-1]["date_partition"]} if partitions else {}
        else:
            end_offset = self.latest_offset(table_name, table_options, start_offset)
            if end_offset == start_offset:
                return iter(()), start_offset
            partitions = self.get_partitions(table_name, table_options, start_offset, end_offset)
        records = chain.from_iterable(
            self.read_partition(table_name, partition, table_options) for partition in partitions
        )
        return records, end_offset

    def latest_offset(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
    ) -> dict:
        admitted = self._admitted_partitions(table_name, table_options, start_offset, capped=True)
        if not admitted:
            return dict(start_offset or {})
        return {"date_partition": admitted[-1]}

    def get_partitions(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
        end_offset: dict | None = None,
    ) -> Sequence[dict]:
        if start_offset is None and end_offset is None:
            selected = self._admitted_partitions(table_name, table_options, None, capped=False)
        else:
            self._validate_table_options(table_options)
            end_partition = normalize_partition_date((end_offset or {}).get("date_partition"))
            if not end_partition:
                return []
            start_partition = normalize_partition_date((start_offset or {}).get("date_partition"))
            selected = [
                partition
                for partition in self._available_partitions(table_name, table_options)
                if (start_partition is None or partition > start_partition)
                and partition <= end_partition
            ]
        if not selected:
            return []

        max_rows = self._max_rows_per_task(table_options)
        min_age = self._min_partition_age_seconds(table_options)
        allow_missing = self._allow_missing_columns(table_options)
        skip_missing_tables = self._skip_missing_tables(table_options)
        newest = latest_table_partition(self.hdb_root_path, table_name)
        shapes = self._partition_shapes(
            table_name, selected, newest, min_age, allow_missing, skip_missing_tables
        )
        descriptors: list[dict] = []
        total_rows = 0
        for partition in selected:
            shape = shapes[partition]
            if not shape.complete:
                raise RuntimeError(
                    f"KX KDB table {table_name!r} date {partition} is in this batch but "
                    f"is no longer complete: {shape.reason}."
                )
            descriptors.extend(_row_ranges(partition, shape.row_count, max_rows))
            total_rows += shape.row_count
        logger.info(
            "KX KDB partition plan table=%s dates=%s first=%s last=%s rows=%s tasks=%s",
            table_name,
            len(selected),
            selected[0],
            selected[-1],
            total_rows,
            len(descriptors),
        )
        return descriptors

    def read_partition(
        self,
        table_name: str,
        partition: dict,
        table_options: dict[str, str],
    ) -> Iterator[dict]:
        date_partition = normalize_partition_date(partition.get("date_partition"))
        if not date_partition:
            return iter(())
        self._validate_table_options(table_options)
        try:
            row_offset = int(partition["row_offset"])
            row_count = int(partition["row_count"])
            total_rows = int(partition["total_rows"])
        except (KeyError, TypeError, ValueError):
            raise ValueError(
                "KX KDB partition descriptors must contain integer 'row_offset', "
                "'row_count', and 'total_rows'."
            ) from None
        return read_kdb_row_range(
            hdb_root_path=self.hdb_root_path,
            kdb_table_name=self._actual_table_name(table_name),
            date_partition=date_partition,
            row_offset=row_offset,
            row_count=row_count,
            total_rows=total_rows,
            runtime_config=self.runtime_config,
            column_defs=self._column_defs(table_name, table_options),
            allow_missing_columns=self._allow_missing_columns(table_options),
        )

    def _admitted_partitions(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None,
        *,
        capped: bool,
    ) -> list[str]:
        """Return the complete dates after ``start_offset``, in order.

        Admission stops before the table's newest date while that date is
        still being written, and before any date changed within
        ``min_partition_age_minutes``. Any other incomplete date ends a capped
        batch just before it, so the dates before it are committed, and fails
        once it is the first date to admit; the offset never moves past a date
        that has not been read. With ``capped``, admission also stops at
        ``max_dates_per_batch`` dates or ``max_tasks_per_batch`` tasks; the
        first date is always admitted.
        """
        self._validate_table_options(table_options)
        start_partition = normalize_partition_date((start_offset or {}).get("date_partition"))
        candidates = [
            partition
            for partition in self._available_partitions(table_name, table_options)
            if start_partition is None or partition > start_partition
        ]
        if not candidates:
            return []

        newest = latest_table_partition(self.hdb_root_path, table_name)
        max_dates = _int_option(
            table_options, "max_dates_per_batch", DEFAULT_MAX_DATES_PER_BATCH, minimum=1
        )
        max_tasks = _int_option(
            table_options, "max_tasks_per_batch", DEFAULT_MAX_TASKS_PER_BATCH, minimum=1
        )
        max_rows = self._max_rows_per_task(table_options)
        min_age = self._min_partition_age_seconds(table_options)
        allow_missing = self._allow_missing_columns(table_options)
        skip_missing_tables = self._skip_missing_tables(table_options)

        if capped:
            candidates = candidates[:max_dates]
        shapes = self._partition_shapes(
            table_name, candidates, newest, min_age, allow_missing, skip_missing_tables
        )

        admitted: list[str] = []
        tasks = 0
        for partition in candidates:
            shape = shapes[partition]
            if not shape.complete:
                if partition == newest or shape.recent:
                    self._log_waiting_date(table_name, partition, shape)
                    break
                if capped and admitted:
                    logger.warning(
                        "KX KDB table=%s ends this batch before incomplete date %s: %s",
                        table_name,
                        partition,
                        shape.reason,
                    )
                    break
                if not shape.present:
                    raise RuntimeError(
                        f"KX KDB table {table_name!r} date {partition} {shape.reason}."
                    )
                raise RuntimeError(
                    f"KX KDB table {table_name!r} date {partition} is incomplete: "
                    f"{shape.reason}. Only the newest date of a table may still be "
                    "in progress. Repair the partition (for a missing column, "
                    "dbmaint's addcol fills it with nulls), or set the table option "
                    "missing_columns to 'null' to read missing columns of older "
                    "dates as nulls."
                )
            if shape.missing_columns:
                logger.warning(
                    "KX KDB table=%s date %s has no files for columns %s; reading them "
                    "as nulls because missing_columns is 'null'.",
                    table_name,
                    partition,
                    list(shape.missing_columns),
                )
            self._warn_unread_columns(table_name, table_options, partition, shape)
            date_tasks = math.ceil(shape.row_count / max_rows)
            if capped and admitted and tasks + date_tasks > max_tasks:
                break
            admitted.append(partition)
            tasks += date_tasks

        if capped and tasks > max_tasks:
            logger.warning(
                "KX KDB table=%s date %s alone needs %s tasks, more than "
                "max_tasks_per_batch=%s; raise max_rows_per_task to reduce it.",
                table_name,
                admitted[0],
                tasks,
                max_tasks,
            )
        skipped = [partition for partition in admitted if not shapes[partition].present]
        if skipped:
            # These dates are never read again, so a later gap in the target can be traced here.
            logger.warning(
                "KX KDB table=%s admitted %s dates without the table directory as empty "
                "because missing_tables is 'skip'; they are not read later. first=%s last=%s",
                table_name,
                len(skipped),
                skipped[0],
                skipped[-1],
            )
        if admitted:
            logger.info(
                "KX KDB admission table=%s start=%s dates=%s first=%s last=%s tasks=%s",
                table_name,
                start_partition,
                len(admitted),
                admitted[0],
                admitted[-1],
                tasks,
            )
        return admitted

    def _log_waiting_date(self, table_name: str, partition: str, shape: PartitionShape) -> None:
        """Log a date the batch waits for, as a warning once its files are a day old."""
        idle_seconds = 0.0
        if not shape.recent:
            actual_name = self._actual_table_name(table_name)
            entries = scan_partition_table(self.hdb_root_path, partition, actual_name)
            if entries:
                idle_seconds = time.time() - partition_last_modified(entries)
            elif entries is not None:
                # A writer that stopped right after mkdir leaves no files to date.
                table_path = hdb_child_path(self.hdb_root_path, partition, actual_name)
                idle_seconds = time.time() - os.stat(table_path).st_mtime
        if idle_seconds >= _STALE_DATE_SECONDS:
            logger.warning(
                "KX KDB table=%s date %s is still incomplete and its files have not "
                "changed for %.0f hours; nothing after it is admitted: %s",
                table_name,
                partition,
                idle_seconds / 3600,
                shape.reason,
            )
            return
        logger.info(
            "KX KDB table=%s is waiting for date %s to finish writing: %s",
            table_name,
            partition,
            shape.reason,
        )

    def _warn_unread_columns(
        self,
        table_name: str,
        table_options: dict[str, str],
        partition: str,
        shape: PartitionShape,
    ) -> None:
        """Log once per table when a date lists ``.d`` columns that the schema lacks."""
        if not shape.columns or table_name.lower() in self._unread_columns_logged:
            return
        schema_names = {column["name"] for column in self._column_defs(table_name, table_options)}
        unread = [column for column in shape.columns if column not in schema_names]
        if unread:
            self._unread_columns_logged.add(table_name.lower())
            logger.warning(
                "KX KDB table=%s date %s has columns %s that are not in the schema "
                "inferred from the first selected date; they are not read.",
                table_name,
                partition,
                unread,
            )

    def _partition_shapes(
        self,
        table_name: str,
        dates: list[str],
        newest: str,
        min_age_seconds: float,
        allow_missing_columns: bool,
        skip_missing_tables: bool,
    ) -> dict[str, PartitionShape]:
        """Return the shape of each date, with the ``missing_tables`` policy applied.

        Older dates are read from their file headers on several threads. The
        newest date, and any date whose files the header reader does not
        recognize, are checked with q one at a time.
        """
        actual_table_name = self._actual_table_name(table_name)
        shapes: dict[str, PartitionShape] = {}
        pending = []
        for date_partition in dates:
            cached = self._shape_cache.get(
                self._shape_key(table_name, date_partition, newest, allow_missing_columns)
            )
            if cached is not None:
                shapes[date_partition] = cached
            elif date_partition != newest:
                pending.append(date_partition)

        def probe(date_partition: str) -> PartitionShape | None:
            return probe_partition_shape(
                hdb_root_path=self.hdb_root_path,
                kdb_table_name=actual_table_name,
                date_partition=date_partition,
                min_age_seconds=min_age_seconds,
                allow_missing_columns=allow_missing_columns,
            )

        if pending:
            with ThreadPoolExecutor(max_workers=min(_PROBE_THREADS, len(pending))) as pool:
                for date_partition, shape in zip(pending, pool.map(probe, pending)):
                    if shape is not None:
                        shapes[date_partition] = self._remember_shape(
                            table_name, date_partition, newest, allow_missing_columns, shape
                        )
        for date_partition in dates:
            if date_partition not in shapes:
                shapes[date_partition] = self._partition_shape(
                    table_name, date_partition, newest, min_age_seconds, allow_missing_columns
                )
        return {
            date_partition: _require_table_directory(
                table_name, date_partition, shapes[date_partition], skip_missing_tables
            )
            for date_partition in dates
        }

    def _partition_shape(
        self,
        table_name: str,
        date_partition: str,
        newest: str,
        min_age_seconds: float,
        allow_missing_columns: bool,
    ) -> PartitionShape:
        is_newest = date_partition == newest
        cache_key = self._shape_key(table_name, date_partition, newest, allow_missing_columns)
        cached = self._shape_cache.get(cache_key)
        if cached is not None:
            return cached
        shape = read_partition_shape(
            hdb_root_path=self.hdb_root_path,
            kdb_table_name=self._actual_table_name(table_name),
            date_partition=date_partition,
            runtime_config=self.runtime_config,
            check_all_columns=is_newest,
            min_age_seconds=min_age_seconds,
            allow_missing_columns=cache_key[2],
        )
        return self._remember_shape(
            table_name, date_partition, newest, allow_missing_columns, shape
        )

    @staticmethod
    def _shape_key(
        table_name: str, date_partition: str, newest: str, allow_missing_columns: bool
    ) -> tuple[str, str, bool]:
        # The newest date may still be written, so its columns stay required.
        allow_missing = allow_missing_columns and date_partition != newest
        return (table_name.lower(), date_partition, allow_missing)

    def _remember_shape(
        self,
        table_name: str,
        date_partition: str,
        newest: str,
        allow_missing_columns: bool,
        shape: PartitionShape,
    ) -> PartitionShape:
        # Older complete dates are immutable. The newest date may still be
        # written, and a sparse date's table directory may still appear, so
        # both are checked again each time.
        if shape.complete and shape.present and date_partition != newest:
            key = self._shape_key(table_name, date_partition, newest, allow_missing_columns)
            self._shape_cache[key] = shape
        return shape

    def _required_option(self, key: str) -> str:
        value = str(self.options.get(key, "")).strip()
        if not value:
            raise ValueError(f"KX KDB connector requires {key!r} in connection options")
        return value

    def _required_absolute_path_option(self, key: str) -> str:
        value = self._required_option(key)
        if not Path(value).is_absolute():
            raise ValueError(f"KX KDB connector requires {key!r} to be an absolute filesystem path")
        return value

    def _max_rows_per_task(self, table_options: dict[str, str]) -> int:
        return _int_option(
            table_options, "max_rows_per_task", DEFAULT_MAX_ROWS_PER_TASK, minimum=1
        )

    @staticmethod
    def _min_partition_age_seconds(table_options: dict[str, str]) -> float:
        raw = str(table_options.get("min_partition_age_minutes", "")).strip()
        if not raw:
            return 0.0
        try:
            minutes = float(raw)
        except ValueError:
            minutes = -1.0
        if not math.isfinite(minutes) or minutes < 0:
            raise ValueError(
                f"min_partition_age_minutes must be a non-negative number, got {raw!r}"
            )
        return minutes * 60

    @staticmethod
    def _allow_missing_columns(table_options: dict[str, str]) -> bool:
        return _choice_option(table_options, "missing_columns", _MISSING_COLUMN_POLICIES) == "null"

    @staticmethod
    def _skip_missing_tables(table_options: dict[str, str]) -> bool:
        return _choice_option(table_options, "missing_tables", _MISSING_TABLE_POLICIES) == "skip"

    def _validate_table_options(self, table_options: dict[str, str]) -> None:
        self._allow_missing_columns(table_options)
        self._skip_missing_tables(table_options)

    def _actual_table_name(self, table_name: str) -> str:
        cache_key = table_name.lower()
        if cache_key not in self._table_dir_cache:
            self._table_dir_cache[cache_key] = resolve_table_directory_name(
                self.hdb_root_path, table_name
            )
        return self._table_dir_cache[cache_key]

    def _available_partitions(self, table_name: str, table_options: dict[str, str]) -> list[str]:
        # Discovery results are cached per process with a bounded TTL, so a
        # long-lived stream reader still sees new date partitions.
        return discover_table_partitions(
            root_path=self.hdb_root_path,
            table_name=table_name,
            start_date=normalize_partition_date(table_options.get("start_date"), "start_date"),
            end_date=normalize_partition_date(table_options.get("end_date"), "end_date"),
        )

    def _column_defs(self, table_name: str, table_options: dict[str, str]) -> list[dict]:
        cache_key = table_name.lower()
        if cache_key in self._column_cache:
            return self._column_cache[cache_key]

        partitions = self._available_partitions(table_name, table_options)
        if not partitions:
            raise RuntimeError(
                f"No partitions found for table {table_name!r} under {self.hdb_root_path}"
            )

        actual_table_name = self._actual_table_name(table_name)
        # Interior dates of a sparse table may not contain the table directory.
        schema_partition = next(
            (
                partition
                for partition in partitions
                if table_partition_exists(self.hdb_root_path, partition, actual_table_name)
            ),
            partitions[0],
        )
        columns = infer_schema_from_partition(
            hdb_root_path=self.hdb_root_path,
            kdb_table_name=actual_table_name,
            date_partition=schema_partition,
            runtime_config=self.runtime_config,
        )

        self._column_cache[cache_key] = columns
        return columns


def _int_option(options: dict[str, str], key: str, default: int, *, minimum: int) -> int:
    """Parse an integer option of at least ``minimum`` (0 or 1), or return ``default`` when unset."""
    raw = str(options.get(key, "")).strip()
    if not raw:
        return default
    kind = "positive" if minimum > 0 else "non-negative"
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{key} must be a {kind} integer, got {raw!r}") from None
    if value < minimum:
        raise ValueError(f"{key} must be a {kind} integer, got {raw!r}")
    return value


def _choice_option(options: dict[str, str], key: str, choices: tuple[str, ...]) -> str:
    """Return the lower-case value of a choice option; ``choices[0]`` is the default."""
    value = str(options.get(key, "")).strip().lower() or choices[0]
    if value not in choices:
        expected = " or ".join(repr(choice) for choice in choices)
        raise ValueError(f"Unsupported {key} {value!r}. Expected {expected}.")
    return value


def _require_table_directory(
    table_name: str, date_partition: str, shape: PartitionShape, skip_missing_tables: bool
) -> PartitionShape:
    """Treat a date without the table directory as incomplete unless skipping is on.

    Discovery lists every date between a table's first and newest directory,
    so such a date is never the newest. Admitting it as empty would move the
    offset past it, and a directory that lands later would never be read.
    """
    if shape.present or skip_missing_tables:
        return shape
    return PartitionShape(
        present=False,
        complete=False,
        reason=(
            f"has no {table_name!r} table directory. If this table is not written on "
            "some dates, set the table option missing_tables to 'skip'; a skipped date "
            "is not read later"
        ),
    )


def _row_ranges(date_partition: str, total_rows: int, max_rows_per_task: int) -> list[dict]:
    return [
        {
            "date_partition": date_partition,
            "row_offset": row_offset,
            "row_count": min(max_rows_per_task, total_rows - row_offset),
            "total_rows": total_rows,
        }
        for row_offset in range(0, total_rows, max_rows_per_task)
    ]
