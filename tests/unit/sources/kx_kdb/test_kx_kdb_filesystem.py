"""Tests for filesystem discovery in the KX KDB Lakeflow connector."""

import os
import pickle

import pytest

from databricks.labs.community_connector.sources.kx_kdb import filesystem
from databricks.labs.community_connector.sources.kx_kdb.filesystem import (
    clear_discovery_cache,
    discover_table_partitions,
    discover_tables,
    normalize_partition_date,
    resolve_table_directory_name,
)
from databricks.labs.community_connector.sources.kx_kdb.kx_kdb import KxKdbLakeflowConnect


@pytest.fixture(autouse=True)
def _reset_discovery_cache():
    clear_discovery_cache()
    yield
    clear_discovery_cache()


def _build_hdb(tmp_path):
    (tmp_path / "sym").write_text("")
    (tmp_path / "2024.01.01" / "TRADES").mkdir(parents=True)
    (tmp_path / "2024.01.01" / "QUOTES").mkdir(parents=True)
    (tmp_path / "2024.01.02" / "TRADES").mkdir(parents=True)
    (tmp_path / "2024.01.03" / "TRADES").mkdir(parents=True)
    return tmp_path


def test_normalize_partition_date_supports_multiple_formats():
    assert normalize_partition_date("2024.01.01") == "2024.01.01"
    assert normalize_partition_date("2024-01-01") == "2024.01.01"
    assert normalize_partition_date("2024/01/01") == "2024.01.01"


def test_discover_tables_returns_logical_lowercase_names(tmp_path):
    hdb_root = _build_hdb(tmp_path)
    assert discover_tables(str(hdb_root)) == ["quotes", "trades"]


def test_discovery_sample_dates_misses_a_table_that_starts_after_the_window(tmp_path):
    (tmp_path / "2024.01.01" / "TRADES").mkdir(parents=True)
    (tmp_path / "2024.01.02" / "TRADES").mkdir(parents=True)
    (tmp_path / "2024.01.03" / "QUOTES").mkdir(parents=True)

    assert discover_tables(str(tmp_path), sample_dates=2) == ["trades"]
    assert discover_tables(str(tmp_path), sample_dates=0) == ["quotes", "trades"]
    connector = KxKdbLakeflowConnect(
        {
            "hdb_root_path": str(tmp_path),
            "license_volume_path": "/Volumes/main/default/keys",
            "discovery_sample_dates": "2",
        }
    )
    assert connector.list_tables() == ["trades"]


def test_resolve_table_directory_name_is_case_insensitive(tmp_path):
    hdb_root = _build_hdb(tmp_path)
    assert resolve_table_directory_name(str(hdb_root), "trades") == "TRADES"
    assert resolve_table_directory_name(str(hdb_root), "TRADES") == "TRADES"


def test_discover_table_partitions_respects_date_filters(tmp_path):
    hdb_root = _build_hdb(tmp_path)
    assert discover_table_partitions(str(hdb_root), "trades") == [
        "2024.01.01",
        "2024.01.02",
        "2024.01.03",
    ]
    assert discover_table_partitions(
        str(hdb_root), "trades", start_date="2024-01-02", end_date="2024.01.03"
    ) == ["2024.01.02", "2024.01.03"]


def test_discovery_uses_strict_date_names_and_listing_entry_types(tmp_path):
    hdb_root = _build_hdb(tmp_path)
    (hdb_root / "2024.01.04").write_text("date-like marker")
    (hdb_root / "2024.13.45").mkdir()
    (hdb_root / "2024-01-05" / "TRADES").mkdir(parents=True)
    (hdb_root / "not-a-date" / "TRADES").mkdir(parents=True)

    assert filesystem._scan_date_partitions(str(hdb_root)) == [
        "2024.01.01",
        "2024.01.02",
        "2024.01.03",
    ]


def test_discovery_includes_sparse_interior_dates_but_bounds_edges(tmp_path):
    (tmp_path / "sym").write_text("")
    (tmp_path / "2024.01.01" / "TRADES").mkdir(parents=True)
    (tmp_path / "2024.01.02").mkdir()
    (tmp_path / "2024.01.03" / "TRADES").mkdir(parents=True)
    (tmp_path / "2024.01.04").mkdir()

    assert discover_table_partitions(str(tmp_path), "trades") == [
        "2024.01.01",
        "2024.01.02",
        "2024.01.03",
    ]


def test_discovery_probes_only_until_first_and_latest_table(monkeypatch, tmp_path):
    (tmp_path / "sym").write_text("")
    for day in range(1, 7):
        (tmp_path / f"2024.01.{day:02d}").mkdir()
    (tmp_path / "2024.01.02" / "TRADES").mkdir()
    (tmp_path / "2024.01.05" / "TRADES").mkdir()
    probes = []
    original_exists = filesystem._table_directory_exists

    def tracked_exists(root_path, date_partition, actual_name):
        probes.append(date_partition)
        return original_exists(root_path, date_partition, actual_name)

    monkeypatch.setattr(filesystem, "_table_directory_exists", tracked_exists)

    assert discover_table_partitions(str(tmp_path), "trades") == [
        "2024.01.02",
        "2024.01.03",
        "2024.01.04",
        "2024.01.05",
    ]
    assert probes == ["2024.01.06", "2024.01.05"]


def test_discovery_snapshot_is_shared_across_functions(monkeypatch, tmp_path):
    hdb_root = _build_hdb(tmp_path)
    calls = {"dates": 0, "table": 0}
    original_dates = filesystem._scan_date_partitions
    original_table = filesystem._find_table_boundaries

    def tracked_dates(root_path):
        calls["dates"] += 1
        return original_dates(root_path)

    def tracked_table(root_path, date_partitions, table_name, known=None):
        calls["table"] += 1
        return original_table(root_path, date_partitions, table_name, known=known)

    monkeypatch.setattr(filesystem, "_scan_date_partitions", tracked_dates)
    monkeypatch.setattr(filesystem, "_find_table_boundaries", tracked_table)

    assert resolve_table_directory_name(str(hdb_root), "trades") == "TRADES"
    assert discover_table_partitions(str(hdb_root), "TRADES") == [
        "2024.01.01",
        "2024.01.02",
        "2024.01.03",
    ]
    assert resolve_table_directory_name(str(hdb_root), "TRADES") == "TRADES"
    assert calls == {"dates": 1, "table": 1}


def test_discovery_cache_serializes_without_driver_metadata(tmp_path):
    hdb_root = _build_hdb(tmp_path)
    discover_table_partitions(str(hdb_root), "trades")

    restored = pickle.loads(pickle.dumps(filesystem._DISCOVERY_CACHE))

    assert restored._roots == {}
    assert restored._tables == {}
    assert restored._table_lists == {}
    with restored._lock:
        pass


def test_expired_table_entry_is_rebuilt_from_a_fresh_root_listing(monkeypatch, tmp_path):
    hdb_root = _build_hdb(tmp_path)
    scans = []
    original_dates = filesystem._scan_date_partitions
    monkeypatch.setattr(
        filesystem,
        "_scan_date_partitions",
        lambda root_path: scans.append(root_path) or original_dates(root_path),
    )
    assert discover_table_partitions(str(hdb_root), "trades")[-1] == "2024.01.03"

    (hdb_root / "2024.01.04" / "TRADES").mkdir(parents=True)
    with filesystem._DISCOVERY_CACHE._lock:
        table_key = (str(hdb_root), "trades")
        entry = filesystem._DISCOVERY_CACHE._tables[table_key]
        expired = entry.created_at - filesystem._DISCOVERY_CACHE_TTL_SECONDS - 1
        filesystem._DISCOVERY_CACHE._tables[table_key] = filesystem._TableDiscovery(
            created_at=expired,
            actual_name=entry.actual_name,
            first_partition=entry.first_partition,
            latest_partition=entry.latest_partition,
            partitions=entry.partitions,
        )

    assert discover_table_partitions(str(hdb_root), "trades")[-1] == "2024.01.04"
    assert len(scans) == 2


def test_a_refresh_lists_only_dates_after_the_cached_newest_date(monkeypatch, tmp_path):
    hdb_root = _build_hdb(tmp_path)
    assert discover_table_partitions(str(hdb_root), "trades")[-1] == "2024.01.03"
    (hdb_root / "2024.01.04" / "TRADES").mkdir(parents=True)
    (hdb_root / "2024.01.05" / "QUOTES").mkdir(parents=True)
    listed = []
    original_children = filesystem._scan_child_directories
    monkeypatch.setattr(
        filesystem,
        "_scan_child_directories",
        lambda path, **kw: listed.append(path.rsplit("/", 1)[-1]) or original_children(path, **kw),
    )
    monkeypatch.setattr(filesystem, "_DISCOVERY_CACHE_TTL_SECONDS", -1)

    partitions = discover_table_partitions(str(hdb_root), "trades")

    assert partitions[0] == "2024.01.01" and partitions[-1] == "2024.01.04"
    assert listed == ["2024.01.05", "2024.01.04"]


def test_latest_table_partition_ignores_later_dates_without_the_table(tmp_path):
    hdb_root = _build_hdb(tmp_path)
    (hdb_root / "2024.01.04" / "QUOTES").mkdir(parents=True)

    assert filesystem.latest_table_partition(str(hdb_root), "trades") == "2024.01.03"
    assert filesystem.latest_table_partition(str(hdb_root), "quotes") == "2024.01.04"


def test_partition_last_modified_is_the_newest_file_time(tmp_path):
    partition = tmp_path / "2024.01.01" / "TRADES"
    partition.mkdir(parents=True)
    for name, mtime in (("sym", 1_000), ("price", 2_000), (".d", 1_500)):
        (partition / name).write_bytes(b"stub")
        os.utime(partition / name, (mtime, mtime))

    entries = filesystem.scan_partition_table(str(tmp_path), "2024.01.01", "TRADES")

    assert filesystem.partition_last_modified(entries) == 2_000
    assert filesystem.partition_last_modified({}) == 0.0


def test_a_listed_date_that_disappears_raises_instead_of_reading_as_empty(tmp_path):
    (tmp_path / "sym").write_text("")
    for date in ("2024.01.01", "2024.01.02", "2024.01.03"):
        (tmp_path / date / "TRADES").mkdir(parents=True)
    assert discover_table_partitions(str(tmp_path), "trades")[1] == "2024.01.02"

    (tmp_path / "2024.01.02" / "TRADES").rmdir()
    (tmp_path / "2024.01.02").rmdir()

    with pytest.raises(FileNotFoundError, match=r"2024\.01\.02 was listed but no longer exists"):
        filesystem.scan_partition_table(str(tmp_path), "2024.01.02", "TRADES")
    # Picking the schema date treats it as absent instead.
    assert not filesystem.table_partition_exists(str(tmp_path), "2024.01.02", "TRADES")


def test_a_removed_first_date_does_not_fail_table_discovery(monkeypatch, tmp_path):
    (tmp_path / "sym").write_text("")
    (tmp_path / "2024.01.01").mkdir()
    for date in ("2024.01.02", "2024.01.03"):
        (tmp_path / date / "TRADES").mkdir(parents=True)
    # The root listing is cached with 2024.01.01, then retention removes it
    # before the table is discovered for the first time.
    filesystem._DISCOVERY_CACHE.root(str(tmp_path))
    (tmp_path / "2024.01.01").rmdir()

    assert discover_table_partitions(str(tmp_path), "trades") == ["2024.01.02", "2024.01.03"]


def test_a_removed_first_table_date_moves_the_first_date(monkeypatch, tmp_path):
    (tmp_path / "sym").write_text("")
    for date in ("2024.01.01", "2024.01.02", "2024.01.03"):
        (tmp_path / date / "TRADES").mkdir(parents=True)
    filesystem._DISCOVERY_CACHE.root(str(tmp_path))
    (tmp_path / "2024.01.01" / "TRADES").rmdir()
    (tmp_path / "2024.01.01").rmdir()

    assert discover_table_partitions(str(tmp_path), "trades") == ["2024.01.02", "2024.01.03"]


@pytest.mark.parametrize("newer_name", ["trades", "Trades"])
def test_table_directories_that_differ_only_by_case_fail_discovery(tmp_path, newer_name):
    (tmp_path / "sym").write_text("")
    (tmp_path / "2024.01.01" / "TRADES").mkdir(parents=True)
    (tmp_path / "2024.01.02" / newer_name).mkdir(parents=True)

    with pytest.raises(ValueError, match=r"2024\.01\.02 has table directories .*differ only by case"):
        discover_table_partitions(str(tmp_path), "trades")


def test_two_casings_on_one_date_fail_discovery(tmp_path):
    (tmp_path / "sym").write_text("")
    for name in ("TRADES", "trades"):
        (tmp_path / "2024.01.01" / name).mkdir(parents=True)

    with pytest.raises(ValueError, match=r"\['TRADES', 'trades'\]"):
        discover_table_partitions(str(tmp_path), "trades")


def test_table_listing_ignores_a_date_that_disappears(tmp_path):
    (tmp_path / "sym").write_text("")
    (tmp_path / "2024.01.01" / "TRADES").mkdir(parents=True)

    assert filesystem._scan_child_directories(str(tmp_path / "2024.01.09"), missing_ok=True) == []


def test_a_removed_newest_date_is_discovered_again(monkeypatch, tmp_path):
    (tmp_path / "sym").write_text("")
    for date in ("2024.01.01", "2024.01.02", "2024.01.03"):
        (tmp_path / date / "TRADES").mkdir(parents=True)
    assert filesystem.latest_table_partition(str(tmp_path), "trades") == "2024.01.03"

    (tmp_path / "2024.01.03" / "TRADES").rmdir()
    (tmp_path / "2024.01.03").rmdir()
    # Expire the cached listings; the table discovery itself is kept as ``known``.
    monkeypatch.setattr(filesystem._DISCOVERY_CACHE, "_is_fresh", lambda _created: False)

    assert filesystem.latest_table_partition(str(tmp_path), "trades") == "2024.01.02"
