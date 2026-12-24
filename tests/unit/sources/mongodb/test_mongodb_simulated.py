"""Offline tests: the connector against the in-process fake in ``fake_mongo.py``.

These run in CI without credentials. They exercise the connector's own logic
(paging, offsets, resume tokens, trigger caps, replay, deletes, multibyte
data). The generic suite is in test_mongodb_lakeflow_connect.py; server
behaviour is covered by test_mongodb_live.py against a real replica set.
"""

import json
import time
import uuid

import pytest
from bson import Decimal128, ObjectId
from bson.timestamp import Timestamp

from databricks.labs.community_connector.sources.mongodb import mongodb_auth
from databricks.labs.community_connector.sources.mongodb.mongodb import MongodbLakeflowConnect
from databricks.labs.community_connector.sources.mongodb.mongodb_utils import dumps, encode_id
from tests.unit.sources.mongodb.fake_mongo import FakeMongoClient

MB_COLLECTION = "顧客🍣コレクション"
MB_TEXT = "日本語・ｶﾀｶﾅ・한국어・中文・👨‍👩‍👧‍👦・é (e\u0301)・\u3000全角"


def _fake_create(self):
    return FakeMongoClient(self.uri)


@pytest.fixture()
def fake(monkeypatch):
    monkeypatch.setattr(mongodb_auth.MongoClientFactory, "create", _fake_create)
    uri = f"fake://{uuid.uuid4().hex}"
    return uri, FakeMongoClient(uri)["db"]


def _connector(uri, **extra):
    return MongodbLakeflowConnect({"connection_uri": uri, "database": "db", **extra})


def drive(connector, table, options, start=None, flow="upsert", max_calls=10_000):
    reader = connector.read_table if flow == "upsert" else connector.read_table_deletes
    rows, offset = [], start or {}
    for _ in range(max_calls):
        records, end = reader(table, offset, options)
        rows.extend(records)
        if end == offset:
            return rows, end
        offset = end
    raise AssertionError("read_table never converged")


def next_batch(read, offset, max_calls=10, with_start=False):
    """The next batch that has rows, as Spark polls: (rows, end offset).

    A batch holds the changes up to the end of the window in its start offset,
    so the first poll after a write can be an empty batch that widens the window.
    With ``with_start``, also the start offset of that batch: (rows, start, end).
    """
    for _ in range(max_calls):
        records, end = read(offset)
        rows = list(records)
        if rows or end == offset:
            return (rows, offset, end) if with_start else (rows, end)
        offset = end
    raise AssertionError("no batch with rows")


def apply_changes(upserts, deletes):
    current, seq = {}, {}
    for row in sorted(upserts + deletes, key=lambda r: r["_cdc_sequence"]):
        key, s = row["_id"], row["_cdc_sequence"]
        if s <= seq.get(key, ""):
            continue
        seq[key] = s
        if row["_cdc_operation"] == "delete":
            current.pop(key, None)
        else:
            current[key] = json.loads(row["document"])
    return current


def expected(coll):
    return {encode_id(d["_id"]): json.loads(dumps(d)) for d in coll.find({})}


def test_snapshot_stream_and_deletes(fake):
    uri, db = fake
    coll = db.create_collection(MB_COLLECTION)
    coll.insert_many([{"_id": ObjectId(), "名前": MB_TEXT}, {"_id": "文字列🍣", "v": 1}, {"_id": 7},
                      {"_id": 7.5, "d": Decimal128("1.10")}, {"_id": {"複合": 1}}]
                     + [{"_id": ObjectId(), "i": i} for i in range(60)])
    options = {"max_records_per_batch": "7", "snapshot_batch_size": "7"}
    conn = _connector(uri)
    snap, offset = drive(conn, MB_COLLECTION, options)
    assert offset["phase"] == "stream" and len({r["_id"] for r in snap}) == 65

    coll.update_one({"_id": "文字列🍣"}, {"$set": {"v": "更新🍣"}})
    coll.delete_one({"_id": 7})
    coll.replace_one({"_id": 7.5}, {"置換": True})
    coll.insert_one({"_id": "新規🆕", "本文": MB_TEXT})
    changes, _ = drive(_connector(uri), MB_COLLECTION, options, start=offset)
    deletes, _ = drive(_connector(uri), MB_COLLECTION, options, flow="delete")
    assert apply_changes(snap + changes, deletes) == expected(coll)
    assert all("\\u" not in r["document"] for r in snap + changes)


def test_changes_during_snapshot(fake):
    uri, db = fake
    coll = db.create_collection("c")
    coll.insert_many([{"_id": i, "v": 0} for i in range(30)])
    options = {"max_records_per_batch": "5", "snapshot_batch_size": "5"}
    conn = _connector(uri)
    records, offset = conn.read_table("c", {}, options)  # the first page
    rows = list(records)
    assert len(rows) == 5 and offset["phase"] == "snapshot"
    assert all(r["_cdc_cluster_time"] is not None for r in rows)  # snapshot "as of" time
    coll.update_one({"_id": 1}, {"$set": {"v": 1}})     # already read
    coll.update_one({"_id": 29}, {"$set": {"v": 2}})    # not read yet
    coll.delete_one({"_id": 2})
    coll.insert_one({"_id": -1, "v": "below the cursor"})
    more, _ = drive(conn, "c", options, start=offset)
    deletes, _ = drive(_connector(uri), "c", options, flow="delete")
    assert apply_changes(rows + more, deletes) == expected(coll)


def test_trigger_cap_and_idle(fake):
    uri, db = fake
    coll = db.create_collection("c")
    conn = _connector(uri)
    options = {"start_mode": "latest", "idle_advance_seconds": "1"}
    _, offset = conn.read_table("c", {}, options)
    coll.insert_one({"_id": 1})
    # Pretend the trigger started long ago: the new change is past its cap.
    conn._cap_tokens[("db.c", "upsert")] = offset["token"]  # pylint: disable=protected-access
    rows, offset2 = drive(conn, "c", options, start=offset)
    assert not rows                       # this trigger ends without it
    rows, _ = drive(conn, "c", options, start=offset2)
    assert [r["_id"] for r in rows] == [encode_id(1)]  # the next one reads it


def test_idle_token_keeps_advancing_across_triggers(fake, monkeypatch):
    uri, db = fake
    db.create_collection("quiet")
    other = db.create_collection("busy")
    options = {"start_mode": "latest", "idle_advance_seconds": "60"}
    clock = [1_000_000]
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel
    monkeypatch.setattr(mongodb.MongodbLakeflowConnect, "_now",
                        staticmethod(lambda: Timestamp(clock[0], 0)))
    _, offset = _connector(uri).read_table("quiet", {}, options)
    tokens = [offset["token"]]
    for _ in range(3):              # three triggers, each a new reader, 2 minutes apart
        other.insert_one({"x": 1})  # the oplog moves; "quiet" does not
        clock[0] += 120
        rows, offset = drive(_connector(uri), "quiet", options, start=offset, max_calls=5)
        assert not rows
        tokens.append(offset["token"])
    assert tokens == sorted(tokens) and len(set(tokens)) == 4


def test_no_idle_advance_right_after_a_batch(fake, monkeypatch):
    uri, db = fake
    coll = db.create_collection("c")
    other = db.create_collection("other")
    options = {"idle_advance_seconds": "60"}
    clock = [int(time.time()) + 3600]  # after the fake's cluster times, so the cap reads them
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel
    monkeypatch.setattr(mongodb.MongodbLakeflowConnect, "_now",
                        staticmethod(lambda: Timestamp(clock[0], 0)))
    coll.insert_one({"_id": 0})
    conn = _connector(uri)
    snap, offset = drive(conn, "c", options)          # the snapshot's last page
    assert len(snap) == 1 and offset["phase"] == "stream" and offset["at"] == clock[0]
    coll.insert_one({"_id": 1})
    records, offset = next_batch(lambda o: conn.read_table("c", o, options), offset)
    assert [r["_id"] for r in records] == [encode_id(1)] and offset["at"] == clock[0]
    other.insert_one({"x": 1})                         # the oplog moves past the token
    clock[0] += 10                                     # well within idle_advance_seconds
    _, idle = _connector(uri).read_table("c", offset, options)
    assert idle == offset                              # no extra empty batch to commit
    clock[0] += 120
    _, idle = _connector(uri).read_table("c", offset, options)
    assert idle["token"] > offset["token"] and idle["idle"]  # advances once it is idle


def test_replay_between_offsets(fake):
    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest", "max_records_per_batch": "3"}
    conn = _connector(uri)
    _, start = conn.read_table("log", {}, options)
    coll.insert_many([{"_id": i} for i in range(6)])
    original, start, end = next_batch(lambda o: conn.read_table("log", o, options), start,
                                      with_start=True)
    assert len(original) == 3 and not end.get("idle")
    coll.insert_many([{"_id": i} for i in range(6, 9)])
    assert list(_connector(uri).read_table_range("log", start, end, options)) == original


def test_replay_fails_instead_of_returning_a_partial_batch(fake, monkeypatch):
    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest", "max_records_per_batch": "3"}
    conn = _connector(uri)
    _, start = conn.read_table("log", {}, options)
    coll.insert_many([{"_id": i} for i in range(3)])
    rows, end = next_batch(lambda o: conn.read_table("log", o, options), start)
    assert len(rows) == 3
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel
    monkeypatch.setattr(mongodb, "NO_PROGRESS_TIMEOUT_SECONDS", 0)
    bad_end = dict(end, token=end["token"][:-2] + "7F")  # an end the stream never reaches
    with pytest.raises(RuntimeError, match="made no progress|was closed"):
        list(_connector(uri).read_table_range("log", start, bad_end, options))


def test_replay_with_history_lost_raises(fake, monkeypatch):
    import pymongo.errors  # pylint: disable=import-outside-toplevel
    from tests.unit.sources.mongodb import fake_mongo  # pylint: disable=import-outside-toplevel

    uri, db = fake
    db.create_collection("c")
    conn = _connector(uri)
    start = {"v": 2, "ns": "db.c", "phase": "stream", "token": None, "start_at": 1, "lookback": True}
    end = {"v": 2, "ns": "db.c", "phase": "stream", "token": "82FFFFFFFF", "at": 0}

    def lost(*_a, **_k):
        raise pymongo.errors.OperationFailure("history lost", code=286)

    monkeypatch.setattr(fake_mongo.FakeCollection, "watch", lost)
    with pytest.raises(RuntimeError, match="no longer in the oplog"):
        list(conn.read_table_range("c", start, end, {}, deletes=True))


def test_append_keeps_every_event(fake):
    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, options)
    coll.insert_one({"_id": 1, "v": "一"})
    coll.update_one({"_id": 1}, {"$set": {"v": "二"}})
    coll.delete_one({"_id": 1})
    rows, _ = drive(conn, "log", options, start=offset)
    assert [r["_cdc_operation"] for r in rows] == ["insert", "update", "delete"]


def test_drop_and_unknown_and_views(fake):
    uri, db = fake
    coll = db.create_collection("c")
    db.create_collection("v", viewOn="c")
    conn = _connector(uri)
    with pytest.raises(ValueError, match="does not exist"):
        conn.read_table("missing", {}, {})
    with pytest.raises(ValueError, match="only regular collections"):
        conn.read_table("v", {}, {})
    assert conn.list_tables() == ["c"]
    _, offset = conn.read_table("c", {}, {"start_mode": "latest"})
    coll.drop()
    with pytest.raises(RuntimeError, match="dropped or renamed"):
        drive(conn, "c", {"start_mode": "latest"}, start=offset)


def _server(uri):
    return FakeMongoClient(uri)._s  # pylint: disable=protected-access


def test_sharded_collection_needs_assume_unique_id(fake):
    uri, db = fake
    db.create_collection("sharded").insert_one({"_id": 1})
    server = _server(uri)
    server.mongos = True
    server.config_collections["db.sharded"] = {"key": {"region": 1}}
    with pytest.raises(ValueError, match="assume_unique_id=true"):
        _connector(uri).read_table("sharded", {}, {})
    rows, _ = drive(_connector(uri), "sharded", {"assume_unique_id": "true"})
    assert [r["_id"] for r in rows] == [encode_id(1)]


def test_replica_set_needs_no_shard_lookup(fake):
    uri, db = fake
    db.create_collection("c").insert_one({"_id": 1})
    drive(_connector(uri), "c", {})
    assert "collStats" not in _server(uri).commands  # the deprecated command is not used


@pytest.mark.parametrize("entry", [None, {"key": {"_id": 1}, "unsplittable": True}])
def test_unsharded_collection_on_a_sharded_cluster(fake, entry):
    uri, db = fake
    db.create_collection("c").insert_one({"_id": 1})
    server = _server(uri)
    server.mongos = True
    if entry is not None:  # a tracked unsharded collection (8.0+)
        server.config_collections["db.c"] = entry
    rows, _ = drive(_connector(uri), "c", {})
    assert len(rows) == 1


def test_shard_check_falls_back_to_collstats(fake):
    uri, db = fake
    db.create_collection("sharded").insert_one({"_id": 1})
    server = _server(uri)
    server.mongos = True
    server.config_collections["db.sharded"] = {"key": {"region": 1}}
    server.config_readable = False  # no read on the config database
    with pytest.raises(ValueError, match="assume_unique_id=true"):
        _connector(uri).read_table("sharded", {}, {})
    assert "collStats" in server.commands
    server.config_readable = None  # collStats refused as well: cannot tell, read
    rows, _ = drive(_connector(uri), "sharded", {})
    assert len(rows) == 1


def test_snapshot_reads_use_majority_on_the_primary(fake):
    uri, db = fake
    db.create_collection("c").insert_many([{"_id": i} for i in range(3)])
    drive(_connector(uri), "c", {})
    server = FakeMongoClient(uri)._s  # pylint: disable=protected-access
    assert server.read_concerns and set(server.read_concerns) == {"majority"}
    assert set(server.read_preferences) == {"Primary"}


def test_collection_alias(fake):
    uri, db = fake
    db.create_collection(MB_COLLECTION).insert_one({"_id": 1, "v": "別名"})
    rows, _ = drive(_connector(uri), "alias", {"collection": MB_COLLECTION})
    assert rows[0]["_cdc_namespace"] == f"db.{MB_COLLECTION}"


def test_replay_of_first_page_ignores_changed_start_mode(fake):
    """The first batch is replayed from its offsets, not from today's options."""
    client = FakeMongoClient("fake://first-page-replay")
    client["db"].create_collection("c").insert_many([{"_id": i} for i in range(10)])
    conn = _connector("fake://first-page-replay")
    options = {"max_records_per_batch": "4", "snapshot_batch_size": "4"}
    records, end = conn.read_table("c", {}, options)
    original = [r["_id"] for r in records]
    assert len(original) == 4
    replayed = [r["_id"] for r in conn.read_table_range(
        "c", {}, end, dict(options, start_mode="latest"))]
    assert replayed == original


def test_replay_of_first_page_checks_namespace(fake):
    client = FakeMongoClient("fake://first-page-ns")
    client["db"].create_collection("a").insert_many([{"_id": i} for i in range(10)])
    client["db"].create_collection("b").insert_many([{"_id": i} for i in range(10)])
    conn = _connector("fake://first-page-ns")
    options = {"max_records_per_batch": "4", "snapshot_batch_size": "4"}
    _, end = conn.read_table("a", {}, options)
    with pytest.raises(Exception, match="db.a"):
        list(conn.read_table_range("b", {}, end, options))


def test_client_is_not_replaced_while_the_change_stream_is_open(fake, monkeypatch):
    """whenAvailable lookups run inside the open change stream: no client swap there."""
    uri, db = fake
    coll = db.create_collection("c")
    coll.insert_many([{"_id": i, "v": 0} for i in range(3)])
    conn = _connector(uri)
    options = {"full_document": "whenAvailable"}
    _, offset = drive(conn, "c", options)
    for i in range(3):
        coll.update_one({"_id": i}, {"$set": {"v": 1}})  # no post-image: lookup
    closes = []
    monkeypatch.setattr(FakeMongoClient, "close", lambda self: closes.append(1))
    monkeypatch.setattr(conn._factory, "credentials_expire_soon", lambda: True)  # pylint: disable=protected-access
    for _ in range(5):
        closes.clear()
        records, offset = conn.read_table("c", offset, options)
        rows = list(records)
        if rows:
            break
    assert [json.loads(r["document"])["v"] for r in rows] == [1, 1, 1]
    assert len(closes) == 1  # replaced once, when the batch opened its stream


def test_snapshot_ingestion_uses_a_string_document(fake):
    """apply_changes_from_snapshot compares whole rows; VARIANT cannot be compared."""
    uri, db = fake
    db.create_collection("c").insert_one({"_id": 1, "名前": "値🍣"})
    conn = _connector(uri)
    schema = conn.get_table_schema("c", {"ingestion_type": "snapshot"})
    assert schema["document"].dataType.simpleString() == "string"
    assert conn.get_table_schema("c", {})["document"].dataType.simpleString() == "variant"
    with pytest.raises(ValueError, match="document_format=string"):
        conn.get_table_schema("c", {"ingestion_type": "snapshot", "document_format": "variant"})
    rows = list(conn.read_table("c", {}, {"ingestion_type": "snapshot"})[0])
    assert json.loads(rows[0]["document"])["名前"] == "値🍣"


def test_snapshot_ingestion_type_rows_are_stable(fake):
    # apply_changes_from_snapshot compares whole rows: an unchanged document must
    # give the same row on every read, or every update rewrites (or, with SCD
    # type 2, versions) every document.
    uri, db = fake
    coll = db.create_collection("snap")
    coll.insert_many([{"_id": i, "名前": f"顧客{i}🍣"} for i in range(5)])
    options = {"ingestion_type": "snapshot"}
    first, offset = _connector(uri).read_table("snap", {}, options)
    first = list(first)
    second, _ = _connector(uri).read_table("snap", {}, options)
    second = list(second)
    assert offset is None and len(first) == 5 and first == second
    assert all(r["_cdc_cluster_time"] is None and r["_cdc_wall_time"] is None for r in first)
    assert {r["_cdc_sequence"] for r in first} == {"0"}
    coll.update_one({"_id": 2}, {"$set": {"名前": "更新🆕"}})
    third = list(_connector(uri).read_table("snap", {}, options)[0])
    changed = [a["_id"] for a, b in zip(first, third) if a != b]
    assert changed == [encode_id(2)]


def _stream_reader(uri, table, extra):
    from databricks.labs.community_connector.sources.mongodb import MongodbDataSource  # pylint: disable=import-outside-toplevel

    options = {"connection_uri": uri, "database": "db", "tableName": table,
               "document_format": "string", **extra}
    source = MongodbDataSource(options)
    return source.simpleStreamReader(source.schema())


def test_read_between_offsets_keeps_the_flows_apart(fake, monkeypatch):
    # A replay of the delete flow must return only deletes: it is applied with
    # apply_as_deletes, so an upsert row replayed there would delete a current row.
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel
    monkeypatch.setattr(mongodb, "NO_PROGRESS_TIMEOUT_SECONDS", 2)  # a wrong flow fails fast
    uri, db = fake
    coll = db.create_collection("c")
    coll.insert_many([{"_id": i, "v": 0} for i in range(3)])
    base = {"start_mode": "latest"}
    upsert = _stream_reader(uri, "c", base)
    delete = _stream_reader(uri, "c", {**base, "isDeleteFlow": "true"})
    _, up_start = upsert.read({})
    _, del_start = delete.read({})
    coll.update_one({"_id": 0}, {"$set": {"v": 1}})
    coll.delete_one({"_id": 1})
    coll.insert_one({"_id": 9, "v": 9})
    up_rows, up_start, up_end = next_batch(upsert.read, up_start, with_start=True)
    del_rows, del_start, del_end = next_batch(delete.read, del_start, with_start=True)
    assert sorted(r["_cdc_operation"] for r in up_rows) == ["insert", "update"]
    assert [r["_cdc_operation"] for r in del_rows] == ["delete"]
    coll.insert_one({"_id": 10})  # after the batches: a replay must not return it
    up_replay = list(_stream_reader(uri, "c", base).readBetweenOffsets(up_start, up_end))
    del_replay = list(_stream_reader(uri, "c", {**base, "isDeleteFlow": "true"})
                      .readBetweenOffsets(del_start, del_end))
    assert up_replay == up_rows
    assert del_replay == del_rows


def test_replay_of_a_middle_snapshot_page(fake):
    uri, db = fake
    coll = db.create_collection("replay_snap")
    coll.insert_many([{"_id": i} for i in range(10)])
    conn = _connector(uri)
    options = {"max_records_per_batch": "4", "snapshot_batch_size": "4"}
    _, page1_end = conn.read_table("replay_snap", {}, options)               # _id 0-3
    records, page2_end = conn.read_table("replay_snap", page1_end, options)  # _id 4-7
    original = [r["_id"] for r in records]
    assert original == [encode_id(i) for i in range(4, 8)]
    coll.insert_one({"_id": 4.5})  # lands inside the original page's _id range
    replayed = [r["_id"] for r in
                _connector(uri).read_table_range("replay_snap", page1_end, page2_end, options)]
    assert set(original) <= set(replayed)
    assert encode_id(8) not in replayed  # does not run into the next page


def test_replay_of_the_final_snapshot_page(fake):
    uri, db = fake
    coll = db.create_collection("replay_final")
    coll.insert_many([{"_id": i} for i in range(10)])
    conn = _connector(uri)
    options = {"max_records_per_batch": "4", "snapshot_batch_size": "4"}
    offset, pages = {}, []
    while True:
        records, end = conn.read_table("replay_final", offset, options)
        pages.append((offset, end, [r["_id"] for r in records]))
        if end.get("phase") == "stream":
            break
        offset = end
    start, end, original = pages[-1]
    assert original == [encode_id(8), encode_id(9)]
    coll.insert_many([{"_id": 7 + i / 10} for i in range(1, 5)])  # before 8 and 9
    replayed = [r["_id"] for r in
                _connector(uri).read_table_range("replay_final", start, end, options)]
    assert encode_id(8) in replayed and encode_id(9) in replayed
    assert all(r in replayed for r in original)


def test_start_mode_timestamp_reads_only_later_changes(fake):
    uri, db = fake
    coll = db.create_collection("ts")
    coll.insert_one({"_id": "前"})
    second = int(time.time())
    while int(time.time()) == second:  # the next insert lands in a later second
        time.sleep(0.05)
    start_at = int(time.time())
    coll.insert_one({"_id": "後🍣"})
    options = {"start_mode": "timestamp", "start_at_operation_time": str(start_at)}
    rows, offset = drive(_connector(uri), "ts", options)
    assert [r["_id"] for r in rows] == [encode_id("後🍣")]
    assert offset["phase"] == "stream" and offset["token"]


def test_start_mode_timestamp_needs_a_time(fake):
    uri, db = fake
    db.create_collection("ts")
    with pytest.raises(ValueError, match="start_at_operation_time"):
        _connector(uri).read_table("ts", {}, {"start_mode": "timestamp"})


@pytest.mark.parametrize("table, collection, message", [
    ("shop.orders_alias", "注文", "when 'collection' is set"),
    ("alias", "events.v2", "when 'collection' is set"),
    ("orders", None, "name the table '<database>.<collection>'"),
])
def test_database_is_required_with_collection(fake, table, collection, message):
    uri, _ = fake
    conn = MongodbLakeflowConnect({"connection_uri": uri})  # no database
    options = {"collection": collection} if collection else {}
    with pytest.raises(ValueError, match=message):
        conn.read_table(table, {}, options)


def test_database_from_a_dotted_table_name(fake):
    uri, db = fake
    db.create_collection("orders").insert_one({"_id": 1})
    conn = MongodbLakeflowConnect({"connection_uri": uri})  # no database
    rows, _ = drive(conn, "db.orders", {})
    assert [r["_id"] for r in rows] == [encode_id(1)] and rows[0]["_cdc_namespace"] == "db.orders"


def test_max_await_time_ms_is_bounded(fake):
    uri, db = fake
    db.create_collection("c")
    with pytest.raises(ValueError, match="max_await_time_ms"):
        _connector(uri).read_table("c", {}, {"max_await_time_ms": "60001"})


@pytest.mark.parametrize("ingestion_type, delete_flow", [
    ("append", False), ("cdc_with_deletes", False), ("cdc_with_deletes", True)])
def test_generic_reader_replays_the_same_rows(fake, ingestion_type, delete_flow):
    # The single-file path (register(spark, "mongodb")) uses the framework's
    # LakeflowStreamReader, whose readBetweenOffsets reads again from the start
    # offset without the end. The rows must still be those of the original batch:
    # for append tables, any other row is a duplicate.
    from databricks.labs.community_connector.sparkpds.lakeflow_datasource import (  # pylint: disable=import-outside-toplevel
        LakeflowStreamReader,
    )

    uri, db = fake
    coll = db.create_collection("log")
    options = {"connection_uri": uri, "database": "db", "tableName": "log",
               "ingestion_type": ingestion_type, "start_mode": "latest",
               "max_records_per_batch": "4", "document_format": "string",
               **({"isDeleteFlow": "true"} if delete_flow else {})}

    def reader():  # a new reader per trigger, as after a restart
        conn = MongodbLakeflowConnect(options)
        return LakeflowStreamReader(options, conn.get_table_schema("log", options), conn)

    first = reader()
    _, offset = first.read({})
    coll.insert_many([{"_id": i, "v": "前"} for i in range(6)])
    for i in (0, 1, 2):
        coll.delete_one({"_id": i})
    batches = []
    for _ in range(10):
        records, end = first.read(offset)
        rows = list(records)
        if end == offset:
            break
        batches.append((offset, end, rows))
        offset = end
    assert sum(len(rows) for _, _, rows in batches) == (3 if delete_flow else
                                                         6 if ingestion_type == "cdc_with_deletes"
                                                         else 9)
    coll.insert_many([{"_id": 10 + i, "v": "後🍣"} for i in range(3)])  # after the batches
    for i in (3, 10):
        coll.delete_one({"_id": i})
    for start, end, rows in batches:
        assert list(reader().readBetweenOffsets(start, end)) == rows


def test_empty_batches_inside_the_window_do_not_end_it(fake, monkeypatch):
    # A server (for example mongos waiting for a shard) can return empty batches
    # with an unchanged post-batch resume token before events it has not
    # returned yet. The window ends at its end event, not at such a pause: a
    # replay would otherwise return the events that the original batch missed.
    from tests.unit.sources.mongodb import fake_mongo  # pylint: disable=import-outside-toplevel

    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest", "max_records_per_batch": "10"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, options)
    coll.insert_many([{"_id": i} for i in range(5)])
    rows, start, end = next_batch(lambda o: conn.read_table("log", o, options), offset,
                                  with_start=True)
    assert [r["_id"] for r in rows] == [encode_id(i) for i in range(5)]

    original_try_next = fake_mongo._ChangeStream.try_next  # pylint: disable=protected-access
    pauses = {}

    def paused_try_next(self):
        if pauses.get(id(self), 0) < 3:  # three empty batches before every event
            pauses[id(self)] = pauses.get(id(self), 0) + 1
            return None
        pauses[id(self)] = 0
        return original_try_next(self)

    monkeypatch.setattr(fake_mongo._ChangeStream, "try_next", paused_try_next)  # pylint: disable=protected-access
    paused, _ = _connector(uri).read_table("log", start, options)
    assert [r["_id"] for r in paused] == [r["_id"] for r in rows]


def test_offsets_of_the_previous_format_are_refused(fake):
    # Version 1 stream offsets had no window: their batches cannot be replayed
    # exactly, so they ask for a full refresh instead of reading on.
    uri, db = fake
    db.create_collection("c")
    old = {"v": 1, "ns": "db.c", "phase": "stream", "token": "82FFFFFFFF", "at": 0}
    with pytest.raises(ValueError, match="full refresh"):
        _connector(uri).read_table("c", old, {})


def test_a_planned_delete_window_fails_when_its_history_is_lost(fake, monkeypatch):
    # The look-back start of the delete flow may move to the oldest readable time
    # only before its first window is planned; afterwards losing the history fails.
    import pymongo.errors  # pylint: disable=import-outside-toplevel
    from tests.unit.sources.mongodb import fake_mongo  # pylint: disable=import-outside-toplevel

    uri, db = fake
    db.create_collection("c")
    planned = {"v": 2, "ns": "db.c", "phase": "stream", "token": None, "start_at": 1,
               "until": "82FFFFFFFF", "at": 0}

    original_watch = fake_mongo.FakeCollection.watch

    def lost(self, *a, start_at_operation_time=None, **k):
        if start_at_operation_time is not None:
            raise pymongo.errors.OperationFailure("history lost", code=286)
        return original_watch(self, *a, **k)  # the token for the trigger cap

    monkeypatch.setattr(fake_mongo.FakeCollection, "watch", lost)
    with pytest.raises(RuntimeError, match="no longer in the oplog"):
        _connector(uri).read_table_deletes("c", planned, {})
    with_lookback = dict(planned, lookback=True)  # also with the look-back flag
    with pytest.raises(RuntimeError, match="no longer in the oplog"):
        _connector(uri).read_table_deletes("c", with_lookback, {})


def test_a_planned_window_is_read_to_its_end_after_the_batch_size_shrinks(fake):
    # The generic reader replays read(start) with the options of the new run: a
    # smaller max_records_per_batch must not cut a batch planned with a larger one.
    uri, db = fake
    coll = db.create_collection("log")
    planned = {"ingestion_type": "append", "start_mode": "latest", "max_records_per_batch": "4"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, planned)
    coll.insert_many([{"_id": i} for i in range(6)])
    rows, start, _ = next_batch(lambda o: conn.read_table("log", o, planned), offset,
                                with_start=True)
    assert len(rows) == 4
    smaller = dict(planned, max_records_per_batch="2")
    replayed, _ = _connector(uri).read_table("log", start, smaller)
    assert list(replayed) == rows


def _slow_stream(monkeypatch, empties, advance, tokens=None, alive=True):
    """Before every event, `empties` empty batches of 0.05 s each; with `advance`,
    each empty batch moves the post-batch resume token forward (a slow oplog scan);
    with `tokens`, the empty batches cycle through those tokens instead."""
    from tests.unit.sources.mongodb import fake_mongo  # pylint: disable=import-outside-toplevel

    original_try_next = fake_mongo._ChangeStream.try_next  # pylint: disable=protected-access
    state = {}

    def try_next(self):
        n = state.get(id(self), 0)
        if n < empties:
            state[id(self)] = n + 1
            time.sleep(0.05)
            if tokens:
                self.resume_token = tokens[n % len(tokens)]
            elif advance:
                # Forward from the stream's position: just after it (same cluster time
                # and version, a longer key), a bit further each time.
                base = state.setdefault(("base", id(self)),
                                        (self.resume_token or {}).get("_data") or "82")
                self.resume_token = {"_data": base + f"{n + 1:04X}"}
            if not alive:
                self.alive = False
            return None
        state[id(self)] = 0
        state.pop(("base", id(self)), None)
        return original_try_next(self)

    monkeypatch.setattr(fake_mongo._ChangeStream, "try_next", try_next)  # pylint: disable=protected-access


@pytest.mark.parametrize("replay", [False, True])
def test_a_slow_scan_that_makes_progress_is_not_cut(fake, monkeypatch, replay):
    # The time limit counts from the last progress, not from the start of the
    # batch: a long oplog scan on a busy cluster must not fail the batch.
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel

    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, options)
    coll.insert_many([{"_id": i} for i in range(3)])
    rows, start, end = next_batch(lambda o: conn.read_table("log", o, options), offset,
                                  with_start=True)
    monkeypatch.setattr(mongodb, "NO_PROGRESS_TIMEOUT_SECONDS", 0.3)
    _slow_stream(monkeypatch, empties=10, advance=True)  # 0.5 s per event, always moving
    if replay:
        again = list(_connector(uri).read_table_range("log", start, end, options))
    else:
        again = list(_connector(uri).read_table("log", start, options)[0])
    assert again == rows


@pytest.mark.parametrize("replay", [False, True])
def test_a_stalled_scan_fails_the_batch(fake, monkeypatch, replay):
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel

    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, options)
    coll.insert_many([{"_id": i} for i in range(3)])
    _, start, end = next_batch(lambda o: conn.read_table("log", o, options), offset,
                               with_start=True)
    monkeypatch.setattr(mongodb, "NO_PROGRESS_TIMEOUT_SECONDS", 0.3)
    _slow_stream(monkeypatch, empties=10**6, advance=False)  # empty batches, no progress
    with pytest.raises(RuntimeError, match="made no progress|was closed"):
        if replay:
            list(_connector(uri).read_table_range("log", start, end, options))
        else:
            list(_connector(uri).read_table("log", start, options)[0])


@pytest.mark.parametrize("replay", [False, True])
@pytest.mark.parametrize("tokens", [
    [{"_data": "82AAAA"}, {"_data": "82BBBB"}],   # back and forth, before the start
    [None, {"_data": "82000000"}],                # missing, then an old token
    # forward once, then back and forth inside the window
    [{"_data": "82FFFFFFFF00000005"}, {"_data": "82FFFFFFFF00000003"}],
])
def test_tokens_that_do_not_move_forward_are_no_progress(fake, monkeypatch, replay, tokens):
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel

    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, options)
    coll.insert_many([{"_id": i} for i in range(3)])
    _, start, end = next_batch(lambda o: conn.read_table("log", o, options), offset,
                               with_start=True)
    start = dict(start, token="82FFFFFFFF00000000")  # all the tokens above are before it
    end = dict(end, token="82FFFFFFFF0000000F")
    start["until"] = end["token"]
    monkeypatch.setattr(mongodb, "NO_PROGRESS_TIMEOUT_SECONDS", 0.3)
    _slow_stream(monkeypatch, empties=10**6, advance=False,
                 tokens=[t and dict(t) for t in tokens])
    with pytest.raises(RuntimeError, match="made no progress"):
        if replay:
            list(_connector(uri).read_table_range("log", start, end, options))
        else:
            list(_connector(uri).read_table("log", start, options)[0])


@pytest.mark.parametrize("replay", [False, True])
def test_a_closed_stream_fails_the_batch_at_once(fake, monkeypatch, replay):
    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, options)
    coll.insert_many([{"_id": i} for i in range(3)])
    _, start, end = next_batch(lambda o: conn.read_table("log", o, options), offset,
                               with_start=True)
    _slow_stream(monkeypatch, empties=10**6, advance=False, alive=False)
    begun = time.monotonic()
    with pytest.raises(RuntimeError, match="was closed"):
        if replay:
            list(_connector(uri).read_table_range("log", start, end, options))
        else:
            list(_connector(uri).read_table("log", start, options)[0])
    assert time.monotonic() - begun < 5


@pytest.mark.parametrize("replay", [False, True])
def test_a_scan_past_the_end_completes_the_batch(fake, monkeypatch, replay):
    # The end event can stop matching the flow: here a batch planned as append
    # ends with a delete, and is read again as cdc, whose upsert flow does not
    # read deletes. Once the post-batch resume token is past the end, every event
    # of the window has been returned: the batch is complete, not waiting.
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel

    uri, db = fake
    coll = db.create_collection("log")
    append = {"ingestion_type": "append", "start_mode": "latest"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, append)
    coll.insert_many([{"_id": i} for i in range(3)])
    coll.delete_one({"_id": 0})                     # the last event of the window
    rows, start, end = next_batch(lambda o: conn.read_table("log", o, append), offset,
                                  with_start=True)
    assert [r["_cdc_operation"] for r in rows] == ["insert"] * 3 + ["delete"]
    monkeypatch.setattr(mongodb, "NO_PROGRESS_TIMEOUT_SECONDS", 60)
    cdc = {"start_mode": "latest"}
    begun = time.monotonic()
    if replay:
        again = list(_connector(uri).read_table_range("log", start, end, cdc))
    else:
        again = list(_connector(uri).read_table("log", start, cdc)[0])
    assert time.monotonic() - begun < 10              # no wait for the end event
    assert [r["_id"] for r in again] == [r["_id"] for r in rows[:3]]


def test_a_window_whose_start_cannot_be_ordered_against_its_end_is_read(fake):
    # After an upgrade, a start token of another version can share the cluster time
    # of the window's end event. They cannot be ordered, so the window is read,
    # not taken as done (which would skip its events and plan the same window again).
    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, options)
    coll.insert_one({"_id": 1})
    rows, start, _ = next_batch(lambda o: conn.read_table("log", o, options), offset,
                                with_start=True)
    until = start["until"]
    assert until[18:22] == "2B04"
    older_start = dict(start, token=until[:18] + "2B02" + "00")  # version 1, same time
    again = list(_connector(uri).read_table("log", older_start, options)[0])
    assert [r["_id"] for r in again] == [r["_id"] for r in rows] == [encode_id(1)]


@pytest.mark.parametrize("replay", [False, True])
def test_an_end_of_another_version_at_the_same_time_fails_clearly(fake, replay):
    # The batch's end token is of version 1 and the stream now returns version 2
    # tokens at the same cluster time: where the batch ends cannot be found again,
    # so the read fails instead of returning events of the next batch.
    uri, db = fake
    coll = db.create_collection("log")
    options = {"ingestion_type": "append", "start_mode": "latest"}
    conn = _connector(uri)
    _, offset = conn.read_table("log", {}, options)
    coll.insert_many([{"_id": i} for i in range(3)])
    _, start, end = next_batch(lambda o: conn.read_table("log", o, options), offset,
                               with_start=True)
    old_end = end["token"].replace("2B04", "2B02", 1)  # the same event, as a version 1 token
    with pytest.raises(RuntimeError, match="cannot be ordered"):
        if replay:
            list(_connector(uri).read_table_range("log", start, dict(end, token=old_end),
                                                  options))
        else:
            list(_connector(uri).read_table("log", dict(start, until=old_end), options)[0])


def test_a_version_switch_at_the_same_time_counts_as_progress():
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel

    start_v1 = "826B1E1F47000000052B02" + "2C0100"
    progress = mongodb._Progress(start_v1)  # pylint: disable=protected-access
    before = progress._at  # pylint: disable=protected-access
    time.sleep(0.01)
    progress.event("826B1E1F47000000052B04" + "2C0100296E5A")  # version 2, same time
    assert progress._at > before  # pylint: disable=protected-access


def test_alternating_unordered_tokens_do_not_keep_resetting_the_clock():
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel

    v1 = "826B1E1F47000000052B02" + "2C0100"
    v2 = "826B1E1F47000000052B04" + "2C0100296E5A"
    progress = mongodb._Progress(v1)  # pylint: disable=protected-access
    progress.event(v2)                   # the version switch: progress once
    switched = progress._at  # pylint: disable=protected-access
    for token in (v1, v2, v1, v2):       # then back and forth: no progress
        time.sleep(0.01)
        progress.event(token)
    assert progress._at == switched  # pylint: disable=protected-access
    time.sleep(0.01)
    progress.event("826B1E1F47000000062B04" + "2C0100")   # a later cluster time: progress
    assert progress._at > switched  # pylint: disable=protected-access


def test_tokens_of_two_versions_within_one_cluster_time_cannot_keep_the_clock_going():
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel

    t = "826B1E1F4700000005"
    v1_a, v1_b = t + "2B02" + "29", t + "2B02" + "2C"        # version 1: a high-water mark, an event
    v2_a, v2_b = t + "2B04" + "29", t + "2B04" + "2C"        # version 2: the same
    progress = mongodb._Progress(v1_a)  # pylint: disable=protected-access
    progress.event(v2_a)                 # the version switch: progress
    time.sleep(0.01)
    progress.event(v2_b)                 # forward within version 2: progress
    moved = progress._at  # pylint: disable=protected-access
    for token in (v1_a, v1_b, v2_a, v2_b, v1_a, v1_b):  # taking turns at one cluster time
        time.sleep(0.01)
        progress.event(token)
    assert progress._at == moved  # pylint: disable=protected-access
