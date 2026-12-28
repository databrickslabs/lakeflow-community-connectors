"""Offline tests for value encoding, options and authentication (no MongoDB needed)."""

import json
import pickle
import time
from datetime import datetime, timezone
from decimal import Decimal

import pytest
from bson import Binary, Decimal128, Int64, ObjectId
from bson.timestamp import Timestamp

from databricks.labs.community_connector.sources.mongodb import mongodb_auth
from databricks.labs.community_connector.sources.mongodb.mongodb_auth import (
    AwsKeys,
    MongoClientFactory,
    UcServiceCredentialProvider,
)
from databricks.labs.community_connector.sources.mongodb.mongodb_schemas import table_schema
from databricks.labs.community_connector.sources.mongodb.mongodb_utils import (
    decode_id,
    dumps,
    encode_id,
    timestamp_to_datetime,
)

MULTIBYTE = "日本語テキスト・ｶﾀｶﾅ・한국어・中文・👨‍👩‍👧‍👦・🍣・é (e\u0301)"


class TestEncodeId:
    def test_objectid_is_hex(self):
        oid = ObjectId()
        assert encode_id(oid) == str(oid)
        assert decode_id(encode_id(oid)) == oid

    @pytest.mark.parametrize(
        "value",
        ["abc", MULTIBYTE, "", 1, Int64(1), 1.5, Decimal128("1.10"), True, None,
         {"a": 1, "b": "日本"}, [1, "二"], Binary(b"\x00\xff", 4),
         datetime(2024, 1, 2, 3, 4, 5, 6000, tzinfo=timezone.utc)],
    )
    def test_round_trip(self, value):
        assert decode_id(encode_id(value)) == value

    def test_no_collisions_between_types(self):
        # MongoDB treats numerically equal _id values (1, Int64(1), 1.0) as the same
        # key, so they never coexist; strings and ObjectIds with the same text can.
        oid = ObjectId("65a1b2c3d4e5f60718293a4b")
        values = [oid, str(oid), 1, "1", {"a": 1}, '{"a":1}', [1], "[1]"]
        encoded = [encode_id(v) for v in values]
        assert len(set(encoded)) == len(values), encoded

    def test_multibyte_id_is_literal_utf8(self):
        encoded = encode_id(MULTIBYTE)
        assert MULTIBYTE in encoded  # not \\u escaped
        assert "\\u" not in encoded


class TestDumps:
    def test_multibyte_text_and_field_names_kept(self):
        doc = {"名前": MULTIBYTE, "絵文字🍣": ["🍣", "寿司"], "ネスト": {"キー": "値"}}
        text = dumps(doc)
        assert "\\u" not in text
        assert json.loads(text) == doc

    def test_bson_types_are_extended_json(self):
        doc = {"d": datetime(2024, 1, 1, tzinfo=timezone.utc), "n": Int64(2**40),
               "dec": Decimal128(Decimal("12.345")), "oid": ObjectId("65a1b2c3d4e5f60718293a4b")}
        parsed = json.loads(dumps(doc))
        assert parsed["d"] == {"$date": "2024-01-01T00:00:00Z"}
        assert parsed["n"] == 2**40
        assert parsed["dec"] == {"$numberDecimal": "12.345"}
        assert parsed["oid"] == {"$oid": "65a1b2c3d4e5f60718293a4b"}

    def test_variant_parse_keeps_multibyte(self):
        from pyspark.sql.types import VariantVal  # pylint: disable=import-outside-toplevel

        doc = {"名前": MULTIBYTE}
        assert VariantVal.parseJson(dumps(doc)).toPython() == doc


def test_timestamp_to_datetime():
    assert timestamp_to_datetime(Timestamp(1700000000, 3)) == datetime.fromtimestamp(
        1700000000, tz=timezone.utc
    )
    assert timestamp_to_datetime(None) is None


def test_schema_document_format():
    assert table_schema("variant")["document"].dataType.typeName() == "variant"
    assert table_schema("string")["document"].dataType.typeName() == "string"
    assert table_schema()["_id"].nullable is False


class _Resp:
    def __init__(self, status, body):
        self.status_code = status
        self._body = body
        self.text = json.dumps(body)

    def json(self):
        return self._body


class _Session:
    def __init__(self, expires_in_s=3000):
        self.calls = []
        self.expires_in_s = expires_in_s

    def post(self, url, **kwargs):
        self.calls.append(url)
        self.last_kwargs = kwargs
        if url.endswith("/oidc/v1/token"):
            self.token_data = kwargs.get("data")
            return _Resp(200, {"access_token": "tok", "expires_in": 3600})
        return _Resp(200, {
            "aws_temp_credentials": {"access_key_id": f"ASIA{len(self.calls)}",
                                     "secret_access_key": "s", "session_token": "t,with=chars"},
            "expiration_time": int((time.time() + self.expires_in_s) * 1000),
        })


class TestAwsServiceCredential:
    OPTIONS = {
        "connection_uri": "mongodb+srv://cluster0.example.mongodb.net/",
        "auth_mode": "aws_service_credential",
        "databricks_host": "dbc-1.cloud.databricks.com",
        "databricks_client_id": "app-id",
        "databricks_client_secret": "secret",
        "aws_service_credential": "atlas_role",
    }

    def test_missing_options_fail_early(self):
        with pytest.raises(ValueError, match="databricks_client_id"):
            MongoClientFactory({**self.OPTIONS, "databricks_client_id": ""})
        with pytest.raises(ValueError, match="aws_service_credential"):
            MongoClientFactory({**self.OPTIONS, "aws_service_credential": ""})

    def test_kwargs_use_temporary_keys(self, monkeypatch):
        session = _Session()
        monkeypatch.setattr(mongodb_auth.requests, "Session", lambda: session)
        kwargs = MongoClientFactory(dict(self.OPTIONS)).build_kwargs()
        assert kwargs["authMechanism"] == "MONGODB-AWS"
        assert kwargs["authSource"] == "$external"
        assert kwargs["username"].startswith("ASIA")
        # The session token goes as a dict so commas or '=' cannot break parsing.
        assert kwargs["authMechanismProperties"] == {"AWS_SESSION_TOKEN": "t,with=chars"}
        assert session.calls[0] == "https://dbc-1.cloud.databricks.com/oidc/v1/token"
        # The token is limited to the Unity Catalog APIs.
        assert session.token_data == {"grant_type": "client_credentials", "scope": "unity-catalog"}
        assert session.calls[1].endswith("/api/2.1/unity-catalog/temporary-service-credentials")

    def test_refresh_is_based_on_reported_expiry(self, monkeypatch):
        # Keys that expire in 5 minutes are inside the default 10 minute margin.
        session = _Session(expires_in_s=300)
        monkeypatch.setattr(mongodb_auth.requests, "Session", lambda: session)
        factory = MongoClientFactory(dict(self.OPTIONS))
        first = factory.build_kwargs()["username"]
        assert factory.credentials_expire_soon()
        second = factory.build_kwargs()["username"]
        assert first != second

    def test_entitlement_hint(self, monkeypatch):
        class Denied(_Session):
            def post(self, url, **kwargs):
                if url.endswith("/oidc/v1/token"):
                    return _Resp(200, {"access_token": "tok", "expires_in": 3600})
                return _Resp(403, {"message": "This API is disabled for users without the "
                                              "workspace-access entitlements"})

        monkeypatch.setattr(mongodb_auth.requests, "Session", Denied)
        with pytest.raises(RuntimeError, match="workspace-access"):
            MongoClientFactory(dict(self.OPTIONS)).build_kwargs()

    def test_factory_pickles_without_keys(self, monkeypatch):
        session = _Session()
        monkeypatch.setattr(mongodb_auth.requests, "Session", lambda: session)
        factory = MongoClientFactory(dict(self.OPTIONS))
        factory.build_kwargs()
        clone = pickle.loads(pickle.dumps(factory))
        assert clone._keys is None  # pylint: disable=protected-access
        assert clone.credentials_expire_soon()


def test_aws_keys_margin():
    keys = AwsKeys("a", "b", "c", expires_at=1000)
    assert not keys.needs_refresh(100, now=800)
    assert keys.needs_refresh(100, now=900)


def test_x509_writes_private_pem(tmp_path):
    factory = MongoClientFactory({"connection_uri": "mongodb://h/", "auth_mode": "x509",
                                  "tls_certificate_key_pem": "-----BEGIN-----\n鍵\n"})
    kwargs = factory.build_kwargs()
    path = kwargs["tlsCertificateKeyFile"]
    with open(path, encoding="utf-8") as handle:
        assert handle.read() == "-----BEGIN-----\n鍵\n"
    import os  # pylint: disable=import-outside-toplevel
    assert oct(os.stat(path).st_mode & 0o777) == "0o600"
    assert kwargs["authMechanism"] == "MONGODB-X509"


def test_uc_provider_requires_https():
    provider = UcServiceCredentialProvider("http://x.cloud.databricks.com", "a", "b", "c")
    assert provider.host == "https://x.cloud.databricks.com"


@pytest.mark.parametrize("host, expected", [
    ("dbc-1.cloud.databricks.com", "https://dbc-1.cloud.databricks.com"),
    ("https://DBC-1.cloud.databricks.com/", "https://dbc-1.cloud.databricks.com"),
    ("https://my-ws.cloud.databricks.us", "https://my-ws.cloud.databricks.us"),
])
def test_workspace_url_accepts_aws_workspaces(host, expected):
    assert mongodb_auth.workspace_url(host) == expected


@pytest.mark.parametrize("host", [
    "https://example.com",
    "https://cloud.databricks.com.evil.example",
    "https://evil.example/x.cloud.databricks.com",
    "https://dbc-1.cloud.databricks.com/api",
    "https://dbc-1.cloud.databricks.com:8443",
    "https://dbc-1.cloud.databricks.com?x=1",
    "https://user@evil.example",
    "ftp://dbc-1.cloud.databricks.com",
    "https://adb-1.azuredatabricks.net",  # MONGODB-AWS needs an AWS service credential
])
def test_workspace_url_rejects_other_hosts(host):
    with pytest.raises(ValueError, match="databricks_host"):
        mongodb_auth.workspace_url(host)


@pytest.mark.parametrize("value, expected", [(None, 600), ("", 600), ("60", 60), ("1800", 1800)])
def test_refresh_margin_in_range(value, expected):
    assert mongodb_auth.refresh_margin(value) == expected


@pytest.mark.parametrize("value", ["-1", "0", "59", "1801", "3600", "ten", "1.5"])
def test_refresh_margin_out_of_range(value):
    with pytest.raises(ValueError, match="aws_refresh_margin_seconds"):
        mongodb_auth.refresh_margin(value)
    with pytest.raises(ValueError, match="aws_refresh_margin_seconds"):
        MongoClientFactory({**TestAwsServiceCredential.OPTIONS, "aws_refresh_margin_seconds": value})


def test_pem_files_are_removed_once_the_client_is_built(monkeypatch):
    import os  # pylint: disable=import-outside-toplevel

    import pymongo  # pylint: disable=import-outside-toplevel

    seen = {}

    def _client(uri, **kwargs):
        for key in ("tlsCertificateKeyFile", "tlsCAFile"):
            with open(kwargs[key], encoding="utf-8") as handle:  # readable while it is built
                seen[key] = (kwargs[key], handle.read())
        return object()

    monkeypatch.setattr(pymongo, "MongoClient", _client)
    factory = MongoClientFactory({"connection_uri": "mongodb://h/", "auth_mode": "x509",
                                  "tls_certificate_key_pem": "KEY 鍵", "tls_ca_pem": "CA"})
    factory.create()
    assert {k: v[1] for k, v in seen.items()} == {"tlsCertificateKeyFile": "KEY 鍵",
                                                  "tlsCAFile": "CA"}
    assert not any(os.path.exists(path) for path, _ in seen.values())
    factory.create()  # a rebuilt client gets fresh files
    assert not any(os.path.exists(path) for path, _ in seen.values())


class TestDeleteLookback:
    """The delete flow's look-back finds the oldest readable start instead of jumping to now."""

    def test_bisects_to_oplog_start(self, monkeypatch):
        import pymongo.errors  # pylint: disable=import-outside-toplevel
        from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel

        oplog_start = Timestamp(10_000 - 2_700, 10)  # 45 minutes, from increment 10
        monkeypatch.setattr(mongodb.MongodbLakeflowConnect, "_now",
                            staticmethod(lambda: Timestamp(10_000, 0)))

        class _Stream:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            resume_token = {"_data": "82FFFFFFFF"}

            def try_next(self):
                return None

        class _Coll:
            def watch(self, start_at_operation_time=None, **_):
                if start_at_operation_time is None:
                    return _Stream()  # the token for "now" (the end of the first batch)
                if start_at_operation_time < oplog_start:
                    raise pymongo.errors.OperationFailure("lost", code=286)
                return _Stream()

        conn = mongodb.MongodbLakeflowConnect({"connection_uri": "mongodb://h/", "database": "d"})
        monkeypatch.setattr(conn, "_collection", lambda cfg: _Coll())
        cfg = mongodb._TableConfig(conn, "c", {})  # pylint: disable=protected-access
        start = conn._offset(cfg, "stream", None, start_at=10_000 - 3_600, lookback=True)  # pylint: disable=protected-access
        nxt = conn._oldest_available_start(cfg, start, "delete")  # pylint: disable=protected-access
        assert (nxt["start_at"], nxt["start_at_inc"]) == (oplog_start.time, oplog_start.inc)
        assert "lookback" not in nxt

        oplog_start = Timestamp(10_000 - 30, 0)
        with pytest.raises(RuntimeError, match="does not reach back"):
            conn._oldest_available_start(cfg, start, "delete")  # pylint: disable=protected-access


def test_pem_files_with_lazy_srv_resolution(monkeypatch):
    """mongodb+srv:// with connect=false re-reads the certificate files on first use."""
    import os  # pylint: disable=import-outside-toplevel

    import certifi  # pylint: disable=import-outside-toplevel
    from pymongo.synchronous import srv_resolver  # pylint: disable=import-outside-toplevel

    monkeypatch.setattr(srv_resolver._SrvResolver, "get_options",  # pylint: disable=protected-access
                        lambda self: None)
    for name, value in (("get_hosts", [("localhost", 27999)]),
                        ("get_hosts_and_min_ttl", ([("localhost", 27999)], 60))):
        monkeypatch.setattr(srv_resolver._SrvResolver, name,  # pylint: disable=protected-access
                            lambda self, value=value: value)
    with open(certifi.where(), encoding="utf-8") as handle:
        ca = handle.read()
    factory = MongoClientFactory({
        "connection_uri": "mongodb+srv://cluster0.example.net/?connect=false&tls=true",
        "tls_ca_pem": ca,
    })
    client = factory.create()
    try:
        assert not factory._files  # pylint: disable=protected-access
        client._get_topology()  # pylint: disable=protected-access
        assert client.topology_description.server_descriptions()  # resolved at construction
    finally:
        client.close()


@pytest.mark.parametrize("uri, expected", [
    ("mongodb://h:27017/?replicaSet=rs0", mongodb_auth.DEFAULT_SOCKET_TIMEOUT_MS),
    ("mongodb+srv://u:p@cluster.example.net/db?retryWrites=true", mongodb_auth.DEFAULT_SOCKET_TIMEOUT_MS),
    ("mongodb://h:27017/?socketTimeoutMS=5000", None),   # set in the URI: left to PyMongo
    ("mongodb://h:27017/?sockettimeoutms=5000", None),   # URI options are case-insensitive
    ("mongodb://h:27017/?replicaSet=rs0;socketTimeoutMS=300000", None),  # ';' separates too
    ("mongodb://h:27017/?appName=socketTimeoutMS", mongodb_auth.DEFAULT_SOCKET_TIMEOUT_MS),
])
def test_default_socket_timeout(uri, expected):
    kwargs = MongoClientFactory({"connection_uri": uri}).build_kwargs()
    assert kwargs.get("socketTimeoutMS") == expected


def test_socket_timeout_is_above_the_longest_change_stream_wait():
    from databricks.labs.community_connector.sources.mongodb import mongodb  # pylint: disable=import-outside-toplevel
    assert mongodb_auth.DEFAULT_SOCKET_TIMEOUT_MS > mongodb.MAX_AWAIT_MS


def test_certificate_files_are_removed_when_building_the_client_fails(monkeypatch, tmp_path):
    monkeypatch.setattr(mongodb_auth.tempfile, "tempdir", str(tmp_path))
    factory = MongoClientFactory({"connection_uri": "mongodb://h:27017/", "tls_ca_pem": "PEM"})

    def fail(_self):
        factory._file_option("tls_ca_pem", ".pem")  # pylint: disable=protected-access
        raise RuntimeError("could not fetch keys")

    monkeypatch.setattr(MongoClientFactory, "build_kwargs", fail)
    with pytest.raises(RuntimeError, match="could not fetch keys"):
        factory.create()
    assert not list(tmp_path.iterdir())


# Resume tokens from a MongoDB 8.0.40 replica set (collection "tok.t", 2026-12-13), in the
# order the change stream returned them: a high-water mark, inserts with an int, a long
# string and a compound _id, a transaction (3 events at one cluster time), a delete, and
# a later high-water mark. Their lengths are 32, 166, 786, 196, 166, 168, 168, 166 and 32.
REAL_TOKENS_IN_STREAM_ORDER = [
    ("hwm_before", "826B1E1F47000000022B0429296E1404"),
    ("insert", "826B1E1F47000000022B042C0100296E5A1004F012EF55FE674DC696122AD1CA4299F0463C6F7065726174696F6E54797065003C696E736572740046646F63756D656E744B657900461E5F6964002B02000004"),
    ("insert", "826B1E1F47000000032B042C0100296E5A1004F012EF55FE674DC696122AD1CA4299F0463C6F7065726174696F6E54797065003C696E736572740046646F63756D656E744B657900463C5F6964003CE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645FE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645FE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645FE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645FE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645FE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645FE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645FE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645FE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645FE69687E5AD97E58897E381AEE381A8E381A6E38282E995B7E381845F69645F00000004"),
    ("insert", "826B1E1F47000000042B042C0100296E5A1004F012EF55FE674DC696122AD1CA4299F0463C6F7065726174696F6E54797065003C696E736572740046646F63756D656E744B65790046465F696400461EE8A487E59088002B021E6E002B0400000004"),
    ("insert 4", "826B1E1F47000000052B042C0100296E5A1004F012EF55FE674DC696122AD1CA4299F0463C6F7065726174696F6E54797065003C696E736572740046646F63756D656E744B657900461E5F6964002BC8000004"),
    ("insert 4", "826B1E1F47000000052B042C01002B026E5A1004F012EF55FE674DC696122AD1CA4299F0463C6F7065726174696F6E54797065003C696E736572740046646F63756D656E744B657900461E5F6964002BCA000004"),
    ("update 4", "826B1E1F47000000052B042C01002B046E5A1004F012EF55FE674DC696122AD1CA4299F0463C6F7065726174696F6E54797065003C7570646174650046646F63756D656E744B657900461E5F6964002B02000004"),
    ("delete", "826B1E1F47000000062B042C0100296E5A1004F012EF55FE674DC696122AD1CA4299F0463C6F7065726174696F6E54797065003C64656C6574650046646F63756D656E744B657900461E5F6964002B02000004"),
    ("hwm_after", "826B1E1F47000000072B0429296E1404"),
]


def test_resume_token_strings_sort_in_stream_order():
    # The connector compares resume tokens as strings (see mongodb_utils.token_data).
    tokens = [t for _, t in REAL_TOKENS_IN_STREAM_ORDER]
    assert len({len(t) for t in tokens}) == 5
    assert sorted(tokens) == tokens
    hwm_before, first_event = tokens[0], tokens[1]
    assert hwm_before[:18] == first_event[:18]   # the same cluster time
    assert hwm_before < first_event              # a high-water mark sorts before its events
    long_event, next_event = tokens[2], tokens[3]
    assert len(long_event) > len(next_event) and long_event < next_event  # time decides first


def test_token_after_orders_tokens_of_one_version_as_strings():
    from databricks.labs.community_connector.sources.mongodb.mongodb_utils import token_after  # pylint: disable=import-outside-toplevel

    tokens = [t for _, t in REAL_TOKENS_IN_STREAM_ORDER]
    for earlier, later in zip(tokens, tokens[1:]):
        assert token_after(later, earlier) and not token_after(earlier, later)
    assert not token_after(tokens[0], tokens[0])
    assert not token_after(None, tokens[0]) and not token_after(tokens[0], None)


def test_token_after_uses_only_the_cluster_time_across_token_versions():
    # After an upgrade an offset can hold a version 1 token while the stream returns
    # version 2 tokens. The version is encoded before the token type, so comparing the
    # strings would put a version 2 high-water mark after a version 1 event at the same
    # cluster time; then a window could end before its end event was read.
    from databricks.labs.community_connector.sources.mongodb.mongodb_utils import token_after  # pylint: disable=import-outside-toplevel

    time_t, later_t = "826B1E1F4700000005", "826B1E1F4700000006"
    event_v1 = time_t + "2B02" + "2C0100296E5A1004"   # version 1, an event at T
    hwm_v2 = time_t + "2B04" + "29296E1404"            # version 2, a high-water mark at T
    assert hwm_v2 > event_v1                           # what a string comparison says
    assert not token_after(hwm_v2, event_v1)           # same cluster time: not after
    assert not token_after(event_v1, hwm_v2)
    assert token_after(later_t + "2B04" + "29296E1404", event_v1)   # a later time is after
    assert token_after("82FFFFFFFF00000000", "82FFFFFFFE00000000")  # unknown layout: time only
    assert not token_after("82FFFFFFFF00000000AA", "82FFFFFFFF00000000")
