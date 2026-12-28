"""Focused request/retry/parsing tests using a recording fake for ``requests.post``."""

from datetime import date, timedelta

import pytest
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from databricks.labs.community_connector.sources.jack_henry_jxchange import (
    jack_henry_jxchange as jx,
)

_KEY = (
    rsa.generate_private_key(public_exponent=65537, key_size=2048)
    .private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    .decode("ascii")
)
_TOKEN_URL = "https://jx.example.test/oauth/token"
_SOAP_URL = "https://jx.example.test/soap"
_NS = "http://jackhenry.com/jxchange/TPG/2008"


class FakeResp:
    def __init__(self, status=200, text="", headers=None, json_body=None):
        self.status_code = status
        self.text = text
        self.content = text.encode("utf-8")
        self.headers = headers or {}
        self._json = json_body

    def json(self):
        if self._json is None:
            raise ValueError("no json")
        return self._json


def token(value="tok"):
    return FakeResp(json_body={"access_token": value, "expires_in": 3600})


def search(action, recs, more=False, cursor=""):
    return FakeResp(
        text=(
            f'<Envelope><Body><{action}Response xmlns="{_NS}"><SrchMsgRsHdr>'
            f"<MoreRec>{str(more).lower()}</MoreRec><Cursor>{cursor}</Cursor></SrchMsgRsHdr>"
            f"<Arr>{recs}</Arr></{action}Response></Body></Envelope>"
        )
    )


def acct(acct_id, br="1"):
    return (
        f"<GLAcctSrchRec><AcctId>{acct_id}</AcctId><BrCode>{br}</BrCode>"
        "<GLCostCtr>0</GLCostCtr><GLProdCode>0</GLProdCode><CurBal>1.50</CurBal></GLAcctSrchRec>"
    )


class Net:
    """Scripted responses per target; records every call it receives."""

    def __init__(self, monkeypatch):
        self.queues = {"token": [], "GLAcctSrch": [], "GLHistSrch": []}
        self.calls = []
        self.sleeps = []
        monkeypatch.setattr(jx.requests, "post", self.post)
        monkeypatch.setattr(jx.time, "sleep", self.sleeps.append)

    def post(self, url, data=None, headers=None, timeout=None):
        if url == _TOKEN_URL:
            key = "token"
        else:
            key = headers["SOAPAction"].strip('"').rsplit("/", 1)[-1]
        self.calls.append({"key": key, "url": url, "data": data, "headers": headers,
                           "timeout": timeout})
        item = self.queues[key].pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def sent(self, key):
        return [c for c in self.calls if c["key"] == key]


@pytest.fixture
def net(monkeypatch):
    return Net(monkeypatch)


def make():
    return jx.JackHenryJxchangeLakeflowConnect({
        "soap_url": _SOAP_URL, "token_url": _TOKEN_URL, "client_id": "c",
        "private_key": _KEY, "inst_rt_id": "011001276",
    })


def read_accounts(conn, opts=None):
    rows, offset = conn.read_table("gl_accounts", None, {"acct_id_prefixes": "1", **(opts or {})})
    assert offset == {}
    return list(rows)


def test_request_carries_params_headers_and_timeout(net):
    net.queues["token"] = [token()]
    net.queues["GLAcctSrch"] = [search("GLAcctSrch", acct("10"))]
    rows = read_accounts(make(), {"page_size": "7"})
    assert [r["AcctId"] for r in rows] == ["10"]
    call = net.sent("GLAcctSrch")[0]
    body = call["data"].decode()
    assert "<MaxRec>7</MaxRec>" in body and '<AcctId SrchType="StartsWith">1</AcctId>' in body
    assert call["headers"]["Authorization"] == "Bearer tok"
    assert call["timeout"] == jx._TIMEOUT
    assert net.sent("token")[0]["data"]["grant_type"] == "client_credentials"


def test_401_refreshes_token_without_using_retry_budget(net):
    net.queues["token"] = [token("old"), token("new")]
    net.queues["GLAcctSrch"] = [FakeResp(401, "denied"), search("GLAcctSrch", acct("10"))]
    rows = read_accounts(make())
    assert len(rows) == 1
    assert [c["headers"]["Authorization"] for c in net.sent("GLAcctSrch")] == [
        "Bearer old", "Bearer new"]
    assert len(net.sent("token")) == 2 and net.sleeps == []


def test_second_401_fails(net):
    net.queues["token"] = [token("a"), token("b")]
    net.queues["GLAcctSrch"] = [FakeResp(401, "x"), FakeResp(401, "y")]
    with pytest.raises(RuntimeError, match="HTTP 401"):
        read_accounts(make())


def test_429_honors_retry_after_unclamped(net):
    net.queues["token"] = [token()]
    net.queues["GLAcctSrch"] = [
        FakeResp(429, "slow", {"Retry-After": "120"}), search("GLAcctSrch", acct("10"))]
    assert len(read_accounts(make())) == 1
    assert net.sleeps == [120.0]


def test_5xx_backoff_then_exhaustion(net):
    net.queues["token"] = [token()]
    net.queues["GLAcctSrch"] = [FakeResp(503, "down")] * (jx._MAX_RETRIES + 1)
    with pytest.raises(RuntimeError, match="HTTP 503"):
        read_accounts(make())
    assert len(net.sent("GLAcctSrch")) == jx._MAX_RETRIES + 1
    assert len(net.sleeps) == jx._MAX_RETRIES
    assert 1.0 <= net.sleeps[0] <= 1.5 and 2.0 <= net.sleeps[1] <= 3.0


def test_bad_retry_after_falls_back_to_backoff(net):
    net.queues["token"] = [token()]
    net.queues["GLAcctSrch"] = [
        FakeResp(500, "x", {"Retry-After": "Wed, 21 Oct"}), search("GLAcctSrch", acct("10"))]
    read_accounts(make())
    assert 1.0 <= net.sleeps[0] <= 1.5


def test_connection_error_retried_then_raised(net):
    net.queues["token"] = [token()]
    conn = make()
    net.queues["GLAcctSrch"] = [requests.ConnectionError("boom"), search("GLAcctSrch", acct("1"))]
    assert len(read_accounts(conn)) == 1
    net.queues["GLAcctSrch"] = [requests.Timeout("t")] * (jx._MAX_RETRIES + 1)
    with pytest.raises(RuntimeError, match="failed after retries"):
        read_accounts(conn)


def test_other_4xx_fails_fast_with_bounded_body(net):
    net.queues["token"] = [token()]
    net.queues["GLAcctSrch"] = [FakeResp(400, "E" * 5000)]
    with pytest.raises(RuntimeError) as exc:
        read_accounts(make())
    assert len(net.sent("GLAcctSrch")) == 1 and net.sleeps == []
    assert len(str(exc.value)) < 400


def test_token_retry_and_failures(net):
    net.queues["token"] = [FakeResp(503), FakeResp(429, headers={"Retry-After": "2"}), token()]
    net.queues["GLAcctSrch"] = [search("GLAcctSrch", acct("1"))]
    assert len(read_accounts(make())) == 1
    assert net.sleeps[1] == 2.0

    net.queues["token"] = [requests.ConnectionError("x")] * (jx._MAX_RETRIES + 1)
    with pytest.raises(RuntimeError, match="Token request failed after retries"):
        read_accounts(make())

    net.queues["token"] = [FakeResp(503)] * (jx._MAX_RETRIES + 1)
    with pytest.raises(RuntimeError, match="HTTP 503"):
        read_accounts(make())

    net.queues["token"] = [FakeResp(400, "bad")]
    with pytest.raises(RuntimeError, match="HTTP 400"):
        read_accounts(make())

    net.queues["token"] = [FakeResp(200, json_body={"nope": 1})]
    with pytest.raises(RuntimeError, match="access_token"):
        read_accounts(make())


def test_invalid_private_key_is_value_error(net):
    conn = make()
    conn._private_key = "not a key"
    with pytest.raises(ValueError, match="private_key"):
        read_accounts(conn)


def test_pagination_follows_cursor_and_rejects_missing_cursor(net):
    net.queues["token"] = [token()]
    conn = make()
    net.queues["GLAcctSrch"] = [
        search("GLAcctSrch", acct("10"), more=True, cursor="2"),
        search("GLAcctSrch", acct("11")),
    ]
    assert [r["AcctId"] for r in read_accounts(conn)] == ["10", "11"]
    assert "<Cursor>2</Cursor>" in net.sent("GLAcctSrch")[1]["data"].decode()

    net.queues["GLAcctSrch"] = [search("GLAcctSrch", acct("10"), more=True, cursor="")]
    with pytest.raises(RuntimeError, match="MoreRec=true"):
        read_accounts(conn)


def test_soap_fault_errcat_and_invalid_xml(net):
    net.queues["token"] = [token()]
    conn = make()
    net.queues["GLAcctSrch"] = [FakeResp(text="<Envelope><Body><Fault><faultstring>bad "
                                              "thing</faultstring></Fault></Body></Envelope>")]
    with pytest.raises(RuntimeError, match="SOAP fault: .*bad thing"):
        read_accounts(conn)

    net.queues["GLAcctSrch"] = [FakeResp(text=(
        "<E><MsgRecInfo><ErrCat>Error</ErrCat><ErrCode>9</ErrCode>"
        "<ErrDesc>nope</ErrDesc></MsgRecInfo></E>"))]
    with pytest.raises(RuntimeError, match="failed: 9 nope"):
        read_accounts(conn)

    net.queues["GLAcctSrch"] = [FakeResp(text="<not xml")]
    with pytest.raises(RuntimeError, match="invalid XML"):
        read_accounts(conn)


def test_accounts_dedupe_across_prefixes(net):
    net.queues["token"] = [token()]
    net.queues["GLAcctSrch"] = [
        search("GLAcctSrch", acct("10") + acct("10", br="2")),
        search("GLAcctSrch", acct("10")),
    ]
    rows, _ = make().read_table("gl_accounts", None, {"acct_id_prefixes": "1, 10"})
    assert [(r["AcctId"], r["BrCode"]) for r in rows] == [("10", "1"), ("10", "2")]


def test_history_parses_remarks_and_sends_account_key(net):
    today = date.today()
    start = today - timedelta(days=2)
    hist = (
        "<GLHistSrchRec><AcctId>10</AcctId><BatchNum>907</BatchNum><SeqNum>99</SeqNum>"
        f"<PostDt>{today.isoformat()}</PostDt><Amt>.02</Amt><EffDt/>"
        "<TrnDescArray><RmkInfo><Rmk>first</Rmk></RmkInfo><RmkInfo><Rmk> </Rmk></RmkInfo>"
        "</TrnDescArray><Ignored>x</Ignored></GLHistSrchRec>"
        "<GLHistSrchRec><AcctId>10</AcctId><SeqNum>98</SeqNum></GLHistSrchRec>"
    )
    net.queues["token"] = [token()]
    net.queues["GLAcctSrch"] = [search("GLAcctSrch", acct("10"))]
    net.queues["GLHistSrch"] = [search("GLHistSrch", hist)]
    rows, offset = make().read_table(
        "gl_account_history", None,
        {"start_date": start.isoformat(), "window_days": "2", "acct_id_prefixes": "1"},
    )
    rows = list(rows)
    assert rows[0]["TrnDescArray"] == [{"Rmk": "first"}, {"Rmk": None}]
    assert rows[0]["EffDt"] is None and rows[0]["Amt"] == ".02" and "Ignored" not in rows[0]
    assert rows[1]["TrnDescArray"] is None and rows[1]["BatchNum"] is None
    body = net.sent("GLHistSrch")[0]["data"].decode()
    for frag in ("<AcctId>10</AcctId>", "<BrCode>1</BrCode>", "<GLCostCtr>0</GLCostCtr>",
                 "<GLProdCode>0</GLProdCode>", f"<StartDt>{start.isoformat()}</StartDt>",
                 f"<EndDt>{(start + timedelta(days=1)).isoformat()}</EndDt>",
                 "<MemoPostInc>Excl</MemoPostInc>", "<SrtMthd>PostDt</SrtMthd>"):
        assert frag in body
    assert offset == {"cursor": (start + timedelta(days=1)).isoformat()}


def test_future_start_date_makes_no_requests(net):
    future = (date.today() + timedelta(days=3)).isoformat()
    rows, offset = make().read_table("gl_account_history", None, {"start_date": future})
    assert list(rows) == [] and offset == {} and net.calls == []


def test_constructor_and_option_validation():
    with pytest.raises(ValueError, match="soap_url"):
        jx.JackHenryJxchangeLakeflowConnect({})
    conn = make()
    with pytest.raises(ValueError, match="not supported"):
        conn.read_table("nope", None, {})
    with pytest.raises(ValueError, match="acct_id_prefixes"):
        conn.read_table("gl_accounts", None, {"acct_id_prefixes": " , "})
    with pytest.raises(ValueError, match="page_size"):
        conn.read_table("gl_accounts", None, {"page_size": "abc"})
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        conn.read_table("gl_account_history", {"cursor": "garbage"}, {})


def _hist(day, seq):
    return (f"<GLHistSrchRec><AcctId>10</AcctId><SeqNum>{seq}</SeqNum>"
            f"<PostDt>{day.isoformat()}</PostDt></GLHistSrchRec>")


def _read_history(net, cursor, opts, responses):
    """Read history with one scripted GLHistSrch response per expected SOAP call."""
    today = date.today()
    net.queues["token"] = [token()]
    net.queues["GLAcctSrch"] = [search("GLAcctSrch", acct("10"))]
    net.queues["GLHistSrch"] = [
        search("GLHistSrch", "".join(_hist(today - timedelta(days=d), i)
                                     for i, d in enumerate(days)))
        for days in responses
    ]
    start_offset = {"cursor": (today - timedelta(days=cursor)).isoformat()} if cursor else None
    options = {"acct_id_prefixes": "1", "window_days": "30", "lookback_days": "0", **opts}
    if not cursor:
        options["start_date"] = (today - timedelta(days=9)).isoformat()
    conn = make()
    rows, offset = conn.read_table("gl_account_history", start_offset, options)
    return conn, list(rows), offset


def _windows(net):
    out = []
    for call in net.sent("GLHistSrch"):
        body = call["data"].decode()
        out.append((body.split("<StartDt>")[1].split("<")[0],
                    body.split("<EndDt>")[1].split("<")[0]))
    return out


def _iso(days_ago):
    return (date.today() - timedelta(days=days_ago)).isoformat()


def test_max_records_fetches_day_by_day_and_stops_at_cap(net):
    # Two rows per day, cap 3: day 9 (2 rows) is under the cap, day 8 reaches it.
    _, rows, offset = _read_history(
        net, None, {"max_records_per_batch": "3"}, [[9, 9], [8, 8], [7, 7]])
    assert len(rows) == 4
    assert offset == {"cursor": _iso(8)}
    assert _windows(net) == [(_iso(9), _iso(9)), (_iso(8), _iso(8))]
    assert len(net.queues["GLHistSrch"]) == 1  # day 7 was never requested


def test_max_records_first_chunk_covers_lookback_and_cursor_advances(net):
    # cursor 6 days ago, lookback 3: one request spans the lookback plus the first new day.
    _, rows, offset = _read_history(
        net, 6, {"max_records_per_batch": "1", "lookback_days": "3"}, [[7, 7, 5, 5]])
    assert len(rows) == 4
    assert offset == {"cursor": _iso(5)}
    assert _windows(net) == [(_iso(8), _iso(5))]


def test_max_records_under_cap_or_unset_reads_whole_window(net):
    _, rows, offset = _read_history(
        net, None, {"max_records_per_batch": "10"}, [[9]] + [[]] * 8 + [[1, 2]])
    assert len(rows) == 3 and offset == {"cursor": date.today().isoformat()}
    assert len(net.sent("GLHistSrch")) == 10
    _, rows, offset = _read_history(net, None, {}, [[1, 2, 3]])
    assert len(rows) == 3 and offset == {"cursor": date.today().isoformat()}
    assert _windows(net)[-1] == (_iso(9), date.today().isoformat())


def test_max_records_cap_validation(net):
    with pytest.raises(ValueError, match="max_records_per_batch"):
        make().read_table("gl_account_history", None, {
            "start_date": "2024-01-01", "max_records_per_batch": "0"})


def test_history_options_reach_the_soap_request(net):
    _, _, offset = _read_history(
        net, None,
        {"memo_post_inc": "Only", "batch_num": "907", "window_days": "4", "page_size": "5"},
        [[]])
    body = net.sent("GLHistSrch")[0]["data"].decode()
    assert "<MemoPostInc>Only</MemoPostInc>" in body
    assert "<BatchNum>907</BatchNum>" in body and "<MaxRec>5</MaxRec>" in body
    assert _windows(net) == [(_iso(9), _iso(6))]  # window_days=4
    assert offset == {"cursor": _iso(6)}


def test_lookback_widens_start_date_once_per_connector(net):
    conn, _, offset = _read_history(net, 8, {"lookback_days": "2", "window_days": "2"}, [[]])
    # base = cursor+1 = 7 days ago; lookback 2 -> StartDt 9 days ago; window_days=2 -> End 6 ago.
    assert _windows(net) == [(_iso(9), _iso(6))]
    assert offset == {"cursor": _iso(6)}
    # A second read in the same trigger must not apply the lookback again.
    net.queues["GLHistSrch"] = [search("GLHistSrch", "")]
    rows, _ = conn.read_table(
        "gl_account_history", offset,
        {"acct_id_prefixes": "1", "window_days": "2", "lookback_days": "2"})
    assert list(rows) == []
    assert _windows(net)[-1] == (_iso(5), _iso(4))


def test_invalid_memo_post_inc_rejected_before_any_request(net):
    with pytest.raises(ValueError, match="memo_post_inc"):
        make().read_table("gl_account_history", None, {
            "start_date": _iso(3), "memo_post_inc": "Bogus"})
    assert net.calls == []


@pytest.mark.parametrize("fmt", [serialization.PrivateFormat.PKCS8,
                                 serialization.PrivateFormat.TraditionalOpenSSL])
def test_rs256_assertion_verifies_with_public_key(fmt):
    import base64
    import json
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding
    from databricks.labs.community_connector.sources.jack_henry_jxchange.jack_henry_jxchange import (
        _sign_rs256,
    )

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, fmt,
                            serialization.NoEncryption()).decode()
    token = _sign_rs256({"iss": "c"}, pem, {"kid": "k1"})
    head, body, sig = token.split(".")

    def dec(part):
        return base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))

    assert json.loads(dec(head)) == {"alg": "RS256", "typ": "JWT", "kid": "k1"}
    assert json.loads(dec(body)) == {"iss": "c"}
    key.public_key().verify(dec(sig), f"{head}.{body}".encode(),
                            padding.PKCS1v15(), hashes.SHA256())
