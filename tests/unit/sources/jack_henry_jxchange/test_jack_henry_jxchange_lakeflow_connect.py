from datetime import date, timedelta

from databricks.labs.community_connector.sources.jack_henry_jxchange.jack_henry_jxchange import (
    JackHenryJxchangeLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


def _generate_pem_key() -> str:
    """A real RSA key: the connector signs a JWT assertion with it."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")


class TestJackHenryJxchangeConnector(LakeflowConnectTests):
    connector_class = JackHenryJxchangeLakeflowConnect
    simulator_source = "jack_henry_jxchange"
    sample_records = 5

    # ``start_date`` is required for gl_account_history; one year back keeps the
    # first window small while still covering the synthesized corpus.
    table_configs = {
        "gl_accounts": {"page_size": "2"},
        "gl_account_history": {
            "start_date": (date.today() - timedelta(days=365)).isoformat(),
            "window_days": "400",
            "page_size": "2",
        },
    }

    # Stand-in credentials; the simulator never validates them, but the
    # private key must parse because the connector signs a JWT assertion.
    replay_config = {
        "soap_url": "https://jx.example.test/soap",
        "token_url": "https://jx.example.test/oauth/token",
        "client_id": "sim-client",
        "private_key": _generate_pem_key(),
        "inst_rt_id": "sim-rt",
        "inst_env": "TEST",
        "consumer_name": "sim-consumer",
        "consumer_prod": "sim-product",
        "jwt_audience": "https://jx.example.test/oauth/token",
        "key_id": "sim-key-id",
        "scope": "sim-scope",
    }

    # ------------------------------------------------------------------
    # Sent-request assertions (connector wired to the simulator)
    # ------------------------------------------------------------------


    def _fresh(self):
        conn = JackHenryJxchangeLakeflowConnect(dict(self.replay_config))
        conn._accounts = None
        return conn

    def test_accounts_sends_prefix_and_page_size(self, monkeypatch):
        conn = self._fresh()
        sent = []
        orig = conn._envelope
        monkeypatch.setattr(
            conn, "_envelope",
            lambda a, f, p, c: sent.append((a, f, p)) or orig(a, f, p, c),
        )
        rows, offset = conn.read_table(
            "gl_accounts", {}, {"acct_id_prefixes": "1, 2", "page_size": "2"}
        )
        rows = list(rows)
        assert offset == {}
        assert rows and all(r["AcctId"][0] in "12" for r in rows)
        prefixes = {f for a, f, _ in sent if a == "GLAcctSrch"}
        assert prefixes == {
            '<AcctId SrchType="StartsWith">1</AcctId>',
            '<AcctId SrchType="StartsWith">2</AcctId>',
        }
        assert {p for _, _, p in sent} == {2}

    def test_history_sends_window_memo_and_batch(self, monkeypatch):
        conn = self._fresh()
        sent = []
        orig = conn._envelope
        monkeypatch.setattr(
            conn, "_envelope",
            lambda a, f, p, c: sent.append((a, f, p)) or orig(a, f, p, c),
        )
        today = date.today()
        start = today - timedelta(days=100)
        rows, offset = conn.read_table(
            "gl_account_history", {},
            {"start_date": start.isoformat(), "window_days": "10",
             "memo_post_inc": "Only", "batch_num": "1002", "page_size": "3",
             "acct_id_prefixes": "1"},
        )
        list(rows)
        hist = [f for a, f, _ in sent if a == "GLHistSrch"]
        assert hist, "history was never queried"
        end = start + timedelta(days=9)
        for f in hist:
            assert f"<StartDt>{start.isoformat()}</StartDt>" in f
            assert f"<EndDt>{end.isoformat()}</EndDt>" in f
            assert "<MemoPostInc>Only</MemoPostInc>" in f
            assert "<BatchNum>1002</BatchNum>" in f
        assert offset == {"cursor": end.isoformat()}

    def test_history_lookback_and_init_date_cap(self, monkeypatch):
        conn = self._fresh()
        sent = []
        orig = conn._envelope
        monkeypatch.setattr(
            conn, "_envelope",
            lambda a, f, p, c: sent.append((a, f)) or orig(a, f, p, c),
        )
        today = date.today()
        cursor = today - timedelta(days=10)
        opts = {"lookback_days": "3", "window_days": "400", "acct_id_prefixes": "1"}
        rows, offset = conn.read_table(
            "gl_account_history", {"cursor": cursor.isoformat()}, opts
        )
        list(rows)
        first = [f for a, f in sent if a == "GLHistSrch"]
        base = cursor + timedelta(days=1)
        assert first
        assert all(f"<StartDt>{(base - timedelta(days=3)).isoformat()}</StartDt>" in f
                   for f in first)
        # EndDt is capped at the init date despite the huge window.
        assert all(f"<EndDt>{today.isoformat()}</EndDt>" in f for f in first)
        assert offset == {"cursor": today.isoformat()}

        # Second window in same instance: no lookback applied again.
        sent.clear()
        conn._init_date = today + timedelta(days=30)
        rows, _ = conn.read_table(
            "gl_account_history", {"cursor": today.isoformat()}, opts
        )
        list(rows)
        second = [f for a, f in sent if a == "GLHistSrch"]
        assert second
        assert all(
            f"<StartDt>{(today + timedelta(days=1)).isoformat()}</StartDt>" in f
            for f in second
        )

        # Cursor at/after init date terminates with no request and same offset.
        sent.clear()
        conn._init_date = today
        rows, offset = conn.read_table(
            "gl_account_history", {"cursor": today.isoformat()}, opts
        )
        assert list(rows) == [] and not sent
        assert offset == {"cursor": today.isoformat()}

    def test_history_option_validation(self):
        import pytest

        conn = self._fresh()
        with pytest.raises(ValueError, match="start_date"):
            conn.read_table("gl_account_history", {}, {})
        with pytest.raises(ValueError, match="memo_post_inc"):
            conn.read_table(
                "gl_account_history", {},
                {"start_date": "2024-01-01", "memo_post_inc": "Bogus"},
            )
        with pytest.raises(ValueError, match="window_days"):
            conn.read_table(
                "gl_account_history", {},
                {"start_date": "2024-01-01", "window_days": "0"},
            )

    def test_future_start_date_returns_nothing(self):
        conn = self._fresh()
        future = (date.today() + timedelta(days=5)).isoformat()
        rows, offset = conn.read_table(
            "gl_account_history", {}, {"start_date": future}
        )
        assert list(rows) == [] and offset == {}
