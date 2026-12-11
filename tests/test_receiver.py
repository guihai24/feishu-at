import asyncio
from threading import Event
import time

import pytest

from collab_probe.receiver import FeishuReceiver


def test_receiver_owns_sdk_loop_and_disconnects_before_returning(tmp_path):
    import lark_oapi as lark
    connected, disconnected = Event(), Event()
    class LocalClient(lark.ws.Client):
        async def _connect(self):
            self._conn = object()
            connected.set()
        async def _disconnect(self):
            self._conn = None
            disconnected.set()
        async def _ping_loop(self):
            while True:
                await asyncio.sleep(1)
    with FeishuReceiver("cli_test", "not-a-real-secret", lambda _: None, factory=LocalClient, lease_dir=tmp_path) as receiver:
        assert connected.wait(1)
        assert receiver.ready()
        with pytest.raises(RuntimeError, match="owned"):
            FeishuReceiver("cli_test", "not-a-real-secret", lambda _: None, factory=LocalClient, lease_dir=tmp_path)
    assert disconnected.is_set()
    assert not receiver.thread.is_alive()


def test_receiver_connection_failure_does_not_release_a_live_lease(tmp_path):
    import lark_oapi as lark
    class FailedClient(lark.ws.Client):
        async def _connect(self):
            raise ValueError("failed connection")
    with FeishuReceiver("cli_failure", "no-secret", lambda _: None, factory=FailedClient, lease_dir=tmp_path) as receiver:
        deadline = time.monotonic() + 1
        while not receiver.failed.is_set() and time.monotonic() < deadline:
            time.sleep(.01)
        assert receiver.failed.is_set()
        assert not receiver.ready()


def test_background_receive_reconnect_failure_stops_owned_receiver(tmp_path):
    import lark_oapi as lark
    class FailedReconnect(lark.ws.Client):
        async def _connect(self):
            self._conn = object()
            from importlib import import_module
            import_module("lark_oapi.ws.client").loop.create_task(self._receive_message_loop())
        async def _receive_message_loop(self):
            await asyncio.sleep(.05)
            self._conn = None
            raise RuntimeError("terminal reconnect failure")
        async def _disconnect(self):
            self._conn = None
        async def _ping_loop(self):
            await asyncio.Event().wait()
    with FeishuReceiver("cli_reconnect", "no-secret", lambda _: None, factory=FailedReconnect, lease_dir=tmp_path) as receiver:
        assert receiver.failed.wait(1), "background receiver failure was not supervised"
        assert not receiver.ready()


def test_close_timeout_allows_retry_after_sdk_thread_finishes(tmp_path, monkeypatch):
    import lark_oapi as lark
    blocked, release = Event(), Event()
    class BlockingClient(lark.ws.Client):
        async def _connect(self):
            blocked.set(); release.wait(3)
            self._conn = object()
        async def _disconnect(self):
            self._conn = None
        async def _ping_loop(self):
            await asyncio.Event().wait()
    receiver = FeishuReceiver("cli_blocking", "no-secret", lambda _: None, factory=BlockingClient, lease_dir=tmp_path)
    assert blocked.wait(1)
    real_join = receiver.thread.join
    monkeypatch.setattr(receiver.thread, "join", lambda timeout=None: None)
    try:
        with pytest.raises(RuntimeError, match="ownership retained"):
            receiver.close()
    finally:
        release.set(); real_join(3)
        monkeypatch.setattr(receiver.thread, "join", real_join)
        receiver.close()
    with FeishuReceiver("cli_blocking", "no-secret", lambda _: None, factory=BlockingClient, lease_dir=tmp_path) as replacement:
        assert replacement.connected.wait(1)


def test_resolve_ws_proxy_priority_no_proxy_loopback_and_socks_guard():
    from collab_probe.receiver import UnsupportedProxyError, resolve_ws_proxy

    # HTTPS_PROXY wins over WSS_PROXY and ALL_PROXY for wss://
    env = {
        "HTTPS_PROXY": "http://proxy.corp:8080",
        "WSS_PROXY": "http://wss.corp:8443",
        "ALL_PROXY": "socks5://127.0.0.1:7890",
    }
    assert resolve_ws_proxy("wss://msg-frontier.feishu.cn/ws", env, socks_supported=False) == "http://proxy.corp:8080"

    # Falls back to WSS_PROXY, then ALL_PROXY; bare host:port gets http:// scheme
    assert resolve_ws_proxy("wss://msg-frontier.feishu.cn/ws", {"wss_proxy": "proxy.local:3128"}, socks_supported=False) == "http://proxy.local:3128"

    # SOCKS-only config fails closed cleanly when python-socks is absent, and never leaks proxy URL
    with pytest.raises(UnsupportedProxyError) as exc_info:
        resolve_ws_proxy("wss://msg-frontier.feishu.cn/ws", {"ALL_PROXY": "socks5h://user:secret@127.0.0.1:1080"}, socks_supported=False)
    assert "secret" not in str(exc_info.value)
    assert "1080" not in str(exc_info.value)
    assert resolve_ws_proxy("wss://msg-frontier.feishu.cn/ws", {"ALL_PROXY": "socks5h://127.0.0.1:1080"}, socks_supported=True) == "socks5h://127.0.0.1:1080"

    # Loopback always bypasses proxy
    for uri in ("wss://localhost/ws", "ws://127.0.0.1:8080/ws", "ws://127.0.1.1/ws", "ws://[::1]:9000/ws"):
        assert resolve_ws_proxy(uri, env, socks_supported=True) is None

    # NO_PROXY supports exact host, domain suffix, port, wildcard, and Linux CIDR
    assert resolve_ws_proxy("wss://msg-frontier.feishu.cn/ws", {**env, "NO_PROXY": ".feishu.cn"}, socks_supported=False) is None
    assert resolve_ws_proxy("wss://msg-frontier.feishu.cn/ws", {**env, "NO_PROXY": "feishu.cn"}, socks_supported=False) is None
    assert resolve_ws_proxy("wss://notfeishu.cn/ws", {**env, "NO_PROXY": "feishu.cn"}, socks_supported=False) == "http://proxy.corp:8080"
    assert resolve_ws_proxy("wss://msg-frontier.feishu.cn/ws", {**env, "NO_PROXY": "msg-frontier.feishu.cn:443"}, socks_supported=False) is None
    assert resolve_ws_proxy("wss://msg-frontier.feishu.cn/ws", {**env, "NO_PROXY": "msg-frontier.feishu.cn:8443"}, socks_supported=False) == "http://proxy.corp:8080"
    assert resolve_ws_proxy("wss://10.20.30.40/ws", {**env, "NO_PROXY": "10.0.0.0/8,172.16.0.0/12"}, socks_supported=False) is None
    assert resolve_ws_proxy("wss://msg-frontier.feishu.cn/ws", {**env, "NO_PROXY": "*"}, socks_supported=False) is None


def test_receiver_injects_env_proxy_and_restores_websockets_module(tmp_path, monkeypatch):
    import importlib
    import inspect
    import lark_oapi as lark

    ws_mod = importlib.import_module("lark_oapi.ws.client")
    orig_websockets = ws_mod.websockets
    seen = {}

    class FakeWebsockets:
        @staticmethod
        async def connect(uri, *, proxy=None, additional_headers=None):
            seen["uri"] = uri
            seen["proxy"] = proxy
            seen["additional_headers"] = additional_headers
            return object()

    monkeypatch.setattr(ws_mod, "websockets", FakeWebsockets)
    monkeypatch.setenv("HTTPS_PROXY", "http://user:secret@proxy.internal:8080")
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)

    class ProxyAwareClient(lark.ws.Client):
        async def _connect(self):
            kwargs = ws_mod._ws_connect_kwargs({"X-Test": "1"})
            assert "proxy" in inspect.signature(ws_mod.websockets.connect).parameters
            assert kwargs.get("proxy") is None
            self._conn = await ws_mod.websockets.connect("wss://msg-frontier.feishu.cn/ws", **kwargs)

        async def _disconnect(self):
            self._conn = None

        async def _ping_loop(self):
            await asyncio.Event().wait()

    with FeishuReceiver("cli_proxy_test", "no-secret", lambda _: None, factory=ProxyAwareClient, lease_dir=tmp_path) as receiver:
        assert receiver.connected.wait(1)
        assert receiver.ready()
        assert receiver.last_error is None
    assert seen["uri"] == "wss://msg-frontier.feishu.cn/ws"
    assert seen["proxy"] == "http://user:secret@proxy.internal:8080"
    assert ws_mod.websockets is FakeWebsockets
    # Restore real module cleanly (monkeypatch also restores after test)
    monkeypatch.setattr(ws_mod, "websockets", orig_websockets)


def test_receiver_records_sanitized_last_error_without_leaking_proxy_url(tmp_path):
    import lark_oapi as lark

    class ProxyFailClient(lark.ws.Client):
        async def _connect(self):
            raise ConnectionError("cannot reach http://user:topsecret@proxy.internal:8080")

    with FeishuReceiver("cli_err_test", "no-secret", lambda _: None, factory=ProxyFailClient, lease_dir=tmp_path) as receiver:
        assert receiver.failed.wait(1)
        assert receiver.last_error == "ConnectionError"
        assert "topsecret" not in (receiver.last_error or "")
        snap = receiver.health_snapshot()
        assert snap["connected"] is False
        assert snap["failed"] is True
        assert snap["last_error"] == "ConnectionError"
        assert snap["connected_since"] is None
        assert snap["last_event_at"] is None


def test_receiver_health_snapshot_tracks_connected_since_and_last_event_at(tmp_path):
    import json
    import lark_oapi as lark

    received = []

    class LocalClient(lark.ws.Client):
        async def _connect(self):
            self._conn = object()

        async def _disconnect(self):
            self._conn = None

        async def _ping_loop(self):
            await asyncio.Event().wait()

    with FeishuReceiver("cli_snap", "no-secret", received.append, factory=LocalClient, lease_dir=tmp_path) as receiver:
        assert receiver.connected.wait(1)
        before = receiver.health_snapshot()
        assert before["connected"] is True
        assert before["failed"] is False
        assert before["last_error"] is None
        assert isinstance(before["connected_since"], float)
        assert before["last_event_at"] is None
        event_payload = json.dumps({
            "schema": "2.0",
            "header": {"app_id": "cli_snap", "event_type": "im.message.receive_v1"},
            "event": {"sender": {"sender_type": "user"}, "message": {"message_id": "om_1"}},
        }).encode()
        receiver.client._event_handler._do_without_validation(event_payload)
        after = receiver.health_snapshot()
        assert len(received) == 1
        assert isinstance(after["last_event_at"], float)
        assert after["last_event_at"] >= before["connected_since"]
    closed = receiver.health_snapshot()
    assert closed["connected"] is False
    assert closed["connected_since"] is None
    assert closed["last_error"] is not None


def test_receiver_clean_reconnect_does_not_fail_while_dead_loop_and_timeout_do(tmp_path):
    """Verify exact lark_oapi reconnect semantics:
    1) Clean exit of old `_receive_message_loop` AFTER successful reconnect (`_conn` alive) MUST NOT fail.
    2) Clean exit of `_receive_message_loop` with `_conn is None` MUST fail with `SdkTaskEnded:_receive_message_loop`.
    3) Clean exit of `_ping_loop` MUST fail with `SdkTaskEnded:_ping_loop`.
    4) `on_reconnecting`/`on_reconnected` populate `reconnecting`/`disconnected_since`/`last_error`,
       and `check_disconnect_timeout(300)` tolerates 200s and trips `ReconnectTimeout` at 301s.
    """
    class ReconnectClient:
        def __init__(self, app_id, secret, *, event_handler, log_level):
            self._conn = None
            self._auto_reconnect = True
            self.on_reconnecting = lambda: None
            self.on_reconnected = lambda: None

        async def _connect(self):
            self._conn = object()

        async def _disconnect(self):
            self._conn = None

        async def _ping_loop(self):
            await asyncio.Event().wait()

    # Case 1 + 4: on_reconnecting -> clean old receive_loop exit AFTER new _conn -> on_reconnected -> stays healthy
    with FeishuReceiver("cli_rc1", "no-secret", lambda *_: None, factory=ReconnectClient, lease_dir=tmp_path) as rx:
        assert rx.connected.wait(1)
        # Simulate disconnect + on_reconnecting
        rx.client._conn = None
        rx.client.on_reconnecting()
        snap_dc = rx.health_snapshot()
        assert snap_dc["connected"] is False
        assert snap_dc["failed"] is False
        assert snap_dc["reconnecting"] is True
        assert snap_dc["last_error"] == "reconnecting"
        assert isinstance(snap_dc["disconnected_since"], float)

        # Watchdog at 200s (<300s) MUST NOT trip (tolerates 2 SDK retry cycles)
        assert rx.check_disconnect_timeout(300.0, now=snap_dc["disconnected_since"] + 200.0) is False
        assert rx.failed.is_set() is False

        # Simulate successful reconnect: new _conn assigned BEFORE old _receive_message_loop returns cleanly
        async def _receive_message_loop():
            return None

        rx.client._conn = object()
        fut = asyncio.run_coroutine_threadsafe(_receive_message_loop(), rx.loop)
        fut.result(timeout=2)
        rx.client.on_reconnected()
        snap_ok = rx.health_snapshot()
        assert snap_ok["connected"] is True
        assert snap_ok["failed"] is False
        assert snap_ok["reconnecting"] is False
        assert snap_ok["last_error"] is None
        assert snap_ok["disconnected_since"] is None

        # Now simulate stuck reconnect past 300s -> trips ReconnectTimeout!
        rx.client._conn = None
        rx.client.on_reconnecting()
        dc_at = rx.disconnected_since
        assert dc_at is not None
        assert rx.check_disconnect_timeout(300.0, now=dc_at + 301.0) is True
        assert rx.failed.is_set() is True
        assert rx.last_error == "ReconnectTimeout"

    # Case 2: clean exit of _receive_message_loop when _conn is None -> immediate SdkTaskEnded fail
    with FeishuReceiver("cli_rc2", "no-secret", lambda *_: None, factory=ReconnectClient, lease_dir=tmp_path) as rx2:
        assert rx2.connected.wait(1)
        rx2.client._conn = None

        async def _receive_message_loop():
            return None

        fut = asyncio.run_coroutine_threadsafe(_receive_message_loop(), rx2.loop)
        fut.result(timeout=2)
        assert rx2.failed.wait(1)
        assert rx2.last_error == "SdkTaskEnded:_receive_message_loop"

    # Case 3: clean exit of _ping_loop -> immediate SdkTaskEnded:_ping_loop fail
    with FeishuReceiver("cli_rc3", "no-secret", lambda *_: None, factory=ReconnectClient, lease_dir=tmp_path) as rx3:
        assert rx3.connected.wait(1)

        async def _ping_loop():
            return None

        fut = asyncio.run_coroutine_threadsafe(_ping_loop(), rx3.loop)
        fut.result(timeout=2)
        assert rx3.failed.wait(1)
        assert rx3.last_error == "SdkTaskEnded:_ping_loop"
