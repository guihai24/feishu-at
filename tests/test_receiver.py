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
