"""Owned lifecycle shim for pinned lark-oapi 1.7.5's module-level SDK loop."""
import asyncio
import fcntl
import functools
from hashlib import sha256
import importlib
import importlib.util
import ipaddress
import logging
import os
from pathlib import Path
import tempfile
from threading import Event, Lock, Thread
import time
from urllib.parse import urlparse

logger = logging.getLogger("collab_probe.receiver")
_SDK_OWNER = Lock()


class UnsupportedProxyError(RuntimeError):
    """Raised when only a SOCKS proxy is configured but python-socks is not installed."""


def _is_loopback_host(host: str) -> bool:
    cleaned = host.strip().lower().strip("[]")
    if not cleaned:
        return False
    if cleaned == "localhost" or cleaned.endswith(".localhost"):
        return True
    try:
        return ipaddress.ip_address(cleaned).is_loopback
    except ValueError:
        return False


def _matches_no_proxy(host: str, port: int | None, no_proxy: str) -> bool:
    if not no_proxy:
        return False
    target_host = host.strip().lower().strip("[]")
    target_ip = None
    try:
        target_ip = ipaddress.ip_address(target_host)
    except ValueError:
        target_ip = None
    for raw in no_proxy.split(","):
        entry = raw.strip().lower()
        if not entry:
            continue
        if entry == "*":
            return True
        if "/" in entry and target_ip is not None:
            try:
                if target_ip in ipaddress.ip_network(entry, strict=False):
                    return True
            except ValueError:
                pass
            continue
        entry_host = entry
        entry_port = None
        if entry.startswith("["):
            if "]:" in entry:
                entry_host, port_part = entry.rsplit("]:", 1)
                entry_host = entry_host[1:]
                entry_port = port_part
            elif entry.endswith("]"):
                entry_host = entry[1:-1]
        elif entry.count(":") == 1:
            entry_host, entry_port = entry.rsplit(":", 1)
        if entry_port is not None:
            if port is None or str(port) != entry_port:
                continue
        if not entry_host:
            continue
        if target_ip is not None:
            try:
                if target_ip == ipaddress.ip_address(entry_host):
                    return True
            except ValueError:
                pass
            continue
        suffix = entry_host.lstrip(".")
        if not suffix:
            continue
        if target_host == suffix or target_host.endswith("." + suffix):
            return True
    return False


def _socks_supported() -> bool:
    return importlib.util.find_spec("python_socks") is not None


def resolve_ws_proxy(uri: str, env=None, *, socks_supported: bool | None = None) -> str | None:
    """Resolve an explicit environment proxy for a WebSocket URI without reading OS registries.

    Loopback hosts and NO_PROXY matches always connect directly. SOCKS URLs are
    skipped unless python-socks is installed so desktop ALL_PROXY=socks5://...
    configs do not break direct or HTTP-CONNECT fallback.
    """
    env_map = os.environ if env is None else env
    parsed = urlparse(uri)
    scheme = (parsed.scheme or "").lower()
    host = parsed.hostname
    if not host or _is_loopback_host(host):
        return None
    port = parsed.port
    if port is None:
        port = 443 if scheme in {"wss", "https"} else 80 if scheme in {"ws", "http"} else None
    no_proxy = env_map.get("NO_PROXY") or env_map.get("no_proxy") or ""
    if _matches_no_proxy(host, port, no_proxy):
        return None
    if scheme in {"wss", "https"}:
        keys = ("HTTPS_PROXY", "https_proxy", "WSS_PROXY", "wss_proxy", "ALL_PROXY", "all_proxy")
    else:
        keys = ("HTTP_PROXY", "http_proxy", "WS_PROXY", "ws_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy")
    can_socks = _socks_supported() if socks_supported is None else bool(socks_supported)
    saw_unsupported_socks = False
    for key in keys:
        raw = (env_map.get(key) or "").strip()
        if not raw:
            continue
        candidate = raw if "://" in raw else f"http://{raw}"
        cand_scheme = (urlparse(candidate).scheme or "").lower()
        if cand_scheme in {"http", "https"}:
            return candidate
        if cand_scheme.startswith("socks"):
            if can_socks:
                return candidate
            saw_unsupported_socks = True
    if saw_unsupported_socks:
        raise UnsupportedProxyError("SOCKS proxy requires python-socks or an http(s) HTTPS_PROXY")
    return None


class _WebsocketsProxy:
    """Module-scoped websockets wrapper for lark_oapi.ws.client; never mutates global websockets."""

    def __init__(self, target):
        self._target = target
        orig_connect = target.connect

        @functools.wraps(orig_connect)
        def connect(uri, *args, **kwargs):
            if kwargs.get("proxy") is None:
                resolved = resolve_ws_proxy(uri)
                if resolved is not None:
                    kwargs["proxy"] = resolved
            return orig_connect(uri, *args, **kwargs)

        self.connect = connect

    def __getattr__(self, name):
        return getattr(self._target, name)


class FeishuReceiver:
    def __init__(self, app_id, secret, receive, *, factory=None, lease_dir=None, on_card_action=None, on_reaction_created=None, on_bot_added=None):
        import lark_oapi as lark
        if not _SDK_OWNER.acquire(blocking=False):
            raise RuntimeError("SDK loop already owned by another receiver")
        self._closed = False
        self._closing = Event()
        self.last_error: str | None = None
        self.reconnecting: bool = False
        self.disconnected_since: float | None = None
        self.connected_since: float | None = None
        self.last_event_at: float | None = None
        try:
            directory = Path(lease_dir) if lease_dir else (Path(tempfile.gettempdir()) / f"fac-receivers-{os.getuid()}")
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)
            if directory.is_symlink() or directory.stat().st_uid != os.getuid():
                raise RuntimeError("invalid receiver lease directory")
            os.chmod(directory, 0o700)
            name = sha256(app_id.encode()).hexdigest() + ".lock"
            fd = os.open(directory / name, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            self.lease = os.fdopen(fd, "a+")
            try:
                fcntl.flock(self.lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError("application receiver already owned") from None
            self.module = importlib.import_module("lark_oapi.ws.client")
            self.previous_loop = self.module.loop
            self.previous_websockets = getattr(self.module, "websockets", None)
            self.loop = asyncio.new_event_loop()
            self.module.loop = self.loop
            if self.previous_websockets is not None and hasattr(self.previous_websockets, "connect"):
                self.module.websockets = _WebsocketsProxy(self.previous_websockets)
            def _wrap_callback(fn):
                def _wrapped(*args, **kwargs):
                    self.last_event_at = time.time()
                    return fn(*args, **kwargs)
                return _wrapped

            builder = lark.EventDispatcherHandler.builder("", "").register_p2_im_message_receive_v1(_wrap_callback(receive))
            if hasattr(builder, "register_p2_im_message_reaction_created_v1"):
                builder = builder.register_p2_im_message_reaction_created_v1(
                    _wrap_callback(on_reaction_created if on_reaction_created is not None else (lambda *_: None))
                )
            if hasattr(builder, "register_p2_im_message_reaction_deleted_v1"):
                builder = builder.register_p2_im_message_reaction_deleted_v1(_wrap_callback(lambda *_: None))
            if hasattr(builder, "register_p2_im_chat_member_bot_added_v1"):
                builder = builder.register_p2_im_chat_member_bot_added_v1(
                    _wrap_callback(on_bot_added if on_bot_added is not None else (lambda *_: None))
                )
            if on_card_action is not None:
                builder = builder.register_p2_card_action_trigger(_wrap_callback(on_card_action))
            handler = builder.build()
            self.client = (factory or lark.ws.Client)(app_id, secret, event_handler=handler, log_level=lark.LogLevel.ERROR)
            if hasattr(self.client, "on_reconnecting"):
                self.client.on_reconnecting = self._on_reconnecting
            if hasattr(self.client, "on_reconnected"):
                self.client.on_reconnected = self._on_reconnected
            self.connected, self.failed = Event(), Event()
            self._end = asyncio.Event()
            self.loop.set_task_factory(self._task_factory)
            self.thread = Thread(target=self._listen, name="feishu-sdk", daemon=True)
            self.thread.start()
        except BaseException:
            if hasattr(self, "lease"):
                self.lease.close()
            if hasattr(self, "previous_websockets") and self.previous_websockets is not None:
                self.module.websockets = self.previous_websockets
            if hasattr(self, "loop"):
                self.module.loop = self.previous_loop
                self.loop.close()
            _SDK_OWNER.release()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    async def _run(self):
        # _connect schedules the SDK receive loop; automatic reconnection is
        # retained after connection loss. Startup failure remains an explicit failure.
        await self.client._connect()
        self.connected_since = time.time()
        self.connected.set()
        self.loop.create_task(self.client._ping_loop())
        await self._end.wait()

    def _on_reconnecting(self):
        if self._closing.is_set():
            return
        self.reconnecting = True
        if self.disconnected_since is None:
            self.disconnected_since = time.time()
        if not self.last_error:
            self.last_error = "reconnecting"
        logger.warning("feishu_receiver_reconnecting disconnected_since=%.3f", self.disconnected_since)

    def _on_reconnected(self):
        if self._closing.is_set():
            return
        self.reconnecting = False
        self.disconnected_since = None
        self.connected_since = time.time()
        if self.last_error == "reconnecting":
            self.last_error = None
        logger.info("feishu_receiver_reconnected connected_since=%.3f", self.connected_since)

    def _task_factory(self, loop, coroutine, context=None):
        task = asyncio.Task(coroutine, loop=loop, context=context)
        name = getattr(coroutine, "__name__", "")
        if name in {"_receive_message_loop", "_reconnect", "_ping_loop"}:
            task._fac_sdk_name = name  # type: ignore[attr-defined]
            task.add_done_callback(self._sdk_task_done)
        return task

    def _sdk_task_done(self, task):
        if task.cancelled() or self._closing.is_set():
            return
        name = getattr(task, "_fac_sdk_name", None) or getattr(task.get_coro(), "__name__", "sdk_task")
        exc = task.exception()
        if exc is not None:
            self.last_error = type(exc).__name__
            self.reconnecting = False
            self.failed.set()
            self._end.set()
            logger.error("feishu_receiver_task_failed task=%s err=%s", name, self.last_error)
            return
        # Clean return: normal after a successful _reconnect() when self.client._conn is ALREADY replaced.
        # Fail ONLY if _ping_loop stopped or no active _conn exists (genuine dead loop).
        if name == "_ping_loop" or self.client._conn is None:
            self.last_error = f"SdkTaskEnded:{name}"
            self.reconnecting = False
            self.failed.set()
            self._end.set()
            logger.error("feishu_receiver_task_ended_cleanly task=%s", name)

    def check_disconnect_timeout(self, max_disconnect_seconds: float = 300.0, *, now: float | None = None) -> bool:
        """Trip `failed` if receiver stays continuously disconnected past `max_disconnect_seconds`."""
        if self._closing.is_set() or self.failed.is_set():
            return self.failed.is_set()
        if self.ready():
            self.disconnected_since = None
            return False
        if max_disconnect_seconds <= 0:
            return False
        ts = time.time() if now is None else float(now)
        if self.disconnected_since is None:
            self.disconnected_since = ts
            if not self.last_error:
                self.last_error = "reconnecting" if self.reconnecting else "disconnected"
            return False
        if (ts - self.disconnected_since) >= float(max_disconnect_seconds):
            self.last_error = "ReconnectTimeout"
            self.reconnecting = False
            self.failed.set()
            try:
                if self.thread.is_alive():
                    self.loop.call_soon_threadsafe(self._end.set)
            except Exception:
                pass
            logger.error(
                "feishu_receiver_reconnect_timeout disconnected_seconds=%.1f max=%.1f",
                ts - self.disconnected_since,
                max_disconnect_seconds,
            )
            return True
        return False

    def _listen(self):
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_until_complete(self._run())
        except Exception as exc:
            if not self._closing.is_set():
                self.last_error = type(exc).__name__
                self.failed.set()
        finally:
            self._closing.set()
            self.client._auto_reconnect = False
            tasks = asyncio.all_tasks(self.loop)
            for task in tasks:
                task.cancel()
            if tasks:
                self.loop.run_until_complete(asyncio.gather(*tasks, return_exceptions=True))
            self.loop.run_until_complete(self.client._disconnect())
            self.connected_since = None
            self.connected.clear()

    def ready(self):
        return not self._closing.is_set() and self.connected.is_set() and not self.failed.is_set() and self.client._conn is not None

    def health_snapshot(self) -> dict:
        """Read-only connection & event-freshness snapshot (never exposes secrets or proxy URLs)."""
        is_connected = self.ready()
        err = self.last_error
        if not is_connected and not err:
            err = "reconnecting" if self.reconnecting else "disconnected"
        return {
            "connected": is_connected,
            "failed": self.failed.is_set(),
            "reconnecting": self.reconnecting and not is_connected,
            "last_error": err,
            "connected_since": self.connected_since,
            "disconnected_since": None if is_connected else self.disconnected_since,
            "last_event_at": self.last_event_at,
        }

    def close(self):
        if self._closed:
            return
        self._closing.set()
        self.client._auto_reconnect = False
        if self.thread.is_alive():
            self.loop.call_soon_threadsafe(self._end.set)
            self.thread.join(timeout=10)
        if self.thread.is_alive():
            # Retain ownership if a blocked SDK call has not stopped yet.
            raise RuntimeError("receiver has not stopped; ownership retained")
        if self.previous_websockets is not None:
            self.module.websockets = self.previous_websockets
        self.module.loop = self.previous_loop
        self.loop.close()
        self.lease.close()
        _SDK_OWNER.release()
        self._closed = True
