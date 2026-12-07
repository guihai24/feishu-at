"""Owned lifecycle shim for pinned lark-oapi 1.7.5's module-level SDK loop."""
import asyncio
import fcntl
from hashlib import sha256
import importlib
import os
from pathlib import Path
import tempfile
from threading import Event, Lock, Thread

_SDK_OWNER = Lock()


class FeishuReceiver:
    def __init__(self, app_id, secret, receive, *, factory=None, lease_dir=None, on_card_action=None, on_reaction_created=None, on_bot_added=None):
        import lark_oapi as lark
        if not _SDK_OWNER.acquire(blocking=False):
            raise RuntimeError("SDK loop already owned by another receiver")
        self._closed = False
        self._closing = Event()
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
            self.loop = asyncio.new_event_loop()
            self.module.loop = self.loop
            builder = lark.EventDispatcherHandler.builder("", "").register_p2_im_message_receive_v1(receive)
            if hasattr(builder, "register_p2_im_message_reaction_created_v1"):
                builder = builder.register_p2_im_message_reaction_created_v1(
                    on_reaction_created if on_reaction_created is not None else lambda *_: None
                )
            if hasattr(builder, "register_p2_im_message_reaction_deleted_v1"):
                builder = builder.register_p2_im_message_reaction_deleted_v1(lambda *_: None)
            if hasattr(builder, "register_p2_im_chat_member_bot_added_v1"):
                builder = builder.register_p2_im_chat_member_bot_added_v1(
                    on_bot_added if on_bot_added is not None else lambda *_: None
                )
            if on_card_action is not None:
                builder = builder.register_p2_card_action_trigger(on_card_action)
            handler = builder.build()
            self.client = (factory or lark.ws.Client)(app_id, secret, event_handler=handler, log_level=lark.LogLevel.ERROR)
            self.connected, self.failed = Event(), Event()
            self._end = asyncio.Event()
            self.loop.set_task_factory(self._task_factory)
            self.thread = Thread(target=self._listen, name="feishu-sdk", daemon=True)
            self.thread.start()
        except BaseException:
            if hasattr(self, "lease"):
                self.lease.close()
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
        self.connected.set()
        self.loop.create_task(self.client._ping_loop())
        await self._end.wait()

    def _task_factory(self, loop, coroutine, context=None):
        task = asyncio.Task(coroutine, loop=loop, context=context)
        name = getattr(coroutine, "__name__", "")
        if name in {"_receive_message_loop", "_reconnect", "_ping_loop"}:
            task.add_done_callback(self._sdk_task_done)
        return task

    def _sdk_task_done(self, task):
        if task.cancelled() or self._closing.is_set():
            return
        if task.exception() is not None:
            self.failed.set()
            self._end.set()

    def _listen(self):
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_until_complete(self._run())
        except Exception:
            if not self._closing.is_set():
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
            self.connected.clear()

    def ready(self):
        return not self._closing.is_set() and self.connected.is_set() and not self.failed.is_set() and self.client._conn is not None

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
        self.module.loop = self.previous_loop
        self.loop.close()
        self.lease.close()
        _SDK_OWNER.release()
        self._closed = True
