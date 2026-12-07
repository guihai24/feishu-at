"""Hermes owns its native Feishu connection; this plugin owns control tasks only."""
import json
import logging
from pathlib import Path
from threading import Event, Thread

logger = logging.getLogger(__name__)


def register(ctx):
    from hermes_constants import get_hermes_home
    from collab_probe.config import load_config
    from collab_probe.hermes_native import HermesNativeEngine, register_native_tools
    from collab_probe.runtime import Runtime
    from collab_probe.transport import FeishuSender
    from collab_probe.feedback_transport import FeishuFeedbackTransport
    home = get_hermes_home().expanduser().resolve()
    config_path = ctx.get_config("runtime_config")
    if not config_path:
        raise ValueError("hermes-collaboration settings.runtime_config is required")
    config = load_config(Path(config_path).expanduser(), "hermes")
    if config.mode != "native" or config.hermes_home.resolve() != home:
        raise ValueError("native plugin profile or receiver mode mismatch")
    runtime = Runtime(config.endpoint, config.state, HermesNativeEngine(home),
                      FeishuSender(config.endpoint.app_id, config.client()),
                 feedback_transport=(FeishuFeedbackTransport(config.endpoint, config.client(timeout=5))
                                     if config.feedback_enabled else None))
    stop = Event()
    wired = []
    worker = None
    def close():
        stop.set()
        for adapter in wired:
            adapter.unregister_collaboration_consumer("hermes-collaboration")
        if worker and worker.is_alive():
            worker.join(timeout=3)
        runtime.close()
    ctx.on_unload(close)
    register_native_tools(ctx, runtime.tools)
    def loop():
        while not stop.is_set():
            try:
                runtime.tick()
            except Exception as exc:
                logger.error("collaboration scheduler failed (%s)", type(exc).__name__)
            stop.wait(.1)
    def wire(native, adapter):
        nonlocal worker
        if getattr(adapter, "_app_id", None) != config.endpoint.app_id:
            raise ValueError("native adapter application mismatch")
        if not hasattr(adapter, "register_collaboration_consumer"):
            raise RuntimeError("Hermes Feishu adapter needs validated collaboration seam")
        if adapter in wired:
            return
        async def consume(data):
            import lark_oapi as lark
            return runtime.ingest(json.loads(lark.JSON.marshal(data)))
        adapter.register_collaboration_consumer("hermes-collaboration", consume)
        wired.append(adapter)
        if worker is None:
            worker = Thread(target=loop, name="hermes-collab-runtime", daemon=True)
            worker.start()
    ctx.register_platform_handler("feishu", wire)
