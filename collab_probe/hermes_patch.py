"""Produce a reviewable patch for the pinned upstream; never edits a live host."""
from hashlib import sha256

PINNED_SHA256 = "4cdc17f0b940d6e3a4d20a451e51b82cbac275b87f8d782f846ad62bafa6388d"

ANCHOR = '''    async def _handle_message_event_data(self, data: Any) -> None:
        """Shared inbound message handling for websocket and webhook transports."""'''
BEFORE_DEDUPE = '''        message_id = getattr(message, "message_id", None)
        if not message_id or await self._is_duplicate(message_id):'''
REGISTRATION = '''    def register_collaboration_consumer(self, owner: str, consumer: Any) -> None:
        """Host extension: one owned control consumer, before debounce/busy routing."""
        if not owner or not callable(consumer):
            raise ValueError("owner and callable collaboration consumer required")
        if getattr(self, "_collab_consumer", None) is not None:
            raise ValueError("a collaboration consumer is already registered")
        self._collab_consumer_owner = owner
        self._collab_consumer = consumer

    def unregister_collaboration_consumer(self, owner: str) -> None:
        if getattr(self, "_collab_consumer_owner", None) == owner:
            self._collab_consumer = None
            self._collab_consumer_owner = None

'''
INGRESS = '''        # Reserved collaboration control: preserve the full authenticated SDK
        # event, use durable dedupe, and never enter text batching or busy routing.
        consumer = getattr(self, "_collab_consumer", None)
        content = getattr(message, "content", "") or ""
        control = False
        if consumer is not None:
            from collab_probe.protocol import is_control_content
            control = is_control_content(content)
        if control:
            if self._admit(sender, message) is not None:
                return
            try:
                outcome = await consumer(data)
                if outcome not in {"consumed", "quarantined"}:
                    logger.error("[Feishu] Collaboration consumer returned invalid verdict")
            except Exception:
                logger.error("[Feishu] Collaboration control quarantined after consumer failure")
            return
'''


def patch_source(source):
    if sha256(source.encode()).hexdigest() != PINNED_SHA256 or source.count(ANCHOR) != 1 or source.count(BEFORE_DEDUPE) != 1 or "register_collaboration_consumer" in source:
        raise ValueError("unexpected or already patched upstream snapshot")
    return source.replace(ANCHOR, REGISTRATION + ANCHOR).replace(BEFORE_DEDUPE, INGRESS + BEFORE_DEDUPE)


LOCAL_0206_SHA256 = "3cd80649285d03aeb87b8d24a973a5745e7c17af5a43f6458c75882f786adc93"
LOCAL_BEFORE_DEDUPE = BEFORE_DEDUPE.replace("await self._is_duplicate", "self._is_duplicate")


def patch_local_0206(source):
    """Separate compatibility target for the installed synchronous-dedupe adapter."""
    if sha256(source.encode()).hexdigest() != LOCAL_0206_SHA256 or source.count(ANCHOR) != 1 or source.count(LOCAL_BEFORE_DEDUPE) != 1 or "register_collaboration_consumer" in source:
        raise ValueError("unexpected or already patched Hermes 0.20.6 snapshot")
    return source.replace(ANCHOR, REGISTRATION + ANCHOR).replace(LOCAL_BEFORE_DEDUPE, INGRESS + LOCAL_BEFORE_DEDUPE)
