"""Native peer ACK reaction ingress (`OK` / `Typing` / `OnIt`) from the authenticated SDK connection."""
import json
import logging
import time

logger = logging.getLogger(__name__)

# `OK` is the L1 standard receipt reaction (feishu-at / OpenClaw);
# `Typing` is emitted natively by Hermes & OpenClaw on processing start;
# `OnIt` is emitted by OpenClaw Feishu workflows as a task-accepted indicator.
ACK_EMOJI_TYPES = frozenset({"OK", "Typing", "OnIt"})


class PeerAckIngress:
    def __init__(self, runtime):
        self.runtime = runtime

    def ingest(self, raw: dict, *, now: float | None = None) -> str:
        ts = time.time() if now is None else now
        shared = self.runtime.shared_ledger
        if shared is None or not isinstance(raw, dict):
            return "ignored"
        header, event = raw.get("header"), raw.get("event")
        if not isinstance(header, dict) or not isinstance(event, dict):
            return "ignored"
        app_id = self.runtime.endpoint.app_id
        if header.get("app_id") != app_id or header.get("event_type") != "im.message.reaction.created_v1":
            return "ignored"
        reaction_type = event.get("reaction_type")
        if (
            event.get("operator_type") != "app"
            or not isinstance(reaction_type, dict)
            or reaction_type.get("emoji_type") not in ACK_EMOJI_TYPES
        ):
            return "ignored"
        target_app, message_id = event.get("app_id"), event.get("message_id")
        if not isinstance(target_app, str) or not target_app or not isinstance(message_id, str) or not message_id:
            return "ignored"
        action_time = event.get("action_time")
        if not isinstance(action_time, str) or not action_time or not action_time.isascii() or not action_time.isdecimal():
            return "ignored"
        try:
            action_ts = int(action_time) / 1000
        except (ValueError, OverflowError):
            return "ignored"
        row = shared.find_by_dispatch_message(message_id)
        if row is None or row["from_bot"] != app_id or row["to_bot"] != target_app:
            return "ignored"
        if not self.runtime.is_chat_authorized(row["chat_id"]):
            return "ignored"
        changed = shared.acknowledge_reaction(
            message_id=message_id, from_bot=app_id, to_bot=target_app, action_time=action_ts, now=ts,
        )
        return "acknowledged" if changed else "ignored"

    def receive_sdk(self, data):
        import lark_oapi as lark
        message_id, verdict = None, "ignored"
        try:
            raw = json.loads(lark.JSON.marshal(data))
            event = raw.get("event") if isinstance(raw, dict) else None
            if isinstance(event, dict) and isinstance(event.get("message_id"), str):
                message_id = event["message_id"]
            verdict = self.ingest(raw)
        except Exception:
            # Payloads and exception text must never escape this SDK callback.
            pass
        logger.info("incoming reaction message_id=%s verdict=%s", message_id, verdict)
