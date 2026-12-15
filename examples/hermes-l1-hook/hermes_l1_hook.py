"""Minimal sanitized L1 hook reference for Hermes Agent 1.0.3+ (Feishu native channel).

Principle: respect Hermes's native UX (keep native `Typing`/`CrossMark` reactions, native
`tool_progress`/`show_reasoning`, and 100% native private DM handling). Only hook the minimal
seams required for group cross-bot L1 interoperability:
  1. `pre_gateway_dispatch`: strip nested `[Replying to ...]` quote prefix -> drop pure
     closing-acks with `{"action": "skip"}` BEFORE turn creation (zero LLM call, zero text,
     zero reaction); for accepted GROUP turns ONLY (never touch DM `p2p`!), record pending
     origin metadata and set `event.reply_expected = False` so seam #3 can suppress duplicates.
  2. `pre_llm_call` (origin binding ONLY — NEVER posts reactions!): bind the pending chat
     origin to `session_id` with a 6-hour TTL so long turns (>5 min) and concurrent group
     turns never lose or overwrite each other's origin.
  3. `transform_llm_output`: single group outbound exit — if a tool already delivered this turn,
     return `"[SILENT]"`; otherwise send native `@` + quoted `post` via Feishu REST with
     deterministic `uuid5` and return `"[SILENT]"` ONLY when `code == 0` (on any send failure,
     return `None` so Hermes still delivers the raw text).
     CRITICAL GUARD: NEVER instruct the LLM in its prompt/Skill to output `"[SILENT]"`. If the
     LLM itself hallucinates `"[SILENT]"` when no tool actually delivered, refuse to swallow it!

Credentials stay in the framework adapter layer (`FEISHU_TENANT_TOKEN` injected/cached there);
this reference snippet contains zero real IDs, tokens, or host paths.
"""
from __future__ import annotations

import json
import os
import re
import time
from typing import Any
from urllib import request as urlrequest
from uuid import NAMESPACE_URL, uuid5

try:
    from collab_probe.l1_rules import is_closing_ack, strip_reply_quote_prefix
except ImportError:  # Standalone fallback when copied outside the feishu-at checkout
    _HANDSHAKE = re.compile(r"^大家好，我是\s*[^\s（）()]{1,48}（已就绪，无需回复）")
    _ACK = {"收到", "好的", "好", "明白", "了解", "谢谢", "无需回复", "不用回复", "已就绪", "辛苦了"}
    _REPLY_HEAD = re.compile(
        r"^\s*\[Replying to(?: your previous message| an earlier scheduled cron delivery \([^)\n]*\))?:",
        re.IGNORECASE,
    )
    _REPLY_CLOSE = re.compile(r'"\]\s*(?:\r?\n|$)')

    def strip_reply_quote_prefix(text: str) -> str:
        cur = (text or "").lstrip()
        for _ in range(10):
            if not _REPLY_HEAD.match(cur):
                break
            depth, end_idx = 0, -1
            for i, ch in enumerate(cur):
                if ch == "[":
                    depth += 1
                elif ch == "]":
                    depth -= 1
                    if depth == 0:
                        end_idx = i + 1
                        break
            if end_idx != -1 and (end_idx == len(cur) or cur[end_idx] in "\r\n \t"):
                cur = cur[end_idx:].lstrip()
                continue
            m = _REPLY_CLOSE.search(cur)
            if m:
                cur = cur[m.end():].lstrip()
                continue
            break
        return cur.strip()

    def is_closing_ack(text: str) -> bool:
        body = strip_reply_quote_prefix(text or "")
        if _HANDSHAKE.match(body):
            return True
        core = re.sub(r"[\s\u200b]+", "", body).rstrip("。.!！~～")
        if not core or len(core) > 24:
            return False
        parts = [p for p in re.split(r"[，,、；;]+", core) if p]
        return bool(parts) and all(p in _ACK for p in parts)


API = "https://open.feishu.cn/open-apis"
SILENT = "[SILENT]"          # Recognized by Hermes delivery gate only when reply_expected=False
SENT: dict[str, float] = {}  # session_id -> delivered timestamp (prevents duplicate reply)
ORIGIN: dict[str, dict[str, Any]] = {}             # chat_id -> latest pending origin before session binds
ORIGIN_BY_SESSION: dict[str, dict[str, Any]] = {}  # session_id -> bound origin (safe for long/concurrent turns)
ORIGIN_TTL_SECONDS = 21600.0                       # 6 hours (long tasks & async approvals exceed 5 min)


def _is_fresh(rec: dict[str, Any], *, max_age: float = ORIGIN_TTL_SECONDS) -> bool:
    ts = rec.get("ts")
    return not (isinstance(ts, (int, float)) and (time.monotonic() - float(ts)) > float(max_age))


def _take_origin(
    chat_id: str,
    *,
    session_id: str | None = None,
    max_age: float = ORIGIN_TTL_SECONDS,
) -> dict[str, Any]:
    """Pop bound origin (preferring `session_id`, falling back to `chat_id`), discarding stale entries."""
    if session_id:
        rec = ORIGIN_BY_SESSION.pop(session_id, None)
        if rec and _is_fresh(rec, max_age=max_age):
            return rec
    rec = ORIGIN.pop(chat_id, None) or {}
    if not rec or not _is_fresh(rec, max_age=max_age):
        return {}
    return rec


def _get_field(obj: Any, key: str) -> Any:
    if obj is None:
        return None
    if isinstance(obj, dict):
        return obj.get(key)
    return getattr(obj, key, None)


def _extract_sender_open_id(event: Any) -> str:
    """Resolve app-scoped sender `ou_...` from Hermes MessageEvent.

    Handles both `source.user_id` (only when `ou_...`, skipping tenant employee IDs when
    `contact:user.employee_id:readonly` is enabled) and `raw_message` in BOTH lark SDK
    object shape (`P2ImMessageReceiveV1`) and plain `dict` shape, falling back to owner.
    """
    src = getattr(event, "source", None)
    uid = str(getattr(src, "user_id", "") or "").strip()
    if uid.startswith("ou_"):
        return uid
    raw = getattr(event, "raw_message", None)
    if raw is not None:
        ev = _get_field(raw, "event") or raw
        sender = _get_field(ev, "sender")
        sid = _get_field(sender, "sender_id")
        oid = str(_get_field(sid, "open_id") or "").strip()
        if oid.startswith("ou_"):
            return oid
    return _env("FEISHU_OWNER_OPEN_ID")


def _env(name: str) -> str:
    return str(os.environ.get(name) or "").strip()


def _api(method: str, path: str, body: dict[str, Any] | None = None, params: str = "") -> dict[str, Any]:
    token = os.environ["FEISHU_TENANT_TOKEN"]  # Cached/injected by adapter; do not mint token in plugin
    req = urlrequest.Request(
        f"{API}{path}{params}",
        method=method,
        data=json.dumps(body, ensure_ascii=False).encode("utf-8") if body else None,
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"},
    )
    with urlrequest.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _send(chat_id: str, text: str, at: str, reply_to: str, key: str) -> str | None:
    """Send Feishu `post` with native `@` + quote reply. Returns message_id, or None on any failure."""
    msg_uuid = str(uuid5(NAMESPACE_URL, key))[:50]
    row: list[dict[str, str]] = ([{"tag": "at", "user_id": at}] if at else []) + [{"tag": "md", "text": text}]
    content = json.dumps({"zh_cn": {"title": "", "content": [row]}}, ensure_ascii=False)
    try:
        if reply_to:
            res = _api(
                "POST",
                f"/im/v1/messages/{reply_to}/reply",
                {"msg_type": "post", "uuid": msg_uuid, "content": content},
            )
        else:
            res = _api(
                "POST",
                "/im/v1/messages",
                {"receive_id": chat_id, "msg_type": "post", "uuid": msg_uuid, "content": content},
                "?receive_id_type=chat_id",
            )
    except Exception:
        return None
    return (res.get("data") or {}).get("message_id") if res.get("code") == 0 else None


def _chat_of(session_id: str | None) -> str:
    """Framework adapter hook: resolve Feishu chat_id from Hermes session_id."""
    raise NotImplementedError("wire to your Hermes session store")


def pre_gateway_dispatch(event: Any = None, **_: Any) -> dict[str, str] | None:
    """Seam 1 (Silence + Origin capture): drop pure closing-acks before turn creation."""
    if event is None or getattr(event, "internal", False):
        return None
    src = getattr(event, "source", None)
    platform = getattr(getattr(src, "platform", None), "value", None)
    if platform != "feishu":
        return None
    body = strip_reply_quote_prefix(getattr(event, "text", "") or "")
    if is_closing_ack(body):
        return {"action": "skip", "reason": "l1_closing_ack"}
    if getattr(src, "chat_type", None) == "group":
        # Prefer actual sender `source.user_id` (app-scoped `ou_` for both humans & peer Bots).
        ORIGIN[str(src.chat_id)] = {
            "mid": str(getattr(event, "message_id", "") or ""),
            "at": _extract_sender_open_id(event),
            "ts": time.monotonic(),
        }
        event.reply_expected = False  # Required so `[SILENT]` is accepted by Hermes silence_allowed()
    return None


def pre_llm_call(platform: str | None = None, session_id: str | None = None, **_: Any) -> None:
    """Seam 2 (Origin -> session binding ONLY; NEVER posts reactions — Hermes owns native Typing)."""
    if platform != "feishu" or not session_id:
        return None
    chat_id = _chat_of(session_id)
    pending = ORIGIN.pop(chat_id, None)
    if pending and _is_fresh(pending):
        ORIGIN_BY_SESSION[session_id] = pending
    return None


def transform_llm_output(
    response_text: str | None = None,
    session_id: str | None = None,
    platform: str | None = None,
    **_: Any,
) -> str | None:
    """Seam 3 (Single group outbound exit): suppress duplicate only after confirmed REST delivery.

    Refuses to silently swallow a turn if the LLM itself hallucinated `[SILENT]` without any
    confirmed outbound send.
    """
    if platform != "feishu":
        return None
    cleaned = (response_text or "").strip()
    if not cleaned:
        return None
    if SENT.pop(session_id or "", None):
        return SILENT
    # Guard against LLM hallucinating `[SILENT]` (e.g. from a polluted Skill/prompt) with zero sent messages!
    if cleaned == SILENT:
        return "（抱歉，本轮模型误输出了内部静默标记导致正文未发出，请再发一次我马上回复。）"
    chat_id = _chat_of(session_id)
    origin = _take_origin(chat_id, session_id=session_id)
    if not origin.get("mid"):
        return None
    mid = _send(chat_id, cleaned, origin.get("at", ""), origin["mid"], f"turn:{origin['mid']}")
    if not mid:  # Fail-open: never swallow real send errors into silence
        return None
    SENT[session_id or ""] = time.time()
    return SILENT
