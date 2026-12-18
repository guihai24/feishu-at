"""Pure-stdlib reconnect backfill normalization, filtering, and batch coalescing for `feishu-at bridge`."""
from __future__ import annotations

import json
from typing import Any, Sequence

DEFAULT_BACKFILL_WINDOW_SECONDS = 600.0
DEFAULT_BACKFILL_COOLDOWN_SECONDS = 30.0
DEFAULT_BACKFILL_MAX_CHATS = 20
DEFAULT_BACKFILL_MAX_PER_CHAT = 20


def _parse_create_time_ms(raw_val: Any) -> int | None:
    """Parse Feishu create_time (seconds or milliseconds) into integer milliseconds."""
    if raw_val is None or raw_val == "":
        return None
    try:
        val = float(raw_val)
    except (TypeError, ValueError):
        return None
    if val <= 0:
        return None
    if val < 1e11:
        val *= 1000.0
    return int(val)


def normalize_rest_message_to_bridge_raw(
    item: dict[str, Any],
    *,
    chat_id: str,
    chat_type: str,
    self_app_id: str,
    bot_open_id: str | None = None,
) -> dict[str, Any] | None:
    """Convert one Feishu REST `/im/v1/messages` item into a WS-compatible Bridge raw event.

    Strictly fail-closed:
    - Skips deleted/recalled messages.
    - Skips self app messages AND unverifiable peer bot messages (REST omits peer bot `open_id`).
    - Only accepts human messages with a valid `ou_...` `sender.id`.
    """
    if not isinstance(item, dict) or item.get("deleted") is True:
        return None
    message_id = str(item.get("message_id") or "").strip()
    if not message_id:
        return None

    sender = item.get("sender") if isinstance(item.get("sender"), dict) else {}
    sender_type = str(sender.get("sender_type") or "").strip().lower()
    sender_id = str(sender.get("id") or "").strip()
    if sender_type != "user" or not sender_id.startswith("ou_"):
        return None

    create_ms = _parse_create_time_ms(item.get("create_time"))
    if create_ms is None:
        return None

    body = item.get("body") if isinstance(item.get("body"), dict) else {}
    raw_content = body.get("content")
    if isinstance(raw_content, dict):
        body_content = json.dumps(raw_content, ensure_ascii=False)
    elif isinstance(raw_content, str):
        body_content = raw_content
    else:
        body_content = "{}"

    msg_type = str(item.get("msg_type") or "text").strip() or "text"
    ws_mentions: list[dict[str, Any]] = []
    for m in item.get("mentions") or []:
        if not isinstance(m, dict):
            continue
        mid_val = m.get("id")
        if isinstance(mid_val, dict):
            oid = str(mid_val.get("open_id") or "").strip()
        else:
            oid = str(mid_val or "").strip()
        if not oid:
            continue
        entry: dict[str, Any] = {
            "key": str(m.get("key") or ""),
            "id": {"open_id": oid},
            "name": str(m.get("name") or ""),
        }
        ws_mentions.append(entry)

    return {
        "header": {
            "event_id": f"backfill:{message_id}",
            "event_type": "im.message.receive_v1",
            "app_id": self_app_id,
        },
        "event": {
            "sender": {
                "sender_type": "user",
                "sender_id": {"open_id": sender_id},
            },
            "message": {
                "message_id": message_id,
                "chat_id": chat_id,
                "chat_type": chat_type,
                "message_type": msg_type,
                "create_time": str(create_ms),
                "parent_id": item.get("parent_id") or None,
                "root_id": item.get("root_id") or None,
                "thread_id": item.get("thread_id") or None,
                "content": body_content,
                "mentions": ws_mentions,
            },
        },
    }


def filter_and_sort_backfill_messages(
    items: Sequence[dict[str, Any]],
    *,
    chat_id: str,
    chat_type: str,
    self_app_id: str,
    bot_open_id: str | None = None,
    owner_open_ids: set[str] | frozenset[str] | None = None,
    min_create_ms: int | None = None,
    max_per_chat: int = DEFAULT_BACKFILL_MAX_PER_CHAT,
) -> list[dict[str, Any]]:
    """Sort REST messages ascending, skip already-replied items and pre-/stop obsolete tasks."""
    replied_ids: set[str] = set()
    for it in items:
        if not isinstance(it, dict):
            continue
        sender = it.get("sender") if isinstance(it.get("sender"), dict) else {}
        if str(sender.get("sender_type") or "").lower() == "app" and str(sender.get("id") or "").strip() == self_app_id:
            for k in ("parent_id", "root_id"):
                pid = str(it.get(k) or "").strip()
                if pid:
                    replied_ids.add(pid)

    sortable: list[tuple[int, dict[str, Any]]] = []
    for it in items:
        if not isinstance(it, dict):
            continue
        cms = _parse_create_time_ms(it.get("create_time"))
        if cms is None:
            continue
        if min_create_ms is not None and cms < min_create_ms:
            continue
        sortable.append((cms, it))
    sortable.sort(key=lambda pair: pair[0])

    normalized: list[dict[str, Any]] = []
    for _, it in sortable:
        mid = str(it.get("message_id") or "").strip()
        if mid in replied_ids:
            continue
        raw = normalize_rest_message_to_bridge_raw(
            it,
            chat_id=chat_id,
            chat_type=chat_type,
            self_app_id=self_app_id,
            bot_open_id=bot_open_id,
        )
        if raw is not None:
            normalized.append(raw)

    # If a later message in the same backfill batch is an explicit human /stop command,
    # drop all obsolete messages at or before that stop so cancelled tasks never run retroactively.
    from .l1_rules import extract_event_text, is_human_stop_command

    last_stop_idx = -1
    for idx, raw in enumerate(normalized):
        sender_oid = str((((raw.get("event") or {}).get("sender") or {}).get("sender_id") or {}).get("open_id") or "")
        if owner_open_ids is not None and sender_oid not in owner_open_ids:
            continue
        txt = extract_event_text(raw)
        if is_human_stop_command(txt):
            last_stop_idx = idx
    if last_stop_idx >= 0:
        normalized = normalized[last_stop_idx + 1 :]

    cap = max(1, int(max_per_chat))
    if len(normalized) > cap:
        normalized = normalized[-cap:]
    return normalized


def _format_coalesced_summary(events: Sequence[dict[str, Any]]) -> str:
    from .l1_rules import extract_event_text

    texts = [extract_event_text(ev).strip() for ev in events]
    non_empty = [t for t in texts if t]
    if not non_empty:
        return f"（断线期间连续发送 {len(events)} 条消息）"
    unique_texts = list(dict.fromkeys(non_empty))
    if len(unique_texts) == 1:
        return f"{unique_texts[0]}（断线期间连续发送 {len(non_empty)} 次相同内容）"
    lines = [f"{i + 1}. {t}" for i, t in enumerate(non_empty)]
    return "断线期间连续发送了以下多条消息（请合并回复一次）：\n" + "\n".join(lines)


def coalesce_backfill_events(events: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group consecutive `backfilled=True` messages from the same `(chat_id, sender_open_id)` into one turn."""
    result: list[dict[str, Any]] = []
    i = 0
    n = len(events)
    while i < n:
        ev = events[i]
        is_bf_msg = (
            bool(ev.get("backfilled"))
            and str(ev.get("event_type") or "") == "im.message.receive_v1"
            and bool(ev.get("chat_id"))
            and bool(ev.get("sender_open_id"))
        )
        if not is_bf_msg:
            result.append({"kind": "single", "event": ev})
            i += 1
            continue

        key = (str(ev.get("chat_id")), str(ev.get("sender_open_id")))
        j = i + 1
        while j < n:
            nxt = events[j]
            nxt_ok = (
                bool(nxt.get("backfilled"))
                and str(nxt.get("event_type") or "") == "im.message.receive_v1"
                and (str(nxt.get("chat_id") or ""), str(nxt.get("sender_open_id") or "")) == key
            )
            if not nxt_ok:
                break
            j += 1

        run = list(events[i:j])
        if len(run) == 1:
            result.append({"kind": "single", "event": run[0]})
        else:
            result.append(
                {
                    "kind": "coalesced",
                    "anchor": run[-1],
                    "superseded": run[:-1],
                    "summary": _format_coalesced_summary(run),
                }
            )
        i = j
    return result
