"""Pure-stdlib shared L1 collaboration rules for Bridge hosts and gateways.

Zero external dependencies (<5ms import). Encodes the exact canonical L1 contract:
1. Strict 4-step inbound evaluation (filter/auth -> silence/budget -> claim -> OK only on accept)
2. Anti-false-positive closing-ack silence detection
3. Short-utterance human stop-command matching (protecting normal tasks containing '停止'/'结束')
4. Group-wide relay budget calculation (counting only Bot messages with native `@`)
5. 4-element group welcome message & 30-minute chat-scoped dedupe key
6. Concise human help text
"""
from __future__ import annotations

import json
import re
import time
from typing import Any, Iterable

DEFAULT_RELAY_LIMIT = 10
DEFAULT_WELCOME_COOLDOWN_SECONDS = 1800

BOT_HANDSHAKE_RE = re.compile(r"^大家好，我是\s*([^\s（）()]{1,48})（已就绪，无需回复）")

_EXPLICIT_NO_REPLY_MARKER_RE = re.compile(
    r"(?:（[^）]{0,24}(?:无需回复|不用回复|不需要回复|无需开展额外任务|no reply needed)[^）]{0,12}）"
    r"|\[[^\]]{0,24}(?:无需回复|不用回复|不需要回复|no reply needed)[^\]]{0,12}\])",
    re.IGNORECASE,
)
_STANDALONE_NO_REPLY_RE = re.compile(
    r"^(?:本消息|此消息|通知|提示)?(?:无需回复|不用回复|不需要回复|无需开展额外任务|有需要再找你|no reply needed)[。！!.\s]*$",
    re.IGNORECASE,
)
_CLOSING_STOP_PHRASE_RE = re.compile(
    r"(?:无需回复|不用回复|不需要回复|有需要再找你|先不用继续|不用继续这轮|暂不继续|先暂停本轮|暂停本轮|no reply needed)",
    re.IGNORECASE,
)
_CLOSING_ACK_PREFIX_RE = re.compile(
    r"^(?:收到|好的|好嘞|好哒|谢谢|多谢|感谢|明白|明白了|了解|知道了|没问题|辛苦了|辛苦|ok|okay|got it|thanks|thank you|noted)[\s，。！!,.~～]*",
    re.IGNORECASE,
)
_ACTION_REQUEST_RE = re.compile(
    r"(?:请[你您帮查核改写给看处回转分评]|帮我|帮忙|麻烦|需要你|回复请|回给我|交给你|你来|你再|你先(?!不用|暂停|别)|你帮|能否|可以吗"
    r"|重新评审|评审一下|评审这份|再评审|审一遍|再审|排查|分析|核查|修改|输出|给出|对比|检查|执行|进入第|下一轮|转去|总结|改下"
    r"|please\b|could you\b|can you\b|reply to\b|investigate\b|review\b|check\b|fix\b|analyze\b|summarize\b)",
    re.IGNORECASE,
)

# Short standalone human stop commands only (strictly anchored to avoid false positives on tasks).
_STOP_CLAUSE = (
    r"(?:/stop|stop|cancel|abort"
    r"|停|停吧|停下|停一下|停止|停止吧|先停|先停下|先停一下|暂停|暂停一下|暂停吧"
    r"|别数了|不要数了|不用数了|别跑了|别发了|别继续了|不要继续了|不用继续了"
    r"|不用计数了|不要计数了|停止计数|结束计数|取消|取消吧|取消任务"
    r"|结束|结束吧|结束了|不用了|算了|可以停了|好了停吧)"
)
_HUMAN_STOP_RE = re.compile(
    rf"^(?:好了|好的|行了|先)?[\s，,。！!、~～]*{_STOP_CLAUSE}(?:[\s，,。！!、~～]+{_STOP_CLAUSE})*[\s，,。！!、~～]*$",
    re.IGNORECASE,
)

_HELP_COMMAND_RE = re.compile(
    r"^(?:/help|help|帮助|协作帮助|协作规则|使用说明|规则)[？?！!。.\s]*$",
    re.IGNORECASE,
)

_MENTION_KEY_RE = re.compile(r"@_user_\d+\s*")


def extract_event_text(event: dict[str, Any]) -> str:
    """Extract clean readable text from a Bridge `/events` item (stripping `@_user_N` keys)."""
    raw = event.get("raw") if isinstance(event.get("raw"), dict) else event
    ev = raw.get("event") if isinstance(raw, dict) else None
    msg = ev.get("message") if isinstance(ev, dict) else None
    if not isinstance(msg, dict):
        return ""
    msg_type = str(msg.get("message_type") or event.get("message_type") or "").strip()
    raw_content = msg.get("content")
    if not isinstance(raw_content, str) or not raw_content.strip():
        return ""
    try:
        parsed = json.loads(raw_content)
    except Exception:
        return ""

    text = ""
    if msg_type == "text" and isinstance(parsed, dict):
        text = str(parsed.get("text") or "")
    elif msg_type == "post" and isinstance(parsed, dict):
        post = parsed.get("zh_cn") if isinstance(parsed.get("zh_cn"), dict) else parsed
        lines: list[str] = []
        if isinstance(post, dict):
            title = post.get("title")
            if isinstance(title, str) and title.strip():
                lines.append(title.strip())
            for row in post.get("content") or []:
                if not isinstance(row, list):
                    continue
                parts = [
                    str(el.get("text") or "")
                    for el in row
                    if isinstance(el, dict) and el.get("tag") in {"text", "md", "a"}
                ]
                line = "".join(parts).strip()
                if line:
                    lines.append(line)
        text = "\n".join(lines)
    return _MENTION_KEY_RE.sub("", text).strip()


def is_closing_ack(text: str) -> bool:
    """Return True if a message is a pure closing/ack/no-reply notice that MUST stay silent.

    Protects actionable directives and quoted phrases (e.g. '不要被“无需回复”误杀').
    """
    cleaned = (text or "").strip()
    if not cleaned:
        return True
    if _EXPLICIT_NO_REPLY_MARKER_RE.search(cleaned) and not _ACTION_REQUEST_RE.search(cleaned):
        return True
    if _STANDALONE_NO_REPLY_RE.match(cleaned):
        return True
    if (
        len(cleaned) <= 140
        and "\n" not in cleaned
        and "?" not in cleaned
        and "？" not in cleaned
        and not _ACTION_REQUEST_RE.search(cleaned)
    ):
        if _CLOSING_ACK_PREFIX_RE.match(cleaned):
            return True
        if _CLOSING_STOP_PHRASE_RE.search(cleaned) and not any(q in cleaned for q in ('"', "“", "「", "`")):
            return True
    return False


def is_human_stop_command(text: str) -> bool:
    """Return True ONLY for short explicit human stop commands (never matches task sentences)."""
    cleaned = _MENTION_KEY_RE.sub("", (text or "")).strip()
    if not cleaned or len(cleaned) > 32 or "\n" in cleaned or "?" in cleaned or "？" in cleaned:
        return False
    if _ACTION_REQUEST_RE.search(cleaned):
        return False
    return bool(_HUMAN_STOP_RE.fullmatch(cleaned))


def is_help_command(text: str) -> bool:
    cleaned = _MENTION_KEY_RE.sub("", (text or "")).strip()
    return bool(cleaned and _HELP_COMMAND_RE.fullmatch(cleaned))


def build_group_welcome_text(
    bot_name: str,
    *,
    human_count: int | None = None,
    discovered_bot_count: int | None = None,
    capabilities: str = "接收本群原生 @ 协作派发、私聊直达与跨群回源汇报",
    next_step: str = "主人直接 @我 下达任务，或发「帮助」查看协作与叫停规则",
) -> str:
    """Build a 4-element group welcome that matches `BOT_HANDSHAKE_RE` AND stays closing-ack silent."""
    label = (bot_name or "").strip() or "Agent"
    lines = [f"大家好，我是 {label}（已就绪，无需回复）。"]
    if human_count is not None or discovered_bot_count is not None:
        parts: list[str] = []
        if human_count is not None:
            parts.append(f"可见 {int(human_count)} 位人类成员")
        if discovered_bot_count is not None:
            parts.append(f"历史已发现 {int(discovered_bot_count)} 位同伴 Bot（飞书接口不直接列出未发言机器人）")
        lines.append(f"- 当前群可见状态：{'，'.join(parts)}")
    if capabilities:
        lines.append(f"- 我能做什么：{capabilities}")
    if next_step:
        lines.append(f"- 下一步：{next_step}")
    return "\n".join(lines)


def bot_welcome_idempotency_key(
    chat_id: str,
    *,
    window_seconds: int = DEFAULT_WELCOME_COOLDOWN_SECONDS,
    now: float | None = None,
) -> str:
    """Deterministic chat+time-bucket key preventing repeat-welcome spam on kick/re-add."""
    ts = time.time() if now is None else float(now)
    bucket = int(ts // max(60, int(window_seconds)))
    return f"bot-added:{chat_id}:{bucket}"


def build_help_text(bot_name: str, *, relay_limit: int = DEFAULT_RELAY_LIMIT) -> str:
    label = (bot_name or "").strip() or "Agent"
    return "\n".join([
        f"**{label} 飞书协作规则速查**",
        "- **怎么找我**：私聊直接说话；群里原生 `@我` 才会响应（普通群聊不打扰）。",
        "- **严格回源**：群内派发默认在群里引用汇报；私聊派发到群里的任务，结果自动回原私聊。",
        "- **怎么叫停**：在群里或私聊直接发短句 `/stop`、`停`、`停止`、`结束`、`不用了`、`别数了`，会立即取消本会话在途任务（包含「停止/结束」的长任务句不会误触发）。",
        f"- **防死循环预算**：每轮人类发言后，群内 Bot 间原生 `@` 自动接力上限 **{int(relay_limit)} 跳**；触顶后自动暂停，等人类发言即可重置继续。",
        "- **静默收口**：同伴发「收到 / 谢谢 / 无需回复」等纯确认消息时保持绝对静默（不贴表情、不回文本）；可在终端跑 `feishu-at bridge audit` 查看最近判定明细。",
    ])


def compute_chat_relay_budget(
    events: Iterable[dict[str, Any]],
    *,
    relay_limit: int = DEFAULT_RELAY_LIMIT,
) -> dict[str, Any]:
    """Compute human-anchored group relay budget from chronological normalized Bridge events.

    Primary L1 rule: counts ONLY Bot messages (`sender_type in {'app','bot'}`) with at least
    one native `@` (`len(mentions) >= 1`) after the most recent human message (`sender_type == 'user'`).
    """
    anchor_mid: str | None = None
    anchor_at: float | None = None
    used_with_at = 0
    total_bot = 0

    for ev in events:
        if ev.get("event_type") != "im.message.receive_v1":
            continue
        stype = str(ev.get("sender_type") or "").strip().lower()
        if stype == "user":
            anchor_mid = ev.get("message_id")
            anchor_at = ev.get("received_at")
            used_with_at = 0
            total_bot = 0
        elif stype in {"app", "bot"}:
            total_bot += 1
            mentions = ev.get("mentions") or []
            if isinstance(mentions, list) and len(mentions) > 0:
                used_with_at += 1

    lim = max(1, int(relay_limit))
    return {
        "anchor_message_id": anchor_mid,
        "anchor_received_at": anchor_at,
        "used_with_at": used_with_at,
        "total_bot_messages": total_bot,
        "limit": lim,
        "exhausted": used_with_at >= lim,
    }


def evaluate_inbound_event(
    event: dict[str, Any],
    *,
    owner_open_ids: set[str] | frozenset[str],
    trusted_peer_open_ids: set[str] | frozenset[str] = frozenset(),
    relay_used: int = 0,
    relay_limit: int = DEFAULT_RELAY_LIMIT,
    silence_human_closing_ack: bool = False,
) -> dict[str, Any]:
    """Execute the strict 4-step L1 inbound decision pipeline.

    Guarantees `should_react_ok` is True ONLY when all filters, auth, silence,
    and relay-budget gates pass (`action == 'accept'`).
    """
    ev_type = str(event.get("event_type") or "")
    if ev_type != "im.message.receive_v1":
        return {"action": "ignore", "should_react_ok": False, "reason": "not_message_event", "text": "", "claim_decision": None, "extra": {}}

    if event.get("stale"):
        return {"action": "ignore", "should_react_ok": False, "reason": "stale_event", "text": "", "claim_decision": None, "extra": {}}

    chat_id = str(event.get("chat_id") or "")
    chat_type = str(event.get("chat_type") or "")
    sender_type = str(event.get("sender_type") or "").lower()
    sender_oid = str(event.get("sender_open_id") or "")
    mentions = event.get("mentions") or []
    text = extract_event_text(event)
    extra = {
        "chat_id": chat_id,
        "chat_type": chat_type,
        "reply_mention_user_id": sender_oid if chat_type == "group" and sender_oid.startswith("ou_") else None,
    }

    # Step 1: Group @self filter + explicit human stop check (allowed for authorized owner even without @ in group)
    is_owner = sender_type == "user" and sender_oid in owner_open_ids
    is_trusted_peer = sender_type in {"app", "bot"} and sender_oid in trusted_peer_open_ids
    mentioned_self = any(isinstance(m, dict) and m.get("is_self") is True for m in mentions)

    if is_owner and is_human_stop_command(text):
        return {
            "action": "stop",
            "should_react_ok": False,
            "reason": "human_stop",
            "text": text,
            "claim_decision": None,
            "extra": extra,
        }

    if chat_type == "group" and not mentioned_self:
        return {"action": "ignore", "should_react_ok": False, "reason": "group_not_mentioned_self", "text": text, "claim_decision": None, "extra": extra}

    if sender_type == "user" and not is_owner:
        return {"action": "ignore", "should_react_ok": False, "reason": "untrusted_human", "text": text, "claim_decision": None, "extra": extra}
    if sender_type in {"app", "bot"} and not is_trusted_peer:
        return {"action": "ignore", "should_react_ok": False, "reason": "untrusted_peer_bot", "text": text, "claim_decision": None, "extra": extra}
    if not (is_owner or is_trusted_peer):
        return {"action": "ignore", "should_react_ok": False, "reason": "unknown_sender_type", "text": text, "claim_decision": None, "extra": extra}

    # Step 2: Help command (owner only) / Closing-ack silence / Relay budget BEFORE any OK reaction!
    if is_owner and is_help_command(text):
        return {
            "action": "help",
            "should_react_ok": False,
            "reason": "human_help",
            "text": text,
            "claim_decision": "fast",
            "extra": extra,
        }

    if (is_trusted_peer or silence_human_closing_ack) and is_closing_ack(text):
        return {
            "action": "silent",
            "should_react_ok": False,
            "reason": "closing_ack",
            "text": text,
            "claim_decision": "silent",
            "extra": extra,
        }

    if is_trusted_peer and chat_type == "group" and int(relay_used) >= int(relay_limit):
        return {
            "action": "blocked",
            "should_react_ok": False,
            "reason": "relay_budget_exhausted",
            "text": text,
            "claim_decision": "blocked",
            "extra": extra,
        }

    # Step 3 & 4: Passed all gates -> caller atomically claims then posts OK reaction!
    return {
        "action": "accept",
        "should_react_ok": True,
        "reason": "accepted_human" if is_owner else "accepted_trusted_peer",
        "text": text,
        "claim_decision": "escalated" if chat_type == "group" else "fast",
        "extra": extra,
    }
