import re
import threading
import time
from typing import Any, Callable

DEFAULT_UNBOUND_PEER_COOLDOWN_SECONDS = 1800.0

_BIND_PATTERN = re.compile(
    r"^(?:信任|绑定|允许|trust|bind)\s+(ou_[A-Za-z0-9_-]{6,64})(?:\s+([^\r\n]{1,40}))?$",
    re.IGNORECASE,
)
_UNBIND_PATTERN = re.compile(
    r"^(?:解绑|取消信任|移除|撤销|untrust|unbind)\s+(ou_[A-Za-z0-9_-]{6,64})$",
    re.IGNORECASE,
)
_TRAILING_PUNCTUATION = " \t\r\n!！。."


def parse_direct_peer_trust_with_name(text: str) -> tuple[str, str, str | None] | None:
    cleaned = text.strip().rstrip(_TRAILING_PUNCTUATION).strip()
    if not cleaned:
        return None
    match = _BIND_PATTERN.match(cleaned)
    if match:
        alias = (match.group(2) or "").strip() or None
        return ("bind", match.group(1), alias)
    match = _UNBIND_PATTERN.match(cleaned)
    if match:
        return ("unbind", match.group(1), None)
    return None


def parse_direct_peer_trust_command(text: str) -> tuple[str, str] | None:
    parsed = parse_direct_peer_trust_with_name(text)
    if parsed is None:
        return None
    return (parsed[0], parsed[1])


class UnboundPeerCooldown:
    def __init__(
        self,
        cooldown_seconds: float = DEFAULT_UNBOUND_PEER_COOLDOWN_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.cooldown_seconds = cooldown_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._last_notified: dict[tuple[str, str], float] = {}
        self._suppressed: dict[tuple[str, str], int] = {}

    def should_notify(self, chat_id: str, peer_open_id: str) -> bool:
        key = (chat_id, peer_open_id)
        with self._lock:
            now = self._clock()
            last = self._last_notified.get(key)
            if last is not None and (now - last) < self.cooldown_seconds:
                self._suppressed[key] = self._suppressed.get(key, 0) + 1
                return False
            self._last_notified[key] = now
            self._suppressed[key] = 0
            return True

    def clear(
        self,
        chat_id: str | None = None,
        peer_open_id: str | None = None,
    ) -> None:
        with self._lock:
            if chat_id is None and peer_open_id is None:
                self._last_notified.clear()
                self._suppressed.clear()
                return
            keys = [
                key
                for key in set(self._last_notified) | set(self._suppressed)
                if (chat_id is None or key[0] == chat_id)
                and (peer_open_id is None or key[1] == peer_open_id)
            ]
            for key in keys:
                self._last_notified.pop(key, None)
                self._suppressed.pop(key, None)

    def suppressed_count(self, chat_id: str, peer_open_id: str) -> int:
        with self._lock:
            return self._suppressed.get((chat_id, peer_open_id), 0)


def _normalize_excerpt(message_excerpt: str, max_chars: int = 140) -> str:
    collapsed = re.sub(r"\r\n|\r|\n", " ", message_excerpt or "").strip()
    return collapsed[:max_chars]


_SELF_HINT_PATTERNS = (
    re.compile(r"原生\s*@\s*([A-Za-z0-9_\u4e00-\u9fff-]{2,24})\s*回复"),
    re.compile(r"收到\s*([A-Za-z0-9_\u4e00-\u9fff-]{2,24})\s*的消息"),
    re.compile(r"(?:我是|我叫)\s*([A-Za-z0-9_\u4e00-\u9fff-]{2,24})"),
)
_IGNORED_HINTS = {"我", "你", "他", "她", "所有人", "All", "all", "机器人", "同伴", "助手"}


def _infer_peer_name_hint(message_excerpt: str, self_name: str | None = None) -> str | None:
    text = (message_excerpt or "").strip()
    if not text:
        return None
    self_low = (self_name or "").strip().lower()
    for pat in _SELF_HINT_PATTERNS:
        m = pat.search(text)
        if not m:
            continue
        cand = m.group(1).strip()
        if not cand or cand in _IGNORED_HINTS:
            continue
        if self_low and cand.lower() == self_low:
            continue
        return cand
    return None


def _display_peer_label(
    peer_open_id: str,
    peer_name: str | None = None,
    *,
    message_excerpt: str = "",
    self_name: str | None = None,
) -> str:
    cleaned = (peer_name or "").strip()
    if cleaned:
        return cleaned
    tail = peer_open_id[-6:] if len(peer_open_id) >= 6 else peer_open_id
    hint = _infer_peer_name_hint(message_excerpt, self_name=self_name)
    if hint:
        return f"未知机器人（尾号 {tail}，正文提及 {hint}）"
    return f"未知机器人（尾号 {tail}）"


def format_unbound_peer_notice(
    *,
    peer_open_id: str,
    chat_id: str,
    chat_name: str | None = None,
    peer_name: str | None = None,
    message_excerpt: str = "",
    self_name: str | None = None,
    supports_card: bool = False,
) -> str:
    display_name = _display_peer_label(
        peer_open_id,
        peer_name,
        message_excerpt=message_excerpt,
        self_name=self_name,
    )
    chat_label = (chat_name or "").strip() or chat_id
    excerpt = _normalize_excerpt(message_excerpt)
    lines: list[str] = []
    if self_name:
        lines.append(f"我是 {self_name}，收到一条来自未绑定同伴的协作请求。")
    else:
        lines.append("收到一条来自未绑定同伴的协作请求。")
    lines.append(f"群聊：{chat_label}")
    if supports_card:
        lines.append(f"同伴：{display_name}")
    else:
        lines.append(f"同伴：{display_name}（{peer_open_id}）")
    if excerpt:
        lines.append(f"消息内容：{excerpt}")
    lines.append("按安全规则已暂拦该消息，未执行。")
    if supports_card:
        lines.append("请在下方卡片中点击按钮处理。")
    else:
        lines.append("如需允许其协作，可任选一种方式：")
        lines.append(f"1）直接在本私聊回复：信任 {peer_open_id}")
        if (peer_name or "").strip():
            lines.append(f"2）或在群里发送：绑定 @{(peer_name or '').strip()}")
    return "\n".join(lines)


def build_unbound_peer_decision_card_spec(
    *,
    self_name: str,
    chat_id: str,
    peer_open_id: str,
    chat_name: str | None = None,
    peer_name: str | None = None,
    message_excerpt: str = "",
) -> dict[str, Any]:
    """Build generic `BridgeClient.send_card` spec for unbound-peer interception (3 buttons)."""
    display_name = _display_peer_label(
        peer_open_id,
        peer_name,
        message_excerpt=message_excerpt,
        self_name=self_name,
    )
    chat_label = (chat_name or "").strip() or chat_id
    excerpt = _normalize_excerpt(message_excerpt)
    md_lines = [
        f"**来源群聊**：{chat_label}",
        f"**对方同伴**：{display_name}",
    ]
    if excerpt:
        md_lines.append(f"**消息内容**：{excerpt}")
    md_lines.append("按安全规则已暂拦该消息，未执行。请选择处理方式：")
    return {
        "title": f"未绑定同伴拦截 · {(self_name or 'Agent').strip()}",
        "template": "orange",
        "body": "\n".join(md_lines),
        "options": [
            {"label": "信任并回复", "value": f"up:tr:{peer_open_id}", "style": "primary"},
            {"label": "仅信任", "value": f"up:to:{peer_open_id}", "style": "default"},
            {"label": "忽略", "value": f"up:ig:{peer_open_id}", "style": "default"},
        ],
    }


def build_unbound_peer_bind_card(
    *,
    self_agent: str,
    chat_id: str,
    peer_open_id: str,
    peer_name: str | None = None,
    message_excerpt: str = "",
    owner_open_id: str = "",
) -> dict[str, Any]:
    display_name = (peer_name or "").strip() or "未命名机器人"
    excerpt = _normalize_excerpt(message_excerpt)
    markdown_lines = [
        f"**群聊**：{chat_id}",
        f"**同伴**：{display_name}（{peer_open_id}）",
    ]
    if excerpt:
        markdown_lines.append(f"**消息摘录**：{excerpt}")
    markdown_lines.append("按 L1 fail-closed 规则，该消息已被拦截，未执行。")

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": "orange",
            "title": {
                "tag": "plain_text",
                "content": "未绑定同伴请求协作",
            },
        },
        "elements": [
            {
                "tag": "div",
                "text": {
                    "tag": "lark_md",
                    "content": "\n".join(markdown_lines),
                },
            },
            {
                "tag": "action",
                "actions": [
                    {
                        "tag": "button",
                        "text": {
                            "tag": "plain_text",
                            "content": "信任并绑定",
                        },
                        "type": "primary",
                        "value": {
                            "kind": "team_manager",
                            "action": "bind_discovered",
                            "agent": self_agent,
                            "open_id": peer_open_id,
                            "display_name": display_name,
                            "chat_id": chat_id,
                            "chat_type": "group",
                            "expected_user": owner_open_id,
                        },
                    },
                    {
                        "tag": "button",
                        "text": {
                            "tag": "plain_text",
                            "content": "暂不绑定",
                        },
                        "type": "default",
                        "value": {
                            "kind": "team_manager",
                            "action": "ignore_unbound",
                            "agent": self_agent,
                            "open_id": peer_open_id,
                            "display_name": display_name,
                            "chat_id": chat_id,
                            "chat_type": "group",
                            "expected_user": owner_open_id,
                        },
                    },
                ],
            },
        ],
    }
