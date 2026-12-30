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
SILENT_ACK_EMOJI = "CheckMark"

BOT_HANDSHAKE_RE = re.compile(r"^大家好，我是\s*([^\s（）()]{1,48})（已就绪，无需回复）")

_EXPLICIT_NO_REPLY_MARKER_RE = re.compile(
    r"(?:（[^）]{0,24}(?:无需回复|不用回复|不需要回复|无需开展额外任务|no[ _-]reply(?: needed)?)[^）]{0,12}）"
    r"|\[[^\]]{0,24}(?:无需回复|不用回复|不需要回复|no[ _-]reply(?: needed)?)[^\]]{0,12}\])",
    re.IGNORECASE,
)
_STANDALONE_NO_REPLY_RE = re.compile(
    r"^(?:本消息|此消息|通知|提示)?(?:无需回复|不用回复|不需要回复|无需开展额外任务|有需要再找你|no reply needed)[。！!.\s]*$",
    re.IGNORECASE,
)
_SHARED_WRAPUP_PHRASES = r"(?:先暂停本轮|暂停本轮|这轮先到这|先到这|到此为止|不用回了|先这样)"
_CLOSING_STOP_PHRASE_RE = re.compile(
    rf"(?:无需回复|不用回复|不需要回复|有需要再找你|先不用继续|不用继续这轮|暂不继续|{_SHARED_WRAPUP_PHRASES}|no reply needed)",
    re.IGNORECASE,
)
_ACK_CLOSED_SET = frozenset({
    "收到", "好的", "好", "好嘞", "好哒", "谢谢", "多谢", "感谢",
    "明白", "明白了", "了解", "知道了", "没问题", "辛苦了", "辛苦",
    "无需回复", "不用回复", "不需要回复", "已就绪",
    "ok", "okay", "got it", "thanks", "thank you", "noted", "no reply needed",
})
_CLAUSE_SPLIT_A_RE = re.compile(r"[，,、；;。!！~～\u200b]+")
_CLAUSE_SPLIT_B_RE = re.compile(r"[，,；;。!！]+")
_ACTION_REQUEST_RE = re.compile(
    r"(?:请[你您帮把将查核改写给看处回转分评发重做补跑]|帮我|帮忙|麻烦|需要你|回复请|回给我|发给我|发我|交给你|你来|你再|你先(?!不用|暂停|别)|你帮|能否|可以吗"
    r"|重新评审|评审一下|评审这份|再评审|审一遍|再审|重跑|再跑|改跑|改成|改为|换到|换用|改用|转做|重做|补做"
    r"|排查|分析|核查|修改|输出|给出|对比|检查|执行|进入第|下一轮|转去|总结|改下"
    r"|please\b|could you\b|can you\b|reply to\b|investigate\b|review\b|check\b|fix\b|analyze\b|summarize\b)",
    re.IGNORECASE,
)

# Short standalone human stop commands only (strictly anchored to avoid false positives on tasks).
_STOP_CLAUSE = (
    r"(?:/stop|stop|cancel|abort"
    r"|停|停吧|停下|停一下|停止|停止吧|先停|先停下|先停一下|暂停|暂停一下|暂停吧|先暂停"
    r"|别数了|不要数了|不用数了|别跑了|别发了|别继续了|不要继续了|不用继续了"
    r"|不用计数了|不要计数了|停止计数|结束计数|取消|取消吧|取消任务"
    rf"|结束|结束吧|结束了|不用了|算了|可以停了|好了停吧|(?:{_SHARED_WRAPUP_PHRASES})吧?)"
)
_HUMAN_STOP_RE = re.compile(
    rf"^(?:好了|好的|行了|先|收到|嗯|对|ok|那)?[\s，,。！!、~～]*{_STOP_CLAUSE}(?:[\s，,。！!、~～]+{_STOP_CLAUSE})*[\s，,。！!、~～]*$",
    re.IGNORECASE,
)

_HELP_COMMAND_RE = re.compile(
    r"^(?:/help|help|帮助|协作帮助|协作规则|使用说明|规则)[？?！!。.\s]*$",
    re.IGNORECASE,
)

# Exact short-utterance intro queries only (NEVER matches loose "介绍" in normal tasks).
_INTRO_QUERY_RE = re.compile(
    r"^(?:你是谁|你叫什么|自我介绍|介绍一下你自己|介绍一下你|你负责什么|你擅长什么|你的职责是什么|who are you)[？?！!。.\s]*$",
    re.IGNORECASE,
)

# Exact short-utterance peer bind/unbind commands (after stripping `@_user_N` mention keys).
_BIND_PEER_RE = re.compile(r"^(?:/bind|绑定|绑定同伴|添加同伴|信任同伴)[！!。.\s]*$", re.IGNORECASE)
_UNBIND_PEER_RE = re.compile(r"^(?:/unbind|解绑|解绑同伴|移除同伴|取消绑定|取消信任)[！!。.\s]*$", re.IGNORECASE)

_MENTION_KEY_RE = re.compile(r"@_user_\d+\s*")
_REPLY_PREFIX_HEAD_RE = re.compile(
    r"^\s*\[Replying to(?: your previous message| an earlier scheduled cron delivery \([^)\n]*\))?:",
    re.IGNORECASE,
)
_REPLY_QUOTE_CLOSE_RE = re.compile(r'"\]\s*(?:\r?\n|$)')
_CN_REPLY_BLOCK_RE = re.compile(r"^\s*\[用户引用的原消息\]\s*\r?\n.*?\r?\n\s*\r?\n\[当前消息\]\s*\r?\n", re.DOTALL)


def strip_reply_quote_prefix(text: str) -> str:
    """Strip framework-injected leading reply-quote prefixes (including nested quotes).

    External frameworks such as Hermes prepend `[Replying to: "<quoted>"]\\n\\n` before the
    actual inbound message body. Stripping it first prevents long quoted ancestors from
    defeating closing-ack / stop-command detection (and prevents a quoted `无需回复` from
    silencing a real follow-up task).
    """
    cur = (text or "").lstrip()
    for _ in range(10):
        m_cn = _CN_REPLY_BLOCK_RE.match(cur)
        if m_cn:
            cur = cur[m_cn.end():].lstrip()
            continue
        if not _REPLY_PREFIX_HEAD_RE.match(cur):
            break
        # Primary pass: balanced `[...]` scan (handles nested `[Replying to: "..."]` cleanly).
        depth = 0
        end_idx = -1
        for i, ch in enumerate(cur):
            if ch == "[":
                depth += 1
            elif ch == "]":
                depth -= 1
                if depth == 0:
                    end_idx = i + 1
                    break
        if end_idx != -1:
            rest = cur[end_idx:]
            if not rest or rest[0] in "\r\n \t":
                cur = rest.lstrip()
                continue
        # Fallback for truncated quotes with unbalanced `[`: match closing `"]` before newline/EOF.
        m_close = _REPLY_QUOTE_CLOSE_RE.search(cur)
        if m_close:
            cur = cur[m_close.end():].lstrip()
            continue
        break
    return cur.strip()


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


def _normalize_ack_clause(clause: str) -> str:
    return re.sub(r"\s+", " ", clause).strip(" .!！。~～").lower()


def _strip_trailing_ack_clauses(clauses: list[str]) -> list[str]:
    """Strip trailing pure-ACK polite clauses (`谢谢`/`辛苦了`) while keeping >= 1 clause remaining."""
    out = list(clauses)
    while len(out) > 1 and _normalize_ack_clause(out[-1]) in _ACK_CLOSED_SET:
        out.pop()
    return out


def is_closing_ack(text: str) -> bool:
    """Return True if a message is a pure closing/ack/no-reply notice that MUST stay silent.

    Two-branch canonical rule (after stripping reply-quote prefixes and `@_user_N` keys):
      - Branch A (strict closed-set): every punctuation-separated clause must belong to
        `_ACK_CLOSED_SET` — prevents short directives like `好的，那就按 B 方案推进` or
        `好的，开始吧` from ever being swallowed.
      - Branch B (explicit stop phrase in final substantive clause): strips trailing pure-ACK
        clauses (e.g. `辛苦了`/`谢谢`) while keeping >= 1 clause, then checks that the final
        substantive clause contains `_CLOSING_STOP_PHRASE_RE` and that no `_ACTION_REQUEST_RE`
        matches outside the stop-phrase span.
    """
    cleaned = _MENTION_KEY_RE.sub("", strip_reply_quote_prefix(text or "")).strip()
    if not cleaned:
        return True
    # A group-join handshake/welcome is ALWAYS a silent notice, no matter what peer names or
    # role text it lists (a peer nickname such as `数据分析助手` must never turn it into a task).
    if BOT_HANDSHAKE_RE.match(cleaned):
        return True
    if _EXPLICIT_NO_REPLY_MARKER_RE.search(cleaned):
        without_marker = _EXPLICIT_NO_REPLY_MARKER_RE.sub("", cleaned)
        if not _ACTION_REQUEST_RE.search(without_marker):
            return True
    if _STANDALONE_NO_REPLY_RE.match(cleaned):
        return True
    if len(cleaned) <= 140 and "\n" not in cleaned and "?" not in cleaned and "？" not in cleaned:
        # Branch A: strict closed-set over all clauses
        clauses_a = [_normalize_ack_clause(p) for p in _CLAUSE_SPLIT_A_RE.split(cleaned)]
        clauses_a = [p for p in clauses_a if p]
        if clauses_a and all(p in _ACK_CLOSED_SET for p in clauses_a):
            return True
        # Branch B: explicit closing stop phrase in final substantive clause (no quotes, no action verb outside stop span)
        if not any(q in cleaned for q in ('"', "“", "「", "`")):
            clauses_b = _strip_trailing_ack_clauses([p.strip() for p in _CLAUSE_SPLIT_B_RE.split(cleaned) if p.strip()])
            if clauses_b and _CLOSING_STOP_PHRASE_RE.search(clauses_b[-1]):
                without_stop = _CLOSING_STOP_PHRASE_RE.sub("", cleaned)
                if not _ACTION_REQUEST_RE.search(without_stop):
                    return True
    return False


def is_human_stop_command(text: str) -> bool:
    """Return True ONLY for short explicit human stop commands (never matches task sentences).

    Trailing pure-ACK polite clauses (`谢谢`/`辛苦了`) are stripped via `_strip_trailing_ack_clauses`
    so `暂停本轮，谢谢` and `收到，暂停本轮，谢谢，辛苦了` still cancel active claims.
    """
    cleaned = _MENTION_KEY_RE.sub("", strip_reply_quote_prefix(text or "")).strip()
    if not cleaned or len(cleaned) > 32 or "\n" in cleaned or "?" in cleaned or "？" in cleaned:
        return False
    if _ACTION_REQUEST_RE.search(cleaned):
        return False
    clauses = _strip_trailing_ack_clauses([p.strip() for p in _CLAUSE_SPLIT_B_RE.split(cleaned) if p.strip()])
    candidate = "，".join(clauses) if clauses else cleaned
    return bool(_HUMAN_STOP_RE.fullmatch(candidate))


def is_help_command(text: str) -> bool:
    cleaned = _MENTION_KEY_RE.sub("", (text or "")).strip()
    return bool(cleaned and _HELP_COMMAND_RE.fullmatch(cleaned))


def is_intro_query(text: str) -> bool:
    """True ONLY for exact short-utterance self-intro queries (never matches loose '介绍')."""
    cleaned = _MENTION_KEY_RE.sub("", strip_reply_quote_prefix(text or "")).strip()
    return bool(cleaned and len(cleaned) <= 20 and _INTRO_QUERY_RE.fullmatch(cleaned))


def parse_bind_peer_command(text: str) -> str | None:
    """Return 'bind' or 'unbind' ONLY for exact short owner peer-binding commands (with @ peer)."""
    cleaned = _MENTION_KEY_RE.sub("", strip_reply_quote_prefix(text or "")).strip()
    if not cleaned or len(cleaned) > 16 or "\n" in cleaned:
        return None
    if _BIND_PEER_RE.fullmatch(cleaned):
        return "bind"
    if _UNBIND_PEER_RE.fullmatch(cleaned):
        return "unbind"
    return None


DEFAULT_ROLE_AUTONOMOUS_HOST = "日常信息整理、长期记忆与跨群协同"
DEFAULT_ROLE_GATEWAY = "接收群里的 @ 任务，在本机执行并把结果带回群里"
MAX_WELCOME_PEER_NAMES = 8

_ID_LIKE_RE = re.compile(r"^(?:ou|oc|cli|om)_[0-9A-Za-z]+$")
_SECRET_KV_RE = re.compile(
    r"(?:api[_-]?key|access[_-]?token|refresh[_-]?token|tenant[_-]?access[_-]?token|app[_-]?secret|token|secret|password|passwd|bearer)\s*[:=]\s*\S+",
    re.IGNORECASE,
)
_SECRET_TOKEN_RE = re.compile(
    r"\b(?:sk-[A-Za-z0-9_-]{12,}|gh[pou]_[A-Za-z0-9]{12,}|xox[baprs]-[A-Za-z0-9-]{10,}|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}(?:\.[A-Za-z0-9_-]+)?)\b"
)
_INTERNAL_ID_INLINE_RE = re.compile(r"\b(?:ou|oc|cli|om)_[0-9A-Za-z]{6,}\b")
_PRIVATE_URL_RE = re.compile(r"\b(?:https?|wss?|socks5?)://\S+", re.IGNORECASE)
_IP_ADDR_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b")
_LOCAL_HOST_RE = re.compile(r"\b[A-Za-z0-9_-]+\.local\b", re.IGNORECASE)
_ABS_UNIX_PATH_RE = re.compile(r"(?<!\w)/(?:Users|home|root|etc|var|opt|tmp|Volumes|mnt|srv)(?:/[^\s,，。;；)）]+)*")
_ABS_WIN_PATH_RE = re.compile(r"\b[A-Za-z]:\\[^\s,，。;；)）]+")


def sanitize_welcome_field(
    value: str | None,
    *,
    fallback: str = "",
    max_chars: int = 80,
) -> str:
    """Deterministically scrub secrets, internal IDs, IPs, URLs, hostnames, and local paths.

    Used on `runtime_env` and `responsibilities` before publishing a group welcome so
    cross-host capability discovery NEVER leaks credentials or host-private paths.
    """
    text = re.sub(r"\s+", " ", str(value or "")).strip()
    if not text:
        return fallback
    for pat in (
        _SECRET_KV_RE,
        _SECRET_TOKEN_RE,
        _INTERNAL_ID_INLINE_RE,
        _PRIVATE_URL_RE,
        _IP_ADDR_RE,
        _LOCAL_HOST_RE,
        _ABS_UNIX_PATH_RE,
        _ABS_WIN_PATH_RE,
    ):
        text = pat.sub("", text)
    text = re.sub(r"\s+", " ", text).strip(" ·,，;；:：-—|/\\")
    if not text:
        return fallback
    return text[: max(1, int(max_chars))].strip()


def truncate_head_tail(
    text: str,
    *,
    max_chars: int = 480,
    head_chars: int = 220,
    tail_chars: int = 220,
) -> str:
    """Keep both the opening topic AND the closing question when shortening long context messages."""
    raw = (text or "").strip()
    if len(raw) <= max_chars:
        return raw
    h = max(1, min(int(head_chars), max_chars // 2))
    t = max(1, min(int(tail_chars), max_chars - h))
    omitted = max(0, len(raw) - h - t)
    return f"{raw[:h].rstrip()}\n...(省略中间 {omitted} 字)...\n{raw[-t:].lstrip()}"


def _clean_peer_names(names: Iterable[str] | None, *, exclude: str = "", limit: int = MAX_WELCOME_PEER_NAMES) -> tuple[list[str], int]:
    """Sanitize display names for a welcome: one line, <=24 chars, never an internal ID, deduped."""
    seen: set[str] = set()
    out: list[str] = []
    for raw in names or []:
        name = re.sub(r"\s+", " ", str(raw or "")).strip()[:24].strip()
        if not name or _ID_LIKE_RE.match(name) or name == exclude or name in seen:
            continue
        seen.add(name)
        out.append(name)
    extra = max(0, len(out) - int(limit))
    return out[: int(limit)], extra


def build_group_welcome_text(
    bot_name: str,
    *,
    discovered_bot_names: Iterable[str] | None = None,
    discovered_bot_count: int | None = None,
    human_count: int | None = None,
    runtime_env: str | None = None,
    responsibilities: str | None = None,
    role: str | None = None,
    capabilities: str | None = None,
    trusted_only: bool = True,
    team_command_hint: bool = False,
    ack_emoji_label: str = "OK 表情",
    max_names: int = MAX_WELCOME_PEER_NAMES,
) -> str:
    """Build a plain-language group welcome (<= 8 lines, no jargon, no secrets/paths/IDs).

    When `runtime_env` is supplied (e.g. `Hermes · Linux 云服务器`, `Codex · macOS 本地`),
    emits both `运行环境` and `负责业务` so peer Agents across hosts can divide labor without
    a shared disk. All free-text fields pass through `sanitize_welcome_field()`.

    The first line always matches `BOT_HANDSHAKE_RE`, and `is_closing_ack()` treats any text
    that starts with it as silent, so peer bots never answer a welcome.
    """
    label = sanitize_welcome_field(bot_name, fallback="Agent", max_chars=48)
    raw_job = responsibilities if responsibilities is not None else (role or capabilities)
    job = sanitize_welcome_field(raw_job, fallback=DEFAULT_ROLE_AUTONOMOUS_HOST, max_chars=80)
    safe_env = sanitize_welcome_field(runtime_env, fallback="", max_chars=48) if runtime_env else ""

    lines = [f"大家好，我是 {label}（已就绪，无需回复）。"]
    scope = "（仅响应主人与已确认的同伴）" if trusted_only else ""
    if safe_env:
        lines.append(f"- 运行环境：{safe_env}{scope}")
        lines.append(f"- 负责业务：{job}")
    else:
        lines.append(f"- 我擅长：{job}{scope}")

    names, extra = _clean_peer_names(discovered_bot_names, exclude=label, limit=max_names)
    join_hint = (
        "其余同伴在群里发一句话或被 @ 一次即可识别，"
        + ("发 /team 勾选即可绑定协作" if team_command_hint else "经主人确认后即可互相协作")
    )
    if names:
        tail = f" 等共 {len(names) + extra} 位" if extra else ""
        lines.append(f"- 已认识本群同伴：{'、'.join(names)}{tail}（{join_hint}）")
    elif discovered_bot_count:
        lines.append(f"- 已认识 {int(discovered_bot_count)} 位本群同伴（{join_hint}）")
    else:
        lines.append(f"- 暂时还没认识本群的其他机器人（{join_hint}）")

    ack_lbl = sanitize_welcome_field(ack_emoji_label, fallback="OK 表情", max_chars=24)
    lines.append("- 怎么用我：")
    lines.append(f"  1. 在群里 @我 下任务，或直接私聊我（我给你的消息贴上 {ack_lbl}，就代表已接单）")
    stop_hint = "随时发 /stop，" if team_command_hint else "随时发「停止」或「不用了」，"
    lines.append(f"  2. {stop_hint}我会立刻停下手头的任务")
    if team_command_hint:
        lines.append("  3. 发 /help 看完整规则，私聊发 /status 看我是否在线")
    else:
        lines.append("  3. 发「帮助」看完整规则，私聊发「状态」看我是否在线、刚才为什么没回")
    return "\n".join(lines)


_STATUS_QUERY_RE = re.compile(
    r"^(?:状态|查看状态|你的状态|在线吗|你在线吗|你还在吗|在不在"
    r"|刚才怎么没回|刚刚怎么没回|怎么没回|怎么没回我|为什么没回|为什么没回我|刚才为什么没回|刚才怎么没反应|怎么没反应)[？?！!。.\s]*$",
    re.IGNORECASE,
)


def is_status_query(text: str) -> bool:
    """True for a short natural-language status question (e.g. `状态`, `刚才怎么没回`)."""
    cleaned = _MENTION_KEY_RE.sub("", (text or "")).strip()
    return bool(cleaned and len(cleaned) <= 16 and _STATUS_QUERY_RE.fullmatch(cleaned))


# reason code -> (what happened, what the user can do next). Plain language only.
_HUMAN_REASONS: dict[str, tuple[str, str]] = {
    "closing_ack": (
        "对方发的是「收到 / 谢谢 / 无需回复」这类收口消息，按规则保持静默，避免机器人互相回复停不下来",
        "如果其实是要我做事，换个说法直接 @我 即可",
    ),
    "relay_budget_exhausted": (
        "群里机器人之间的自动接力次数已达上限，先暂停了，防止刷屏",
        "你在群里发一句话或重新 @我，就会重新计数并继续",
    ),
    "human_stop": (
        "你发了叫停指令，我已经取消了当时在途的任务",
        "需要继续的话，重新 @我 下任务即可",
    ),
    "untrusted_peer_bot": (
        "有一个还没经过主人确认的机器人 @了我，为安全起见我没有执行",
        "确认它可信后，请把它加入我的可信同伴名单",
    ),
    "untrusted_human": (
        "有一位不在主人名单里的人找我，为安全起见我没有响应",
        "需要让他使用的话，请把他加入主人名单",
    ),
    "stale_event": (
        "那是一条较早之前被飞书重新推送的旧消息，我跳过了，避免半夜补回复",
        "如果还需要处理，请重新发一条",
    ),
}


def humanize_decision_reason(reason: str | None) -> tuple[str, str]:
    """Translate an internal decision/reason code into (what happened, what to do next)."""
    code = str(reason or "").strip()
    if code in _HUMAN_REASONS:
        return _HUMAN_REASONS[code]
    if code.startswith("cancel") or "stop" in code:
        return _HUMAN_REASONS["human_stop"]
    return ("这条消息被我的规则拦下了", "如果它本该处理，请重新 @我 再发一次，或联系运维查看审计记录")


def _fmt_age(seconds: float) -> str:
    s = max(0, int(seconds))
    if s < 60:
        return f"{s} 秒"
    if s < 3600:
        return f"{s // 60} 分钟"
    if s < 86400:
        return f"{s // 3600} 小时 {(s % 3600) // 60} 分钟"
    return f"{s // 86400} 天 {(s % 86400) // 3600} 小时"


def format_human_status_reply(
    health: dict[str, Any] | None,
    audit: dict[str, Any] | None,
    *,
    recent_decisions: Iterable[dict[str, Any]] | None = None,
    now: float | None = None,
) -> str:
    """Render Bridge `/health` + `/audit` (+ host-side ignored decisions) as 3-5 plain-language lines.

    `recent_decisions` items look like `{"reason": "untrusted_peer_bot", "at": <epoch seconds>}`;
    they cover verdicts that never create a claim (and so never appear in `/audit`).
    """
    ts = time.time() if now is None else float(now)
    h = health if isinstance(health, dict) else {}
    a = audit if isinstance(audit, dict) else {}
    lines: list[str] = []

    if not h:
        lines.append("我暂时读不到自己的连接状态，请联系运维检查服务是否在运行。")
    elif h.get("connected"):
        since = h.get("connected_since")
        up = f"，已连续在线 {_fmt_age(ts - float(since))}" if isinstance(since, (int, float)) else ""
        lines.append(f"我在线，飞书连接正常{up}。")
        last_ev = h.get("last_event_at")
        if isinstance(last_ev, (int, float)):
            lines.append(f"最近一次收到消息是 {_fmt_age(ts - float(last_ev))}前。")
    elif h.get("reconnecting"):
        lines.append("我的飞书连接刚刚断开了，正在自动重连，通常几分钟内恢复；期间发给我的消息稍后会补上。")
    else:
        lines.append("我的飞书连接目前是断开的，请联系运维查看服务日志后重启。")

    open_n = int(h.get("open_claims") or 0)
    wait_n = int(h.get("waiting_claims") or 0)
    if open_n or wait_n:
        lines.append(f"手头有 {open_n} 项任务在处理，{wait_n} 项在等同伴回复。")
    elif h:
        lines.append("手头没有未完成的任务。")

    exhausted = [c for c, b in (a.get("relay_budgets") or {}).items() if isinstance(b, dict) and b.get("exhausted")]
    if exhausted:
        lines.append(f"有 {len(exhausted)} 个群里的机器人自动接力已达上限，处于暂停状态（在群里发一句话即可继续）。")

    # Latest blocked / silenced / cancelled / stale verdict, from audit claims and host-side decisions.
    candidates: list[tuple[float, str]] = []
    for it in a.get("recent_items") or []:
        if not isinstance(it, dict):
            continue
        dec, state = it.get("claim_decision"), it.get("claim_state")
        reason = it.get("claim_reason")
        if it.get("stale"):
            reason = "stale_event"
        elif state == "cancelled":
            reason = reason or "human_stop"
        elif dec not in {"silent", "blocked"}:
            continue
        candidates.append((float(it.get("received_at") or 0.0), str(reason or dec or "")))
    for d in recent_decisions or []:
        if isinstance(d, dict) and d.get("reason"):
            candidates.append((float(d.get("at") or 0.0), str(d["reason"])))
    if candidates:
        at, reason = max(candidates, key=lambda c: c[0])
        what, todo = humanize_decision_reason(reason)
        when = f"（{_fmt_age(ts - at)}前）" if at > 0 else ""
        lines.append(f"最近一次没有回复的原因{when}：{what}。{todo}。")
    else:
        lines.append("最近一小时内没有被拦截或保持静默的消息；如果你发的消息没收到回复，请确认群里是原生 @ 了我。")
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
        f"**{label} 使用说明**",
        "- **怎么找我**：私聊直接说话；群里需要 @我 我才会响应，平时不打扰大家。",
        "- **结果送到哪**：群里 @我 的任务，我在群里引用你的消息回复；你在私聊里让我找群里同伴办的事，结果会回到私聊。",
        "- **怎么叫停**：直接发「停止」「不用了」「别数了」或 /stop，我会立刻停下手头任务（一句话里带「停止」的正常任务不会被误停）。",
        f"- **防刷屏上限**：你每发一句话，群里机器人之间最多自动互相 @ 接力 {int(relay_limit)} 次，到上限我会暂停，你再说一句话就能继续。",
        "- **我没回你？**：私聊发「状态」，我会告诉你我是否在线，以及最近一次为什么没有回复。",
        "- **同伴之间**：对方发「收到 / 谢谢 / 无需回复」这类收口消息时我保持安静，避免机器人互相回复停不下来。",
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
    has_any_mention = isinstance(mentions, list) and len(mentions) > 0
    mentions_all = chat_type == "group" and is_owner and is_mentions_all(event)

    if is_owner and is_human_stop_command(text):
        # Targeted group stop (`@OtherBot 停止`) must NOT trigger unrelated bots!
        if chat_type == "group" and has_any_mention and not mentioned_self and not mentions_all:
            return {
                "action": "ignore",
                "should_react_ok": False,
                "reason": "group_stop_for_other",
                "text": text,
                "claim_decision": None,
                "extra": extra,
            }
        return {
            "action": "stop",
            "should_react_ok": False,
            "reason": "human_stop",
            "text": text,
            "claim_decision": None,
            "extra": {
                **extra,
                "stop_targeted_self": bool(mentioned_self or chat_type != "group"),
            },
        }

    if mentions_all:
        mentioned_self = True
        text = strip_mentions_all_tokens(text)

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

    if is_owner and is_status_query(text):
        return {
            "action": "status",
            "should_react_ok": False,
            "reason": "human_status_query",
            "text": text,
            "claim_decision": "fast",
            "extra": extra,
        }

    if is_intro_query(text):
        return {
            "action": "intro",
            "should_react_ok": False,
            "reason": "intro_query",
            "text": text,
            "claim_decision": "fast",
            "extra": extra,
        }

    if (is_trusted_peer or silence_human_closing_ack or bool(event.get("backfilled"))) and is_closing_ack(text):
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


TRUST_CHECKIN_PREFIX = "互信报到："
DEFAULT_TRUST_WINDOW_SECONDS = 300.0
_TRUST_ALL_KEYWORDS = frozenset({"互信", "全群互信", "本群互信", "互信报到", "建立互信"})
_TRUST_CHECKIN_RE = re.compile(r"^互信报到[：:]\s*([^\r\n]+)$")


def is_mentions_all(event: dict[str, Any]) -> bool:
    """Return True if an inbound Feishu message uses `@所有人` / `@_all` / `[Mentioned: @all]`."""
    if event.get("mentions_all") is True:
        return True
    for m in (event.get("mentions") or []):
        if not isinstance(m, dict):
            continue
        key = str(m.get("key") or "")
        oid = str(m.get("open_id") or (m.get("id") or {}).get("open_id") or "").lower()
        name = str(m.get("name") or "")
        if key == "@_all" or oid == "all" or name in {"所有人", "All"}:
            return True
    raw_content = str((((event.get("raw") or {}).get("event") or {}).get("message") or {}).get("content") or "")
    low = raw_content.lower()
    return "@_all" in low or "[mentioned: @all]" in low


def strip_mentions_all_tokens(text: str) -> str:
    """Strip `[Mentioned: ...]` prefixes and `@_all` / `@all` / `@所有人` tokens."""
    cleaned = re.sub(r"\[mentioned:[^\]]*\]", "", str(text or ""), flags=re.IGNORECASE)
    cleaned = re.sub(r"@_all|@all|@所有人|＠所有人", "", cleaned, flags=re.IGNORECASE)
    return re.sub(r"[ \t]+", " ", cleaned).strip()


def is_group_trust_all_command(event: dict[str, Any]) -> bool:
    """Return True for an owner group `@所有人 互信` (or equivalent) handshake trigger."""
    if not is_mentions_all(event):
        return False
    cleaned = strip_mentions_all_tokens(extract_event_text(event))
    cleaned = re.sub(r"[\s。！!，,.;；]+", "", cleaned)
    return cleaned in _TRUST_ALL_KEYWORDS


def format_trust_checkin_reply(bot_name: str) -> str:
    label = re.sub(r"[\r\n]+", " ", str(bot_name or "Agent")).strip()[:40] or "Agent"
    return f"{TRUST_CHECKIN_PREFIX}{label}"


def parse_trust_checkin_reply(text: str) -> str | None:
    """Extract peer display name from `互信报到：<name>` or return None."""
    m = _TRUST_CHECKIN_RE.match(str(text or "").strip())
    if not m:
        return None
    name = m.group(1).strip().strip("`'\"「」")
    if not name or len(name) > 40:
        return None
    return name


_RT_CMD_RE = re.compile(r"^/roundtable(?:\s+(.*))?$", re.IGNORECASE | re.DOTALL)
_RT_INTENT_RE = re.compile(
    r"(?:组织|发起|主持|开|安排|来|启动).{0,10}圆桌|进行圆桌讨论|圆桌(?:讨论|会议|评审)"
)
_RT_META_OR_STATUS_RE = re.compile(
    r"(?:什么是|介绍一下|解释一下|怎么用|如何用|圆桌讨论是什么|圆桌功能"
    r"|下发.*了吗|发.*了吗|有没有漏|漏了.*吗|进展|进度|结果出来|汇总了吗|还没回|谁没回)"
)


def detect_roundtable_request(text: str) -> tuple[bool, str]:
    """Return `(matched, topic)` when an owner asks to start a roundtable (excluding status follow-ups)."""
    cleaned = strip_reply_quote_prefix(str(text or "")).strip()
    if not cleaned:
        return (False, "")
    cmd_m = _RT_CMD_RE.match(cleaned)
    if cmd_m:
        topic = (cmd_m.group(1) or "").strip()
        return (True, topic or "未指定具体议题")
    if _RT_META_OR_STATUS_RE.search(cleaned):
        return (False, "")
    if _RT_INTENT_RE.search(cleaned):
        return (True, cleaned)
    return (False, "")


from .unbound_peer import (  # noqa: E402
    DEFAULT_UNBOUND_PEER_COOLDOWN_SECONDS,
    UnboundPeerCooldown,
    build_unbound_peer_bind_card,
    build_unbound_peer_decision_card_spec,
    format_unbound_peer_notice,
    parse_direct_peer_trust_command,
    parse_direct_peer_trust_with_name,
)
from .bridge_backfill import coalesce_backfill_events  # noqa: E402
