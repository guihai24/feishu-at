"""Deterministic natural peer declarations; classification never grants authority."""
import re

KIND_BY_STATE_LABEL = {
    "等待审批": "waiting_user", "等待同伴": "waiting_agent",
    "恢复待核对": "blocked", "处理中": "running",
}
FINAL_PREFIXES = {"结果：": "result", "失败：": "failed"}
PURE_ACKS = frozenset({"收到", "已收到", "等待确认"})
_INTERIM_PROGRESS_RE = re.compile(
    r"^(?:收到|已收到|好的|明白|了解|正在|处理中|稍等|请稍等|稍候|请稍候|等待审批|等待确认|等待同伴|状态：)"
)
_MARKER_START = re.compile(r"（任务[A-Z0-9]{4,8} · (?:结果|失败|状态：)")
_MARKER = re.compile(r"（任务[A-Z0-9]{4,8} · (结果|失败|状态：[^（）\n]+)）")


def is_interim_peer_progress(text: str) -> bool:
    """Return True if a short peer reply looks like an interim ACK/progress update rather than a final answer."""
    cleaned = (text or "").strip()
    if not cleaned:
        return True
    if cleaned in PURE_ACKS:
        return True
    if len(cleaned) <= 40 and _INTERIM_PROGRESS_RE.match(cleaned) and not any(
        tok in cleaned for tok in ("结果", "完成", "结论", "汇总", "待办", "暂无", "没有", "已修复", "如下")
    ):
        return True
    return False


def has_peer_message_declaration(text: str) -> bool:
    """Keep even conflicting/incomplete declared notifications out of new requests."""
    cleaned = (text or "").strip()
    return (cleaned in PURE_ACKS or any(cleaned.startswith(p) for p in FINAL_PREFIXES)
            or bool(_MARKER_START.search(cleaned)))


def classify_peer_message(text: str) -> str | None:
    if not isinstance(text, str):
        return None
    cleaned = text.strip()
    if re.match(r"^(?:结果：|失败：)\s*(?:结果：|失败：)", cleaned):
        return None
    prefix = next((kind for value, kind in FINAL_PREFIXES.items() if cleaned.startswith(value)), None)
    starts, markers = list(_MARKER_START.finditer(cleaned)), list(_MARKER.finditer(cleaned))
    if starts:
        if len(starts) != 1 or len(markers) != 1 or markers[0].end() != len(cleaned):
            return None
        label = markers[0].group(1)
        suffix = {"结果": "result", "失败": "failed"}.get(label)
        if suffix is None and label.startswith("状态："):
            suffix = KIND_BY_STATE_LABEL.get(label[3:])
        if suffix is None or (prefix is not None and prefix != suffix):
            return None
        return suffix
    return prefix or ("ack" if cleaned in PURE_ACKS else None)


def format_peer_final(text: str, *, kind: str | None = None, short_task_id: str | None = None) -> str:
    """Add a host final declaration once, preserving ambiguity and explicit failure.

    Transport supplies its trusted Envelope kind; ordinary peer-root output may
    already declare result or failure. Neither caller repairs ambiguous claims.
    """
    cleaned = (text or "").strip()
    declared = classify_peer_message(cleaned)
    if kind is not None and kind not in {"result", "failed"}:
        raise ValueError("terminal host kind required")
    if declared in {"result", "failed"}:
        if kind is not None and declared != kind:
            raise ValueError("peer final declaration conflicts with host kind")
        selected = declared
        label = "结果" if selected == "result" else "失败"
        marker = _MARKER.search(cleaned)
        if marker is not None:
            if short_task_id:
                # Only a unique, complete, kind-consistent terminal marker gets
                # canonicalized; preserve its payload and separator unchanged.
                return cleaned[:marker.start()] + f"（任务{short_task_id} · {label}）"
            cleaned = cleaned[:marker.start()].rstrip()
        if not short_task_id:
            return cleaned if cleaned.startswith(f"{label}：") else f"{label}：{cleaned}"
    elif has_peer_message_declaration(cleaned):
        return cleaned  # Preserve unknown/duplicate/conflicting/status/ACK evidence.
    else:
        selected = kind or "result"
    label = "结果" if selected == "result" else "失败"
    return (f"{cleaned}\n\n（任务{short_task_id} · {label}）"
            if short_task_id else f"{label}：{cleaned}")
