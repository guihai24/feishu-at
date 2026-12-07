"""Feishu post Markdown formatting, fenced-code row splitting, chunking, and fallback."""
import json
import re

MAX_FEISHU_POST_CHARS = 7500

_FENCE_OPEN_RE = re.compile(r"^```([^\n`]*)\s*$")
_FENCE_CLOSE_RE = re.compile(r"^```\s*$")
_MD_LINK_RE = re.compile(r"\[([^\]]+)\]\(([^)]+)\)")


def build_markdown_post_rows(content: str) -> list[list[dict[str, str]]]:
    """Build Feishu post rows using native `md` tags while isolating fenced code blocks.

    Feishu's `md` renderer can drop trailing text after a fenced code block inside
    a single `md` element. Splitting at fence boundaries preserves both prose and
    fenced code blocks cleanly.
    """
    text = (content or "").replace("\r\n", "\n").replace("\r", "\n")
    if not text:
        return [[{"tag": "md", "text": ""}]]
    if "```" not in text:
        return [[{"tag": "md", "text": text}]]

    rows: list[list[dict[str, str]]] = []
    current: list[str] = []
    in_code_block = False

    def flush() -> None:
        nonlocal current
        if not current:
            return
        segment = "\n".join(current)
        if segment.strip():
            rows.append([{"tag": "md", "text": segment}])
        current = []

    for raw_line in text.splitlines():
        stripped = raw_line.strip()
        is_fence = bool(
            _FENCE_CLOSE_RE.match(stripped)
            if in_code_block
            else _FENCE_OPEN_RE.match(stripped)
        )
        if is_fence:
            if not in_code_block:
                flush()
            current.append(raw_line)
            in_code_block = not in_code_block
            if not in_code_block:
                flush()
            continue
        current.append(raw_line)

    flush()
    return rows or [[{"tag": "md", "text": text}]]


def build_human_reply_post(content: str, *, mention_user_id: str | None = None, title: str = "") -> str:
    """Render a human-facing Feishu `post` payload with native Markdown rendering."""
    rows: list[list[dict[str, str]]] = []
    if mention_user_id:
        rows.append([{"tag": "at", "user_id": mention_user_id}])
    rows.extend(build_markdown_post_rows(content))
    return json.dumps({"zh_cn": {"title": title, "content": rows}}, ensure_ascii=False)


def chunk_markdown_text(text: str, max_chars: int = MAX_FEISHU_POST_CHARS) -> list[str]:
    """Split long text into bounded chunks along paragraph/line boundaries."""
    normalized = (text or "").replace("\r\n", "\n").replace("\r", "\n")
    if len(normalized) <= max_chars:
        return [normalized]

    chunks: list[str] = []
    remaining = normalized
    while len(remaining) > max_chars:
        window = remaining[:max_chars]
        cut = window.rfind("\n\n")
        if cut < max_chars // 3:
            cut = window.rfind("\n")
        if cut < max_chars // 3:
            cut = max_chars
        part = remaining[:cut].rstrip()
        if part:
            chunks.append(part)
        remaining = remaining[cut:].lstrip("\n")
    if remaining:
        chunks.append(remaining)
    return chunks or [""]


def strip_markdown_plain(text: str) -> str:
    """Degrade Markdown to readable plain text if Feishu rejects a `post` payload."""
    plain = (text or "").replace("\r\n", "\n")
    plain = _MD_LINK_RE.sub(lambda m: f"{m.group(1)} ({m.group(2).strip()})", plain)
    plain = re.sub(r"^```[^\n]*\n?", "", plain, flags=re.MULTILINE)
    plain = plain.replace("```", "")
    plain = re.sub(r"\*\*([^*\n]+)\*\*", r"\1", plain)
    plain = re.sub(r"`([^`\n]+)`", r"\1", plain)
    plain = re.sub(r"^#{1,6}\s+", "", plain, flags=re.MULTILINE)
    plain = re.sub(r"^>\s?", "", plain, flags=re.MULTILINE)
    return plain.strip()
