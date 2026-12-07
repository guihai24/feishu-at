"""Feishu image download and host-verified multimodal attachment helpers."""
import base64
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import re

logger = logging.getLogger(__name__)

DEFAULT_MAX_IMAGE_BYTES = 12 * 1024 * 1024
_IMAGE_MARKER_RE = re.compile(r"\[feishu_image:([^\r\n\]]+)\]")


def detect_image_mime(data: bytes) -> tuple[str, str]:
    """Return `(mime_type, file_ext)` inferred from image magic bytes."""
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png", ".png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg", ".jpg"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif", ".gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp", ".webp"
    return "image/png", ".png"


def _ensure_private_dir(path: Path) -> Path:
    path = Path(path).expanduser()
    path.mkdir(parents=True, exist_ok=True)
    os.chmod(path, 0o700)
    return path.resolve()


def save_image_bytes(
    data: bytes,
    *,
    message_id: str,
    image_key: str,
    media_dir: Path,
    max_bytes: int = DEFAULT_MAX_IMAGE_BYTES,
) -> Path | None:
    """Persist validated image bytes into `media_dir` with 0600 permissions."""
    if not data or len(data) > max_bytes:
        logger.warning(
            "rejecting Feishu image message_id=%s image_key=%s size=%s max=%s",
            message_id, image_key, len(data) if data else 0, max_bytes,
        )
        return None
    root = _ensure_private_dir(media_dir)
    _, ext = detect_image_mime(data)
    digest = sha256(f"{message_id}:{image_key}".encode("utf-8")).hexdigest()[:16]
    target = root / f"{digest}{ext}"
    tmp = root / f".{digest}.{os.getpid()}.tmp"
    fd = os.open(tmp, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "wb") as out:
            out.write(data)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    os.replace(tmp, target)
    os.chmod(target, 0o600)
    return target.resolve()


def _extract_feishu_item_text(msg_type: str, raw_content: str, mentions: list | None = None) -> str | None:
    """Extract clean readable text from a Feishu `im.v1.message.get` message item."""
    if not isinstance(raw_content, str) or not raw_content.strip():
        return None
    try:
        data = json.loads(raw_content)
    except Exception:
        return None

    mention_map: dict[str, str] = {}
    for m in mentions or []:
        key = getattr(m, "key", None) if not isinstance(m, dict) else m.get("key")
        name = getattr(m, "name", None) if not isinstance(m, dict) else m.get("name")
        if isinstance(key, str) and key:
            mention_map[key] = f"@{name.strip()}" if isinstance(name, str) and name.strip() else ""

    def _replace_mentions(s: str) -> str:
        for k, repl in mention_map.items():
            s = s.replace(k, repl)
        return s

    if msg_type == "text":
        txt = data.get("text")
        return _replace_mentions(txt).strip() if isinstance(txt, str) and txt.strip() else None

    if msg_type == "post":
        post = data.get("zh_cn") if isinstance(data.get("zh_cn"), dict) else data
        if not isinstance(post, dict):
            return None
        lines: list[str] = []
        title = post.get("title")
        if isinstance(title, str) and title.strip():
            lines.append(_replace_mentions(title).strip())
        for row in post.get("content") or []:
            if not isinstance(row, list):
                continue
            parts: list[str] = []
            for el in row:
                if not isinstance(el, dict):
                    continue
                tag = el.get("tag")
                if tag in {"text", "md"} and isinstance(el.get("text"), str):
                    parts.append(el["text"])
                elif tag == "a":
                    lbl = el.get("text") or el.get("href") or ""
                    if isinstance(lbl, str) and lbl:
                        parts.append(lbl)
                elif tag == "at":
                    uname = el.get("user_name") or el.get("name") or ""
                    if isinstance(uname, str) and uname.strip():
                        parts.append(f"@{uname.strip()} ")
                elif tag == "img":
                    parts.append("[图片]")
            line = _replace_mentions("".join(parts)).strip()
            if line:
                lines.append(line)
        joined = "\n".join(lines).strip()
        return joined or None

    if msg_type == "interactive":
        parts = []
        title = data.get("title")
        if isinstance(title, str) and title.strip():
            parts.append(title.strip())
        header = data.get("header")
        if isinstance(header, dict):
            htitle = header.get("title")
            if isinstance(htitle, dict) and isinstance(htitle.get("content"), str) and htitle["content"].strip():
                parts.append(htitle["content"].strip())
        for row in data.get("elements") or []:
            if isinstance(row, list):
                for el in row:
                    if isinstance(el, dict) and isinstance(el.get("text"), str) and el["text"].strip():
                        parts.append(el["text"].strip())
            elif isinstance(row, dict):
                txt = row.get("content") or (row.get("text") or {}).get("content") if isinstance(row.get("text"), dict) else row.get("text")
                if isinstance(txt, str) and txt.strip():
                    parts.append(txt.strip())
        joined = "\n".join(parts).strip()
        return joined or None

    return None


def fetch_feishu_quoted_message(
    client,
    *,
    message_id: str,
    max_chars: int = 1500,
) -> str | None:
    """Fetch a quoted Feishu parent message via `im.v1.message.get` for prompt context (fail-safe)."""
    if client is None or not isinstance(message_id, str) or not message_id.strip():
        return None
    try:
        from lark_oapi.api.im.v1 import GetMessageRequest

        req = GetMessageRequest.builder().message_id(message_id.strip()).build()
        resp = client.im.v1.message.get(req)
        if not resp.success():
            logger.warning(
                "Feishu quoted message fetch failed message_id=%s code=%s msg=%s",
                message_id, getattr(resp, "code", None), getattr(resp, "msg", None),
            )
            return None
        items = getattr(getattr(resp, "data", None), "items", None) or []
        if not items:
            return None
        item = items[0]
        msg_type = getattr(item, "msg_type", None) or ""
        raw_content = getattr(getattr(item, "body", None), "content", None) or ""
        mentions = getattr(item, "mentions", None) or []
        text = _extract_feishu_item_text(msg_type, raw_content, mentions)
        if not text:
            return None
        if len(text) > max_chars:
            text = text[: max_chars - 1].rstrip() + "…"
        return text
    except Exception as exc:
        logger.warning(
            "Feishu quoted message fetch error message_id=%s err=%s",
            message_id, type(exc).__name__,
        )
        return None


def download_feishu_image(
    client,
    *,
    message_id: str,
    image_key: str,
    media_dir: Path,
    max_bytes: int = DEFAULT_MAX_IMAGE_BYTES,
) -> Path | None:
    """Download a Feishu image resource for `message_id` + `image_key` into `media_dir`."""
    if client is None or not message_id or not image_key:
        return None
    try:
        from lark_oapi.api.im.v1 import GetMessageResourceRequest

        req = (
            GetMessageResourceRequest.builder()
            .message_id(message_id)
            .file_key(image_key)
            .type("image")
            .build()
        )
        resp = client.im.v1.message_resource.get(req)
        if not resp.success() or resp.file is None:
            logger.warning(
                "Feishu image download failed message_id=%s image_key=%s code=%s msg=%s",
                message_id, image_key, getattr(resp, "code", None), getattr(resp, "msg", None),
            )
            return None
        data = resp.file.read(max_bytes + 1)
        if not isinstance(data, (bytes, bytearray)):
            return None
        return save_image_bytes(
            bytes(data),
            message_id=message_id,
            image_key=image_key,
            media_dir=media_dir,
            max_bytes=max_bytes,
        )
    except Exception as exc:
        logger.warning(
            "Feishu image download error message_id=%s image_key=%s (%s)",
            message_id, image_key, type(exc).__name__,
        )
        return None


def format_image_attachments(paths: list[Path]) -> str:
    """Serialize host-downloaded image paths as prompt attachment markers."""
    return "\n".join(f"[feishu_image:{Path(p).resolve()}]" for p in paths)


def extract_image_attachments(
    prompt_text: str,
    *,
    allowed_media_dir: Path | None,
) -> tuple[str, list[Path]]:
    """Extract only verified non-symlink image files strictly inside `allowed_media_dir`."""
    if not prompt_text or allowed_media_dir is None or "[feishu_image:" not in prompt_text:
        return prompt_text, []
    try:
        root = Path(allowed_media_dir).expanduser().resolve()
    except OSError:
        return prompt_text, []
    verified: list[Path] = []
    seen: set[Path] = set()

    def _replace(match: re.Match) -> str:
        raw = match.group(1).strip()
        try:
            candidate = Path(raw)
            if not candidate.is_absolute() or candidate.is_symlink():
                return ""
            resolved = candidate.resolve()
            if not resolved.is_relative_to(root) or not resolved.is_file():
                return ""
        except OSError:
            return ""
        if resolved not in seen:
            seen.add(resolved)
            verified.append(resolved)
        return ""

    cleaned = _IMAGE_MARKER_RE.sub(_replace, prompt_text)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    if verified and not cleaned:
        cleaned = "用户发送了图片，请查看附带的图片内容并回应。"
    return cleaned, verified


def build_acp_prompt_blocks(
    prompt_text: str,
    *,
    allowed_media_dir: Path | None,
    max_bytes: int = DEFAULT_MAX_IMAGE_BYTES,
) -> list[dict]:
    """Build ACP `session/prompt` content blocks (text + base64 image blocks)."""
    cleaned, paths = extract_image_attachments(prompt_text, allowed_media_dir=allowed_media_dir)
    if not paths:
        return [{"type": "text", "text": prompt_text}]
    blocks: list[dict] = [{"type": "text", "text": cleaned}]
    for path in paths:
        try:
            data = path.read_bytes()
            if not data or len(data) > max_bytes:
                continue
            mime, _ = detect_image_mime(data)
            blocks.append({
                "type": "image",
                "data": base64.b64encode(data).decode("ascii"),
                "mimeType": mime,
            })
        except OSError:
            continue
    return blocks


def build_codex_turn_input(
    prompt_text: str,
    *,
    allowed_media_dir: Path | None,
) -> list[dict]:
    """Build Codex `turn/start` input items (`text` + `localImage`)."""
    cleaned, paths = extract_image_attachments(prompt_text, allowed_media_dir=allowed_media_dir)
    if not paths:
        return [{"type": "text", "text": prompt_text}]
    items: list[dict] = [{"type": "text", "text": cleaned}]
    for path in paths:
        items.append({"type": "localImage", "path": str(path)})
    return items


def build_claude_user_content(
    prompt_text: str,
    *,
    allowed_media_dir: Path | None,
    max_bytes: int = DEFAULT_MAX_IMAGE_BYTES,
) -> str | list[dict]:
    """Build Claude Code `stream-json` user message content (string or Anthropic content blocks)."""
    cleaned, paths = extract_image_attachments(prompt_text, allowed_media_dir=allowed_media_dir)
    if not paths:
        return prompt_text
    blocks: list[dict] = [{"type": "text", "text": cleaned}]
    for path in paths:
        try:
            data = path.read_bytes()
            if not data or len(data) > max_bytes:
                continue
            mime, _ = detect_image_mime(data)
            blocks.append({
                "type": "image",
                "source": {
                    "type": "base64",
                    "media_type": mime,
                    "data": base64.b64encode(data).decode("ascii"),
                },
            })
        except OSError:
            continue
    return blocks if len(blocks) > 1 else cleaned
