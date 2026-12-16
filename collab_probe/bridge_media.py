from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Sequence

VALID_MEDIA_MSG_TYPES = frozenset({"image", "media", "file", "audio"})

MAX_IMAGE_BYTES = 10 * 1024 * 1024  # 10 MB Feishu limit
MAX_FILE_BYTES = 30 * 1024 * 1024  # 30 MB Feishu limit

ALLOWED_IMAGE_EXTS = frozenset(
    {".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp", ".ico", ".tiff", ".tif"}
)

SENSITIVE_DIR_NAMES = frozenset({".ssh", ".gnupg", ".aws", ".config", ".kube", ".docker"})
SENSITIVE_FILE_NAMES = frozenset(
    {".env", "bridge.token", "tower.toml", "id_rsa", "id_ed25519"}
)
SENSITIVE_SUFFIXES = frozenset({".env", ".pem", ".key", ".cookie", ".p12", ".pfx", ".jks"})

_FILE_TYPE_BY_SUFFIX = {
    ".pdf": "pdf",
    ".doc": "doc",
    ".docx": "doc",
    ".xls": "xls",
    ".xlsx": "xls",
    ".ppt": "ppt",
    ".pptx": "ppt",
    ".mp4": "mp4",
    ".opus": "opus",
}


class MediaValidationError(ValueError):
    """Raised when a media file or message type fails validation."""

    def __init__(self, message: str, status_code: int = 400) -> None:
        super().__init__(message)
        self.status_code = status_code


def _is_path_blocked(resolved: Path, blocked_paths: Sequence[Path]) -> bool:
    """Return True if resolved matches or is nested under any blocked path."""
    for blocked in blocked_paths:
        blocked_resolved = Path(blocked).expanduser().resolve(strict=False)
        if resolved == blocked_resolved or blocked_resolved in resolved.parents:
            return True
    return False


def _infer_feishu_file_type(msg_type: str, suffix: str) -> str:
    """Infer the Feishu /im/v1/files file_type for an upload."""
    if msg_type == "image":
        return "image"
    if msg_type == "media":
        return "mp4"
    if msg_type == "audio":
        return "opus"
    return _FILE_TYPE_BY_SUFFIX.get(suffix.lower(), "stream")


def validate_media_file(
    file_path: str | Path,
    *,
    msg_type: str,
    allowed_roots: Sequence[Path] | None = None,
    blocked_paths: Sequence[Path] | None = None,
) -> dict[str, Any]:
    """Validate a media file and return upload metadata.

    Raises MediaValidationError with an appropriate HTTP-like status code
    when validation fails.
    """
    if msg_type not in VALID_MEDIA_MSG_TYPES:
        raise MediaValidationError(f"unsupported media message type: {msg_type}", 400)

    resolved = Path(file_path).expanduser().resolve(strict=False)

    if blocked_paths and _is_path_blocked(resolved, blocked_paths):
        raise MediaValidationError("path is blocked for security", 403)

    if any(part.lower() in SENSITIVE_DIR_NAMES for part in resolved.parts):
        raise MediaValidationError("path references a sensitive directory", 403)

    file_name = resolved.name
    lowered_name = file_name.lower()
    if lowered_name in SENSITIVE_FILE_NAMES or lowered_name.startswith(".env."):
        raise MediaValidationError("file name is blocked for security", 403)

    suffix = resolved.suffix.lower()
    if suffix in SENSITIVE_SUFFIXES or lowered_name.endswith(tuple(SENSITIVE_SUFFIXES)):
        raise MediaValidationError("file suffix is blocked for security", 403)

    if allowed_roots:
        roots = [Path(root).expanduser().resolve(strict=False) for root in allowed_roots]
        if not any(resolved.is_relative_to(root) for root in roots):
            raise MediaValidationError("file path outside allowed media roots", 403)

    if not resolved.exists() or not resolved.is_file():
        raise MediaValidationError("media file does not exist or is not a regular file", 400)

    size = resolved.stat().st_size
    max_bytes = MAX_IMAGE_BYTES if msg_type == "image" else MAX_FILE_BYTES
    if size <= 0:
        raise MediaValidationError("media file is empty", 400)
    if size > max_bytes:
        raise MediaValidationError(
            f"media file exceeds maximum size of {max_bytes} bytes", 413
        )

    if msg_type == "image" and suffix not in ALLOWED_IMAGE_EXTS:
        raise MediaValidationError(
            f"unsupported image extension: {suffix or '<none>'}", 400
        )

    hasher = hashlib.sha256()
    with resolved.open("rb") as handle:
        while chunk := handle.read(64 * 1024):
            hasher.update(chunk)

    feishu_file_type = _infer_feishu_file_type(msg_type, suffix)

    return {
        "path": resolved,
        "file_name": file_name,
        "file_size": size,
        "file_sha256": hasher.hexdigest(),
        "feishu_file_type": feishu_file_type,
    }


def build_image_post_content(
    image_key: str,
    *,
    text: str | None = None,
    mention_user_id: str | None = None,
) -> str:
    """Build a Feishu rich-text 'post' payload containing an image."""
    rows: list[list[dict[str, str]]] = []

    first_paragraph: list[dict[str, str]] = []
    if mention_user_id:
        first_paragraph.append({"tag": "at", "user_id": mention_user_id})
    if text:
        first_paragraph.append(
            {"tag": "text", "text": (" " if mention_user_id else "") + text}
        )
    if first_paragraph:
        rows.append(first_paragraph)

    rows.append([{"tag": "img", "image_key": image_key}])

    payload = {"zh_cn": {"title": "", "content": rows}}
    return json.dumps(payload, ensure_ascii=False)


def build_native_media_content(
    msg_type: str,
    *,
    image_key: str | None = None,
    file_key: str | None = None,
    duration_ms: int | None = None,
) -> str:
    """Build the JSON content string for a native Feishu media message."""
    if msg_type not in VALID_MEDIA_MSG_TYPES:
        raise MediaValidationError(f"unsupported media message type: {msg_type}", 400)

    if msg_type == "image":
        content: dict[str, Any] = {"image_key": image_key}
    elif msg_type == "media":
        content = {"file_key": file_key}
        if image_key:
            content["image_key"] = image_key
    elif msg_type == "file":
        content = {"file_key": file_key}
    else:  # audio
        content = {"file_key": file_key}
        if duration_ms is not None:
            content["duration"] = int(duration_ms)

    return json.dumps(content, ensure_ascii=False)
