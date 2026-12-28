"""Thin transport-only local HTTP bridge (`feishu-at bridge`) for autonomous L1 hosts.

Responsibilities (strictly transport plane — zero LLM scheduling or routing):
1. Sole Feishu WebSocket receiver (`FeishuReceiver`) with kernel `flock` ownership.
2. In-process cached `tenant_access_token` + reusable `requests.Session` with
   fresh-session 1x retry on proxy/connection blips and structured `code`/`msg` logs.
3. SQLite WAL persistence for deduplicated inbound events (Long-Poll `GET /events`
   + optional `--webhook-url` push), atomic claims (`POST /claim` with free-form `extra`),
   and idempotent reactions (`POST /react`).
4. Single outbound exit (`POST /send`) with 3-layer double-send protection:
   completed-claim short-circuit + atomic claim completion + deterministic `uuid5`
   (aligned with `collab_probe/transport.py`: 7500-char Markdown chunking,
   `:chunk:{idx}`, `:reply-fallback`, and single-target native `@`).
5. Read-only Feishu proxies (`GET /messages`, `GET /messages/{id}`,
   `GET /messages/{id}/resources/{file_key}`) so `APP_SECRET` never leaves Bridge.
6. Fail-closed loopback binding (`127.0.0.1` / `localhost` / `::1` only) and
   `0600` Bearer token with hot reload (`SIGHUP` or file mtime) + 60s grace window.
"""
from __future__ import annotations

import fcntl
from hashlib import sha256
import hmac
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
from pathlib import Path
import queue
import re
import secrets
import signal
import sqlite3
import tempfile
import threading
import time
from typing import Any, Callable
from urllib.parse import parse_qs, quote, unquote, urlparse
from uuid import NAMESPACE_URL, UUID, uuid5

import requests

from .bridge_backfill import (
    DEFAULT_BACKFILL_COOLDOWN_SECONDS,
    DEFAULT_BACKFILL_MAX_CHATS,
    DEFAULT_BACKFILL_MAX_PER_CHAT,
    DEFAULT_BACKFILL_WINDOW_SECONDS,
    filter_and_sort_backfill_messages,
)
from .bridge_cards import (
    build_decision_card,
    build_resolved_decision_card,
    normalize_options,
)
from .bridge_client import BridgeClient, DEFAULT_BRIDGE_HOST, DEFAULT_BRIDGE_PORT
from .bridge_fixtures import build_synthetic_bridge_fixtures
from .bridge_media import (
    MediaValidationError,
    VALID_MEDIA_MSG_TYPES,
    build_image_post_content,
    build_native_media_content,
    validate_media_file,
)
from .feishu_format import (
    MAX_FEISHU_POST_CHARS,
    build_human_reply_post,
    chunk_markdown_text,
    strip_markdown_plain,
)

logger = logging.getLogger("collab_probe.bridge")

BRIDGE_VERSION = "0.2.10.2"
DEFAULT_RETENTION_HOURS = 24.0
DEFAULT_STALE_SECONDS = 1800.0
DEFAULT_MAX_DISCONNECT_SECONDS = 300.0
DEFAULT_WAIT_MAX_SECONDS = 25.0
TOKEN_GRACE_SECONDS = 60.0
MAX_EXTRA_BYTES = 16 * 1024
MAX_MEDIA_BYTES = 25 * 1024 * 1024
MAX_HTTP_BODY_BYTES = 2 * 1024 * 1024
FEISHU_API_BASE = "https://open.feishu.cn"

ALLOWED_BIND_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
VALID_CLAIM_DECISIONS = frozenset({"fast", "escalated", "silent", "blocked"})
_SAFE_PATH_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,160}$")
_TRANSIENT_HTTP_ERRORS = (
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
    ConnectionError,
    TimeoutError,
    OSError,
    http.client.RemoteDisconnected,
    http.client.HTTPException,
)
_FEISHU_TOKEN_EXPIRED_CODES = frozenset({99991663, 99991664, 99991661})
_FEISHU_REACTION_EXISTS_CODES = frozenset({231003})


class BridgeError(RuntimeError):
    """Base error for bridge operations."""


class BridgeFeishuError(BridgeError):
    """Structured Feishu OpenAPI rejection with code, msg, and request_id."""

    def __init__(
        self,
        code: int | None,
        msg: str,
        *,
        request_id: str | None = None,
        http_status: int = 502,
    ) -> None:
        super().__init__(f"Feishu API error code={code} msg={msg}")
        self.code = code
        self.msg = msg
        self.request_id = request_id
        self.http_status = http_status

    def to_payload(self) -> dict[str, Any]:
        return {
            "ok": False,
            "error": "feishu_api_error",
            "feishu_code": self.code,
            "feishu_msg": self.msg,
            "request_id": self.request_id,
        }


# ---------------------------------------------------------------------------
# Deterministic UUID helpers (aligned verbatim with collab_probe/transport.py)
# ---------------------------------------------------------------------------


def derive_reply_uuid(app_id: str, origin_message_id: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"{app_id}:reply:{origin_message_id}"))


def derive_send_uuid(app_id: str, idempotency_key: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"{app_id}:send:{idempotency_key}"))


def derive_chunk_uuid(base_uuid: str, idx: int) -> str:
    return base_uuid if idx == 0 else str(uuid5(NAMESPACE_URL, f"{base_uuid}:chunk:{idx}"))


def derive_reply_fallback_uuid(chunk_uuid: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"{chunk_uuid}:reply-fallback"))


def validate_bind_host(host: str) -> str:
    cleaned = (host or "").strip()
    if cleaned not in ALLOWED_BIND_HOSTS:
        raise ValueError(
            f"bridge --host must be loopback only ({sorted(ALLOWED_BIND_HOSTS)}); refusing {host!r}"
        )
    return cleaned


def validate_path_token(value: str, *, field_name: str) -> str:
    val = (value or "").strip()
    if not _SAFE_PATH_ID_RE.fullmatch(val) or ".." in val:
        raise ValueError(f"invalid {field_name}: {value!r}")
    return val


def ensure_private_dir(path: str | Path) -> Path:
    resolved = Path(path).expanduser()
    resolved.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(resolved, 0o700)
    return resolved.resolve()


def write_private_text(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    fd = os.open(tmp, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        tmp.unlink(missing_ok=True)
        raise
    os.replace(tmp, path)
    os.chmod(path, 0o600)
    return path


def _read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip("\"'")
    return values


def load_bridge_credentials(
    env_file: str | Path,
    *,
    env_prefix: str = "FEISHU_",
) -> tuple[str, str]:
    path = Path(env_file).expanduser().resolve()
    data = _read_env_file(path)
    app_id = (data.get(env_prefix + "APP_ID") or "").strip()
    app_secret = (data.get(env_prefix + "APP_SECRET") or "").strip()
    if not app_id or not app_secret:
        raise ValueError(
            f"missing {env_prefix}APP_ID or {env_prefix}APP_SECRET in {path}"
        )
    return app_id, app_secret


# ---------------------------------------------------------------------------
# Exclusive process lock for Bridge state directory
# ---------------------------------------------------------------------------


class BridgeProcessLock:
    """Kernel-enforced exclusive lock (`bridge.lock`) preventing dual bridge daemons."""

    def __init__(self, state_dir: Path) -> None:
        self.path = ensure_private_dir(state_dir) / "bridge.lock"
        self._fh: Any = None

    def acquire(self) -> None:
        fh = self.path.open("a+")
        os.chmod(self.path, 0o600)
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            fh.close()
            raise BridgeError(f"another feishu-at bridge instance already holds {self.path}") from exc
        fh.seek(0)
        fh.truncate()
        fh.write(f"{os.getpid()}\n")
        fh.flush()
        self._fh = fh

    def release(self) -> None:
        if self._fh is None:
            return
        try:
            fcntl.flock(self._fh, fcntl.LOCK_UN)
        finally:
            self._fh.close()
            self._fh = None


# ---------------------------------------------------------------------------
# 0600 Bearer token auth with hot reload + 60s grace window
# ---------------------------------------------------------------------------


class BridgeTokenAuth:
    """Manages `0600` Bearer token with SIGHUP/mtime hot reload and grace period."""

    def __init__(
        self,
        token_path: Path,
        *,
        grace_seconds: float = TOKEN_GRACE_SECONDS,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.token_path = Path(token_path)
        self.grace_seconds = float(grace_seconds)
        self._clock = clock or time.monotonic
        self._lock = threading.Lock()
        self._current: str = ""
        self._previous: str | None = None
        self._previous_until: float = 0.0
        self._stat_sig: tuple[int, int, int] | None = None
        self._ensure_loaded()

    def _ensure_loaded(self) -> None:
        self.token_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not self.token_path.exists():
            token = secrets.token_urlsafe(32)
            write_private_text(self.token_path, token + "\n")
        else:
            os.chmod(self.token_path, 0o600)
        self.reload(force=True)

    def _read_stat_sig(self) -> tuple[int, int, int] | None:
        try:
            st = self.token_path.stat()
            return (st.st_mtime_ns, st.st_ino, st.st_size)
        except OSError:
            return None

    def reload(self, *, force: bool = False) -> bool:
        with self._lock:
            sig = self._read_stat_sig()
            if not force and sig == self._stat_sig:
                return False
            try:
                raw = self.token_path.read_text(encoding="utf-8").strip()
            except OSError:
                return False
            if not raw:
                return False
            changed = bool(self._current and raw != self._current)
            if changed:
                self._previous = self._current
                self._previous_until = self._clock() + self.grace_seconds
            self._current = raw
            self._stat_sig = sig
            return changed

    @property
    def current_token(self) -> str:
        self.reload(force=False)
        with self._lock:
            return self._current

    def verify(self, auth_header: str | None) -> bool:
        if not auth_header or not auth_header.startswith("Bearer "):
            return False
        candidate = auth_header[7:].strip()
        if not candidate:
            return False
        self.reload(force=False)
        with self._lock:
            if self._current and hmac.compare_digest(candidate, self._current):
                return True
            if (
                self._previous
                and self._clock() <= self._previous_until
                and hmac.compare_digest(candidate, self._previous)
            ):
                return True
            return False


# ---------------------------------------------------------------------------
# SQLite WAL Store: events + claims + reactions
# ---------------------------------------------------------------------------


def _parse_create_time_ms(raw: dict[str, Any]) -> int | None:
    event = raw.get("event") if isinstance(raw, dict) else None
    msg = event.get("message") if isinstance(event, dict) else None
    header = raw.get("header") if isinstance(raw, dict) else None
    val = None
    if isinstance(msg, dict) and msg.get("create_time") not in (None, ""):
        val = msg.get("create_time")
    elif isinstance(header, dict) and header.get("create_time") not in (None, ""):
        val = header.get("create_time")
    if val is None:
        return None
    try:
        num = int(str(val).strip())
    except (TypeError, ValueError):
        return None
    # Normalize seconds (10 digits) to milliseconds if needed.
    if 0 < num < 10_000_000_000:
        num *= 1000
    return num if num > 0 else None


def normalize_mentions(
    mentions: Any,
    *,
    bot_open_id: str | None = None,
) -> list[dict[str, Any]]:
    """Normalize BOTH Feishu mention shapes into one flat canonical structure.

    - WebSocket `im.message.receive_v1`: `{"key": "@_user_1", "id": {"open_id": "ou_..."}, "name": "..."}`
    - REST `GET /im/v1/messages`: `{"key": "@_user_1", "id": "ou_...", "id_type": "open_id", "name": "..."}`

    Note: Feishu mentions do not include a `bot`/`user` type flag, so we expose a
    100% deterministic `is_self` boolean instead of guessing `mentioned_type`.
    """
    if not isinstance(mentions, list):
        return []
    out: list[dict[str, Any]] = []
    for item in mentions:
        if not isinstance(item, dict):
            continue
        raw_id = item.get("id")
        oid: str | None = None
        if isinstance(raw_id, dict):
            cand = raw_id.get("open_id")
            if isinstance(cand, str) and cand.strip():
                oid = cand.strip()
        elif isinstance(raw_id, str) and raw_id.strip():
            id_type = item.get("id_type")
            if id_type in (None, "", "open_id") or raw_id.strip().startswith("ou_"):
                oid = raw_id.strip()
        if not oid:
            continue
        key = str(item.get("key") or "").strip()
        name = str(item.get("name") or "").strip()
        out.append({
            "key": key,
            "open_id": oid,
            "name": name,
            "is_self": bool(bot_open_id and oid == bot_open_id),
        })
    return out


def extract_normalized_event_fields(
    raw: dict[str, Any],
    *,
    bot_open_id: str | None = None,
) -> dict[str, Any]:
    """Extract normalized top-level message/sender/mention fields from raw Feishu event JSON."""
    event = raw.get("event") if isinstance(raw, dict) else None
    msg = event.get("message") if isinstance(event, dict) else None
    sender = event.get("sender") if isinstance(event, dict) else None

    message_type = (
        str(msg.get("message_type")).strip()
        if isinstance(msg, dict) and msg.get("message_type")
        else None
    )
    sender_type = (
        str(sender.get("sender_type")).strip()
        if isinstance(sender, dict) and sender.get("sender_type")
        else None
    )
    sender_open_id: str | None = None
    if isinstance(sender, dict):
        sid = sender.get("sender_id")
        if isinstance(sid, dict) and isinstance(sid.get("open_id"), str) and sid["open_id"].strip():
            sender_open_id = sid["open_id"].strip()
        elif isinstance(sender.get("id"), str) and sender["id"].strip():
            if sender.get("id_type") in (None, "", "open_id") or sender["id"].strip().startswith("ou_"):
                sender_open_id = sender["id"].strip()

    mentions = normalize_mentions(
        msg.get("mentions") if isinstance(msg, dict) else None,
        bot_open_id=bot_open_id,
    )
    return {
        "message_type": message_type,
        "sender_type": sender_type,
        "sender_open_id": sender_open_id,
        "mentions": mentions,
    }


class BridgeStore:
    """Thread-safe SQLite WAL persistence for events, atomic claims, and reactions."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        retention_hours: float = DEFAULT_RETENTION_HOURS,
        stale_seconds: float = DEFAULT_STALE_SECONDS,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.db_path = Path(db_path).expanduser().resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.db_path.parent, 0o700)
        self.retention_seconds = max(60.0, float(retention_hours) * 3600.0)
        self.stale_seconds = max(0.0, float(stale_seconds))
        self._clock = clock or time.time
        self._lock = threading.RLock()
        self._event_cond = threading.Condition(self._lock)
        self._last_prune_at = 0.0
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        os.chmod(self.db_path, 0o600)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS bridge_events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    dedupe_key TEXT UNIQUE NOT NULL,
                    event_id TEXT,
                    event_type TEXT NOT NULL,
                    message_id TEXT,
                    chat_id TEXT,
                    chat_type TEXT,
                    create_time_ms INTEGER,
                    received_at REAL NOT NULL,
                    event_age_seconds REAL,
                    stale INTEGER NOT NULL DEFAULT 0,
                    backfilled INTEGER NOT NULL DEFAULT 0,
                    raw_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_bridge_events_received
                    ON bridge_events(received_at);

                CREATE TABLE IF NOT EXISTS bridge_known_chats (
                    chat_id TEXT PRIMARY KEY,
                    chat_type TEXT NOT NULL DEFAULT 'group',
                    last_seen_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_bridge_known_chats_seen
                    ON bridge_known_chats(last_seen_at);

                CREATE TABLE IF NOT EXISTS bridge_claims (
                    message_id TEXT PRIMARY KEY,
                    decision TEXT NOT NULL,
                    state TEXT NOT NULL,
                    owner TEXT,
                    reason TEXT,
                    extra_json TEXT NOT NULL DEFAULT '{}',
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    completed_at REAL,
                    sent_message_ids_json TEXT,
                    waiting_for TEXT,
                    wait_until REAL
                );
                CREATE INDEX IF NOT EXISTS idx_bridge_claims_state_decision
                    ON bridge_claims(state, decision, updated_at);

                CREATE TABLE IF NOT EXISTS bridge_reactions (
                    message_id TEXT NOT NULL,
                    emoji_type TEXT NOT NULL,
                    reaction_id TEXT,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (message_id, emoji_type)
                );
                CREATE INDEX IF NOT EXISTS idx_bridge_reactions_created
                    ON bridge_reactions(created_at);

                CREATE TABLE IF NOT EXISTS bridge_reaction_errors (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    message_id TEXT NOT NULL,
                    emoji_type TEXT NOT NULL,
                    error_code TEXT,
                    error_msg TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_bridge_reaction_errors_created
                    ON bridge_reaction_errors(created_at);

                CREATE TABLE IF NOT EXISTS bridge_sends (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    uuid TEXT NOT NULL,
                    chat_id TEXT NOT NULL,
                    msg_type TEXT NOT NULL,
                    origin_message_id TEXT,
                    claim_id TEXT,
                    message_ids_json TEXT NOT NULL,
                    file_name TEXT,
                    file_size INTEGER,
                    file_sha256 TEXT,
                    image_key TEXT,
                    file_key TEXT,
                    owner TEXT,
                    created_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_bridge_sends_created
                    ON bridge_sends(created_at);

                CREATE TABLE IF NOT EXISTS bridge_cards (
                    card_id TEXT PRIMARY KEY,
                    chat_id TEXT NOT NULL,
                    message_id TEXT,
                    origin_message_id TEXT,
                    claim_id TEXT,
                    title TEXT NOT NULL,
                    body TEXT NOT NULL,
                    options_json TEXT NOT NULL,
                    allowed_users_json TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'pending',
                    chosen_value TEXT,
                    chosen_label TEXT,
                    resolved_by TEXT,
                    resolution TEXT,
                    created_at REAL NOT NULL,
                    expires_at REAL,
                    resolved_at REAL
                );
                CREATE INDEX IF NOT EXISTS idx_bridge_cards_state
                    ON bridge_cards(state, created_at);
                """
            )
            # Zero-downtime idempotent migration for pre-v0.2.5 bridge.db files.
            cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(bridge_claims)").fetchall()}
            if "waiting_for" not in cols:
                self._conn.execute("ALTER TABLE bridge_claims ADD COLUMN waiting_for TEXT")
            if "wait_until" not in cols:
                self._conn.execute("ALTER TABLE bridge_claims ADD COLUMN wait_until REAL")
            ev_cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(bridge_events)").fetchall()}
            if "backfilled" not in ev_cols:
                self._conn.execute("ALTER TABLE bridge_events ADD COLUMN backfilled INTEGER NOT NULL DEFAULT 0")

    def close(self) -> None:
        with self._lock:
            self._event_cond.notify_all()
            self._conn.close()

    def _row_to_event(self, row: sqlite3.Row, *, bot_open_id: str | None = None) -> dict[str, Any]:
        raw = json.loads(row["raw_json"])
        norm = extract_normalized_event_fields(raw, bot_open_id=bot_open_id)
        return {
            "seq": int(row["seq"]),
            "event_id": row["event_id"],
            "event_type": row["event_type"],
            "message_id": row["message_id"],
            "chat_id": row["chat_id"],
            "chat_type": row["chat_type"],
            "message_type": norm["message_type"],
            "sender_type": norm["sender_type"],
            "sender_open_id": norm["sender_open_id"],
            "mentions": norm["mentions"],
            "create_time_ms": row["create_time_ms"],
            "received_at": round(float(row["received_at"]), 3),
            "event_age_seconds": (
                round(float(row["event_age_seconds"]), 3)
                if row["event_age_seconds"] is not None
                else None
            ),
            "stale": bool(row["stale"]),
            "backfilled": bool(row["backfilled"]) if "backfilled" in row.keys() else False,
            "raw": raw,
        }

    def _row_to_claim(self, row: sqlite3.Row) -> dict[str, Any]:
        sent_ids = (
            json.loads(row["sent_message_ids_json"])
            if row["sent_message_ids_json"]
            else []
        )
        return {
            "message_id": row["message_id"],
            "decision": row["decision"],
            "state": row["state"],
            "owner": row["owner"],
            "reason": row["reason"],
            "extra": json.loads(row["extra_json"]) if row["extra_json"] else {},
            "waiting_for": row["waiting_for"],
            "wait_until": (
                round(float(row["wait_until"]), 3)
                if row["wait_until"] is not None
                else None
            ),
            "created_at": round(float(row["created_at"]), 3),
            "updated_at": round(float(row["updated_at"]), 3),
            "completed_at": (
                round(float(row["completed_at"]), 3)
                if row["completed_at"] is not None
                else None
            ),
            "sent_message_ids": sent_ids,
        }

    def prune_expired(self, *, now: float | None = None, force: bool = False) -> dict[str, int]:
        ts = self._clock() if now is None else float(now)
        with self._lock:
            if not force and (ts - self._last_prune_at) < 300.0:
                return {"events": 0, "claims": 0, "reactions": 0}
            cutoff = ts - self.retention_seconds
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                ev_del = self._conn.execute(
                    "DELETE FROM bridge_events WHERE received_at < ?",
                    (cutoff,),
                ).rowcount
                # Never prune open or waiting claims; only prune terminal (completed/cancelled) claims past TTL.
                cl_del = self._conn.execute(
                    "DELETE FROM bridge_claims WHERE state IN ('completed', 'cancelled') AND completed_at IS NOT NULL AND completed_at < ?",
                    (cutoff,),
                ).rowcount
                rx_del = self._conn.execute(
                    "DELETE FROM bridge_reactions WHERE created_at < ?",
                    (cutoff,),
                ).rowcount
                self._conn.execute("COMMIT")
                self._last_prune_at = ts
                return {"events": int(ev_del), "claims": int(cl_del), "reactions": int(rx_del)}
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def seed_known_chat(self, chat_id: str, *, chat_type: str = "p2p", now: float | None = None) -> None:
        cid = str(chat_id or "").strip()
        if not cid:
            return
        ctype = "p2p" if str(chat_type or "").lower() == "p2p" else "group"
        ts = self._clock() if now is None else float(now)
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO bridge_known_chats(chat_id, chat_type, last_seen_at)
                VALUES (?, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    chat_type = CASE WHEN excluded.chat_type = 'p2p' THEN 'p2p' ELSE bridge_known_chats.chat_type END,
                    last_seen_at = MAX(bridge_known_chats.last_seen_at, excluded.last_seen_at)
                """,
                (cid, ctype, ts),
            )

    def list_known_chats(self, *, limit: int = 50) -> list[dict[str, Any]]:
        capped = max(1, min(int(limit), 200))
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT chat_id, chat_type, last_seen_at
                FROM bridge_known_chats
                ORDER BY CASE WHEN chat_type = 'p2p' THEN 0 ELSE 1 END ASC, last_seen_at DESC
                LIMIT ?
                """,
                (capped,),
            ).fetchall()
        return [
            {"chat_id": r["chat_id"], "chat_type": r["chat_type"], "last_seen_at": float(r["last_seen_at"])}
            for r in rows
        ]

    def record_event(
        self,
        raw: dict[str, Any],
        *,
        event_type: str | None = None,
        now: float | None = None,
        bot_open_id: str | None = None,
        backfilled: bool = False,
    ) -> tuple[dict[str, Any] | None, bool]:
        """Persist a raw Feishu event (never drops stale events; marks `stale`).

        Returns `(event_dict, inserted)`. If duplicate, returns `(existing_event, False)`.
        """
        ts = self._clock() if now is None else float(now)
        header = raw.get("header") if isinstance(raw, dict) else None
        event = raw.get("event") if isinstance(raw, dict) else None
        msg = event.get("message") if isinstance(event, dict) else None

        ev_type = (
            (event_type or "").strip()
            or (str(header.get("event_type")).strip() if isinstance(header, dict) and header.get("event_type") else "")
            or "unknown"
        )
        event_id = (
            str(header.get("event_id")).strip()
            if isinstance(header, dict) and header.get("event_id")
            else None
        )
        message_id = (
            str(msg.get("message_id")).strip()
            if isinstance(msg, dict) and msg.get("message_id")
            else None
        )
        chat_id = (
            str(msg.get("chat_id")).strip()
            if isinstance(msg, dict) and msg.get("chat_id")
            else (
                str(event.get("chat_id")).strip()
                if isinstance(event, dict) and event.get("chat_id")
                else None
            )
        )
        chat_type = (
            str(msg.get("chat_type")).strip()
            if isinstance(msg, dict) and msg.get("chat_type")
            else None
        )
        raw_json = json.dumps(raw, ensure_ascii=False, sort_keys=True)
        if message_id:
            dedupe_key = f"msg:{message_id}"
        elif event_id:
            dedupe_key = f"ev:{event_id}"
        else:
            dedupe_key = "sha:" + sha256(raw_json.encode("utf-8")).hexdigest()

        create_time_ms = _parse_create_time_ms(raw)
        event_age_seconds: float | None = None
        stale = False
        if create_time_ms is not None:
            event_age_seconds = max(0.0, ts - (create_time_ms / 1000.0))
            stale = event_age_seconds > self.stale_seconds

        with self._lock:
            self.prune_expired(now=ts)
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    """
                    INSERT OR IGNORE INTO bridge_events (
                        dedupe_key, event_id, event_type, message_id, chat_id,
                        chat_type, create_time_ms, received_at, event_age_seconds,
                        stale, backfilled, raw_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        dedupe_key,
                        event_id,
                        ev_type,
                        message_id,
                        chat_id,
                        chat_type,
                        create_time_ms,
                        ts,
                        event_age_seconds,
                        1 if stale else 0,
                        1 if backfilled else 0,
                        raw_json,
                    ),
                )
                inserted = cur.rowcount == 1
                if chat_id:
                    ctype = "p2p" if str(chat_type or "").lower() == "p2p" else "group"
                    self._conn.execute(
                        """
                        INSERT INTO bridge_known_chats(chat_id, chat_type, last_seen_at)
                        VALUES (?, ?, ?)
                        ON CONFLICT(chat_id) DO UPDATE SET
                            chat_type = CASE WHEN excluded.chat_type = 'p2p' THEN 'p2p' ELSE bridge_known_chats.chat_type END,
                            last_seen_at = MAX(bridge_known_chats.last_seen_at, excluded.last_seen_at)
                        """,
                        (chat_id, ctype, ts),
                    )
                row = self._conn.execute(
                    "SELECT * FROM bridge_events WHERE dedupe_key = ?",
                    (dedupe_key,),
                ).fetchone()
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            record = self._row_to_event(row, bot_open_id=bot_open_id) if row is not None else None
            if inserted:
                self._event_cond.notify_all()
            return record, inserted

    def list_events(
        self,
        *,
        since_id: int = 0,
        limit: int = 50,
        wait_seconds: float = 0.0,
        bot_open_id: str | None = None,
    ) -> dict[str, Any]:
        capped_limit = max(1, min(int(limit), 200))
        since = max(0, int(since_id))
        wait = max(0.0, min(float(wait_seconds), DEFAULT_WAIT_MAX_SECONDS))
        deadline = time.monotonic() + wait

        with self._event_cond:
            while True:
                rows = self._conn.execute(
                    "SELECT * FROM bridge_events WHERE seq > ? ORDER BY seq ASC LIMIT ?",
                    (since, capped_limit),
                ).fetchall()
                if rows or wait <= 0.0:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    break
                self._event_cond.wait(timeout=remaining)

            meta = self._conn.execute(
                "SELECT MIN(seq) AS oldest_seq, MAX(seq) AS latest_seq FROM bridge_events"
            ).fetchone()
            oldest_seq = int(meta["oldest_seq"]) if meta and meta["oldest_seq"] is not None else None
            latest_seq = int(meta["latest_seq"]) if meta and meta["latest_seq"] is not None else 0
            truncated = bool(since > 0 and oldest_seq is not None and since < (oldest_seq - 1))
            return {
                "events": [self._row_to_event(r, bot_open_id=bot_open_id) for r in rows],
                "latest_seq": latest_seq,
                "oldest_seq": oldest_seq,
                "truncated": truncated,
            }

    def list_observed_chat_bots(
        self,
        chat_id: str,
        *,
        bot_open_id: str | None = None,
        human_open_ids: set[str] | frozenset[str] = frozenset(),
    ) -> dict[str, dict[str, Any]]:
        """Return peer bot open_ids directly observed in persisted WS events for `chat_id`."""
        cid = validate_path_token(chat_id, field_name="chat_id")
        with self._lock:
            rows = self._conn.execute(
                "SELECT raw_json FROM bridge_events WHERE chat_id = ? AND event_type = 'im.message.receive_v1' ORDER BY seq DESC LIMIT 200",
                (cid,),
            ).fetchall()
        found: dict[str, dict[str, Any]] = {}
        known_humans = set(human_open_ids or ())
        if bot_open_id:
            known_humans.add(bot_open_id)
        for row in rows:
            try:
                raw = json.loads(row["raw_json"])
            except Exception:
                continue
            norm = extract_normalized_event_fields(raw, bot_open_id=bot_open_id)
            if norm["sender_type"] == "user" and norm["sender_open_id"]:
                known_humans.add(norm["sender_open_id"])
            if norm["sender_type"] in {"app", "bot"} and norm["sender_open_id"]:
                oid = norm["sender_open_id"]
                if oid.startswith("ou_") and oid != bot_open_id:
                    found.setdefault(
                        oid,
                        {
                            "open_id": oid,
                            "app_id": None,
                            "display_name": "",
                            "source": "ws_event",
                            "tentative": False,
                        },
                    )
            for m in norm["mentions"]:
                oid = m["open_id"]
                if oid.startswith("ou_") and oid not in known_humans:
                    entry = found.get(oid)
                    if entry is None:
                        found[oid] = {
                            "open_id": oid,
                            "app_id": None,
                            "display_name": m["name"],
                            "source": "ws_mention",
                            "tentative": False,
                        }
                    elif m["name"] and not entry["display_name"]:
                        entry["display_name"] = m["name"]
        for hid in known_humans:
            found.pop(hid, None)
        return found

    def claim(
        self,
        *,
        message_id: str,
        decision: str,
        owner: str | None = None,
        reason: str | None = None,
        extra: dict[str, Any] | None = None,
        allow_escalate_from: str | None = None,
        now: float | None = None,
    ) -> tuple[bool, int, dict[str, Any]]:
        mid = validate_path_token(message_id, field_name="message_id")
        if decision not in VALID_CLAIM_DECISIONS:
            raise ValueError(f"decision must be one of {sorted(VALID_CLAIM_DECISIONS)}")
        if extra is None:
            extra_obj: dict[str, Any] = {}
        elif isinstance(extra, dict):
            extra_obj = extra
        else:
            raise ValueError("extra must be a JSON object")
        extra_json = json.dumps(extra_obj, ensure_ascii=False)
        if len(extra_json.encode("utf-8")) > MAX_EXTRA_BYTES:
            raise ValueError(f"extra exceeds max size ({MAX_EXTRA_BYTES} bytes)")

        ts = self._clock() if now is None else float(now)
        initial_state = "completed" if decision in {"silent", "blocked"} else "open"
        completed_at = ts if initial_state == "completed" else None

        with self._lock:
            self.prune_expired(now=ts)
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                if existing is None:
                    self._conn.execute(
                        """
                        INSERT INTO bridge_claims (
                            message_id, decision, state, owner, reason, extra_json,
                            created_at, updated_at, completed_at, sent_message_ids_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            mid,
                            decision,
                            initial_state,
                            owner,
                            reason,
                            extra_json,
                            ts,
                            ts,
                            completed_at,
                            None,
                        ),
                    )
                    row = self._conn.execute(
                        "SELECT * FROM bridge_claims WHERE message_id = ?",
                        (mid,),
                    ).fetchone()
                    self._conn.execute("COMMIT")
                    return True, 201, self._row_to_claim(row)

                # Atomic one-way escalation fast -> escalated when explicitly requested.
                if (
                    allow_escalate_from == "fast"
                    and decision == "escalated"
                    and existing["decision"] == "fast"
                    and existing["state"] == "open"
                ):
                    merged_extra = json.loads(existing["extra_json"] or "{}")
                    if extra_obj:
                        merged_extra.update(extra_obj)
                    merged_json = json.dumps(merged_extra, ensure_ascii=False)
                    if len(merged_json.encode("utf-8")) > MAX_EXTRA_BYTES:
                        raise ValueError(f"merged extra exceeds max size ({MAX_EXTRA_BYTES} bytes)")
                    self._conn.execute(
                        """
                        UPDATE bridge_claims
                        SET decision = ?, owner = ?, reason = ?, extra_json = ?, updated_at = ?
                        WHERE message_id = ?
                        """,
                        (
                            "escalated",
                            owner if owner is not None else existing["owner"],
                            reason if reason is not None else existing["reason"],
                            merged_json,
                            ts,
                            mid,
                        ),
                    )
                    row = self._conn.execute(
                        "SELECT * FROM bridge_claims WHERE message_id = ?",
                        (mid,),
                    ).fetchone()
                    self._conn.execute("COMMIT")
                    return True, 200, self._row_to_claim(row)

                self._conn.execute("COMMIT")
                return False, 409, self._row_to_claim(existing)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_claim(self, message_id: str) -> dict[str, Any] | None:
        mid = validate_path_token(message_id, field_name="message_id")
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM bridge_claims WHERE message_id = ?",
                (mid,),
            ).fetchone()
            return self._row_to_claim(row) if row is not None else None

    def list_claims(
        self,
        *,
        state: str | None = None,
        decision: str | None = None,
        stale_seconds: float | None = None,
        expired: bool | None = None,
        chat_id: str | None = None,
        limit: int = 100,
        now: float | None = None,
    ) -> list[dict[str, Any]]:
        ts = self._clock() if now is None else float(now)
        clauses: list[str] = []
        params: list[Any] = []
        if state:
            clauses.append("state = ?")
            params.append(state)
        if decision:
            clauses.append("decision = ?")
            params.append(decision)
        if stale_seconds is not None:
            clauses.append("updated_at <= ?")
            params.append(ts - float(stale_seconds))
        if expired is True:
            clauses.append("state = 'waiting' AND wait_until IS NOT NULL AND wait_until <= ?")
            params.append(ts)
        elif expired is False:
            clauses.append("(wait_until IS NULL OR wait_until > ?)")
            params.append(ts)
        if chat_id:
            cid = validate_path_token(chat_id, field_name="chat_id")
            clauses.append(
                "("
                "json_extract(extra_json, '$.chat_id') = ? "
                "OR json_extract(extra_json, '$.dispatched_chat_id') = ? "
                "OR json_extract(extra_json, '$.target_chat_id') = ? "
                "OR message_id IN (SELECT message_id FROM bridge_events WHERE chat_id = ? AND message_id IS NOT NULL)"
                ")"
            )
            params.extend([cid, cid, cid, cid])
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(int(limit), 500)))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM bridge_claims {where} ORDER BY updated_at ASC LIMIT ?",
                params,
            ).fetchall()
            return [self._row_to_claim(r) for r in rows]

    def wait_claim(
        self,
        message_id: str,
        *,
        waiting_for: str | None = None,
        wait_timeout_seconds: float = 900.0,
        owner: str | None = None,
        reason: str | None = None,
        extra: dict[str, Any] | None = None,
        now: float | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """Transition `open` (or refresh `waiting`) claim to `waiting`. Never resurrects `completed`/`cancelled`."""
        mid = validate_path_token(message_id, field_name="message_id")
        if extra is not None and not isinstance(extra, dict):
            raise ValueError("extra must be a JSON object")
        timeout_sec = max(1.0, float(wait_timeout_seconds))
        ts = self._clock() if now is None else float(now)
        wait_until = ts + timeout_sec
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                if existing is None:
                    self._conn.execute("COMMIT")
                    return 404, {"ok": False, "error": "claim_not_found"}
                if existing["state"] in {"completed", "cancelled"}:
                    self._conn.execute("COMMIT")
                    return 409, {
                        "ok": False,
                        "error": "claim_not_open",
                        "claim": self._row_to_claim(existing),
                    }
                merged_extra = json.loads(existing["extra_json"] or "{}")
                if extra:
                    merged_extra.update(extra)
                merged_json = json.dumps(merged_extra, ensure_ascii=False)
                if len(merged_json.encode("utf-8")) > MAX_EXTRA_BYTES:
                    raise ValueError(f"merged extra exceeds max size ({MAX_EXTRA_BYTES} bytes)")
                self._conn.execute(
                    """
                    UPDATE bridge_claims
                    SET state = 'waiting',
                        waiting_for = COALESCE(?, waiting_for),
                        wait_until = ?,
                        owner = COALESCE(?, owner),
                        reason = COALESCE(?, reason),
                        extra_json = ?,
                        updated_at = ?
                    WHERE message_id = ?
                    """,
                    (waiting_for, wait_until, owner, reason, merged_json, ts, mid),
                )
                row = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return 200, {"ok": True, "claim": self._row_to_claim(row)}
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def resume_claim(
        self,
        message_id: str,
        *,
        owner: str | None = None,
        reason: str | None = None,
        extra: dict[str, Any] | None = None,
        now: float | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """Transition `waiting` -> `open`. Refuses (409) `completed`/`cancelled`/`open`."""
        mid = validate_path_token(message_id, field_name="message_id")
        if extra is not None and not isinstance(extra, dict):
            raise ValueError("extra must be a JSON object")
        ts = self._clock() if now is None else float(now)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                if existing is None:
                    self._conn.execute("COMMIT")
                    return 404, {"ok": False, "error": "claim_not_found"}
                if existing["state"] != "waiting":
                    self._conn.execute("COMMIT")
                    return 409, {
                        "ok": False,
                        "error": "claim_not_waiting",
                        "claim": self._row_to_claim(existing),
                    }
                merged_extra = json.loads(existing["extra_json"] or "{}")
                if extra:
                    merged_extra.update(extra)
                merged_json = json.dumps(merged_extra, ensure_ascii=False)
                if len(merged_json.encode("utf-8")) > MAX_EXTRA_BYTES:
                    raise ValueError(f"merged extra exceeds max size ({MAX_EXTRA_BYTES} bytes)")
                self._conn.execute(
                    """
                    UPDATE bridge_claims
                    SET state = 'open',
                        waiting_for = NULL,
                        wait_until = NULL,
                        owner = COALESCE(?, owner),
                        reason = COALESCE(?, reason),
                        extra_json = ?,
                        updated_at = ?
                    WHERE message_id = ?
                    """,
                    (owner, reason, merged_json, ts, mid),
                )
                row = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return 200, {"ok": True, "claim": self._row_to_claim(row)}
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def cancel_claims(
        self,
        *,
        chat_id: str | None = None,
        message_id: str | None = None,
        owner: str | None = None,
        reason: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Atomically transition matching `open`/`waiting` claims to terminal `cancelled`."""
        if not chat_id and not message_id:
            raise ValueError("chat_id or message_id is required")
        ts = self._clock() if now is None else float(now)
        clauses = ["state IN ('open', 'waiting')"]
        params: list[Any] = []
        if message_id:
            mid = validate_path_token(message_id, field_name="message_id")
            clauses.append("message_id = ?")
            params.append(mid)
        if chat_id:
            cid = validate_path_token(chat_id, field_name="chat_id")
            clauses.append(
                "("
                "json_extract(extra_json, '$.chat_id') = ? "
                "OR json_extract(extra_json, '$.dispatched_chat_id') = ? "
                "OR json_extract(extra_json, '$.target_chat_id') = ? "
                "OR message_id IN (SELECT message_id FROM bridge_events WHERE chat_id = ? AND message_id IS NOT NULL)"
                ")"
            )
            params.extend([cid, cid, cid, cid])
        where = " AND ".join(clauses)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                rows = self._conn.execute(
                    f"SELECT message_id FROM bridge_claims WHERE {where}",
                    params,
                ).fetchall()
                target_ids = [str(r["message_id"]) for r in rows]
                cancelled_claims: list[dict[str, Any]] = []
                for mid in target_ids:
                    self._conn.execute(
                        """
                        UPDATE bridge_claims
                        SET state = 'cancelled',
                            waiting_for = NULL,
                            wait_until = NULL,
                            owner = COALESCE(?, owner),
                            reason = COALESCE(?, reason),
                            updated_at = ?,
                            completed_at = COALESCE(completed_at, ?)
                        WHERE message_id = ?
                        """,
                        (owner, reason or "cancelled", ts, ts, mid),
                    )
                    updated = self._conn.execute(
                        "SELECT * FROM bridge_claims WHERE message_id = ?",
                        (mid,),
                    ).fetchone()
                    if updated is not None:
                        cancelled_claims.append(self._row_to_claim(updated))
                self._conn.execute("COMMIT")
                return {
                    "ok": True,
                    "cancelled_count": len(cancelled_claims),
                    "cancelled_message_ids": target_ids,
                    "claims": cancelled_claims,
                }
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def merge_claim_extra(
        self,
        message_id: str,
        extra_patch: dict[str, Any],
        *,
        now: float | None = None,
    ) -> dict[str, Any] | None:
        """Merge keys into `bridge_claims.extra_json` without overwriting existing keys.

        Nested `timings` dicts are merged key-by-key and stamped with `schema_version = 1`.
        """
        from .host_reliability import TIMINGS_SCHEMA_VERSION

        mid = validate_path_token(message_id, field_name="message_id")
        if not isinstance(extra_patch, dict):
            raise ValueError("extra must be a JSON object")
        ts = self._clock() if now is None else float(now)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                if existing is None:
                    self._conn.execute("COMMIT")
                    return None
                cur_extra = json.loads(existing["extra_json"] or "{}")
                if not isinstance(cur_extra, dict):
                    cur_extra = {}
                for k, v in extra_patch.items():
                    if k == "timings" and isinstance(v, dict):
                        cur_t = cur_extra.get("timings") if isinstance(cur_extra.get("timings"), dict) else {}
                        merged_t = dict(cur_t)
                        for tk, tv in v.items():
                            if tv is not None:
                                merged_t[tk] = tv
                        merged_t["schema_version"] = int(merged_t.get("schema_version") or TIMINGS_SCHEMA_VERSION)
                        cur_extra["timings"] = merged_t
                    else:
                        cur_extra[k] = v
                extra_json = json.dumps(cur_extra, ensure_ascii=False)
                if len(extra_json.encode("utf-8")) > MAX_EXTRA_BYTES:
                    raise ValueError(f"claim extra exceeds {MAX_EXTRA_BYTES} bytes")
                self._conn.execute(
                    "UPDATE bridge_claims SET extra_json = ?, updated_at = ? WHERE message_id = ?",
                    (extra_json, ts, mid),
                )
                row = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_claim(row)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def record_reaction_error(
        self,
        message_id: str,
        emoji_type: str,
        *,
        error_code: Any = None,
        error_msg: str,
        now: float | None = None,
    ) -> None:
        ts = self._clock() if now is None else float(now)
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO bridge_reaction_errors (message_id, emoji_type, error_code, error_msg, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (str(message_id), str(emoji_type), str(error_code) if error_code is not None else None, str(error_msg)[:500], ts),
            )

    def complete_claim(
        self,
        message_id: str,
        *,
        sent_message_ids: list[str] | None = None,
        owner: str | None = None,
        reason: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any] | None:
        mid = validate_path_token(message_id, field_name="message_id")
        ts = self._clock() if now is None else float(now)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                if existing is None:
                    self._conn.execute("COMMIT")
                    return None
                merged_sent = sent_message_ids
                if merged_sent is None and existing["sent_message_ids_json"]:
                    merged_sent = json.loads(existing["sent_message_ids_json"])
                self._conn.execute(
                    """
                    UPDATE bridge_claims
                    SET state = 'completed',
                        waiting_for = NULL,
                        wait_until = NULL,
                        owner = COALESCE(?, owner),
                        reason = COALESCE(?, reason),
                        updated_at = ?,
                        completed_at = COALESCE(completed_at, ?),
                        sent_message_ids_json = ?
                    WHERE message_id = ?
                    """,
                    (
                        owner,
                        reason,
                        ts,
                        ts,
                        json.dumps(merged_sent, ensure_ascii=False) if merged_sent is not None else None,
                        mid,
                    ),
                )
                row = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_claim(row)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def mark_sent_claim(
        self,
        origin_message_id: str,
        *,
        sent_message_ids: list[str],
        owner: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        mid = validate_path_token(origin_message_id, field_name="origin_message_id")
        ts = self._clock() if now is None else float(now)
        sent_json = json.dumps(list(sent_message_ids), ensure_ascii=False)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                if existing is None:
                    self._conn.execute(
                        """
                        INSERT INTO bridge_claims (
                            message_id, decision, state, owner, reason, extra_json,
                            created_at, updated_at, completed_at, sent_message_ids_json
                        ) VALUES (?, 'fast', 'completed', ?, 'direct_send', '{}', ?, ?, ?, ?)
                        """,
                        (mid, owner or "direct", ts, ts, ts, sent_json),
                    )
                else:
                    self._conn.execute(
                        """
                        UPDATE bridge_claims
                        SET state = 'completed',
                            waiting_for = NULL,
                            wait_until = NULL,
                            updated_at = ?,
                            completed_at = COALESCE(completed_at, ?),
                            sent_message_ids_json = ?
                        WHERE message_id = ?
                        """,
                        (ts, ts, sent_json, mid),
                    )
                row = self._conn.execute(
                    "SELECT * FROM bridge_claims WHERE message_id = ?",
                    (mid,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_claim(row)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_reaction(self, message_id: str, emoji_type: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM bridge_reactions WHERE message_id = ? AND emoji_type = ?",
                (message_id, emoji_type),
            ).fetchone()
            if row is None:
                return None
            return {
                "message_id": row["message_id"],
                "emoji_type": row["emoji_type"],
                "reaction_id": row["reaction_id"],
                "created_at": round(float(row["created_at"]), 3),
            }

    def record_reaction(
        self,
        message_id: str,
        emoji_type: str,
        *,
        reaction_id: str | None = None,
        now: float | None = None,
    ) -> None:
        ts = self._clock() if now is None else float(now)
        with self._lock:
            self.prune_expired(now=ts)
            self._conn.execute(
                """
                INSERT OR REPLACE INTO bridge_reactions (
                    message_id, emoji_type, reaction_id, created_at
                ) VALUES (?, ?, ?, ?)
                """,
                (message_id, emoji_type, reaction_id, ts),
            )

    def stats(self, *, stale_escalated_seconds: float = 120.0, now: float | None = None) -> dict[str, int]:
        ts = self._clock() if now is None else float(now)
        with self._lock:
            latest_seq = self._conn.execute("SELECT COALESCE(MAX(seq), 0) FROM bridge_events").fetchone()[0]
            open_claims = self._conn.execute(
                "SELECT COUNT(*) FROM bridge_claims WHERE state = 'open'"
            ).fetchone()[0]
            waiting_claims = self._conn.execute(
                "SELECT COUNT(*) FROM bridge_claims WHERE state = 'waiting'"
            ).fetchone()[0]
            expired_waiting_claims = self._conn.execute(
                "SELECT COUNT(*) FROM bridge_claims WHERE state = 'waiting' AND wait_until IS NOT NULL AND wait_until <= ?",
                (ts,),
            ).fetchone()[0]
            stale_escalated = self._conn.execute(
                "SELECT COUNT(*) FROM bridge_claims WHERE state = 'open' AND decision = 'escalated' AND updated_at <= ?",
                (ts - stale_escalated_seconds,),
            ).fetchone()[0]
            return {
                "latest_seq": int(latest_seq),
                "open_claims": int(open_claims),
                "waiting_claims": int(waiting_claims),
                "expired_waiting_claims": int(expired_waiting_claims),
                "stale_escalated_claims": int(stale_escalated),
            }

    def create_card(
        self,
        *,
        card_id: str,
        chat_id: str,
        message_id: str | None,
        origin_message_id: str | None,
        claim_id: str | None,
        title: str,
        body: str,
        options: list[dict[str, str]],
        allowed_users: list[str],
        ttl_seconds: float | None = 86400.0,
        now: float | None = None,
    ) -> dict[str, Any]:
        ts = self._clock() if now is None else float(now)
        exp = (ts + float(ttl_seconds)) if (ttl_seconds is not None and float(ttl_seconds) > 0) else None
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO bridge_cards (
                    card_id, chat_id, message_id, origin_message_id, claim_id,
                    title, body, options_json, allowed_users_json, state,
                    created_at, expires_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
                """,
                (
                    card_id,
                    chat_id,
                    message_id,
                    origin_message_id,
                    claim_id,
                    title,
                    body,
                    json.dumps(options, ensure_ascii=False),
                    json.dumps(list(allowed_users), ensure_ascii=False),
                    ts,
                    exp,
                ),
            )
            row = self._conn.execute("SELECT * FROM bridge_cards WHERE card_id = ?", (card_id,)).fetchone()
        return self._row_to_card(row)

    def _row_to_card(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "card_id": row["card_id"],
            "chat_id": row["chat_id"],
            "message_id": row["message_id"],
            "origin_message_id": row["origin_message_id"],
            "claim_id": row["claim_id"],
            "title": row["title"],
            "body": row["body"],
            "options": json.loads(row["options_json"] or "[]"),
            "allowed_users": json.loads(row["allowed_users_json"] or "[]"),
            "state": row["state"],
            "chosen_value": row["chosen_value"],
            "chosen_label": row["chosen_label"],
            "resolved_by": row["resolved_by"],
            "resolution": row["resolution"],
            "created_at": float(row["created_at"]),
            "expires_at": float(row["expires_at"]) if row["expires_at"] is not None else None,
            "resolved_at": float(row["resolved_at"]) if row["resolved_at"] is not None else None,
        }

    def get_card(self, card_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM bridge_cards WHERE card_id = ?", (card_id,)).fetchone()
        return self._row_to_card(row) if row is not None else None

    def resolve_card(
        self,
        card_id: str,
        *,
        chosen_value: str,
        chosen_label: str,
        resolved_by: str,
        resolution: str = "clicked",
        now: float | None = None,
    ) -> tuple[str, dict[str, Any] | None]:
        """Atomically transition a pending decision card to `resolved` (single-use)."""
        ts = self._clock() if now is None else float(now)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute("SELECT * FROM bridge_cards WHERE card_id = ?", (card_id,)).fetchone()
                if row is None:
                    self._conn.execute("COMMIT")
                    return "not_found", None
                card = self._row_to_card(row)
                if card["state"] != "pending":
                    self._conn.execute("COMMIT")
                    return "already_resolved", card
                if card["expires_at"] is not None and ts > card["expires_at"]:
                    self._conn.execute(
                        "UPDATE bridge_cards SET state = 'expired', resolved_at = ? WHERE card_id = ?",
                        (ts, card_id),
                    )
                    row2 = self._conn.execute("SELECT * FROM bridge_cards WHERE card_id = ?", (card_id,)).fetchone()
                    self._conn.execute("COMMIT")
                    return "expired", self._row_to_card(row2)
                self._conn.execute(
                    """
                    UPDATE bridge_cards
                    SET state = 'resolved', chosen_value = ?, chosen_label = ?,
                        resolved_by = ?, resolution = ?, resolved_at = ?
                    WHERE card_id = ?
                    """,
                    (chosen_value, chosen_label, resolved_by, resolution, ts, card_id),
                )
                row2 = self._conn.execute("SELECT * FROM bridge_cards WHERE card_id = ?", (card_id,)).fetchone()
                self._conn.execute("COMMIT")
                return "resolved", self._row_to_card(row2)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def record_send_audit(
        self,
        *,
        uuid: str,
        chat_id: str,
        msg_type: str,
        message_ids: list[str],
        origin_message_id: str | None = None,
        claim_id: str | None = None,
        media: dict[str, Any] | None = None,
        owner: str | None = None,
    ) -> None:
        now = self._clock()
        m = media or {}
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO bridge_sends(
                    uuid, chat_id, msg_type, origin_message_id, claim_id,
                    message_ids_json, file_name, file_size, file_sha256,
                    image_key, file_key, owner, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(uuid),
                    str(chat_id),
                    str(msg_type),
                    origin_message_id,
                    claim_id,
                    json.dumps(list(message_ids), ensure_ascii=False),
                    m.get("file_name"),
                    m.get("file_size"),
                    m.get("file_sha256"),
                    m.get("image_key"),
                    m.get("file_key"),
                    owner,
                    now,
                ),
            )

    def audit_summary(
        self,
        *,
        minutes: float = 60.0,
        relay_limit: int = 10,
        limit: int = 30,
        bot_open_id: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Read-only diagnostic summary of recent events, claims, reactions, and per-group relay budgets."""
        from .l1_rules import compute_chat_relay_budget

        ts = self._clock() if now is None else float(now)
        window_min = max(1.0, float(minutes))
        cutoff = ts - window_min * 60.0
        capped_limit = max(1, min(int(limit), 100))

        with self._lock:
            ev_rows = self._conn.execute(
                "SELECT * FROM bridge_events WHERE received_at >= ? ORDER BY seq ASC",
                (cutoff,),
            ).fetchall()
            claim_rows = self._conn.execute(
                "SELECT * FROM bridge_claims WHERE created_at >= ? OR state IN ('open', 'waiting') ORDER BY updated_at DESC",
                (cutoff,),
            ).fetchall()
            rx_rows = self._conn.execute(
                "SELECT message_id, emoji_type, created_at FROM bridge_reactions WHERE created_at >= ? ORDER BY created_at ASC",
                (cutoff,),
            ).fetchall()
            rx_err_rows = self._conn.execute(
                "SELECT message_id, emoji_type, error_code, error_msg, created_at FROM bridge_reaction_errors WHERE created_at >= ? ORDER BY id DESC LIMIT ?",
                (cutoff, capped_limit),
            ).fetchall()
            send_rows = self._conn.execute(
                "SELECT * FROM bridge_sends WHERE created_at >= ? ORDER BY id DESC LIMIT ?",
                (cutoff, capped_limit),
            ).fetchall()

        events = [self._row_to_event(r, bot_open_id=bot_open_id) for r in ev_rows]
        claims = [self._row_to_claim(r) for r in claim_rows]
        claims_by_mid = {c["message_id"]: c for c in claims}
        reactions_by_mid: dict[str, list[str]] = {}
        for r in rx_rows:
            reactions_by_mid.setdefault(str(r["message_id"]), []).append(str(r["emoji_type"]))

        claims_by_state: dict[str, int] = {"open": 0, "waiting": 0, "completed": 0, "cancelled": 0}
        claims_by_decision: dict[str, int] = {"fast": 0, "escalated": 0, "silent": 0, "blocked": 0}
        for c in claims:
            st = c["state"]
            dec = c["decision"]
            claims_by_state[st] = claims_by_state.get(st, 0) + 1
            claims_by_decision[dec] = claims_by_decision.get(dec, 0) + 1

        # Compute per-group human-anchored relay budget (using all retained events for active groups)
        group_events: dict[str, list[dict[str, Any]]] = {}
        for ev in events:
            if ev.get("chat_type") == "group" and ev.get("chat_id"):
                group_events.setdefault(str(ev["chat_id"]), []).append(ev)
        relay_budgets: dict[str, dict[str, Any]] = {
            cid: compute_chat_relay_budget(evs, relay_limit=relay_limit)
            for cid, evs in sorted(group_events.items())
        }

        recent_items: list[dict[str, Any]] = []
        for ev in reversed(events):
            if ev.get("event_type") != "im.message.receive_v1":
                continue
            mid = ev.get("message_id")
            cl = claims_by_mid.get(mid) if mid else None
            latency_s: float | None = None
            if cl and cl.get("completed_at") is not None and cl.get("created_at") is not None:
                latency_s = round(max(0.0, float(cl["completed_at"]) - float(cl["created_at"])), 2)
            pn_obj = (cl.get("extra") or {}).get("progress_notice") if cl and isinstance(cl.get("extra"), dict) else None
            recent_items.append({
                "seq": ev["seq"],
                "message_id": mid,
                "chat_id": ev.get("chat_id"),
                "chat_type": ev.get("chat_type"),
                "sender_type": ev.get("sender_type"),
                "stale": ev.get("stale"),
                "received_at": ev.get("received_at"),
                "claim_state": cl["state"] if cl else None,
                "claim_decision": cl["decision"] if cl else None,
                "claim_reason": cl["reason"] if cl else None,
                "waiting_for": cl.get("waiting_for") if cl else None,
                "reactions": reactions_by_mid.get(str(mid), []) if mid else [],
                "sent_count": len(cl.get("sent_message_ids") or []) if cl else 0,
                "progress_notice_sent": bool(isinstance(pn_obj, dict) and pn_obj.get("sent") is True),
                "latency_seconds": latency_s,
            })
            if len(recent_items) >= capped_limit:
                break

        recent_sends = [
            {
                "uuid": r["uuid"],
                "chat_id": r["chat_id"],
                "msg_type": r["msg_type"],
                "origin_message_id": r["origin_message_id"],
                "claim_id": r["claim_id"],
                "message_ids": json.loads(r["message_ids_json"] or "[]"),
                "file_name": r["file_name"],
                "file_size": r["file_size"],
                "file_sha256": r["file_sha256"],
                "image_key": r["image_key"],
                "file_key": r["file_key"],
                "owner": r["owner"],
                "created_at": r["created_at"],
            }
            for r in send_rows
        ]

        from .host_reliability import compute_stage_latency_stats

        events_by_mid = {str(ev["message_id"]): ev for ev in events if ev.get("message_id")}
        timing_samples: list[dict[str, Any]] = []
        pn_sent_count = 0
        pn_failures: list[dict[str, Any]] = []
        for cl in claims:
            extra = cl.get("extra") if isinstance(cl.get("extra"), dict) else {}
            pn = extra.get("progress_notice")
            if isinstance(pn, dict):
                if pn.get("sent") is True:
                    pn_sent_count += 1
                elif pn.get("sent") is False:
                    pn_failures.append({
                        "message_id": cl.get("message_id"),
                        "chat_id": pn.get("chat_id"),
                        "kind": pn.get("kind") or "escalated",
                        "error": pn.get("error") or "unknown",
                        "failed_at": pn.get("failed_at"),
                    })
            if cl.get("decision") in {"silent", "blocked"}:
                continue
            mid = str(cl.get("message_id") or "")
            ev = events_by_mid.get(mid)
            t_obj = extra.get("timings") if isinstance(extra.get("timings"), dict) else {}
            timing_samples.append({
                "event_at": t_obj.get("event_at") if t_obj.get("event_at") is not None else (ev.get("received_at") if ev else None),
                "claim_at": t_obj.get("claim_at") if t_obj.get("claim_at") is not None else cl.get("created_at"),
                "dispatch_at": t_obj.get("dispatch_at"),
                "worker_start_at": t_obj.get("worker_start_at"),
                "send_at": t_obj.get("send_at") if t_obj.get("send_at") is not None else cl.get("completed_at"),
            })
        stage_latencies = compute_stage_latency_stats(timing_samples)
        progress_notices = {
            "sent_count": pn_sent_count,
            "failed_count": len(pn_failures),
            "failures": pn_failures[:capped_limit],
        }
        reaction_failures = [
            {
                "message_id": r["message_id"],
                "emoji_type": r["emoji_type"],
                "error_code": r["error_code"],
                "error_msg": r["error_msg"],
                "created_at": float(r["created_at"]),
            }
            for r in rx_err_rows
        ]

        return {
            "ok": True,
            "window_minutes": window_min,
            "events_count": len(events),
            "claims_count": len(claims),
            "reactions_count": len(rx_rows),
            "reaction_failures_count": len(reaction_failures),
            "reaction_failures": reaction_failures,
            "progress_notices": progress_notices,
            "sends_count": len(recent_sends),
            "claims_by_state": claims_by_state,
            "claims_by_decision": claims_by_decision,
            "stage_latencies": stage_latencies,
            "relay_budgets": relay_budgets,
            "recent_items": recent_items,
            "recent_sends": recent_sends,
        }


# ---------------------------------------------------------------------------
# Feishu REST API Client (in-process token cache + fresh-session 1x retry)
# ---------------------------------------------------------------------------


class FeishuBridgeApi:
    """Thread-safe Feishu OpenAPI client owning `APP_SECRET` inside Bridge."""

    def __init__(
        self,
        app_id: str,
        app_secret: str,
        *,
        api_base: str = FEISHU_API_BASE,
        session_factory: Callable[[], requests.Session] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.app_id = app_id
        self._app_secret = app_secret
        self.api_base = api_base.rstrip("/")
        self._session_factory = session_factory or requests.Session
        self._clock = clock or time.monotonic
        self._lock = threading.Lock()
        self._session: requests.Session = self._session_factory()
        self._tenant_token: str | None = None
        self._token_expires_at: float = 0.0

    def close(self) -> None:
        with self._lock:
            try:
                self._session.close()
            except Exception:
                pass

    def _reset_session(self) -> requests.Session:
        with self._lock:
            try:
                self._session.close()
            except Exception:
                pass
            self._session = self._session_factory()
            return self._session

    def _get_session(self) -> requests.Session:
        with self._lock:
            return self._session

    def _invalidate_token(self) -> None:
        with self._lock:
            self._tenant_token = None
            self._token_expires_at = 0.0

    def get_tenant_access_token(self, *, force_refresh: bool = False) -> str:
        now = self._clock()
        with self._lock:
            if not force_refresh and self._tenant_token and now < self._token_expires_at:
                return self._tenant_token

        url = f"{self.api_base}/open-apis/auth/v3/tenant_access_token/internal"
        body = {"app_id": self.app_id, "app_secret": self._app_secret}
        last_exc: Exception | None = None
        for attempt in range(2):
            sess = self._get_session() if attempt == 0 else self._reset_session()
            try:
                resp = sess.post(url, json=body, timeout=15.0)
                data = resp.json()
            except _TRANSIENT_HTTP_ERRORS as exc:
                last_exc = exc
                logger.warning("feishu_bridge_token_retry attempt=%s err=%s", attempt + 1, type(exc).__name__)
                continue
            code = data.get("code")
            if code != 0 or not data.get("tenant_access_token"):
                msg = str(data.get("msg") or "failed to fetch tenant_access_token")
                logger.warning("feishu_bridge_api_error path=/auth/v3/tenant_access_token code=%s msg=%s", code, msg)
                raise BridgeFeishuError(code, msg, request_id=resp.headers.get("X-Tt-Logid"))
            token = str(data["tenant_access_token"])
            expire = max(60, int(data.get("expire", 7200)))
            with self._lock:
                self._tenant_token = token
                self._token_expires_at = self._clock() + max(30, expire - 120)
            return token
        raise BridgeError(f"failed to obtain tenant_access_token after retry: {last_exc}")

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float = 15.0,
        allow_error_codes: frozenset[int] = frozenset(),
    ) -> dict[str, Any]:
        url = f"{self.api_base}{path}"
        token_retried = False
        net_retried = False
        while True:
            token = self.get_tenant_access_token(force_refresh=token_retried)
            headers = {"Authorization": f"Bearer {token}"}
            sess = self._get_session()
            try:
                resp = sess.request(
                    method,
                    url,
                    headers=headers,
                    params=params,
                    json=json_body,
                    timeout=timeout,
                )
            except _TRANSIENT_HTTP_ERRORS as exc:
                if not net_retried:
                    net_retried = True
                    logger.warning(
                        "feishu_bridge_fresh_session_retry method=%s path=%s err=%s",
                        method, path, type(exc).__name__,
                    )
                    self._reset_session()
                    continue
                raise BridgeError(f"Feishu request failed after fresh-session retry ({path}): {exc}") from exc

            request_id = resp.headers.get("X-Tt-Logid")
            try:
                payload = resp.json()
            except ValueError as exc:
                logger.warning(
                    "feishu_bridge_non_json_response method=%s path=%s status=%s request_id=%s",
                    method, path, resp.status_code, request_id,
                )
                raise BridgeFeishuError(
                    None,
                    f"non-JSON response (HTTP {resp.status_code})",
                    request_id=request_id,
                ) from exc

            code = payload.get("code")
            if code in _FEISHU_TOKEN_EXPIRED_CODES and not token_retried:
                self._invalidate_token()
                token_retried = True
                continue
            if code != 0 and code not in allow_error_codes:
                msg = str(payload.get("msg") or "unknown Feishu API error")
                logger.warning(
                    "feishu_bridge_api_error method=%s path=%s code=%s msg=%s request_id=%s",
                    method, path, code, msg, request_id,
                )
                raise BridgeFeishuError(code, msg, request_id=request_id)
            return payload

    def _request_multipart(
        self,
        path: str,
        *,
        data: dict[str, Any],
        file_field: str,
        file_path: Path,
        file_name: str,
        timeout: float = 60.0,
    ) -> dict[str, Any]:
        url = f"{self.api_base}{path}"
        token_retried = False
        net_retried = False
        while True:
            token = self.get_tenant_access_token(force_refresh=token_retried)
            headers = {"Authorization": f"Bearer {token}"}
            sess = self._get_session()
            try:
                with file_path.open("rb") as fh:
                    resp = sess.post(
                        url,
                        headers=headers,
                        data=data,
                        files={file_field: (file_name, fh, "application/octet-stream")},
                        timeout=timeout,
                    )
            except _TRANSIENT_HTTP_ERRORS as exc:
                if not net_retried:
                    net_retried = True
                    logger.warning("feishu_bridge_multipart_retry path=%s err=%s", path, type(exc).__name__)
                    self._reset_session()
                    continue
                raise BridgeError(f"Feishu multipart upload failed after retry ({path}): {exc}") from exc

            request_id = resp.headers.get("X-Tt-Logid")
            try:
                payload = resp.json()
            except ValueError as exc:
                raise BridgeFeishuError(
                    None,
                    f"non-JSON upload response (HTTP {resp.status_code})",
                    request_id=request_id,
                ) from exc

            code = payload.get("code")
            if code in _FEISHU_TOKEN_EXPIRED_CODES and not token_retried:
                self._invalidate_token()
                token_retried = True
                continue
            if code != 0:
                msg = str(payload.get("msg") or "unknown Feishu upload error")
                logger.warning(
                    "feishu_bridge_upload_error path=%s code=%s msg=%s request_id=%s",
                    path, code, msg, request_id,
                )
                raise BridgeFeishuError(code, msg, request_id=request_id)
            return payload

    def upload_image(self, file_path: Path, *, file_name: str | None = None) -> str:
        payload = self._request_multipart(
            "/open-apis/im/v1/images",
            data={"image_type": "message"},
            file_field="image",
            file_path=file_path,
            file_name=file_name or file_path.name,
            timeout=60.0,
        )
        image_key = ((payload.get("data") or {}).get("image_key"))
        if not image_key:
            raise BridgeFeishuError(None, "missing image_key in Feishu upload response")
        return str(image_key)

    def upload_file(
        self,
        file_path: Path,
        *,
        file_type: str,
        file_name: str | None = None,
        duration_ms: int | None = None,
    ) -> str:
        form: dict[str, Any] = {
            "file_type": file_type,
            "file_name": file_name or file_path.name,
        }
        if duration_ms is not None:
            form["duration"] = str(int(duration_ms))
        payload = self._request_multipart(
            "/open-apis/im/v1/files",
            data=form,
            file_field="file",
            file_path=file_path,
            file_name=file_name or file_path.name,
            timeout=90.0,
        )
        file_key = ((payload.get("data") or {}).get("file_key"))
        if not file_key:
            raise BridgeFeishuError(None, "missing file_key in Feishu upload response")
        return str(file_key)

    def get_bot_info(self) -> dict[str, Any]:
        payload = self._request_json("GET", "/open-apis/bot/v3/info", timeout=10.0)
        return payload.get("bot") if isinstance(payload.get("bot"), dict) else {}

    def _send_single_chunk(
        self,
        *,
        chat_id: str,
        msg_type: str,
        content_json: str,
        chunk_uuid: str,
        receive_id_type: str = "chat_id",
        reply_to_message_id: str | None = None,
        reply_in_thread: bool = False,
        fallback_plain_text: str | None = None,
    ) -> str:
        if reply_to_message_id:
            body: dict[str, Any] = {
                "msg_type": msg_type,
                "content": content_json,
                "uuid": chunk_uuid,
            }
            if reply_in_thread:
                body["reply_in_thread"] = True
            try:
                payload = self._request_json(
                    "POST",
                    f"/open-apis/im/v1/messages/{quote(reply_to_message_id, safe='')}/reply",
                    json_body=body,
                )
                mid = ((payload.get("data") or {}).get("message_id"))
                if mid:
                    return str(mid)
            except BridgeFeishuError as exc:
                logger.warning(
                    "feishu_bridge_reply_fallback reply_to=%s code=%s msg=%s",
                    reply_to_message_id, exc.code, exc.msg,
                )
                # Synchronous Feishu rejection on quote-reply (e.g. recalled source):
                # fall back once to create message with deterministic :reply-fallback uuid.
                fb_uuid = derive_reply_fallback_uuid(chunk_uuid)
                payload = self._request_json(
                    "POST",
                    "/open-apis/im/v1/messages",
                    params={"receive_id_type": receive_id_type},
                    json_body={
                        "receive_id": chat_id,
                        "msg_type": msg_type,
                        "content": content_json,
                        "uuid": fb_uuid,
                    },
                )
                mid = ((payload.get("data") or {}).get("message_id"))
                if not mid:
                    raise BridgeFeishuError(None, "missing message_id in Feishu fallback response")
                return str(mid)

        try:
            payload = self._request_json(
                "POST",
                "/open-apis/im/v1/messages",
                params={"receive_id_type": receive_id_type},
                json_body={
                    "receive_id": chat_id,
                    "msg_type": msg_type,
                    "content": content_json,
                    "uuid": chunk_uuid,
                },
            )
        except BridgeFeishuError:
            if msg_type == "post" and fallback_plain_text:
                plain_content = json.dumps({"text": strip_markdown_plain(fallback_plain_text)}, ensure_ascii=False)
                fb_uuid = derive_reply_fallback_uuid(chunk_uuid)
                payload = self._request_json(
                    "POST",
                    "/open-apis/im/v1/messages",
                    params={"receive_id_type": receive_id_type},
                    json_body={
                        "receive_id": chat_id,
                        "msg_type": "text",
                        "content": plain_content,
                        "uuid": fb_uuid,
                    },
                )
            else:
                raise

        mid = ((payload.get("data") or {}).get("message_id"))
        if not mid:
            raise BridgeFeishuError(None, "missing message_id in Feishu send response")
        return str(mid)

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        base_uuid: str,
        msg_type: str = "post",
        receive_id_type: str = "chat_id",
        reply_to_message_id: str | None = None,
        reply_in_thread: bool = False,
        mention_user_id: str | None = None,
    ) -> dict[str, Any]:
        if msg_type not in {"post", "text"}:
            raise ValueError("msg_type must be 'post' or 'text'")
        if receive_id_type not in {"chat_id", "open_id"}:
            raise ValueError("receive_id_type must be 'chat_id' or 'open_id'")
        if mention_user_id is not None:
            if not isinstance(mention_user_id, str) or not mention_user_id.startswith("ou_") or "," in mention_user_id:
                raise ValueError(
                    "mention_user_id must be a single application-scoped open_id starting with 'ou_' (L1 §1.2)"
                )

        chunks = chunk_markdown_text(text, MAX_FEISHU_POST_CHARS)
        sent_ids: list[str] = []
        for idx, chunk in enumerate(chunks):
            chunk_uuid = derive_chunk_uuid(base_uuid, idx)
            chunk_mention = mention_user_id if idx == 0 else None
            if msg_type == "post":
                content_json = build_human_reply_post(chunk, mention_user_id=chunk_mention)
            else:
                body_text = f'<at user_id="{chunk_mention}"></at> {chunk}' if chunk_mention else chunk
                content_json = json.dumps({"text": body_text}, ensure_ascii=False)
            mid = self._send_single_chunk(
                chat_id=chat_id,
                msg_type=msg_type,
                content_json=content_json,
                chunk_uuid=chunk_uuid,
                receive_id_type=receive_id_type,
                reply_to_message_id=reply_to_message_id if (idx == 0 or reply_in_thread) else None,
                reply_in_thread=reply_in_thread,
                fallback_plain_text=chunk if msg_type == "post" else None,
            )
            sent_ids.append(mid)
        return {"message_ids": sent_ids, "chunks": len(chunks), "uuid": base_uuid}

    def send_card_message(
        self,
        *,
        chat_id: str,
        card: dict[str, Any],
        base_uuid: str,
        receive_id_type: str = "chat_id",
        reply_to_message_id: str | None = None,
        reply_in_thread: bool = False,
    ) -> dict[str, Any]:
        if receive_id_type not in {"chat_id", "open_id"}:
            raise ValueError("receive_id_type must be 'chat_id' or 'open_id'")
        mid = self._send_single_chunk(
            chat_id=chat_id,
            msg_type="interactive",
            content_json=json.dumps(card, ensure_ascii=False),
            chunk_uuid=derive_chunk_uuid(base_uuid, 0),
            receive_id_type=receive_id_type,
            reply_to_message_id=reply_to_message_id,
            reply_in_thread=reply_in_thread,
        )
        return {"message_ids": [mid], "chunks": 1, "uuid": base_uuid}

    def send_media_message(
        self,
        *,
        chat_id: str,
        file_path: str | Path,
        msg_type: str,
        base_uuid: str,
        text: str | None = None,
        cover_path: str | Path | None = None,
        duration_ms: int | None = None,
        receive_id_type: str = "chat_id",
        reply_to_message_id: str | None = None,
        reply_in_thread: bool = False,
        mention_user_id: str | None = None,
        allowed_roots: Sequence[Path] | None = None,
        blocked_paths: Sequence[Path] | None = None,
    ) -> dict[str, Any]:
        if receive_id_type not in {"chat_id", "open_id"}:
            raise ValueError("receive_id_type must be 'chat_id' or 'open_id'")
        if mention_user_id is not None:
            if not isinstance(mention_user_id, str) or not mention_user_id.startswith("ou_") or "," in mention_user_id:
                raise ValueError(
                    "mention_user_id must be a single application-scoped open_id starting with 'ou_' (L1 §1.2)"
                )

        meta = validate_media_file(
            file_path,
            msg_type=msg_type,
            allowed_roots=allowed_roots,
            blocked_paths=blocked_paths,
        )
        image_key: str | None = None
        file_key: str | None = None
        if msg_type == "image":
            image_key = self.upload_image(meta["path"], file_name=meta["file_name"])
        else:
            if cover_path:
                cover_meta = validate_media_file(
                    cover_path,
                    msg_type="image",
                    allowed_roots=allowed_roots,
                    blocked_paths=blocked_paths,
                )
                image_key = self.upload_image(cover_meta["path"], file_name=cover_meta["file_name"])
            file_key = self.upload_file(
                meta["path"],
                file_type=meta["feishu_file_type"],
                file_name=meta["file_name"],
                duration_ms=duration_ms,
            )

        sent_ids: list[str] = []
        clean_text = (text or "").strip() or None
        if msg_type == "image" and (mention_user_id or clean_text):
            # Single post message carrying native @, optional caption, and embedded image_key.
            post_content = build_image_post_content(
                image_key or "",
                text=clean_text,
                mention_user_id=mention_user_id,
            )
            mid = self._send_single_chunk(
                chat_id=chat_id,
                msg_type="post",
                content_json=post_content,
                chunk_uuid=derive_chunk_uuid(base_uuid, 0),
                receive_id_type=receive_id_type,
                reply_to_message_id=reply_to_message_id,
                reply_in_thread=reply_in_thread,
            )
            sent_ids.append(mid)
        else:
            native_content = build_native_media_content(
                msg_type,
                image_key=image_key,
                file_key=file_key,
                duration_ms=duration_ms,
            )
            mid0 = self._send_single_chunk(
                chat_id=chat_id,
                msg_type=msg_type,
                content_json=native_content,
                chunk_uuid=derive_chunk_uuid(base_uuid, 0),
                receive_id_type=receive_id_type,
                reply_to_message_id=reply_to_message_id,
                reply_in_thread=reply_in_thread,
            )
            sent_ids.append(mid0)
            # Native media/file/audio cannot carry Feishu <at>; send deterministic companion post when needed.
            if mention_user_id or clean_text:
                companion_text = clean_text or f"已发送附件：{meta['file_name']}"
                post_content = build_human_reply_post(companion_text, mention_user_id=mention_user_id)
                mid1 = self._send_single_chunk(
                    chat_id=chat_id,
                    msg_type="post",
                    content_json=post_content,
                    chunk_uuid=derive_chunk_uuid(base_uuid, 1),
                    receive_id_type=receive_id_type,
                    reply_to_message_id=reply_to_message_id if reply_in_thread else None,
                    reply_in_thread=reply_in_thread,
                )
                sent_ids.append(mid1)

        return {
            "message_ids": sent_ids,
            "chunks": len(sent_ids),
            "uuid": base_uuid,
            "media": {
                "msg_type": msg_type,
                "file_name": meta["file_name"],
                "file_size": meta["file_size"],
                "file_sha256": meta["file_sha256"],
                "image_key": image_key,
                "file_key": file_key,
            },
        }

    def add_reaction(self, message_id: str, emoji_type: str) -> dict[str, Any]:
        mid = validate_path_token(message_id, field_name="message_id")
        emoji = validate_path_token(emoji_type, field_name="emoji_type")
        payload = self._request_json(
            "POST",
            f"/open-apis/im/v1/messages/{quote(mid, safe='')}/reactions",
            json_body={"reaction_type": {"emoji_type": emoji}},
            allow_error_codes=_FEISHU_REACTION_EXISTS_CODES,
        )
        already = payload.get("code") in _FEISHU_REACTION_EXISTS_CODES
        reaction_id = ((payload.get("data") or {}).get("reaction_id"))
        return {
            "reaction_id": str(reaction_id) if reaction_id else None,
            "already_exists": already,
        }

    def get_message(self, message_id: str) -> dict[str, Any]:
        mid = validate_path_token(message_id, field_name="message_id")
        payload = self._request_json(
            "GET",
            f"/open-apis/im/v1/messages/{quote(mid, safe='')}",
        )
        return payload.get("data") if isinstance(payload.get("data"), dict) else {}

    def list_messages(
        self,
        *,
        chat_id: str,
        page_size: int = 20,
        sort_type: str = "ByCreateTimeDesc",
        start_time: str | None = None,
        end_time: str | None = None,
        page_token: str | None = None,
    ) -> dict[str, Any]:
        cid = validate_path_token(chat_id, field_name="chat_id")
        params: dict[str, Any] = {
            "container_id_type": "chat",
            "container_id": cid,
            "page_size": max(1, min(int(page_size), 50)),
            "sort_type": sort_type,
        }
        if start_time:
            params["start_time"] = str(start_time)
        if end_time:
            params["end_time"] = str(end_time)
        if page_token:
            params["page_token"] = str(page_token)
        payload = self._request_json("GET", "/open-apis/im/v1/messages", params=params)
        return payload.get("data") if isinstance(payload.get("data"), dict) else {}

    def list_chats(
        self,
        *,
        page_size: int = 20,
        page_token: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"page_size": max(1, min(int(page_size), 100))}
        if page_token:
            params["page_token"] = str(page_token)
        payload = self._request_json("GET", "/open-apis/im/v1/chats", params=params)
        return payload.get("data") if isinstance(payload.get("data"), dict) else {}

    def list_chat_members(
        self,
        *,
        chat_id: str,
        page_size: int = 50,
        page_token: str | None = None,
        member_id_type: str = "open_id",
    ) -> dict[str, Any]:
        cid = validate_path_token(chat_id, field_name="chat_id")
        params: dict[str, Any] = {
            "member_id_type": member_id_type,
            "page_size": max(1, min(int(page_size), 100)),
        }
        if page_token:
            params["page_token"] = str(page_token)
        payload = self._request_json(
            "GET",
            f"/open-apis/im/v1/chats/{quote(cid, safe='')}/members",
            params=params,
        )
        return payload.get("data") if isinstance(payload.get("data"), dict) else {}

    def download_message_resource(
        self,
        *,
        message_id: str,
        file_key: str,
        resource_type: str = "image",
        max_bytes: int = MAX_MEDIA_BYTES,
    ) -> tuple[bytes, str]:
        mid = validate_path_token(message_id, field_name="message_id")
        fkey = validate_path_token(file_key, field_name="file_key")
        if resource_type not in {"image", "file"}:
            raise ValueError("type must be 'image' or 'file'")
        path = f"/open-apis/im/v1/messages/{quote(mid, safe='')}/resources/{quote(fkey, safe='')}"
        url = f"{self.api_base}{path}"
        token_retried = False
        net_retried = False
        while True:
            token = self.get_tenant_access_token(force_refresh=token_retried)
            sess = self._get_session()
            try:
                resp = sess.get(
                    url,
                    headers={"Authorization": f"Bearer {token}"},
                    params={"type": resource_type},
                    stream=True,
                    timeout=30.0,
                )
            except _TRANSIENT_HTTP_ERRORS as exc:
                if not net_retried:
                    net_retried = True
                    logger.warning("feishu_bridge_media_retry path=%s err=%s", path, type(exc).__name__)
                    self._reset_session()
                    continue
                raise BridgeError(f"Feishu media download failed after retry: {exc}") from exc

            ctype = (resp.headers.get("Content-Type") or "application/octet-stream").split(";", 1)[0].strip()
            request_id = resp.headers.get("X-Tt-Logid")
            if ctype == "application/json" or resp.status_code >= 400:
                try:
                    payload = resp.json()
                except ValueError:
                    raise BridgeFeishuError(None, f"media HTTP {resp.status_code}", request_id=request_id)
                code = payload.get("code")
                if code in _FEISHU_TOKEN_EXPIRED_CODES and not token_retried:
                    self._invalidate_token()
                    token_retried = True
                    continue
                msg = str(payload.get("msg") or f"media HTTP {resp.status_code}")
                logger.warning("feishu_bridge_media_error path=%s code=%s msg=%s", path, code, msg)
                raise BridgeFeishuError(code, msg, request_id=request_id)

            chunks: list[bytes] = []
            total = 0
            try:
                for piece in resp.iter_content(chunk_size=65536):
                    if not piece:
                        continue
                    total += len(piece)
                    if total > max_bytes:
                        resp.close()
                        raise ValueError(f"media resource exceeds max size ({max_bytes} bytes)")
                    chunks.append(piece)
            finally:
                resp.close()
            return b"".join(chunks), ctype


# ---------------------------------------------------------------------------
# Optional Webhook Push Dispatcher (best-effort; SQLite /events is always truth)
# ---------------------------------------------------------------------------


class _WebhookDispatcher:
    def __init__(self, webhook_url: str, token_auth: BridgeTokenAuth) -> None:
        parsed = urlparse(webhook_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError(f"invalid --webhook-url: {webhook_url!r}")
        self.webhook_url = webhook_url
        self.token_auth = token_auth
        self._queue: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=256)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="bridge-webhook", daemon=True)
        self._thread.start()

    def enqueue(self, event_record: dict[str, Any]) -> None:
        if self._stop.is_set():
            return
        try:
            self._queue.put_nowait(event_record)
        except queue.Full:
            logger.warning("bridge webhook queue full; host can catch up via GET /events seq=%s", event_record.get("seq"))

    def _run(self) -> None:
        sess = requests.Session()
        parsed_host = (urlparse(self.webhook_url).hostname or "").strip().lower()
        if parsed_host in {"127.0.0.1", "localhost", "::1"}:
            sess.trust_env = False
        try:
            while not self._stop.is_set():
                try:
                    item = self._queue.get(timeout=0.5)
                except queue.Empty:
                    continue
                if item is None:
                    break
                headers = {
                    "Content-Type": "application/json",
                    "X-Bridge-Token": self.token_auth.current_token,
                }
                for attempt in range(3):
                    try:
                        resp = sess.post(self.webhook_url, json=item, headers=headers, timeout=5.0)
                        if resp.status_code < 400:
                            break
                    except Exception as exc:
                        if attempt == 2:
                            logger.warning(
                                "bridge webhook delivery failed seq=%s err=%s (catch up via GET /events)",
                                item.get("seq"), type(exc).__name__,
                            )
                        else:
                            time.sleep(0.5 * (attempt + 1))
        finally:
            sess.close()

    def close(self) -> None:
        self._stop.set()
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass
        self._thread.join(timeout=3.0)


# ---------------------------------------------------------------------------
# Local Loopback HTTP Server
# ---------------------------------------------------------------------------


class BridgeService:
    """Core bridge controller combining Store, FeishuBridgeApi, Auth, and Receiver health."""

    def __init__(
        self,
        *,
        app_id: str,
        store: BridgeStore,
        api: FeishuBridgeApi,
        auth: BridgeTokenAuth,
        receiver_health_fn: Callable[[], dict[str, Any]] | None = None,
        bot_open_id: str | None = None,
        webhook_url: str | None = None,
        allowed_media_roots: Sequence[Path] | None = None,
        blocked_media_paths: Sequence[Path] | None = None,
        backfill_window_seconds: float = DEFAULT_BACKFILL_WINDOW_SECONDS,
        backfill_cooldown_seconds: float = DEFAULT_BACKFILL_COOLDOWN_SECONDS,
        seed_chat_ids: Sequence[str] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.app_id = app_id
        self.store = store
        self.api = api
        self.auth = auth
        self._receiver_health_fn = receiver_health_fn
        self.bot_open_id = bot_open_id
        self._clock = clock or time.monotonic
        self._started_at = self._clock()
        self._webhook = _WebhookDispatcher(webhook_url, auth) if webhook_url else None
        self.allowed_media_roots = [Path(p).expanduser().resolve() for p in (allowed_media_roots or [])] or None
        self.blocked_media_paths = [Path(p).expanduser().resolve() for p in (blocked_media_paths or [])]
        self.backfill_window_seconds = max(0.0, float(backfill_window_seconds))
        self.backfill_cooldown_seconds = max(0.0, float(backfill_cooldown_seconds))
        self._backfill_lock = threading.Lock()
        self._last_backfill_mono = -1e9
        self._last_backfill_summary: dict[str, Any] | None = None
        for cid in seed_chat_ids or ():
            if str(cid).strip():
                self.store.seed_known_chat(str(cid).strip(), chat_type="p2p")

    def close(self) -> None:
        if self._webhook is not None:
            self._webhook.close()

    def ingest_raw_event(self, raw: dict[str, Any], *, event_type: str | None = None) -> tuple[dict[str, Any] | None, bool]:
        record, inserted = self.store.record_event(raw, event_type=event_type, bot_open_id=self.bot_open_id)
        if inserted and record is not None and self._webhook is not None:
            self._webhook.enqueue(record)
        return record, inserted

    def backfill_missed_messages(
        self,
        *,
        window_seconds: float | None = None,
        force: bool = False,
        max_chats: int = DEFAULT_BACKFILL_MAX_CHATS,
        max_per_chat: int = DEFAULT_BACKFILL_MAX_PER_CHAT,
        now_epoch: float | None = None,
    ) -> dict[str, Any]:
        """Pull recent human messages across known p2p DMs and group chats after reconnect."""
        win = self.backfill_window_seconds if window_seconds is None else max(0.0, float(window_seconds))
        if self.store.stale_seconds > 0:
            win = min(win, self.store.stale_seconds)
        if win <= 0:
            return {"ok": True, "skipped": True, "reason": "backfill_disabled", "inserted": 0}

        if not self._backfill_lock.acquire(blocking=False):
            return {"ok": True, "skipped": True, "reason": "backfill_in_progress", "inserted": 0}
        try:
            mono_now = self._clock()
            if not force and (mono_now - self._last_backfill_mono) < self.backfill_cooldown_seconds:
                return {"ok": True, "skipped": True, "reason": "cooldown_active", "inserted": 0}
            self._last_backfill_mono = mono_now

            epoch_now = time.time() if now_epoch is None else float(now_epoch)
            start_epoch = max(0, int(epoch_now - win))
            min_create_ms = int((epoch_now - win) * 1000.0)

            chat_order: list[tuple[str, str]] = []
            seen_cids: set[str] = set()
            for row in self.store.list_known_chats(limit=max_chats * 2):
                cid = str(row["chat_id"])
                if cid not in seen_cids:
                    seen_cids.add(cid)
                    chat_order.append((cid, str(row["chat_type"])))
            try:
                live_chats = self.api.list_chats(page_size=min(50, max_chats * 2))
                for ch in live_chats.get("items") or []:
                    if not isinstance(ch, dict):
                        continue
                    cid = str(ch.get("chat_id") or "").strip()
                    if cid and cid not in seen_cids:
                        seen_cids.add(cid)
                        chat_order.append((cid, "group"))
            except Exception as exc:
                logger.warning("bridge_backfill_list_chats_failed err=%s", exc)

            chat_order = chat_order[: max(1, int(max_chats))]
            scanned_chats = 0
            inserted_total = 0
            skipped_errors: list[dict[str, Any]] = []

            for cid, ctype in chat_order:
                scanned_chats += 1
                try:
                    data = self.api.list_messages(
                        chat_id=cid,
                        page_size=50,
                        sort_type="ByCreateTimeDesc",
                        start_time=str(start_epoch),
                    )
                except Exception as exc:
                    skipped_errors.append({"chat_id": cid, "error": str(exc)})
                    logger.warning("bridge_backfill_chat_skipped chat_id=%s err=%s", cid, exc)
                    continue
                items = data.get("items") or []
                normalized_raws = filter_and_sort_backfill_messages(
                    items,
                    chat_id=cid,
                    chat_type=ctype,
                    self_app_id=self.app_id,
                    bot_open_id=self.bot_open_id,
                    min_create_ms=min_create_ms,
                    max_per_chat=max_per_chat,
                )
                for raw in normalized_raws:
                    rec, inserted = self.store.record_event(
                        raw,
                        event_type="im.message.receive_v1",
                        bot_open_id=self.bot_open_id,
                        now=epoch_now,
                        backfilled=True,
                    )
                    if inserted and rec is not None:
                        inserted_total += 1
                        if self._webhook is not None:
                            self._webhook.enqueue(rec)

            summary = {
                "ok": True,
                "skipped": False,
                "window_seconds": win,
                "scanned_chats": scanned_chats,
                "inserted": inserted_total,
                "errors": skipped_errors,
                "completed_at": round(epoch_now, 3),
            }
            self._last_backfill_summary = summary
            logger.info(
                "bridge_backfill_done window=%ss chats=%s inserted=%s errors=%s",
                win, scanned_chats, inserted_total, len(skipped_errors),
            )
            return summary
        finally:
            self._backfill_lock.release()

    def trigger_backfill_async(self, *, window_seconds: float | None = None, force: bool = False) -> None:
        t = threading.Thread(
            target=self.backfill_missed_messages,
            kwargs={"window_seconds": window_seconds, "force": force},
            name="feishu-bridge-backfill",
            daemon=True,
        )
        t.start()

    def health_payload(self) -> dict[str, Any]:
        rx = (
            self._receiver_health_fn()
            if self._receiver_health_fn is not None
            else {
                "connected": False,
                "failed": False,
                "last_error": None,
                "connected_since": None,
                "last_event_at": None,
            }
        )
        st = self.store.stats()
        return {
            "ok": bool(rx.get("connected") and not rx.get("failed")),
            "version": BRIDGE_VERSION,
            "app_id": self.app_id,
            "bot_open_id": self.bot_open_id,
            "uptime_seconds": round(max(0.0, self._clock() - self._started_at), 1),
            # Core connection fields matching FeishuReceiver.health_snapshot()
            "connected": bool(rx.get("connected", False)),
            "failed": bool(rx.get("failed", False)),
            "reconnecting": bool(rx.get("reconnecting", False)),
            "last_error": rx.get("last_error"),
            "connected_since": rx.get("connected_since"),
            "disconnected_since": rx.get("disconnected_since"),
            "last_event_at": rx.get("last_event_at"),
            "latest_seq": st["latest_seq"],
            "open_claims": st["open_claims"],
            "waiting_claims": st["waiting_claims"],
            "expired_waiting_claims": st["expired_waiting_claims"],
            "stale_escalated_claims": st["stale_escalated_claims"],
            "last_backfill": self._last_backfill_summary,
        }

    def handle_send(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        receive_id_type = str(payload.get("receive_id_type") or "chat_id").strip()
        if receive_id_type not in {"chat_id", "open_id"}:
            raise ValueError("receive_id_type must be 'chat_id' or 'open_id'")
        chat_id = validate_path_token(str(payload.get("chat_id") or ""), field_name="chat_id")
        file_path = payload.get("file_path")
        cover_path = payload.get("cover_path")
        duration_ms = payload.get("duration_ms")
        text = payload.get("text")
        msg_type = str(payload.get("msg_type") or ("image" if file_path else "post"))
        is_media = bool(file_path) or msg_type in VALID_MEDIA_MSG_TYPES
        if is_media:
            if not isinstance(file_path, str) or not file_path.strip():
                raise ValueError("file_path is required for media msg_type")
            if msg_type not in VALID_MEDIA_MSG_TYPES:
                raise ValueError("msg_type must be one of image, media, file, audio when file_path is provided")
            if text is not None and not isinstance(text, str):
                raise ValueError("text must be a string when provided")
        else:
            if not isinstance(text, str) or not text:
                raise ValueError("text must be a non-empty string")
        reply_to = payload.get("reply_to_message_id")
        if reply_to is not None:
            reply_to = validate_path_token(str(reply_to), field_name="reply_to_message_id")
        reply_in_thread = bool(payload.get("reply_in_thread", False))
        mention_user_id = payload.get("mention_user_id")
        origin_mid = payload.get("origin_message_id")
        claim_id = payload.get("claim_id")
        idempotency_key = payload.get("idempotency_key")
        explicit_uuid = payload.get("uuid")
        owner = payload.get("owner")
        strict_owner = bool(payload.get("strict_owner", False))

        # Optional cancel-only gate for intermediate peer dispatches (never completes claim or changes uuid5).
        if claim_id is not None and str(claim_id).strip():
            claim_id = validate_path_token(str(claim_id), field_name="claim_id")
            anchor = self.store.get_claim(claim_id)
            if anchor is not None and anchor["state"] == "cancelled":
                return 409, {
                    "ok": False,
                    "error": "claim_cancelled",
                    "claim": anchor,
                }

        if origin_mid is not None and str(origin_mid).strip():
            origin_mid = validate_path_token(str(origin_mid), field_name="origin_message_id")
            base_uuid = derive_reply_uuid(self.app_id, origin_mid)
            existing = self.store.get_claim(origin_mid)
            if existing is not None:
                if existing["state"] == "cancelled":
                    return 409, {
                        "ok": False,
                        "error": "claim_cancelled",
                        "claim": existing,
                    }
                if existing["state"] == "completed" and existing.get("sent_message_ids"):
                    return 200, {
                        "ok": True,
                        "message_ids": existing["sent_message_ids"],
                        "chunks": len(existing["sent_message_ids"]),
                        "uuid": base_uuid,
                        "deduped": True,
                        "claim_completed": True,
                    }
                if strict_owner and owner and existing.get("owner") and existing["owner"] != owner:
                    return 409, {
                        "ok": False,
                        "error": "claim_owner_mismatch",
                        "claim": existing,
                    }
        elif idempotency_key is not None and str(idempotency_key).strip():
            origin_mid = None
            base_uuid = derive_send_uuid(self.app_id, str(idempotency_key).strip())
        elif explicit_uuid is not None and str(explicit_uuid).strip():
            origin_mid = None
            base_uuid = str(UUID(str(explicit_uuid).strip()))
        else:
            raise ValueError("origin_message_id, idempotency_key, or uuid is required")

        if is_media:
            res = self.api.send_media_message(
                chat_id=chat_id,
                file_path=str(file_path).strip(),
                msg_type=msg_type,
                base_uuid=base_uuid,
                text=text,
                cover_path=str(cover_path).strip() if isinstance(cover_path, str) and cover_path.strip() else None,
                duration_ms=int(duration_ms) if duration_ms is not None else None,
                receive_id_type=receive_id_type,
                reply_to_message_id=reply_to,
                reply_in_thread=reply_in_thread,
                mention_user_id=mention_user_id,
                allowed_roots=self.allowed_media_roots,
                blocked_paths=self.blocked_media_paths,
            )
        else:
            res = self.api.send_message(
                chat_id=chat_id,
                text=str(text),
                base_uuid=base_uuid,
                msg_type=msg_type,
                receive_id_type=receive_id_type,
                reply_to_message_id=reply_to,
                reply_in_thread=reply_in_thread,
                mention_user_id=mention_user_id,
            )
        self.store.record_send_audit(
            uuid=res["uuid"],
            chat_id=chat_id,
            msg_type=msg_type,
            message_ids=res["message_ids"],
            origin_message_id=origin_mid,
            claim_id=claim_id,
            media=res.get("media"),
            owner=str(owner) if owner else None,
        )
        claim_completed = False
        if origin_mid:
            self.store.mark_sent_claim(
                origin_mid,
                sent_message_ids=res["message_ids"],
                owner=str(owner) if owner else None,
            )
            claim_completed = True
        done_reacted = False
        if bool(payload.get("react_done")):
            done_target = origin_mid or reply_to
            if done_target:
                try:
                    rx_status, rx_res = self.handle_react({"message_id": done_target, "emoji_type": "DONE"})
                    done_reacted = rx_status == 200 and bool(rx_res.get("ok"))
                except Exception as exc:
                    logger.warning("feishu_bridge_send_react_done_failed mid=%s err=%s", done_target, exc)
                    done_reacted = False
        resp_body: dict[str, Any] = {
            "ok": True,
            "message_ids": res["message_ids"],
            "chunks": res["chunks"],
            "uuid": res["uuid"],
            "deduped": False,
            "claim_completed": claim_completed,
            "done_reacted": done_reacted,
        }
        if res.get("media"):
            resp_body["media"] = res["media"]
        return 200, resp_body

    def handle_send_card(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        receive_id_type = str(payload.get("receive_id_type") or "chat_id").strip()
        if receive_id_type not in {"chat_id", "open_id"}:
            raise ValueError("receive_id_type must be 'chat_id' or 'open_id'")
        chat_id = validate_path_token(str(payload.get("chat_id") or ""), field_name="chat_id")
        title = str(payload.get("title") or "").strip()
        body = str(payload.get("body") or "").strip()
        if not title and not body:
            raise ValueError("title or body is required")
        options = normalize_options(payload.get("options") or [])
        raw_allowed = payload.get("allowed_users") or []
        if isinstance(raw_allowed, str):
            raw_allowed = [raw_allowed]
        allowed_users = [str(u).strip() for u in raw_allowed if str(u).strip().startswith("ou_")]
        if not allowed_users:
            raise ValueError("allowed_users must contain at least one open_id (ou_...)")

        reply_to = payload.get("reply_to_message_id")
        if reply_to is not None:
            reply_to = validate_path_token(str(reply_to), field_name="reply_to_message_id")
        reply_in_thread = bool(payload.get("reply_in_thread", False))
        origin_mid = payload.get("origin_message_id")
        claim_id = payload.get("claim_id")
        idempotency_key = payload.get("idempotency_key")
        owner = payload.get("owner")
        ttl_seconds = float(payload.get("ttl_seconds", 86400.0))
        template = str(payload.get("template") or "blue").strip().lower()

        if claim_id is not None and str(claim_id).strip():
            claim_id = validate_path_token(str(claim_id), field_name="claim_id")
            anchor = self.store.get_claim(claim_id)
            if anchor is not None and anchor["state"] == "cancelled":
                return 409, {"ok": False, "error": "claim_cancelled", "claim": anchor}

        if origin_mid is not None and str(origin_mid).strip():
            origin_mid = validate_path_token(str(origin_mid), field_name="origin_message_id")
            existing = self.store.get_claim(origin_mid)
            if existing is not None and existing["state"] == "cancelled":
                return 409, {"ok": False, "error": "claim_cancelled", "claim": existing}
            base_uuid = derive_send_uuid(self.app_id, f"card:{origin_mid}:{idempotency_key or title}")
        elif idempotency_key is not None and str(idempotency_key).strip():
            origin_mid = None
            base_uuid = derive_send_uuid(self.app_id, f"card:{str(idempotency_key).strip()}")
        else:
            origin_mid = None
            base_uuid = derive_send_uuid(self.app_id, f"card:{chat_id}:{secrets.token_hex(8)}")

        card_id = f"bc_{base_uuid.replace('-', '')[:16]}"
        existing_card = self.store.get_card(card_id)
        if existing_card is not None:
            return 200, {
                "ok": True,
                "card_id": card_id,
                "message_id": existing_card["message_id"],
                "message_ids": [existing_card["message_id"]] if existing_card["message_id"] else [],
                "uuid": base_uuid,
                "deduped": True,
                "card": existing_card,
            }

        card_json = build_decision_card(
            card_id=card_id,
            title=title or "请确认",
            body=body,
            options=options,
            template=template,
        )
        res = self.api.send_card_message(
            chat_id=chat_id,
            card=card_json,
            base_uuid=base_uuid,
            receive_id_type=receive_id_type,
            reply_to_message_id=reply_to,
            reply_in_thread=reply_in_thread,
        )
        mid = res["message_ids"][0]
        saved = self.store.create_card(
            card_id=card_id,
            chat_id=chat_id,
            message_id=mid,
            origin_message_id=origin_mid,
            claim_id=claim_id,
            title=title or "请确认",
            body=body,
            options=options,
            allowed_users=allowed_users,
            ttl_seconds=ttl_seconds,
        )
        self.store.record_send_audit(
            uuid=res["uuid"],
            chat_id=chat_id,
            msg_type="interactive",
            message_ids=res["message_ids"],
            origin_message_id=origin_mid,
            claim_id=claim_id,
            owner=str(owner) if owner else None,
        )
        return 200, {
            "ok": True,
            "card_id": card_id,
            "message_id": mid,
            "message_ids": res["message_ids"],
            "uuid": res["uuid"],
            "deduped": False,
            "card": saved,
        }

    def handle_resolve_card(self, card_id: str, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        cid = validate_path_token(card_id, field_name="card_id")
        chosen_label = str(payload.get("chosen_label") or payload.get("chosen_value") or "已通过文字处理").strip()
        chosen_value = str(payload.get("chosen_value") or chosen_label).strip()
        resolved_by = str(payload.get("resolved_by") or "host_text").strip()
        status, card = self.store.resolve_card(
            cid,
            chosen_value=chosen_value,
            chosen_label=chosen_label,
            resolved_by=resolved_by,
            resolution="text_fallback",
        )
        if status == "not_found":
            return 404, {"ok": False, "error": "card_not_found"}
        return 200, {"ok": True, "status": status, "card": card}

    def handle_card_action(self, data: Any) -> Any:
        """Synchronous (<50ms) handler for Feishu `card.action.trigger` callbacks."""
        def _mk_resp(toast_type: str, toast_text: str, card: dict[str, Any] | None = None) -> Any:
            payload: dict[str, Any] = {"toast": {"type": toast_type, "content": toast_text}}
            if card is not None:
                payload["card"] = {"type": "raw", "data": card}
            try:
                from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTriggerResponse
                return P2CardActionTriggerResponse(payload)
            except Exception:
                return payload

        if isinstance(data, dict):
            ev = data.get("event") or data
            operator = ev.get("operator") or {}
            action = ev.get("action") or {}
            operator_oid = str(operator.get("open_id") or "").strip()
            value = action.get("value")
        else:
            ev = getattr(data, "event", None)
            operator = getattr(ev, "operator", None)
            action = getattr(ev, "action", None)
            operator_oid = str(getattr(operator, "open_id", "") or "").strip()
            value = getattr(action, "value", None)

        if not isinstance(value, dict) or value.get("kind") != "bridge_decision":
            return _mk_resp("error", "无效的决策卡片回调参数")

        card_id = str(value.get("card_id") or "").strip()
        chosen_value = str(value.get("option_value") or "").strip()
        chosen_label = str(value.get("option_label") or chosen_value).strip()
        card = self.store.get_card(card_id)
        if card is None:
            return _mk_resp("warning", "未找到对应的决策卡片记录")

        if operator_oid not in set(card["allowed_users"]):
            return _mk_resp("warning", "仅授权本人可点击此决策卡片")

        status, updated = self.store.resolve_card(
            card_id,
            chosen_value=chosen_value,
            chosen_label=chosen_label,
            resolved_by=operator_oid,
            resolution="clicked",
        )
        if status == "expired":
            return _mk_resp("warning", "该决策卡片已过期")
        if status == "already_resolved" and updated is not None:
            collapsed = build_resolved_decision_card(
                title=updated["title"],
                body=updated["body"],
                chosen_label=str(updated.get("chosen_label") or chosen_label),
                resolution=str(updated.get("resolution") or "clicked"),
            )
            return _mk_resp("info", f"该决策已处理（{updated.get('chosen_label') or chosen_label}）", collapsed)

        assert updated is not None
        # Emit a standard synthetic event into bridge_events so hosts receive it via Long-Poll /events.
        synthetic_raw = {
            "header": {
                "event_id": f"card_action:{card_id}",
                "event_type": "card.action.trigger",
                "app_id": self.app_id,
            },
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": operator_oid}},
                "message": {
                    "message_id": f"card_{card_id}",
                    "chat_id": updated["chat_id"],
                    "chat_type": "p2p",
                    "message_type": "card_decision",
                    "create_time": str(int(time.time() * 1000)),
                    "content": json.dumps(
                        {
                            "text": chosen_label,
                            "card_id": card_id,
                            "card_message_id": updated["message_id"],
                            "origin_message_id": updated["origin_message_id"],
                            "claim_id": updated["claim_id"],
                            "chosen_value": chosen_value,
                            "chosen_label": chosen_label,
                            "operator_open_id": operator_oid,
                        },
                        ensure_ascii=False,
                    ),
                },
            },
        }
        self.ingest_raw_event(synthetic_raw, event_type="card.action.trigger")
        collapsed = build_resolved_decision_card(
            title=updated["title"],
            body=updated["body"],
            chosen_label=chosen_label,
            resolution="clicked",
        )
        return _mk_resp("success", f"已选择：{chosen_label}", collapsed)

    def handle_react(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        mid = validate_path_token(str(payload.get("message_id") or ""), field_name="message_id")
        emoji = validate_path_token(str(payload.get("emoji_type") or ""), field_name="emoji_type")
        claim_id = payload.get("claim_id")
        for check_mid in (mid, validate_path_token(str(claim_id), field_name="claim_id") if claim_id and str(claim_id).strip() else None):
            if check_mid:
                cl = self.store.get_claim(check_mid)
                if cl is not None and cl["state"] == "cancelled":
                    return 409, {
                        "ok": False,
                        "error": "claim_cancelled",
                        "claim": cl,
                    }
        cached = self.store.get_reaction(mid, emoji)
        if cached is not None:
            return 200, {
                "ok": True,
                "message_id": mid,
                "emoji_type": emoji,
                "reaction_id": cached.get("reaction_id"),
                "deduped": True,
            }
        try:
            res = self.api.add_reaction(mid, emoji)
        except BridgeFeishuError as exc:
            self.store.record_reaction_error(mid, emoji, error_code=exc.code, error_msg=exc.msg)
            raise
        except Exception as exc:
            self.store.record_reaction_error(mid, emoji, error_msg=str(exc))
            raise
        self.store.record_reaction(mid, emoji, reaction_id=res.get("reaction_id"))
        return 200, {
            "ok": True,
            "message_id": mid,
            "emoji_type": emoji,
            "reaction_id": res.get("reaction_id"),
            "deduped": bool(res.get("already_exists", False)),
        }

    def discover_chat_peers(
        self,
        chat_id: str,
        *,
        page_size: int = 50,
        max_pages: int = 1,
    ) -> dict[str, Any]:
        """Read-only group peer discovery combining human members, history mentions, and WS events.

        Strictly avoids heuristic name-based merging between `mentions[]` (`open_id`) and
        REST history Bot senders (`app_id` only). Keeps `discovered_bots` (exact `open_id`)
        and `observed_bot_apps` (exact `app_id`) separate.
        """
        cid = validate_path_token(chat_id, field_name="chat_id")
        capped_size = max(1, min(int(page_size), 50))
        capped_pages = max(1, min(int(max_pages), 4))

        humans: list[dict[str, Any]] = []
        human_open_ids: set[str] = set()
        members_error: dict[str, Any] | None = None
        try:
            mdata = self.api.list_chat_members(chat_id=cid, page_size=100)
            for item in mdata.get("items") or []:
                if not isinstance(item, dict):
                    continue
                oid = str(item.get("member_id") or "").strip()
                if oid.startswith("ou_"):
                    human_open_ids.add(oid)
                    humans.append({"open_id": oid, "name": str(item.get("name") or "").strip()})
        except BridgeFeishuError as exc:
            members_error = exc.to_payload()

        scanned_messages = 0
        history_items: list[dict[str, Any]] = []
        page_token: str | None = None
        for _ in range(capped_pages):
            hdata = self.api.list_messages(
                chat_id=cid,
                page_size=capped_size,
                sort_type="ByCreateTimeDesc",
                page_token=page_token,
            )
            batch = hdata.get("items") or []
            history_items.extend(batch)
            scanned_messages += len(batch)
            if not hdata.get("has_more") or not hdata.get("page_token"):
                break
            page_token = str(hdata["page_token"])

        for msg in history_items:
            if not isinstance(msg, dict):
                continue
            sender = msg.get("sender") or {}
            if sender.get("sender_type") == "user" and sender.get("id_type") in (None, "", "open_id"):
                sid = str(sender.get("id") or "").strip()
                if sid.startswith("ou_"):
                    human_open_ids.add(sid)

        excluded = set(human_open_ids)
        if self.bot_open_id:
            excluded.add(self.bot_open_id)

        bots_by_oid: dict[str, dict[str, Any]] = {}
        apps_by_id: dict[str, dict[str, Any]] = {}

        for msg in history_items:
            if not isinstance(msg, dict):
                continue
            sender = msg.get("sender") or {}
            if sender.get("sender_type") in {"app", "bot"}:
                sid = str(sender.get("id") or "").strip()
                if sid.startswith("cli_") and sid != self.app_id:
                    apps_by_id.setdefault(sid, {"app_id": sid, "source": "history_sender"})
            for m in normalize_mentions(msg.get("mentions"), bot_open_id=self.bot_open_id):
                oid = m["open_id"]
                if not oid.startswith("ou_") or oid in excluded:
                    continue
                cur = bots_by_oid.get(oid)
                if cur is None:
                    bots_by_oid[oid] = {
                        "open_id": oid,
                        "app_id": None,
                        "display_name": m["name"],
                        "source": "history_mention",
                        "tentative": False,
                    }
                elif m["name"] and not cur["display_name"]:
                    cur["display_name"] = m["name"]

        # Merge live WS-observed bots strictly by exact open_id (never by display name)
        ws_bots = self.store.list_observed_chat_bots(
            cid,
            bot_open_id=self.bot_open_id,
            human_open_ids=human_open_ids,
        )
        for oid, wrec in ws_bots.items():
            if oid in excluded:
                continue
            cur = bots_by_oid.get(oid)
            if cur is None:
                bots_by_oid[oid] = wrec
            else:
                if wrec["source"] not in cur["source"]:
                    cur["source"] = f"{cur['source']}+{wrec['source']}"
                if wrec["display_name"] and not cur["display_name"]:
                    cur["display_name"] = wrec["display_name"]

        result: dict[str, Any] = {
            "ok": True,
            "chat_id": cid,
            "self_bot_open_id": self.bot_open_id,
            "scanned_messages": scanned_messages,
            "humans": humans,
            "discovered_bots": sorted(bots_by_oid.values(), key=lambda x: x["open_id"]),
            "observed_bot_apps": sorted(apps_by_id.values(), key=lambda x: x["app_id"]),
            "note": (
                "Discovery != Trust: verify peer identity and add its app-scoped open_id to your local "
                "trusted peer allowlist before accepting Bot @ dispatches. History app_ids and mention "
                "open_ids are intentionally NOT merged by display name."
            ),
        }
        if members_error is not None:
            result["members_error"] = members_error
        return result


class BridgeHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], service: BridgeService) -> None:
        self.service = service
        super().__init__(server_address, _BridgeRequestHandler)


class _BridgeRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        logger.debug("bridge_http %s", format % args)

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(self, status: int, data: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def _check_auth(self) -> bool:
        svc: BridgeService = self.server.service  # type: ignore[attr-defined]
        if not svc.auth.verify(self.headers.get("Authorization")):
            self._send_json(401, {"ok": False, "error": "unauthorized"})
            return False
        return True

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = self.headers.get("Content-Length")
        if not raw_len:
            return {}
        try:
            length = int(raw_len)
        except ValueError as exc:
            raise ValueError("invalid Content-Length") from exc
        if length < 0 or length > MAX_HTTP_BODY_BYTES:
            raise ValueError(f"request body exceeds max size ({MAX_HTTP_BODY_BYTES} bytes)")
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("JSON body must be an object")
        return parsed

    def do_GET(self) -> None:  # noqa: N802
        if not self._check_auth():
            return
        svc: BridgeService = self.server.service  # type: ignore[attr-defined]
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)

        def _q(name: str, default: str | None = None) -> str | None:
            vals = qs.get(name)
            return vals[0] if vals else default

        try:
            if path == "/health":
                self._send_json(200, svc.health_payload())
                return

            if path == "/audit":
                minutes = float(_q("minutes", "60") or "60")
                relay_limit = int(_q("relay_limit", "10") or "10")
                limit = int(_q("limit", "30") or "30")
                data = svc.store.audit_summary(
                    minutes=minutes,
                    relay_limit=relay_limit,
                    limit=limit,
                    bot_open_id=svc.bot_open_id,
                )
                self._send_json(200, data)
                return

            if path == "/events":
                since_id = int(_q("since_id", "0") or "0")
                limit = int(_q("limit", "50") or "50")
                wait_seconds = float(_q("wait_seconds", "0") or "0")
                data = svc.store.list_events(
                    since_id=since_id,
                    limit=limit,
                    wait_seconds=wait_seconds,
                    bot_open_id=svc.bot_open_id,
                )
                self._send_json(200, data)
                return

            if path == "/chats":
                page_size = int(_q("page_size", "20") or "20")
                data = svc.api.list_chats(page_size=page_size, page_token=_q("page_token"))
                self._send_json(
                    200,
                    {
                        "ok": True,
                        "data": data,
                        "note": "Feishu im/v1/chats returns group chats only; p2p DMs are never listed here.",
                    },
                )
                return

            if path.startswith("/chats/"):
                parts = [unquote(p) for p in path.strip("/").split("/")]
                if len(parts) == 3 and parts[2] == "members":
                    page_size = int(_q("page_size", "50") or "50")
                    data = svc.api.list_chat_members(
                        chat_id=parts[1],
                        page_size=page_size,
                        page_token=_q("page_token"),
                    )
                    self._send_json(
                        200,
                        {
                            "ok": True,
                            "data": data,
                            "note": (
                                "Feishu im/v1/chats/{chat_id}/members returns human users only; "
                                "use GET /chats/{chat_id}/peers to discover peer bots."
                            ),
                        },
                    )
                    return
                if len(parts) == 3 and parts[2] == "peers":
                    page_size = int(_q("page_size", "50") or "50")
                    max_pages = int(_q("max_pages", "1") or "1")
                    data = svc.discover_chat_peers(parts[1], page_size=page_size, max_pages=max_pages)
                    self._send_json(200, data)
                    return

            if path == "/claims":
                stale_raw = _q("stale_seconds")
                stale_val = float(stale_raw) if stale_raw is not None else None
                exp_raw = _q("expired")
                exp_val: bool | None = None
                if exp_raw is not None:
                    low = exp_raw.strip().lower()
                    if low in {"1", "true", "yes"}:
                        exp_val = True
                    elif low in {"0", "false", "no"}:
                        exp_val = False
                limit = int(_q("limit", "100") or "100")
                items = svc.store.list_claims(
                    state=_q("state"),
                    decision=_q("decision"),
                    stale_seconds=stale_val,
                    expired=exp_val,
                    chat_id=_q("chat_id"),
                    limit=limit,
                )
                self._send_json(200, {"claims": items, "count": len(items)})
                return

            if path.startswith("/claims/"):
                parts = [unquote(p) for p in path.strip("/").split("/")]
                if len(parts) == 2:
                    claim = svc.store.get_claim(parts[1])
                    if claim is None:
                        self._send_json(404, {"ok": False, "error": "claim_not_found"})
                        return
                    self._send_json(200, {"claim": claim})
                    return

            if path == "/messages":
                chat_id = _q("chat_id")
                if not chat_id:
                    raise ValueError("chat_id query parameter is required")
                page_size = int(_q("page_size", "20") or "20")
                sort_type = _q("sort_type", "ByCreateTimeDesc") or "ByCreateTimeDesc"
                data = svc.api.list_messages(
                    chat_id=chat_id,
                    page_size=page_size,
                    sort_type=sort_type,
                    start_time=_q("start_time"),
                    end_time=_q("end_time"),
                    page_token=_q("page_token"),
                )
                self._send_json(200, {"ok": True, "data": data})
                return

            if path.startswith("/messages/"):
                parts = [unquote(p) for p in path.strip("/").split("/")]
                if len(parts) == 2:
                    data = svc.api.get_message(parts[1])
                    self._send_json(200, {"ok": True, "data": data})
                    return
                if len(parts) == 4 and parts[2] == "resources":
                    res_type = _q("type", "image") or "image"
                    blob, ctype = svc.api.download_message_resource(
                        message_id=parts[1],
                        file_key=parts[3],
                        resource_type=res_type,
                    )
                    self._send_bytes(200, blob, ctype)
                    return

            self._send_json(404, {"ok": False, "error": "not_found"})
        except MediaValidationError as exc:
            self._send_json(exc.status_code, {"ok": False, "error": "media_validation_error", "detail": str(exc)})
        except ValueError as exc:
            self._send_json(400, {"ok": False, "error": "bad_request", "detail": str(exc)})
        except BridgeFeishuError as exc:
            self._send_json(exc.http_status, exc.to_payload())
        except Exception as exc:
            logger.exception("bridge GET %s failed", path)
            self._send_json(500, {"ok": False, "error": "internal_error", "detail": str(exc)})

    def do_POST(self) -> None:  # noqa: N802
        if not self._check_auth():
            return
        svc: BridgeService = self.server.service  # type: ignore[attr-defined]
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"

        try:
            body = self._read_json_body()

            if path == "/claim":
                claimed, status, claim_obj = svc.store.claim(
                    message_id=str(body.get("message_id") or ""),
                    decision=str(body.get("decision") or ""),
                    owner=body.get("owner"),
                    reason=body.get("reason"),
                    extra=body.get("extra"),
                    allow_escalate_from=body.get("allow_escalate_from"),
                )
                self._send_json(status, {"claimed": claimed, "claim": claim_obj})
                return

            if path == "/claims/cancel":
                res = svc.store.cancel_claims(
                    chat_id=body.get("chat_id"),
                    message_id=body.get("message_id"),
                    owner=body.get("owner"),
                    reason=body.get("reason"),
                )
                self._send_json(200, res)
                return

            if path.startswith("/claims/"):
                parts = [unquote(p) for p in path.strip("/").split("/")]
                if len(parts) == 3 and parts[2] == "complete":
                    sent_ids = body.get("sent_message_ids")
                    if sent_ids is not None and not isinstance(sent_ids, list):
                        raise ValueError("sent_message_ids must be a list of strings")
                    completed = svc.store.complete_claim(
                        parts[1],
                        sent_message_ids=[str(x) for x in sent_ids] if sent_ids is not None else None,
                        owner=body.get("owner"),
                        reason=body.get("reason"),
                    )
                    if completed is None:
                        self._send_json(404, {"ok": False, "error": "claim_not_found"})
                        return
                    self._send_json(200, {"ok": True, "claim": completed})
                    return
                if len(parts) == 3 and parts[2] == "wait":
                    w_timeout = body.get("wait_timeout_seconds", 900.0)
                    status, res = svc.store.wait_claim(
                        parts[1],
                        waiting_for=body.get("waiting_for"),
                        wait_timeout_seconds=float(w_timeout if w_timeout is not None else 900.0),
                        owner=body.get("owner"),
                        reason=body.get("reason"),
                        extra=body.get("extra"),
                    )
                    self._send_json(status, res)
                    return
                if len(parts) == 3 and parts[2] == "resume":
                    status, res = svc.store.resume_claim(
                        parts[1],
                        owner=body.get("owner"),
                        reason=body.get("reason"),
                        extra=body.get("extra"),
                    )
                    self._send_json(status, res)
                    return
                if len(parts) == 3 and parts[2] == "extra":
                    patch = body.get("extra") if isinstance(body.get("extra"), dict) else body
                    updated = svc.store.merge_claim_extra(parts[1], patch)
                    if updated is None:
                        self._send_json(404, {"ok": False, "error": "claim_not_found"})
                        return
                    self._send_json(200, {"ok": True, "claim": updated})
                    return

            if path == "/send":
                status, res = svc.handle_send(body)
                self._send_json(status, res)
                return

            if path == "/send-card":
                status, res = svc.handle_send_card(body)
                self._send_json(status, res)
                return

            if path.startswith("/cards/") and path.endswith("/resolve"):
                parts = [p for p in path.split("/") if p]
                if len(parts) == 3 and parts[2] == "resolve":
                    status, res = svc.handle_resolve_card(parts[1], body)
                    self._send_json(status, res)
                    return

            if path == "/react":
                status, res = svc.handle_react(body)
                self._send_json(status, res)
                return

            if path == "/backfill":
                win_raw = body.get("window_seconds")
                win_val = float(win_raw) if win_raw is not None else None
                res = svc.backfill_missed_messages(
                    window_seconds=win_val,
                    force=bool(body.get("force", True)),
                )
                self._send_json(200, res)
                return

            self._send_json(404, {"ok": False, "error": "not_found"})
        except MediaValidationError as exc:
            self._send_json(exc.status_code, {"ok": False, "error": "media_validation_error", "detail": str(exc)})
        except ValueError as exc:
            self._send_json(400, {"ok": False, "error": "bad_request", "detail": str(exc)})
        except BridgeFeishuError as exc:
            self._send_json(exc.http_status, exc.to_payload())
        except Exception as exc:
            logger.exception("bridge POST %s failed", path)
            self._send_json(500, {"ok": False, "error": "internal_error", "detail": str(exc)})


# BridgeClient is implemented in `collab_probe/bridge_client.py` (pure stdlib)
# and re-exported at the top of this module for backward compatibility.


# ---------------------------------------------------------------------------
# Offline Fixture Self-Test Runner
# ---------------------------------------------------------------------------


def run_bridge_fixture_selftest() -> dict[str, Any]:
    """Run all 11 offline synthetic fixtures through BridgeStore AND shared L1 rules conformance."""
    from .bridge_fixtures import (
        SYNTHETIC_OWNER_OPEN_ID,
        SYNTHETIC_PEER_OPEN_ID,
        SYNTHETIC_SELF_OPEN_ID,
    )
    from .l1_rules import evaluate_inbound_event

    now = time.time()
    fixtures = build_synthetic_bridge_fixtures(now=now)
    results: list[dict[str, Any]] = []
    owners = frozenset({SYNTHETIC_OWNER_OPEN_ID})
    peers = frozenset({SYNTHETIC_PEER_OPEN_ID})

    with tempfile.TemporaryDirectory(prefix="feishu-bridge-selftest-") as tmp:
        store = BridgeStore(Path(tmp) / "bridge.db", stale_seconds=DEFAULT_STALE_SECONDS, clock=lambda: now)
        try:
            for case in fixtures:
                recorded: list[dict[str, Any]] = []
                deduped_ok = True
                for raw in case["events"]:
                    rec, inserted = store.record_event(
                        raw,
                        event_type=case["event_type"],
                        now=now,
                        bot_open_id=SYNTHETIC_SELF_OPEN_ID,
                    )
                    _, inserted_dup = store.record_event(
                        raw,
                        event_type=case["event_type"],
                        now=now,
                        bot_open_id=SYNTHETIC_SELF_OPEN_ID,
                    )
                    if not inserted or inserted_dup or rec is None:
                        deduped_ok = False
                    if rec is not None:
                        recorded.append(rec)
                stale_match = all(r["stale"] is case["expected_stale"] for r in recorded)
                create_ms_ok = (
                    all(isinstance(r["create_time_ms"], int) for r in recorded)
                    if case["event_type"] == "im.message.receive_v1"
                    else True
                )
                exp_act = case["expected_host_action"]
                l1_ok = True
                if exp_act == "block_on_11th_hop":
                    actions = [
                        evaluate_inbound_event(ev, owner_open_ids=owners, trusted_peer_open_ids=peers, relay_used=i, relay_limit=10)
                        for i, ev in enumerate(recorded)
                    ]
                    l1_ok = (
                        len(actions) == 11
                        and all(a["action"] == "accept" and a["should_react_ok"] for a in actions[:10])
                        and actions[10]["action"] == "blocked"
                        and actions[10]["should_react_ok"] is False
                    )
                elif exp_act in {"ignore", "skip_stale", "passthrough_bot_added"}:
                    v = evaluate_inbound_event(recorded[0], owner_open_ids=owners, trusted_peer_open_ids=peers)
                    l1_ok = v["action"] == "ignore" and v["should_react_ok"] is False
                elif exp_act == "silent":
                    v = evaluate_inbound_event(recorded[0], owner_open_ids=owners, trusted_peer_open_ids=peers)
                    l1_ok = v["action"] == "silent" and v["should_react_ok"] is False
                elif exp_act in {"accept", "accept_keep_parent_id", "accept_dm_and_react_ok"}:
                    v = evaluate_inbound_event(recorded[0], owner_open_ids=owners, trusted_peer_open_ids=peers)
                    l1_ok = v["action"] == "accept" and v["should_react_ok"] is True

                passed = bool(recorded) and deduped_ok and stale_match and create_ms_ok and l1_ok
                results.append({
                    "id": case["id"],
                    "description": case["description"],
                    "events_ingested": len(recorded),
                    "expected_host_action": exp_act,
                    "expected_stale": case["expected_stale"],
                    "l1_conformance_ok": l1_ok,
                    "passed": passed,
                })
        finally:
            store.close()
    all_passed = all(r["passed"] for r in results)
    return {
        "ok": all_passed,
        "total_cases": len(results),
        "passed_cases": sum(1 for r in results if r["passed"]),
        "results": results,
    }


# ---------------------------------------------------------------------------
# Daemon Entrypoint (`feishu-at bridge serve`)
# ---------------------------------------------------------------------------


def serve_bridge(
    *,
    env_file: str | Path,
    state_dir: str | Path,
    env_prefix: str = "FEISHU_",
    host: str = DEFAULT_BRIDGE_HOST,
    port: int = DEFAULT_BRIDGE_PORT,
    retention_hours: float = DEFAULT_RETENTION_HOURS,
    stale_seconds: float = DEFAULT_STALE_SECONDS,
    max_disconnect_seconds: float = DEFAULT_MAX_DISCONNECT_SECONDS,
    webhook_url: str | None = None,
    allowed_media_roots: Sequence[str | Path] | None = None,
    backfill_window_seconds: float = DEFAULT_BACKFILL_WINDOW_SECONDS,
    seed_chat_ids: Sequence[str] | None = None,
) -> int:
    """Run the resident `feishu-at bridge` daemon (Feishu WS + loopback HTTP)."""
    import lark_oapi as lark
    from .receiver import FeishuReceiver

    bind_host = validate_bind_host(host)
    state = ensure_private_dir(state_dir)
    app_id, app_secret = load_bridge_credentials(env_file, env_prefix=env_prefix)

    lock = BridgeProcessLock(state)
    lock.acquire()
    store = BridgeStore(
        state / "bridge.db",
        retention_hours=retention_hours,
        stale_seconds=stale_seconds,
    )
    auth = BridgeTokenAuth(state / "bridge.token")
    api = FeishuBridgeApi(app_id, app_secret)
    bot_open_id: str | None = None
    try:
        info = api.get_bot_info()
        bot_open_id = info.get("open_id") or None
    except Exception as exc:
        logger.warning("bridge startup bot_info lookup failed (non-fatal): %s", exc)

    stop = threading.Event()
    receiver_ref: dict[str, Any] = {"rx": None}

    def _rx_health() -> dict[str, Any]:
        rx = receiver_ref["rx"]
        if rx is None:
            return {
                "connected": False,
                "failed": False,
                "last_error": None,
                "connected_since": None,
                "last_event_at": None,
            }
        return rx.health_snapshot()

    env_resolved = Path(env_file).expanduser().resolve()
    default_media_roots = [Path(p).expanduser().resolve() for p in allowed_media_roots] if allowed_media_roots else [
        Path.cwd().resolve(),
        Path("/tmp").resolve(),
        state.resolve(),
    ]
    blocked_media = [
        env_resolved,
        (state / "bridge.token").resolve(),
        (state / "bridge.db").resolve(),
    ]
    service = BridgeService(
        app_id=app_id,
        store=store,
        api=api,
        auth=auth,
        receiver_health_fn=_rx_health,
        bot_open_id=bot_open_id,
        webhook_url=webhook_url,
        allowed_media_roots=default_media_roots,
        blocked_media_paths=blocked_media,
        backfill_window_seconds=backfill_window_seconds,
        seed_chat_ids=seed_chat_ids,
    )

    httpd = BridgeHTTPServer((bind_host, int(port)), service)
    actual_port = httpd.server_address[1]
    addr_host = f"[{bind_host}]" if ":" in bind_host else bind_host
    write_private_text(state / "bridge.addr", f"http://{addr_host}:{actual_port}\n")

    def _on_stop(*_: Any) -> None:
        stop.set()

    def _on_sighup(*_: Any) -> None:
        if auth.reload(force=True):
            logger.info("bridge token reloaded via SIGHUP (60s grace window active)")

    signal.signal(signal.SIGINT, _on_stop)
    signal.signal(signal.SIGTERM, _on_stop)
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, _on_sighup)

    def _on_message(data: Any) -> None:
        try:
            raw = json.loads(lark.JSON.marshal(data))
            rec, inserted = service.ingest_raw_event(raw, event_type="im.message.receive_v1")
            if rec is not None:
                logger.info(
                    "bridge_event seq=%s inserted=%s type=%s message_id=%s chat_type=%s stale=%s",
                    rec["seq"], inserted, rec["event_type"], rec["message_id"], rec["chat_type"], rec["stale"],
                )
        except Exception:
            logger.exception("bridge message callback failed")

    def _on_bot_added(data: Any) -> None:
        try:
            raw = json.loads(lark.JSON.marshal(data))
            rec, inserted = service.ingest_raw_event(raw, event_type="im.chat.member.bot.added_v1")
            if rec is not None:
                logger.info(
                    "bridge_event seq=%s inserted=%s type=im.chat.member.bot.added_v1 chat_id=%s",
                    rec["seq"], inserted, rec["chat_id"],
                )
        except Exception:
            logger.exception("bridge bot_added callback failed")

    def _on_reaction(data: Any) -> None:
        try:
            raw = json.loads(lark.JSON.marshal(data))
            service.ingest_raw_event(raw, event_type="im.message.reaction.created_v1")
        except Exception:
            logger.exception("bridge reaction callback failed")

    http_thread = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.5}, daemon=True)
    http_thread.start()
    logger.info(
        "feishu-at bridge v%s listening on http://%s:%s app_id=%s state=%s",
        BRIDGE_VERSION, addr_host, actual_port, app_id, state,
    )

    try:
        with FeishuReceiver(
            app_id,
            app_secret,
            _on_message,
            on_card_action=service.handle_card_action,
            on_reaction_created=_on_reaction,
            on_bot_added=_on_bot_added,
        ) as receiver:
            receiver_ref["rx"] = receiver
            deadline = time.monotonic() + 30.0
            while not receiver.ready():
                if receiver.failed.is_set() or stop.is_set() or time.monotonic() >= deadline:
                    raise RuntimeError(
                        f"bridge Feishu WebSocket did not become ready (last_error={receiver.last_error})"
                    )
                time.sleep(0.1)
            logger.info("feishu-at bridge WebSocket connected app_id=%s bot_open_id=%s", app_id, bot_open_id)
            service.trigger_backfill_async()
            was_connected = True
            while not stop.is_set():
                receiver.check_disconnect_timeout(max_disconnect_seconds)
                if receiver.failed.is_set():
                    raise RuntimeError(f"bridge Feishu WebSocket failed: {receiver.last_error}")
                snap = receiver.health_snapshot()
                now_connected = bool(snap.get("connected")) and not bool(snap.get("reconnecting"))
                if now_connected and not was_connected:
                    logger.info("feishu-at bridge WebSocket reconnected; triggering missed-message backfill")
                    service.trigger_backfill_async()
                was_connected = now_connected
                time.sleep(0.5)
    finally:
        receiver_ref["rx"] = None
        httpd.shutdown()
        httpd.server_close()
        http_thread.join(timeout=5.0)
        service.close()
        api.close()
        store.close()
        lock.release()
    return 0
