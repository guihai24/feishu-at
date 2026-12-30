"""Reusable pure-stdlib L1 host runtime for `feishu-at bridge` autonomous hosts (e.g. Meta Muse).

Zero third-party dependencies (imports only `collab_probe.bridge_client` and `collab_probe.l1_rules`).
Promotes the battle-tested `examples/bridge-host` loop into a single importable runtime so all
autonomous host nodes share identical deterministic plumbing and receive upgrades via `git pull`:

  1. Long-Poll `GET /events?since_id=&wait_seconds=25` with persisted `last_seq`
  2. Strict 4-step inbound evaluation (`stale`/auth -> stop/help/status/silence/budget -> claim -> OK)
  3. Single-channel default (`on_turn`) with deterministic `collect_turn_context()`
     (`GET /messages?page_size=10` + `parent_id` + optional `recent_work.jsonl`, fail-open under 2s,
     head-tail truncation, sender role tags) — every accepted turn handled by the host itself
  4. Optional opt-in `on_fast_turn` + `classify_turn` (disabled by default; if enabled, both paths
     still receive the exact same `turn_context`, and the host assumes the cost of separate model
     credentials and dual-path consistency)
  5. Sanitized cross-host group welcome (`runtime_env` + `responsibilities`), human `状态`/`停止`/`帮助`,
     and 60s stale-claim / expired-waiting watchdog.
"""
from __future__ import annotations

from collections import deque
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import platform as _platform
import signal
import time
from typing import Any, Callable
from uuid import uuid4

from .bridge_client import BridgeClient
from .bridge_backfill import coalesce_backfill_events
from .host_reliability import (
    ChatSerialQueue,
    DEFAULT_CHAT_QUEUE_MAX_PENDING,
    DEFAULT_CHAT_QUEUE_TTL_SECONDS,
    DEFAULT_HEARTBEAT_TIMEOUT_SECONDS,
    DEFAULT_MAX_REDISPATCH_ATTEMPTS,
    DEFAULT_PROGRESS_NOTICE_SECONDS,
    DEFAULT_REDISPATCH_SECONDS,
    DEFAULT_STALE_ALERT_SECONDS,
    InflightTracker,
    TIMINGS_SCHEMA_VERSION,
)
from .l1_rules import (
    DEFAULT_RELAY_LIMIT,
    DEFAULT_ROLE_AUTONOMOUS_HOST,
    SILENT_ACK_EMOJI,
    DEFAULT_TRUST_WINDOW_SECONDS,
    bot_welcome_idempotency_key,
    build_group_welcome_text,
    build_help_text,
    build_unbound_peer_decision_card_spec,
    detect_roundtable_request,
    evaluate_inbound_event,
    extract_event_text,
    format_human_status_reply,
    format_trust_checkin_reply,
    format_unbound_peer_notice,
    is_group_trust_all_command,
    parse_bind_peer_command,
    parse_direct_peer_trust_command,
    parse_direct_peer_trust_with_name,
    parse_trust_checkin_reply,
    truncate_head_tail,
    UnboundPeerCooldown,
)

logger = logging.getLogger("collab_probe.bridge_host")

_REMEMBERED_IGNORE_REASONS = frozenset({"untrusted_peer_bot", "untrusted_human", "stale_event"})
DEFAULT_CONTEXT_TIMEOUT = 2.0
DEFAULT_WAITING_NOTICE_SECONDS = 90.0
DEFAULT_LIFECYCLE_MIN_DOWNTIME_SECONDS = 60.0

TurnClassifier = Callable[[dict[str, Any], dict[str, Any], dict[str, Any]], str]
TurnHandler = Callable[[BridgeClient, dict[str, Any], dict[str, Any], dict[str, Any]], None]


def default_runtime_env() -> str:
    sys_name = _platform.system()
    if sys_name == "Darwin":
        return "自主宿主 · macOS 本地"
    if sys_name == "Linux":
        return "自主宿主 · Linux 环境"
    return f"自主宿主 · {sys_name or '本机'}"


def load_last_seq(path: Path) -> int:
    if not path.is_file():
        return 0
    try:
        return int(json.loads(path.read_text(encoding="utf-8")).get("last_seq", 0))
    except Exception:
        return 0


def save_last_seq(path: Path, seq: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"last_seq": int(seq)}), encoding="utf-8")
    os.replace(tmp, path)


def _write_private_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_suffix(path.suffix + ".tmp")
    fd = os.open(tmp, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            json.dump(payload, out, ensure_ascii=False, indent=2)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise
    os.replace(tmp, path)
    os.chmod(path, 0o600)


def _read_json_dict(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _unwrap_bridge_items(payload: Any) -> list[dict[str, Any]]:
    """Unwrap items list from either nested `{"ok": true, "data": {"items": [...]}}` or flat `{"items": [...]}`."""
    if not isinstance(payload, dict):
        return []
    raw_items = payload.get("items")
    if not isinstance(raw_items, list):
        data = payload.get("data")
        if isinstance(data, dict):
            raw_items = data.get("items")
    return [x for x in (raw_items or []) if isinstance(x, dict)]


def _unwrap_bridge_message(payload: Any) -> dict[str, Any]:
    """Unwrap a single message object from real Bridge `GET /messages/{id}` or legacy flat mock responses."""
    if not isinstance(payload, dict):
        return {}
    data = payload.get("data")
    if isinstance(data, dict):
        items = data.get("items")
        if isinstance(items, list) and items and isinstance(items[0], dict):
            return items[0]
        msg = data.get("message")
        if isinstance(msg, dict):
            return msg
        if "message_id" in data or "sender" in data:
            return data
    items = payload.get("items")
    if isinstance(items, list) and items and isinstance(items[0], dict):
        return items[0]
    msg = payload.get("message")
    if isinstance(msg, dict):
        return msg
    if "message_id" in payload or "sender" in payload:
        return payload
    return {}


def _extract_mention_open_id(mention: dict[str, Any]) -> str:
    """Extract `ou_...` from WS normalized dict, nested `id.open_id`, or REST string `id`."""
    oid = str(mention.get("open_id") or "").strip()
    if oid:
        return oid
    raw_id = mention.get("id")
    if isinstance(raw_id, dict):
        return str(raw_id.get("open_id") or "").strip()
    if isinstance(raw_id, str):
        return raw_id.strip()
    return ""


def extract_rest_message_text(item: dict[str, Any]) -> str:
    """Extract clean readable text from a Feishu REST `/im/v1/messages` item."""
    msg_type = str(item.get("msg_type") or item.get("message_type") or "").strip()
    body = item.get("body") if isinstance(item.get("body"), dict) else {}
    raw_content = body.get("content") if isinstance(body, dict) else item.get("content")
    if not isinstance(raw_content, str) or not raw_content.strip():
        return ""
    fake_ev = {"event": {"message": {"message_type": msg_type, "content": raw_content}}}
    return extract_event_text(fake_ev)


def sender_role_tag(
    sender_type: str,
    sender_id: str,
    *,
    owners: set[str],
    bot_app_id: str | None = None,
    bot_open_id: str | None = None,
) -> str:
    stype = (sender_type or "").strip().lower()
    sid = (sender_id or "").strip()
    if stype in {"app", "bot"}:
        if (bot_app_id and sid == bot_app_id) or (bot_open_id and sid == bot_open_id):
            return "[自己]"
        return "[同伴]"
    if stype == "user":
        return "[主人]" if sid in owners else "[用户]"
    return "[消息]"


def read_recent_work(context_file: str | Path | None, *, max_items: int = 10) -> list[dict[str, Any]]:
    """Read tail lines of optional cross-channel `recent_work.jsonl` (fail-open, <5ms)."""
    if not context_file:
        return []
    path = Path(context_file).expanduser()
    if not path.is_file():
        return []
    items: list[dict[str, Any]] = []
    try:
        for line in path.read_text(encoding="utf-8").splitlines()[-max_items:]:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                if isinstance(obj, dict):
                    items.append(obj)
            except Exception:
                continue
    except Exception as exc:
        logger.debug("recent_work read skipped: %s", exc)
    return items


def collect_turn_context(
    client: Any,
    event: dict[str, Any],
    *,
    owners: set[str],
    bot_app_id: str | None = None,
    bot_open_id: str | None = None,
    fallback_buffer: list[dict[str, Any]] | None = None,
    context_file: str | Path | None = None,
    page_size: int = 10,
    timeout: float = DEFAULT_CONTEXT_TIMEOUT,
) -> dict[str, Any]:
    """Deterministically assemble same-channel + quoted-parent + cross-channel context.

    Shared across BOTH fast and escalated turns so short follow-ups and progress queries
    never suffer context amnesia regardless of which path handles them.
    """
    chat_id = str(event.get("chat_id") or "")
    raw_msg = ((event.get("raw") or {}).get("event") or {}).get("message") or {}
    parent_id = str(raw_msg.get("parent_id") or "").strip() if isinstance(raw_msg, dict) else ""

    recent_messages: list[dict[str, Any]] = []
    seen_mids: set[str] = set()
    context_incomplete = False
    source = "empty"

    try:
        status, data = client.list_messages(chat_id=chat_id, page_size=page_size, timeout=timeout)
        if status == 200 and data.get("ok"):
            items = _unwrap_bridge_items(data)
            for item in reversed(items):
                if not isinstance(item, dict):
                    continue
                mid = str(item.get("message_id") or "").strip()
                text = extract_rest_message_text(item)
                if not text:
                    continue
                sender = item.get("sender") if isinstance(item.get("sender"), dict) else {}
                role_tag = sender_role_tag(
                    str(sender.get("sender_type") or ""),
                    str(sender.get("id") or ""),
                    owners=owners,
                    bot_app_id=bot_app_id,
                    bot_open_id=bot_open_id,
                )
                recent_messages.append({
                    "role": role_tag,
                    "message_id": mid,
                    "text": truncate_head_tail(text),
                })
                if mid:
                    seen_mids.add(mid)
            source = "bridge_api"
        else:
            context_incomplete = True
    except Exception as exc:
        logger.warning("context list_messages failed (fail-open): %s", exc)
        context_incomplete = True

    if context_incomplete and fallback_buffer:
        for item in fallback_buffer[-page_size:]:
            recent_messages.append(dict(item))
            if item.get("message_id"):
                seen_mids.add(str(item["message_id"]))
        source = "fallback_buffer"

    quoted_parent: dict[str, Any] | None = None
    if parent_id and parent_id not in seen_mids:
        try:
            ps, pdata = client.get_message(parent_id, timeout=timeout)
            if ps == 200 and pdata.get("ok"):
                pmsg = _unwrap_bridge_message(pdata)
                ptext = extract_rest_message_text(pmsg)
                if ptext:
                    quoted_parent = {"message_id": parent_id, "text": truncate_head_tail(ptext)}
            else:
                context_incomplete = True
        except Exception as exc:
            logger.warning("context get_message(parent_id) failed (fail-open): %s", exc)
            context_incomplete = True

    return {
        "current_time": datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z (%A)"),
        "recent_messages": recent_messages,
        "quoted_parent": quoted_parent,
        "recent_work": read_recent_work(context_file),
        "context_incomplete": context_incomplete,
        "source": source,
    }


def default_placeholder_turn_handler(
    client: BridgeClient,
    event: dict[str, Any],
    verdict: dict[str, Any],
    turn_context: dict[str, Any],
) -> None:
    """Plain-language placeholder handler for initial smoke testing before wiring a real LLM."""
    _ = turn_context
    mid = str(event["message_id"])
    chat_id = str(event["chat_id"])
    mention = verdict["extra"].get("reply_mention_user_id")
    client.send(
        chat_id=chat_id,
        text="收到了，我在。飞书通道已经连通，接上主模型后就能直接帮你处理任务。",
        reply_to_message_id=mid,
        origin_message_id=mid,
        mention_user_id=mention,
        owner="bridge-host",
    )


class BridgeHostRuntime:
    """Single-source L1 host runtime (single-channel by default, with unified context pre-injection).

    Default single-channel mode: pass `on_turn` (or legacy alias `on_escalated_turn`) so the host
    handles every accepted message itself using its own model/quota and receives deterministic
    `turn_context` (`recent_messages` + `quoted_parent` + `recent_work`).

    Optional dual-path mode (explicitly opt-in, disabled by default): pass BOTH `on_fast_turn`
    and `classify_turn` ONLY if the host intentionally maintains its own separate fast model;
    both callbacks still receive the exact same `turn_context`.
    """

    def __init__(
        self,
        *,
        name: str,
        bridge_state_dir: str | Path | None = None,
        host_state_dir: str | Path,
        owner_open_ids: set[str] | list[str],
        trusted_peer_open_ids: set[str] | list[str] = (),
        runtime_env: str | None = None,
        responsibilities: str | None = None,
        context_file: str | Path | None = None,
        context_timeout: float = DEFAULT_CONTEXT_TIMEOUT,
        relay_limit: int = DEFAULT_RELAY_LIMIT,
        on_turn: TurnHandler | None = None,
        on_escalated_turn: TurnHandler | None = None,
        on_fast_turn: TurnHandler | None = None,
        classify_turn: TurnClassifier | None = None,
        auto_done: bool = False,
        auto_done_on_escalated: bool = False,
        owner_dm_chat_id: str | None = None,
        enable_lifecycle_notices: bool = False,
        lifecycle_min_downtime_seconds: float = DEFAULT_LIFECYCLE_MIN_DOWNTIME_SECONDS,
        enable_waiting_notice: bool = True,
        waiting_notice_seconds: float = DEFAULT_WAITING_NOTICE_SECONDS,
        stale_redispatch_seconds: float = DEFAULT_REDISPATCH_SECONDS,
        worker_heartbeat_timeout_seconds: float = DEFAULT_HEARTBEAT_TIMEOUT_SECONDS,
        escalated_notice_seconds: float = DEFAULT_PROGRESS_NOTICE_SECONDS,
        stale_alert_seconds: float = DEFAULT_STALE_ALERT_SECONDS,
        max_redispatch_attempts: int = DEFAULT_MAX_REDISPATCH_ATTEMPTS,
        on_stale_claim: Callable[[dict[str, Any], str, dict[str, Any]], Any] | None = None,
        enable_chat_serial_queue: bool = True,
        chat_queue_max_pending: int = DEFAULT_CHAT_QUEUE_MAX_PENDING,
        chat_queue_ttl_seconds: float = DEFAULT_CHAT_QUEUE_TTL_SECONDS,
        clock: Callable[[], float] | None = None,
        client: Any | None = None,
        owner_label: str = "bridge-host",
    ) -> None:
        self.name = (name or "").strip() or "Agent"
        self.owners = {str(x).strip() for x in owner_open_ids if str(x).strip()}
        if not self.owners:
            raise ValueError("at least one owner_open_id (ou_...) is required")
        self.peers = {str(x).strip() for x in trusted_peer_open_ids if str(x).strip()}
        self.runtime_env = runtime_env if runtime_env is not None else default_runtime_env()
        self.responsibilities = responsibilities if responsibilities is not None else DEFAULT_ROLE_AUTONOMOUS_HOST
        self.context_file = context_file
        self.context_timeout = float(context_timeout)
        self.relay_limit = int(relay_limit)
        self.owner_label = owner_label

        self.host_state = Path(host_state_dir).expanduser().resolve()
        self.host_state.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.inflight_dir = self.host_state / "inflight"
        self.inflight_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.seq_file = self.host_state / "last_seq.json"
        self.peers_file = self.host_state / "trusted_peers.json"
        self.heartbeat_file = self.host_state / "heartbeat.json"

        # Merge persisted 0600 hot-bound peers & peer_apps (`cli_...`) into memory allowlists.
        saved_doc = _read_json_dict(self.peers_file)
        saved_peers = saved_doc.get("peers")
        self._peer_names: dict[str, str] = {}
        if isinstance(saved_peers, dict):
            for oid, label in saved_peers.items():
                if isinstance(oid, str) and oid.startswith("ou_"):
                    self.peers.add(oid)
                    if isinstance(label, str) and label.strip():
                        self._peer_names[oid] = label.strip()
        self.peer_apps: dict[str, str] = {}
        saved_apps = saved_doc.get("peer_apps")
        if isinstance(saved_apps, dict):
            for aid, label in saved_apps.items():
                if isinstance(aid, str) and aid.startswith("cli_"):
                    self.peer_apps[aid] = str(label or "").strip()

        hb = _read_json_dict(self.heartbeat_file)
        self.owner_dm_chat_id: str | None = (
            str(owner_dm_chat_id).strip()
            if owner_dm_chat_id and str(owner_dm_chat_id).strip()
            else (str(hb.get("owner_dm_chat_id") or "").strip() or None)
        )
        self.enable_lifecycle_notices = bool(enable_lifecycle_notices)
        self.lifecycle_min_downtime_seconds = max(0.0, float(lifecycle_min_downtime_seconds))
        self.enable_waiting_notice = bool(enable_waiting_notice)
        self.waiting_notice_seconds = max(10.0, float(waiting_notice_seconds))
        self._waiting_notified: set[str] = set()

        self.stale_redispatch_seconds = max(5.0, float(stale_redispatch_seconds))
        self.worker_heartbeat_timeout_seconds = max(5.0, float(worker_heartbeat_timeout_seconds))
        self.escalated_notice_seconds = max(10.0, float(escalated_notice_seconds))
        self.stale_alert_seconds = max(15.0, float(stale_alert_seconds))
        self.max_redispatch_attempts = max(0, int(max_redispatch_attempts))
        self.on_stale_claim = on_stale_claim
        self._clock = clock or time.time
        self.inflight_tracker = InflightTracker(self.inflight_dir)
        self.enable_chat_serial_queue = bool(enable_chat_serial_queue)
        self.chat_queue = ChatSerialQueue(
            max_pending=chat_queue_max_pending,
            ttl_seconds=chat_queue_ttl_seconds,
        )
        self._active_chat_claim: dict[str, str] = {}
        self._chat_queued_notified: set[str] = set()
        self._dispatched_turns: dict[str, tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = {}
        self._escalated_notified: set[str] = set()
        self._stale_alerted: set[str] = set()

        self.client = client if client is not None else BridgeClient(state_dir=bridge_state_dir)
        self._owns_client = client is None
        primary = on_turn or on_escalated_turn or default_placeholder_turn_handler
        self.on_turn = primary
        self.on_escalated_turn = primary
        # Fast path is explicitly opt-in (None by default -> single-channel mode).
        self.on_fast_turn = on_fast_turn
        self.classify_turn = classify_turn
        self.auto_done = bool(auto_done or auto_done_on_escalated)
        self.auto_done_on_escalated = self.auto_done

        self.last_seq = load_last_seq(self.seq_file)
        self.relay_used: dict[str, int] = {}
        self.relay_notified: dict[str, bool] = {}
        self.unbound_peer_cooldown = UnboundPeerCooldown()
        self._trust_windows: dict[str, tuple[str, float]] = {}
        self._last_trust_sweep: dict[str, float] = {}
        self._chat_names: dict[str, str] = {}
        self._pending_unbound_events: dict[str, tuple[float, dict[str, Any], str | None]] = {}
        self._pending_roundtables: dict[str, dict[str, Any]] = {}
        self._dispatched_roundtables: dict[str, dict[str, Any]] = {}
        self.recent_decisions: deque[dict[str, Any]] = deque(maxlen=20)
        self.fallback_buffers: dict[str, deque[dict[str, Any]]] = {}
        self.bot_app_id: str | None = None
        self.bot_open_id: str | None = None
        self._refresh_identity()

    def _save_trusted_peers(self) -> None:
        data = {oid: self._peer_names.get(oid, "") for oid in sorted(self.peers)}
        _write_private_json(
            self.peers_file,
            {
                "peers": data,
                "peer_apps": dict(sorted(self.peer_apps.items())),
                "updated_at": time.time(),
            },
        )

    def sweep_trust_window(self, chat_id: str) -> int:
        """Actively pull recent group history during an open trust window to learn peer `cli_...` app IDs.

        Works even when Feishu WS only pushes `@self` mentions; paired with first-`@` auto-upgrade
        from `cli_...` -> app-scoped `ou_...` via `get_message(mid)`.
        """
        win = self._trust_windows.get(chat_id)
        if not win or time.monotonic() > win[1]:
            return 0
        try:
            st, data = self.client.list_messages(chat_id=chat_id, page_size=25, timeout=3.0)
        except Exception as exc:
            logger.debug("sweep_trust_window list_messages skipped chat=%s err=%s", chat_id, exc)
            return 0
        if st != 200 or not isinstance(data, dict):
            return 0
        items = _unwrap_bridge_items(data)
        learned = 0
        anchor_mid = win[0]
        for item in items or []:
            if not isinstance(item, dict):
                continue
            sender = item.get("sender") if isinstance(item.get("sender"), dict) else {}
            if str(sender.get("sender_type") or "").lower() != "app":
                continue
            cli_id = str(sender.get("id") or "").strip()
            if not cli_id.startswith("cli_") or (self.bot_app_id and cli_id == self.bot_app_id):
                continue
            parent_id = str(item.get("parent_id") or "").strip()
            if parent_id and parent_id != anchor_mid:
                continue
            peer_name = parse_trust_checkin_reply(extract_rest_message_text(item))
            if not peer_name:
                continue
            if self.peer_apps.get(cli_id) != peer_name:
                self.peer_apps[cli_id] = peer_name
                learned += 1
                logger.info("trust_all_app_learned chat=%s app_id=%s name=%s", chat_id, cli_id, peer_name)
        if learned:
            self._save_trusted_peers()
        return learned

    def _write_heartbeat(self, *, clean_shutdown: bool = False, now: float | None = None) -> None:
        ts = time.time() if now is None else float(now)
        _write_private_json(
            self.heartbeat_file,
            {
                "last_seen_at": ts,
                "clean_shutdown": bool(clean_shutdown),
                "owner_dm_chat_id": self.owner_dm_chat_id,
            },
        )

    def _count_interrupted_claims(self) -> tuple[int, int]:
        open_n, wait_n = 0, 0
        try:
            sc, sd = self.client.list_claims(state="open")
            if sc == 200 and isinstance(sd, dict):
                open_n = len(sd.get("claims") or [])
            wc, wd = self.client.list_claims(state="waiting")
            if wc == 200 and isinstance(wd, dict):
                wait_n = len(wd.get("claims") or [])
        except Exception:
            pass
        return open_n, wait_n

    def notify_startup(self, *, now: float | None = None) -> bool:
        """Send an owner-DM-only online/recovery notice if crashed or down > threshold (or tasks interrupted)."""
        ts = time.time() if now is None else float(now)
        prev = _read_json_dict(self.heartbeat_file)
        self._write_heartbeat(clean_shutdown=False, now=ts)
        if not self.enable_lifecycle_notices or not self.owner_dm_chat_id:
            return False
        prev_ts = prev.get("last_seen_at")
        if not isinstance(prev_ts, (int, float)):
            return False
        downtime = max(0.0, ts - float(prev_ts))
        was_clean = bool(prev.get("clean_shutdown"))
        open_n, wait_n = self._count_interrupted_claims()
        interrupted = open_n + wait_n
        # Suppress spam on brief restarts unless active tasks were interrupted.
        if interrupted == 0 and downtime < self.lifecycle_min_downtime_seconds:
            return False
        down_str = f"{int(downtime // 60)} 分 {int(downtime % 60)} 秒" if downtime >= 60 else f"{int(downtime)} 秒"
        kind = "重启恢复上线" if was_clean else "异常中断后已恢复上线"
        if interrupted > 0:
            task_note = f"期间有 {interrupted} 项未完成任务可能被打断（处理中 {open_n}、等待同伴 {wait_n}），如需继续直接发消息即可。"
        else:
            task_note = "没有被打断的任务，随时可以继续找我。"
        text = f"我已{kind}（离线约 {down_str}）。{task_note}"
        try:
            self.client.send(
                chat_id=self.owner_dm_chat_id,
                text=text,
                idempotency_key=f"host-online:{int(ts // 30)}",
                owner=self.owner_label,
            )
            return True
        except Exception as exc:
            logger.debug("startup notice skipped: %s", exc)
            return False

    def notify_shutdown(self, *, now: float | None = None) -> bool:
        """Send an owner-DM-only graceful shutdown notice (never posts to groups)."""
        ts = time.time() if now is None else float(now)
        self._write_heartbeat(clean_shutdown=True, now=ts)
        if not self.enable_lifecycle_notices or not self.owner_dm_chat_id:
            return False
        open_n, wait_n = self._count_interrupted_claims()
        interrupted = open_n + wait_n
        extra = f"（当前有 {interrupted} 项进行中/等待中任务将被暂停）" if interrupted > 0 else ""
        text = f"我正在下线维护{extra}，恢复上线后直接发消息即可继续。"
        try:
            self.client.send(
                chat_id=self.owner_dm_chat_id,
                text=text,
                idempotency_key=f"host-offline:{int(ts // 30)}",
                owner=self.owner_label,
            )
            return True
        except Exception as exc:
            logger.debug("shutdown notice skipped: %s", exc)
            return False

    def _resolve_chat_name(self, chat_id: str) -> str | None:
        if not chat_id:
            return None
        cached = self._chat_names.get(chat_id)
        if cached:
            return cached
        if not hasattr(self.client, "list_chats"):
            return None
        try:
            st, data = self.client.list_chats(page_size=50)
            if st < 400 and isinstance(data, dict):
                items = _unwrap_bridge_items(data)
                for it in items:
                    if not isinstance(it, dict):
                        continue
                    cid = str(it.get("chat_id") or "").strip()
                    cname = str(it.get("name") or "").strip()
                    if cid and cname:
                        self._chat_names[cid] = cname
        except Exception as exc:
            logger.debug("resolve_chat_name failed (fail-open): %s", exc)
        return self._chat_names.get(chat_id)

    def _resolve_unbound_peer_name(self, ev: dict[str, Any], peer_oid: str) -> str | None:
        direct = str(ev.get("sender_name") or "").strip() or self._peer_names.get(peer_oid)
        if direct:
            return direct
        raw_msg = (((ev.get("raw") or {}).get("event") or {}).get("message") or {})
        parent_id = str(ev.get("parent_id") or raw_msg.get("parent_id") or "").strip()
        if parent_id and hasattr(self.client, "get_message"):
            try:
                ps, pdata = self.client.get_message(parent_id, timeout=2.0)
                if ps < 400 and isinstance(pdata, dict):
                    mobj = _unwrap_bridge_message(pdata)
                    for m in (mobj.get("mentions") or []):
                        if not isinstance(m, dict):
                            continue
                        m_oid = _extract_mention_open_id(m)
                        m_name = str(m.get("name") or "").strip()
                        if not m_name or m_name in {"所有人", "All"}:
                            continue
                        if self.bot_open_id and m_oid == self.bot_open_id:
                            continue
                        if m_oid in self.owners:
                            continue
                        if m_name != self.name:
                            return m_name
            except Exception as exc:
                logger.debug("resolve_unbound_peer_name(parent) failed (fail-open): %s", exc)
        mid = str(ev.get("message_id") or "").strip()
        if mid and self.peer_apps and hasattr(self.client, "get_message"):
            try:
                ms, mdata = self.client.get_message(mid, timeout=2.0)
                if ms < 400 and isinstance(mdata, dict):
                    mobj = _unwrap_bridge_message(mdata)
                    sender = mobj.get("sender") if isinstance(mobj.get("sender"), dict) else {}
                    if str(sender.get("sender_type") or "").lower() == "app":
                        cli_id = str(sender.get("id") or "").strip()
                        if cli_id in self.peer_apps:
                            return self.peer_apps[cli_id]
            except Exception as exc:
                logger.debug("resolve_unbound_peer_name(mid) failed (fail-open): %s", exc)
        return None

    def _learn_peers_from_owner_mentions(self, ev: dict[str, Any]) -> int:
        """Auto-bind or backfill names for `ou_...` peer bots seen in an owner group message's mentions."""
        mentions = ev.get("mentions") or []
        if not isinstance(mentions, list) or not mentions:
            return 0
        trusted_apps_by_low = {
            pname.strip().lower(): pname.strip()
            for pname in self.peer_apps.values()
            if pname and pname.strip()
        }
        changed = False
        learned = 0
        for m in mentions:
            if not isinstance(m, dict) or m.get("is_self") is True:
                continue
            oid = _extract_mention_open_id(m)
            m_name = str(m.get("name") or "").strip()
            if not oid.startswith("ou_") or oid in self.owners or oid == self.bot_open_id:
                continue
            if oid in self.peers:
                if m_name and not self._peer_names.get(oid):
                    self._peer_names[oid] = m_name
                    changed = True
                continue
            if m_name and m_name.lower() in trusted_apps_by_low:
                self.peers.add(oid)
                self._peer_names[oid] = trusted_apps_by_low[m_name.lower()]
                self.unbound_peer_cooldown.clear(peer_open_id=oid)
                changed = True
                learned += 1
                logger.info("owner_mention_bound_peer open_id=%s name=%s", oid, m_name)
        if changed:
            self._save_trusted_peers()
        return learned

    def _find_target_group_for_roundtable(self, ev: dict[str, Any], text: str) -> tuple[str, str] | None:
        chat_id = str(ev.get("chat_id") or "")
        if str(ev.get("chat_type") or "") == "group" and chat_id:
            return (chat_id, self._resolve_chat_name(chat_id) or chat_id)
        if hasattr(self.client, "list_chats"):
            try:
                st, data = self.client.list_chats(page_size=50)
                if st < 400 and isinstance(data, dict):
                    for it in _unwrap_bridge_items(data):
                        cid = str(it.get("chat_id") or "").strip()
                        cname = str(it.get("name") or "").strip()
                        if cid and cname:
                            self._chat_names[cid] = cname
            except Exception as exc:
                logger.debug("roundtable list_chats failed (fail-open): %s", exc)
        low = (text or "").lower()
        for cid, cname in self._chat_names.items():
            if cname and cname.lower() in low:
                return (cid, cname)
        if len(self._chat_names) == 1:
            cid, cname = next(iter(self._chat_names.items()))
            return (cid, cname)
        return None

    def _build_roundtable_roster(
        self, target_chat_id: str
    ) -> tuple[list[tuple[str, str]], list[tuple[str, str]], list[str]]:
        discovered_by_oid: dict[str, str] = {}
        if hasattr(self.client, "list_chat_peers"):
            try:
                pc, pd = self.client.list_chat_peers(chat_id=target_chat_id, page_size=50, max_pages=2)
                if pc == 200 and isinstance(pd, dict):
                    for b in pd.get("discovered_bots") or []:
                        if not isinstance(b, dict):
                            continue
                        oid = str(b.get("open_id") or "").strip()
                        nm = str(b.get("display_name") or "").strip()
                        if oid.startswith("ou_") and oid != self.bot_open_id and oid not in self.owners:
                            discovered_by_oid[oid] = nm
            except Exception as exc:
                logger.debug("roundtable list_chat_peers failed (fail-open): %s", exc)

        ready: list[tuple[str, str]] = []
        for oid in sorted(self.peers):
            if not oid.startswith("ou_") or oid == self.bot_open_id or oid in self.owners:
                continue
            name = self._peer_names.get(oid) or discovered_by_oid.get(oid) or f"同伴({oid[-6:]})"
            ready.append((oid, name))

        unbound: list[tuple[str, str]] = []
        for oid, nm in sorted(discovered_by_oid.items()):
            if oid not in self.peers:
                unbound.append((oid, nm or f"未绑定({oid[-6:]})"))

        seen_names_low = {nm.strip().lower() for _, nm in [*ready, *unbound] if nm}
        missing_oid = sorted(
            {
                pname.strip()
                for pname in self.peer_apps.values()
                if pname and pname.strip() and pname.strip().lower() not in seen_names_low
            }
        )
        return (ready, unbound, missing_oid)

    def _start_roundtable_proposal(self, ev: dict[str, Any], topic: str) -> str | None:
        if not hasattr(self.client, "send_card") or not self.owners:
            return None
        origin_chat_id = str(ev.get("chat_id") or "")
        origin_mid = str(ev.get("message_id") or "")
        if not origin_chat_id:
            return None
        target = self._find_target_group_for_roundtable(ev, topic)
        if target is None:
            return None
        target_chat_id, target_chat_name = target
        ready, unbound, missing_oid = self._build_roundtable_roster(target_chat_id)
        if not ready and not unbound and not missing_oid:
            return None

        rt_id = uuid4().hex[:8]
        self._pending_roundtables[rt_id] = {
            "rt_id": rt_id,
            "origin_chat_id": origin_chat_id,
            "origin_mid": origin_mid,
            "target_chat_id": target_chat_id,
            "target_chat_name": target_chat_name,
            "topic": topic[:400],
            "ready": ready,
            "unbound": unbound,
            "missing_oid": missing_oid,
            "created_at": time.monotonic(),
        }

        md_lines = [
            f"**目标群聊**：{target_chat_name}",
            f"**讨论议题**：{topic[:240]}",
        ]
        if ready:
            md_lines.append("**可直接派发**：" + "、".join(nm for _, nm in ready))
        else:
            md_lines.append("**可直接派发**：暂无")
        if unbound:
            md_lines.append("**已发现但未绑定**：" + "、".join(nm for _, nm in unbound))
        if missing_oid:
            at_hint = " ".join(f"@{nm}" for nm in missing_oid)
            md_lines.append(
                f"**已互信但缺 open_id（无法主动 @）**：{'、'.join(missing_oid)}\n"
                f"提示：在群里发一次 `{at_hint} 同步一下` 即可一次性补齐，无需再发 @所有人 互信。"
            )
        md_lines.append("点击确认后，宿主将逐个发出 `RT01..RT0N` 原生 @ 任务并回传真实回执。")

        options: list[dict[str, str]] = []
        if ready:
            options.append({"label": f"确认派发（{len(ready)} 位）", "value": f"rt:go:{rt_id}", "style": "primary"})
        if unbound:
            options.append({
                "label": f"全绑并派发（+{len(unbound)} 位）",
                "value": f"rt:ba:{rt_id}",
                "style": "primary" if not ready else "default",
            })
        options.append({"label": "取消", "value": f"rt:no:{rt_id}", "style": "default"})

        try:
            cst, _ = self.client.send_card(
                chat_id=origin_chat_id,
                title=f"圆桌会前确认 · {self.name}",
                body="\n".join(md_lines),
                options=options,
                allowed_users=sorted(self.owners),
                template="blue",
                reply_to_message_id=origin_mid or None,
                idempotency_key=f"rt-card:{rt_id}",
                owner=self.owner_label,
            )
            if cst < 400:
                return "roundtable_prompt"
        except Exception as exc:
            logger.warning("roundtable confirm card send failed: %s", exc)
        self._pending_roundtables.pop(rt_id, None)
        return None

    def _handle_roundtable_card_decision(self, chosen_value: str) -> str | None:
        if not chosen_value.startswith("rt:"):
            return None
        parts = chosen_value.split(":", 2)
        if len(parts) != 3:
            return None
        _, code, rt_id = parts
        prop = self._pending_roundtables.pop(rt_id, None)
        if not prop:
            return "roundtable_expired"
        if code == "no":
            return "roundtable_cancelled"
        if code not in {"go", "ba"}:
            return None

        targets: list[tuple[str, str]] = list(prop["ready"])
        if code == "ba" and prop["unbound"]:
            for oid, nm in prop["unbound"]:
                self.peers.add(oid)
                if nm and not nm.startswith("未绑定("):
                    self._peer_names[oid] = nm
                self.unbound_peer_cooldown.clear(peer_open_id=oid)
                targets.append((oid, nm))
            self._save_trusted_peers()

        succeeded: list[str] = []
        failed: list[str] = []
        topic = str(prop["topic"])
        target_chat_id = str(prop["target_chat_id"])
        for idx, (oid, nm) in enumerate(targets, 1):
            tid = f"RT{idx:02d}"
            text = (
                f"任务{tid}｜圆桌讨论\n"
                f"议题：{topic}\n"
                "请给出基于事实/代码证据的观点与建议（没有就直说，不要凑数）。"
                "回复时只需 @我，不要 @ 其他同伴；终态回复请以「结果：」开头并带任务号。"
            )
            try:
                st, sdata = self.client.send(
                    chat_id=target_chat_id,
                    text=text,
                    mention_user_id=oid,
                    idempotency_key=f"rt:{rt_id}:{idx:02d}:{oid}",
                    owner=self.owner_label,
                )
                if st < 400 and (not isinstance(sdata, dict) or sdata.get("ok", True) is not False):
                    succeeded.append(f"{tid} → {nm}")
                else:
                    failed.append(f"{tid} → {nm}")
            except Exception as exc:
                logger.warning("roundtable dispatch %s (%s) failed: %s", tid, nm, exc)
                failed.append(f"{tid} → {nm}")

        self._dispatched_roundtables[rt_id] = {
            **prop,
            "succeeded": succeeded,
            "failed": failed,
            "dispatched_at": time.time(),
        }

        receipt_lines = [f"圆桌派发回执（{prop['target_chat_name']}）："]
        if succeeded:
            receipt_lines.append("已实际发出：" + "、".join(succeeded))
        if failed:
            receipt_lines.append("发送失败：" + "、".join(failed))
        if prop["missing_oid"]:
            receipt_lines.append("仍缺 open_id（未发出）：" + "、".join(prop["missing_oid"]))
        try:
            self.client.send(
                chat_id=str(prop["origin_chat_id"]),
                text="\n".join(receipt_lines),
                reply_to_message_id=str(prop.get("origin_mid") or "") or None,
                idempotency_key=f"rt-receipt:{rt_id}",
                owner=self.owner_label,
            )
        except Exception as exc:
            logger.warning("roundtable receipt send failed: %s", exc)
        return "roundtable_dispatched"

    def _handle_unbound_peer_card_decision(self, chosen_value: str) -> str | None:
        if not chosen_value.startswith("up:"):
            return None
        parts = chosen_value.split(":", 2)
        if len(parts) != 3:
            return None
        _, code, peer_oid = parts
        if not peer_oid.startswith("ou_"):
            return None
        pending = self._pending_unbound_events.pop(peer_oid, None)
        if code in {"tr", "to"}:
            self.peers.add(peer_oid)
            if pending and pending[2]:
                self._peer_names[peer_oid] = pending[2]
            self.unbound_peer_cooldown.clear(peer_open_id=peer_oid)
            self._save_trusted_peers()
            if code == "tr" and pending and (time.monotonic() - pending[0]) <= 600.0:
                self.process_event(pending[1])
            return "unbound_peer_trusted"
        if code == "ig":
            return "unbound_peer_ignored"
        return None

    def _refresh_identity(self) -> None:
        try:
            st, payload = self.client.health()
            if st == 200 and isinstance(payload, dict):
                self.bot_app_id = str(payload.get("app_id") or "") or None
                self.bot_open_id = str(payload.get("bot_open_id") or "") or None
        except Exception:
            pass

    def _try_react(self, message_id: str, emoji_type: str) -> bool:
        try:
            res = self.client.react(message_id=message_id, emoji_type=emoji_type)
            if isinstance(res, tuple) and len(res) == 2:
                st, data = res
                if int(st) >= 400 or (isinstance(data, dict) and data.get("ok") is False):
                    logger.warning("reaction failed mid=%s emoji=%s status=%s data=%s", message_id, emoji_type, st, data)
                    return False
            return True
        except Exception as exc:
            logger.warning("reaction error mid=%s emoji=%s err=%s", message_id, emoji_type, exc)
            return False

    def _merge_claim_extra(self, message_id: str, extra_patch: dict[str, Any]) -> None:
        if not message_id or not hasattr(self.client, "merge_claim_extra"):
            return
        try:
            self.client.merge_claim_extra(message_id, extra_patch)
        except Exception as exc:
            logger.debug("merge_claim_extra skipped mid=%s err=%s", message_id, exc)

    def _merge_timings(self, message_id: str, timings_patch: dict[str, Any]) -> None:
        if not message_id or not hasattr(self.client, "merge_claim_extra"):
            return
        payload = {"schema_version": TIMINGS_SCHEMA_VERSION, **timings_patch}
        self._merge_claim_extra(message_id, {"timings": payload})

    def ack_worker_start(self, message_id: str, *, worker_id: str = "", now: float | None = None) -> dict[str, Any] | None:
        ts = self._clock() if now is None else float(now)
        rec = self.inflight_tracker.ack_worker_start(message_id, worker_id=worker_id, now=ts)
        self._merge_timings(message_id, {"worker_start_at": ts})
        return rec

    def heartbeat_worker(self, message_id: str, *, worker_id: str = "", now: float | None = None) -> dict[str, Any] | None:
        ts = self._clock() if now is None else float(now)
        return self.inflight_tracker.update_heartbeat(message_id, worker_id=worker_id, now=ts)

    def _is_chat_busy(self, chat_id: str) -> bool:
        if not self.enable_chat_serial_queue or not chat_id:
            return False
        active_mid = self._active_chat_claim.get(chat_id)
        if not active_mid:
            return False
        if not hasattr(self.client, "get_claim"):
            return False
        try:
            st, data = self.client.get_claim(active_mid)
            if st == 200 and isinstance(data, dict):
                cl = data.get("claim") if isinstance(data.get("claim"), dict) else data
                if cl.get("state") in {"completed", "cancelled"}:
                    self._release_active_chat_claim(chat_id, active_mid)
                    return False
        except Exception:
            pass
        return True

    def _release_active_chat_claim(self, chat_id: str, message_id: str | None = None) -> None:
        cur = self._active_chat_claim.get(chat_id)
        if message_id is None or cur == message_id:
            self._active_chat_claim.pop(chat_id, None)
        if message_id:
            self.inflight_tracker.clear(message_id)
            self._dispatched_turns.pop(message_id, None)
            self._chat_queued_notified.discard(message_id)

    def complete_chat_turn(self, chat_id: str, *, message_id: str | None = None, now: float | None = None) -> list[str]:
        """Release active turn for `chat_id` and drain/coalesce any queued follow-ups into one turn."""
        self._release_active_chat_claim(chat_id, message_id)
        queued = self.chat_queue.drain(chat_id, now=now)
        if not queued:
            return []
        return self._dispatch_queued_followups(chat_id, queued)

    def _dispatch_queued_followups(self, chat_id: str, queued: list[dict[str, Any]]) -> list[str]:
        if len(queued) == 1:
            return [self.process_event(queued[0])]
        anchor = queued[-1]
        anchor_mid = str(anchor.get("message_id") or "")
        superseded_mids: list[str] = []
        followup_items: list[dict[str, Any]] = []
        for idx, qev in enumerate(queued):
            qmid = str(qev.get("message_id") or "")
            qraw_msg = (((qev.get("raw") or {}).get("event") or {}).get("message") or {})
            parent_id = qev.get("parent_id") or qraw_msg.get("parent_id")
            followup_items.append({
                "message_id": qmid,
                "parent_id": parent_id,
                "text": extract_event_text(qev),
            })
            if idx < len(queued) - 1 and qmid:
                superseded_mids.append(qmid)
                try:
                    self.client.claim(
                        message_id=qmid,
                        decision="silent",
                        owner=self.owner_label,
                        reason=f"followup_coalesced_into:{anchor_mid}",
                    )
                except Exception as exc:
                    logger.debug("queued followup silent claim skipped for %s: %s", qmid, exc)
        lines = [f"{i + 1}. {it['text']}" for i, it in enumerate(followup_items) if it["text"]]
        summary = "上一轮处理期间收到以下多条追问（请合并回复一次）：\n" + "\n".join(lines)
        outcome = self.process_event(
            anchor,
            coalesced_backfill={
                "count": len(queued),
                "source": "chat_serial_queue",
                "superseded_message_ids": superseded_mids,
                "anchor_message_id": anchor_mid,
                "items": followup_items,
                "summary": summary,
            },
        )
        return ["followup_coalesced"] * (len(queued) - 1) + [outcome]

    def process_event(
        self,
        ev: dict[str, Any],
        *,
        coalesced_backfill: dict[str, Any] | None = None,
    ) -> str:
        """Process one normalized `/events` record deterministically. Returns the action taken."""
        ev_type = str(ev.get("event_type") or "")
        chat_id = str(ev.get("chat_id") or "")

        # 1. Group join sanitized welcome (30-min chat-scoped dedupe)
        if ev_type == "im.chat.member.bot.added_v1" and chat_id:
            peer_names: list[str] = []
            try:
                pc, pd = self.client.list_chat_peers(chat_id=chat_id, page_size=50, max_pages=1)
                if pc == 200 and pd.get("ok"):
                    peer_names = [
                        str(b.get("display_name") or "")
                        for b in (pd.get("discovered_bots") or [])
                        if isinstance(b, dict)
                    ]
            except Exception as exc:
                logger.debug("list_chat_peers skipped on bot_added: %s", exc)
            welcome = build_group_welcome_text(
                self.name,
                discovered_bot_names=peer_names,
                runtime_env=self.runtime_env,
                responsibilities=self.responsibilities,
            )
            self.client.send(
                chat_id=chat_id,
                text=welcome,
                idempotency_key=bot_welcome_idempotency_key(chat_id),
                owner=self.owner_label,
            )
            return "welcome"

        # 1.5 Decision card callback event (`card.action.trigger` emitted by Bridge v0.2.6+)
        if ev_type == "card.action.trigger":
            soid = str(ev.get("sender_open_id") or "").strip()
            if soid not in self.owners:
                return "ignore"
            raw_msg = (((ev.get("raw") or {}).get("event") or {}).get("message") or {})
            try:
                card_payload = json.loads(str(raw_msg.get("content") or "{}"))
            except Exception:
                card_payload = {}
            chosen_value = str(card_payload.get("chosen_value") or "").strip()
            unbound_outcome = self._handle_unbound_peer_card_decision(chosen_value)
            if unbound_outcome is not None:
                return unbound_outcome
            rt_outcome = self._handle_roundtable_card_decision(chosen_value)
            if rt_outcome is not None:
                return rt_outcome
            chosen_label = str(card_payload.get("chosen_label") or card_payload.get("text") or "").strip()
            verdict = {
                "action": "card_decision",
                "should_react_ok": False,
                "reason": "card_action_trigger",
                "text": chosen_label,
                "claim_decision": "escalated",
                "extra": {
                    "chat_id": chat_id,
                    "chat_type": str(ev.get("chat_type") or "p2p"),
                    "card_decision": card_payload,
                },
            }
            turn_ctx = collect_turn_context(
                self.client,
                ev,
                owners=self.owners,
                bot_app_id=self.bot_app_id,
                bot_open_id=self.bot_open_id,
                fallback_buffer=list(self.fallback_buffers.get(chat_id, ())),
                context_file=self.context_file,
                timeout=self.context_timeout,
            )
            turn_ctx["card_decision"] = card_payload
            self.on_turn(self.client, ev, verdict, turn_ctx)
            return "card_decision"

        # 2. Auto-learn owner DM chat_id + handle owner-only `@所有人 互信` & `绑定 @某Bot` / `解绑 @某Bot`
        if ev_type == "im.message.receive_v1" and chat_id:
            stype = str(ev.get("sender_type") or "").lower()
            soid = str(ev.get("sender_open_id") or "")
            mid = str(ev.get("message_id") or "")
            # 2a. Two-step group trust handshake check-in learning (within 5m owner-opened window)
            if ev.get("chat_type") == "group" and stype in {"app", "bot"} and soid.startswith("ou_") and soid != self.bot_open_id:
                win = self._trust_windows.get(chat_id)
                if win and time.monotonic() <= win[1]:
                    raw_msg = (((ev.get("raw") or {}).get("event") or {}).get("message") or {})
                    parent_id = str(ev.get("parent_id") or raw_msg.get("parent_id") or "").strip()
                    if not parent_id or parent_id == win[0]:
                        peer_name = parse_trust_checkin_reply(extract_event_text(ev))
                        if peer_name:
                            self.peers.add(soid)
                            self._peer_names[soid] = peer_name
                            self.unbound_peer_cooldown.clear(peer_open_id=soid)
                            self._save_trusted_peers()
                            logger.info("trust_all_learned chat=%s peer=%s name=%s", chat_id, soid, peer_name)
                            return "trust_checkin_learned"
            if stype == "user" and soid in self.owners:
                if ev.get("chat_type") == "group" and mid and is_group_trust_all_command(ev):
                    self._try_react(mid, "OK")
                    self._trust_windows[chat_id] = (mid, time.monotonic() + DEFAULT_TRUST_WINDOW_SECONDS)
                    self.client.send(
                        chat_id=chat_id,
                        text=format_trust_checkin_reply(self.name),
                        reply_to_message_id=mid,
                        idempotency_key=f"trust-checkin:{mid}",
                        owner=self.owner_label,
                    )
                    return "trust_all_checkin"
                if ev.get("chat_type") == "p2p" and self.owner_dm_chat_id != chat_id:
                    self.owner_dm_chat_id = chat_id
                    self._write_heartbeat(clean_shutdown=False)
                direct_trust = parse_direct_peer_trust_with_name(extract_event_text(ev))
                if direct_trust is not None:
                    d_op, d_oid, d_alias = direct_trust
                    if d_op == "bind":
                        self.peers.add(d_oid)
                        if d_alias:
                            self._peer_names[d_oid] = d_alias
                        self.unbound_peer_cooldown.clear(peer_open_id=d_oid)
                    else:
                        self.peers.discard(d_oid)
                        self._peer_names.pop(d_oid, None)
                    self._save_trusted_peers()
                    verb = "已信任并绑定同伴" if d_op == "bind" else "已解绑同伴"
                    disp = self._peer_names.get(d_oid) or d_oid
                    receipt = f"{verb}：{disp}（{d_oid}，已写入本机 0600 名单并即时生效）。"
                    mid = str(ev.get("message_id") or "")
                    self.client.send(
                        chat_id=chat_id,
                        text=receipt,
                        reply_to_message_id=mid or None,
                        mention_user_id=soid if ev.get("chat_type") == "group" else None,
                        idempotency_key=f"peer-direct-{d_op}:{mid or ev.get('seq', 0)}",
                        owner=self.owner_label,
                    )
                    return f"peer_{d_op}"
                bind_op = parse_bind_peer_command(extract_event_text(ev))
                if bind_op in {"bind", "unbind"}:
                    targets = [
                        (str(m.get("open_id") or "").strip(), str(m.get("name") or "").strip())
                        for m in (ev.get("mentions") or [])
                        if isinstance(m, dict)
                        and m.get("is_self") is not True
                        and str(m.get("open_id") or "").startswith("ou_")
                        and str(m.get("open_id") or "") not in self.owners
                    ]
                    if targets:
                        changed_labels: list[str] = []
                        for oid, nm in targets:
                            disp = nm or "同伴机器人"
                            if bind_op == "bind":
                                self.peers.add(oid)
                                if nm:
                                    self._peer_names[oid] = nm
                            else:
                                self.peers.discard(oid)
                                self._peer_names.pop(oid, None)
                            changed_labels.append(disp)
                        self._save_trusted_peers()
                        verb = "已绑定可信同伴" if bind_op == "bind" else "已解绑同伴"
                        receipt = f"{verb}：{'、'.join(changed_labels)}（已写入本机 0600 名单并即时生效）。"
                        mid = str(ev.get("message_id") or "")
                        # Send confirmation receipt to owner DM (or reply in-place if owner DM unknown).
                        if self.owner_dm_chat_id:
                            self.client.send(
                                chat_id=self.owner_dm_chat_id,
                                text=receipt,
                                idempotency_key=f"peer-{bind_op}:{mid or ev.get('seq', 0)}",
                                owner=self.owner_label,
                            )
                        else:
                            self.client.send(
                                chat_id=chat_id,
                                text=receipt,
                                reply_to_message_id=mid or None,
                                mention_user_id=soid if ev.get("chat_type") == "group" else None,
                                idempotency_key=f"peer-{bind_op}:{mid or ev.get('seq', 0)}",
                                owner=self.owner_label,
                            )
                        return f"peer_{bind_op}"

        # 3. Maintain per-group human-anchored relay budget (only Bot messages with native `@`)
        if ev_type == "im.message.receive_v1" and ev.get("chat_type") == "group" and chat_id:
            stype = str(ev.get("sender_type") or "").lower()
            soid = str(ev.get("sender_open_id") or "")
            mid = str(ev.get("message_id") or "")
            if stype == "user" and soid in self.owners:
                self.relay_used[chat_id] = 0
                self.relay_notified[chat_id] = False
                self._learn_peers_from_owner_mentions(ev)
            elif stype in {"app", "bot"}:
                # Auto-upgrade trusted peer `cli_...` app_id to this viewer's app-scoped `ou_...` on first @.
                if soid.startswith("ou_") and soid not in self.peers and mid and self.peer_apps:
                    try:
                        ms, mdata = self.client.get_message(mid, timeout=2.0)
                        if ms == 200 and isinstance(mdata, dict):
                            mobj = _unwrap_bridge_message(mdata)
                            sender = mobj.get("sender") if isinstance(mobj.get("sender"), dict) else {}
                            if str(sender.get("sender_type") or "").lower() == "app":
                                cli_id = str(sender.get("id") or "").strip()
                                if cli_id in self.peer_apps:
                                    pname = self.peer_apps[cli_id] or cli_id
                                    self.peers.add(soid)
                                    self._peer_names[soid] = pname
                                    self.unbound_peer_cooldown.clear(peer_open_id=soid)
                                    self._save_trusted_peers()
                                    logger.info("trust_app_upgraded_to_open_id app_id=%s open_id=%s name=%s", cli_id, soid, pname)
                    except Exception as exc:
                        logger.debug("peer app_id upgrade lookup skipped mid=%s err=%s", mid, exc)
                if ev.get("mentions") or []:
                    self.relay_used[chat_id] = self.relay_used.get(chat_id, 0) + 1

        # 3. Canonical 4-step L1 evaluation BEFORE any OK reaction
        verdict = evaluate_inbound_event(
            ev,
            owner_open_ids=self.owners,
            trusted_peer_open_ids=self.peers,
            relay_used=self.relay_used.get(chat_id, 0),
            relay_limit=self.relay_limit,
        )
        mid = str(ev.get("message_id") or "")
        act = str(verdict["action"])

        if act == "ignore":
            if verdict["reason"] in _REMEMBERED_IGNORE_REASONS:
                self.recent_decisions.append({"reason": verdict["reason"], "at": time.time()})
            if verdict["reason"] == "untrusted_peer_bot":
                peer_oid = str(ev.get("sender_open_id") or "").strip()
                if peer_oid and chat_id and self.unbound_peer_cooldown.should_notify(chat_id, peer_oid):
                    chat_name = self._resolve_chat_name(chat_id)
                    peer_name = self._resolve_unbound_peer_name(ev, peer_oid)
                    self._pending_unbound_events[peer_oid] = (time.monotonic(), dict(ev), peer_name)
                    dm_target = self.owner_dm_chat_id or (sorted(self.owners)[0] if self.owners else "")
                    dm_id_type = "chat_id" if self.owner_dm_chat_id else "open_id"
                    if dm_target:
                        card_sent = False
                        if hasattr(self.client, "send_card") and self.owners:
                            try:
                                spec = build_unbound_peer_decision_card_spec(
                                    self_name=self.name,
                                    chat_id=chat_id,
                                    chat_name=chat_name,
                                    peer_open_id=peer_oid,
                                    peer_name=peer_name,
                                    message_excerpt=str(verdict.get("text") or ""),
                                )
                                cst, _ = self.client.send_card(
                                    chat_id=dm_target,
                                    title=spec["title"],
                                    body=spec["body"],
                                    options=spec["options"],
                                    allowed_users=sorted(self.owners),
                                    template=spec["template"],
                                    receive_id_type=dm_id_type,
                                    idempotency_key=f"unbound-peer-card:{chat_id}:{peer_oid}:{mid or ev.get('seq', 0)}",
                                    owner=self.owner_label,
                                )
                                card_sent = cst < 400
                            except Exception as exc:
                                logger.warning("unbound_peer_card_failed peer=%s err=%s", peer_oid, exc)
                        if not card_sent:
                            notice = format_unbound_peer_notice(
                                peer_open_id=peer_oid,
                                chat_id=chat_id,
                                chat_name=chat_name,
                                peer_name=peer_name,
                                message_excerpt=str(verdict.get("text") or ""),
                                self_name=self.name,
                                supports_card=False,
                            )
                            try:
                                self.client.send(
                                    chat_id=dm_target,
                                    text=notice,
                                    receive_id_type=dm_id_type,
                                    idempotency_key=f"unbound-peer:{chat_id}:{peer_oid}:{mid or ev.get('seq', 0)}",
                                    owner=self.owner_label,
                                )
                            except Exception as exc:
                                logger.warning("unbound_peer_owner_dm_failed peer=%s err=%s", peer_oid, exc)
            return "ignore"

        if act == "status" and mid and chat_id:
            self.client.claim(
                message_id=mid, decision="fast", owner=self.owner_label, reason="human_status", extra=verdict["extra"]
            )
            _, health = self.client.health()
            _, audit = self.client.audit(minutes=60.0, relay_limit=self.relay_limit)
            self.client.send(
                chat_id=chat_id,
                text=format_human_status_reply(health, audit, recent_decisions=list(self.recent_decisions)),
                reply_to_message_id=mid,
                origin_message_id=mid,
                mention_user_id=verdict["extra"].get("reply_mention_user_id"),
                owner=self.owner_label,
            )
            return "status"

        if act == "stop" and chat_id:
            dropped_queued = self.chat_queue.clear(chat_id)
            for qev in dropped_queued:
                qmid = str(qev.get("message_id") or "")
                if qmid:
                    try:
                        self.client.claim(
                            message_id=qmid,
                            decision="silent",
                            owner=self.owner_label,
                            reason="cancelled_by_human_stop",
                        )
                    except Exception:
                        pass
            active_mid = self._active_chat_claim.pop(chat_id, None)
            if active_mid:
                self.inflight_tracker.clear(active_mid)
                self._dispatched_turns.pop(active_mid, None)
            _, cancel_res = self.client.cancel_claims(chat_id=chat_id, owner=self.owner_label, reason="human_stop")
            cnt = int((cancel_res or {}).get("cancelled_count") or 0)
            stop_targeted_self = bool((verdict.get("extra") or {}).get("stop_targeted_self", True))
            if cnt > 0 or stop_targeted_self or str(ev.get("chat_type") or "") != "group":
                done = (
                    f"好的，已停下手头的任务（取消了 {cnt} 项未完成的工作）。需要继续时重新 @我 即可。"
                    if cnt
                    else "好的，我这边目前没有在跑的任务。"
                )
                self.client.send(
                    chat_id=chat_id,
                    text=done,
                    reply_to_message_id=mid or None,
                    idempotency_key=f"stop-ack:{mid or ev.get('seq', 0)}",
                    owner=self.owner_label,
                )
            return "stop"

        if act == "help" and mid and chat_id:
            self.client.claim(
                message_id=mid, decision="fast", owner=self.owner_label, reason="human_help", extra=verdict["extra"]
            )
            self.client.send(
                chat_id=chat_id,
                text=build_help_text(self.name, relay_limit=self.relay_limit),
                reply_to_message_id=mid,
                origin_message_id=mid,
                mention_user_id=verdict["extra"].get("reply_mention_user_id"),
                owner=self.owner_label,
            )
            return "help"

        if act == "intro" and mid and chat_id:
            self.client.claim(
                message_id=mid, decision="fast", owner=self.owner_label, reason="intro_query", extra=verdict["extra"]
            )
            peer_names = list(self._peer_names.values())
            if ev.get("chat_type") == "group":
                try:
                    pc, pd = self.client.list_chat_peers(chat_id=chat_id, page_size=50, max_pages=1)
                    if pc == 200 and pd.get("ok"):
                        for b in pd.get("discovered_bots") or []:
                            if isinstance(b, dict) and b.get("display_name"):
                                peer_names.append(str(b["display_name"]))
                except Exception:
                    pass
            intro_text = build_group_welcome_text(
                self.name,
                discovered_bot_names=peer_names,
                runtime_env=self.runtime_env,
                responsibilities=self.responsibilities,
            )
            self.client.send(
                chat_id=chat_id,
                text=intro_text,
                reply_to_message_id=mid,
                origin_message_id=mid,
                mention_user_id=verdict["extra"].get("reply_mention_user_id"),
                owner=self.owner_label,
            )
            return "intro"

        if act in {"silent", "blocked"} and mid:
            # Strictly NO OK / Typing reaction on silent or blocked!
            self.client.claim(
                message_id=mid,
                decision=verdict["claim_decision"],
                owner=self.owner_label,
                reason=verdict["reason"],
                extra=verdict["extra"],
            )
            if act == "silent":
                self._try_react(mid, SILENT_ACK_EMOJI)
            if act == "blocked" and chat_id and not self.relay_notified.get(chat_id):
                self.relay_notified[chat_id] = True
                self.client.send(
                    chat_id=chat_id,
                    text=(
                        f"这一轮机器人之间的自动接力已达 {self.relay_limit} 次上限，为防止刷屏先暂停了。"
                        "想继续的话，直接回复一句话或重新 @我 即可。（无需回复）"
                    ),
                    idempotency_key=f"relay-cap:{chat_id}:{mid}",
                    owner=self.owner_label,
                )
            return act

        if act == "accept" and mid:
            if (
                str(ev.get("sender_type") or "").lower() == "user"
                and str(ev.get("sender_open_id") or "") in self.owners
            ):
                rt_matched, rt_topic = detect_roundtable_request(str(verdict.get("text") or ""))
                if rt_matched:
                    rt_res = self._start_roundtable_proposal(ev, rt_topic)
                    if rt_res is not None:
                        return rt_res
            # Per-chat single-flight queue: if this chat already has an active open turn,
            # queue follow-ups cleanly instead of spawning competing stale claims (cross-chat stays parallel).
            if self._is_chat_busy(chat_id):
                ok_q, qlen = self.chat_queue.enqueue(chat_id, ev)
                if not ok_q:
                    try:
                        self.client.claim(
                            message_id=mid,
                            decision="silent",
                            owner=self.owner_label,
                            reason="chat_queue_overflow",
                        )
                    except Exception:
                        pass
                    self.client.send(
                        chat_id=chat_id,
                        text=f"当前会话待处理追问已达队列上限（{self.chat_queue.max_pending} 条），请等当前任务完成后再发，或发送「停止」取消。",
                        reply_to_message_id=mid,
                        idempotency_key=f"queue-overflow:{mid}",
                        owner=self.owner_label,
                    )
                    return "queue_overflow"
                if verdict.get("should_react_ok"):
                    self._try_react(mid, "OK")
                active_mid = self._active_chat_claim.get(chat_id) or ""
                if active_mid and active_mid not in self._chat_queued_notified:
                    self._chat_queued_notified.add(active_mid)
                    try:
                        self.client.send(
                            chat_id=chat_id,
                            text="上一条还在处理中，这条追问已排在后面，处理完后会自动合并回复。（无需回复）",
                            reply_to_message_id=mid,
                            idempotency_key=f"queued-notice:{active_mid}",
                            owner=self.owner_label,
                        )
                    except Exception as exc:
                        logger.debug("queued notice skipped: %s", exc)
                return "queued"

            # Single-channel default: unless `on_fast_turn` was explicitly opted in, route ALL
            # accepted turns to `on_turn` (with claim decision `escalated` so watchdog covers it).
            dual_path_enabled = callable(self.on_fast_turn)
            initial_decision = str(verdict.get("claim_decision") or "escalated") if dual_path_enabled else "escalated"
            claim_ts = self._clock()
            c_code, _ = self.client.claim(
                message_id=mid,
                decision=initial_decision,
                owner=self.owner_label,
                reason=verdict["reason"],
                extra=verdict["extra"],
            )
            if c_code != 201:
                return "duplicate"
            if verdict.get("should_react_ok"):
                self._try_react(mid, "OK")

            buf = self.fallback_buffers.setdefault(chat_id, deque(maxlen=20))
            turn_ctx = collect_turn_context(
                self.client,
                ev,
                owners=self.owners,
                bot_app_id=self.bot_app_id,
                bot_open_id=self.bot_open_id,
                fallback_buffer=list(buf),
                context_file=self.context_file,
                timeout=self.context_timeout,
            )
            if coalesced_backfill:
                turn_ctx["coalesced_backfill"] = coalesced_backfill
            buf.append({
                "role": sender_role_tag(
                    str(ev.get("sender_type") or ""),
                    str(ev.get("sender_open_id") or ""),
                    owners=self.owners,
                    bot_app_id=self.bot_app_id,
                    bot_open_id=self.bot_open_id,
                ),
                "message_id": mid,
                "text": truncate_head_tail(verdict["text"]),
            })

            if not dual_path_enabled:
                dispatch_ts = self._clock()
                self.inflight_tracker.mark_dispatched(
                    mid,
                    chat_id=chat_id,
                    chat_type=str(ev.get("chat_type") or "p2p"),
                    attempt=1,
                    now=dispatch_ts,
                )
                self._merge_timings(
                    mid,
                    {
                        "event_at": ev.get("received_at"),
                        "claim_at": claim_ts,
                        "dispatch_at": dispatch_ts,
                    },
                )
                self._dispatched_turns[mid] = (ev, verdict, turn_ctx)
                if self.enable_chat_serial_queue and chat_id:
                    self._active_chat_claim[chat_id] = mid
                self.on_turn(self.client, ev, verdict, turn_ctx)
                if self.auto_done:
                    self._try_react(mid, "DONE")
                # If on_turn finished synchronously (claim already completed/cancelled), release slot immediately.
                if self.enable_chat_serial_queue and chat_id and hasattr(self.client, "get_claim"):
                    try:
                        gst, gdata = self.client.get_claim(mid)
                        if gst == 200 and isinstance(gdata, dict):
                            gcl = gdata.get("claim") if isinstance(gdata.get("claim"), dict) else gdata
                            if gcl.get("state") in {"completed", "cancelled"}:
                                self.complete_chat_turn(chat_id, message_id=mid)
                    except Exception:
                        pass
                return "accept"

            route = initial_decision
            if callable(self.classify_turn):
                chosen = str(self.classify_turn(ev, verdict, turn_ctx) or "").strip().lower()
                if chosen in {"fast", "escalated"}:
                    route = chosen
            if route == "escalated" and initial_decision == "fast":
                try:
                    self.client.claim(
                        message_id=mid,
                        decision="escalated",
                        owner=self.owner_label,
                        reason="host_classifier_escalated",
                        extra=verdict["extra"],
                        allow_escalate_from="fast",
                    )
                except Exception as exc:
                    logger.debug("claim escalation skipped: %s", exc)

            if route == "fast":
                assert self.on_fast_turn is not None
                self.on_fast_turn(self.client, ev, verdict, turn_ctx)
                self._try_react(mid, "DONE")
                return "accept_fast"

            self.on_turn(self.client, ev, verdict, turn_ctx)
            if self.auto_done:
                self._try_react(mid, "DONE")
            return "accept_escalated"

        return act

    def run_watchdog_once(self, *, now: float | None = None) -> None:
        ts = self._clock() if now is None else float(now)
        self._write_heartbeat(clean_shutdown=False, now=ts)
        now_mono = time.monotonic()
        for cid, win in list(self._trust_windows.items()):
            if now_mono > win[1]:
                self._trust_windows.pop(cid, None)
                self._last_trust_sweep.pop(cid, None)
                continue
            if now_mono - self._last_trust_sweep.get(cid, 0.0) >= 8.0:
                self._last_trust_sweep[cid] = now_mono
                self.sweep_trust_window(cid)
        # Reconcile active per-chat claims: if completed/cancelled on Bridge, drain queued follow-ups.
        if self.enable_chat_serial_queue and hasattr(self.client, "get_claim"):
            for cid, active_mid in list(self._active_chat_claim.items()):
                try:
                    gst, gdata = self.client.get_claim(active_mid)
                    if gst == 200 and isinstance(gdata, dict):
                        gcl = gdata.get("claim") if isinstance(gdata.get("claim"), dict) else gdata
                        if gcl.get("state") in {"completed", "cancelled"}:
                            self.complete_chat_turn(cid, message_id=active_mid, now=ts)
                except Exception:
                    pass

        # Tiered watchdog for `open/escalated` claims ONLY (NEVER touches `waiting` claims!).
        sc, sd = self.client.list_claims(state="open", decision="escalated")
        if sc == 200:
            for cl in sd.get("claims") or []:
                cmid = str(cl.get("message_id") or "")
                if not cmid:
                    continue
                created_at = cl.get("created_at")
                age = max(0.0, ts - float(created_at)) if isinstance(created_at, (int, float)) else 0.0
                extra = cl.get("extra") if isinstance(cl.get("extra"), dict) else {}
                origin_chat = str(extra.get("chat_id") or "").strip()
                origin_chat_type = str(extra.get("chat_type") or "").strip()

                ev_info = self.inflight_tracker.evaluate(
                    cmid,
                    now=ts,
                    redispatch_seconds=self.stale_redispatch_seconds,
                    heartbeat_timeout=self.worker_heartbeat_timeout_seconds,
                )

                # Tier 1: Auto-redispatch (default 120s unstarted OR 60s heartbeat timeout), capped at max_redispatch_attempts.
                redispatch_count = int(ev_info.get("redispatch_count", max(0, int(ev_info.get("attempt", 1)) - 1)))
                should_redispatch = (
                    cmid not in self._stale_alerted
                    and ev_info["needs_redispatch"]
                    and (
                        ev_info["reason"] == "worker_heartbeat_timeout"
                        or age >= self.stale_redispatch_seconds
                    )
                    and redispatch_count < self.max_redispatch_attempts
                )
                if should_redispatch:
                    next_attempt = max(1, int(ev_info.get("attempt", 1))) + 1
                    next_redispatch_count = redispatch_count + 1
                    remaining_redispatches = max(0, self.max_redispatch_attempts - next_redispatch_count)
                    self.inflight_tracker.mark_dispatched(
                        cmid,
                        chat_id=origin_chat,
                        chat_type=origin_chat_type or "p2p",
                        attempt=next_attempt,
                        now=ts,
                        meta={
                            "redispatch_reason": ev_info["reason"],
                            "redispatch_count": next_redispatch_count,
                        },
                    )
                    self._merge_timings(
                        cmid,
                        {
                            "last_redispatch_at": ts,
                            "redispatch_count": next_redispatch_count,
                        },
                    )
                    callback_info = {
                        **ev_info,
                        "attempt": next_attempt,
                        "redispatch_count": next_redispatch_count,
                        "remaining_redispatches": remaining_redispatches,
                    }
                    logger.warning(
                        "auto-redispatching stale claim mid=%s redispatch=%s/%s remaining=%s attempt=%s reason=%s",
                        cmid,
                        next_redispatch_count,
                        self.max_redispatch_attempts,
                        remaining_redispatches,
                        next_attempt,
                        ev_info["reason"],
                    )
                    if callable(self.on_stale_claim):
                        try:
                            self.on_stale_claim(cl, "redispatch", callback_info)
                        except Exception as exc:
                            logger.warning("on_stale_claim(redispatch) failed for %s: %s", cmid, exc)
                    elif cmid in self._dispatched_turns:
                        try:
                            self.on_turn(self.client, *self._dispatched_turns[cmid])
                        except Exception as exc:
                            logger.warning("default auto-redispatch failed for %s: %s", cmid, exc)

                # Tier 2: 30s (default) progress notice strictly in originating chat (origin-return, idempotent, no claim completion).
                if age >= self.escalated_notice_seconds and cmid not in self._escalated_notified and origin_chat:
                    self._escalated_notified.add(cmid)
                    wait_sec = int(age)
                    try:
                        send_res = self.client.send(
                            chat_id=origin_chat,
                            text=f"这条消息还在排队/处理中（已等待约 {wait_sec} 秒），请不用重复发；如需取消直接回「停止」即可。（无需回复）",
                            reply_to_message_id=cmid,
                            idempotency_key=f"escalated-progress:{cmid}",
                            owner=self.owner_label,
                        )
                        send_st, send_data = (
                            send_res if isinstance(send_res, tuple) and len(send_res) == 2 else (200, send_res)
                        )
                        if int(send_st) < 400 and (not isinstance(send_data, dict) or send_data.get("ok", True) is not False):
                            logger.info(
                                "escalated progress notice sent mid=%s chat_id=%s wait_sec=%s",
                                cmid, origin_chat, wait_sec,
                            )
                            self._merge_claim_extra(
                                cmid,
                                {
                                    "progress_notice": {
                                        "sent": True,
                                        "kind": "escalated",
                                        "sent_at": ts,
                                        "wait_sec": wait_sec,
                                        "chat_id": origin_chat,
                                        "message_ids": list(send_data.get("message_ids") or [])
                                        if isinstance(send_data, dict)
                                        else [],
                                    }
                                },
                            )
                        else:
                            err_msg = f"HTTP {send_st}: {send_data}"[:300]
                            logger.warning(
                                "escalated progress notice failed mid=%s chat_id=%s err=%s",
                                cmid, origin_chat, err_msg,
                            )
                            self._merge_claim_extra(
                                cmid,
                                {
                                    "progress_notice": {
                                        "sent": False,
                                        "kind": "escalated",
                                        "failed_at": ts,
                                        "wait_sec": wait_sec,
                                        "chat_id": origin_chat,
                                        "error": err_msg,
                                    }
                                },
                            )
                    except Exception as exc:
                        err_msg = str(exc)[:300]
                        logger.warning(
                            "escalated progress notice error mid=%s chat_id=%s err=%s",
                            cmid, origin_chat, err_msg,
                        )
                        self._merge_claim_extra(
                            cmid,
                            {
                                "progress_notice": {
                                    "sent": False,
                                    "kind": "escalated",
                                    "failed_at": ts,
                                    "wait_sec": wait_sec,
                                    "chat_id": origin_chat,
                                    "error": err_msg,
                                }
                            },
                        )

                # Tier 3: 180s stale alert (deduped if origin_chat IS already the owner DM and 90s notice was sent).
                if age >= self.stale_alert_seconds and cmid not in self._stale_alerted:
                    self._stale_alerted.add(cmid)
                    self.inflight_tracker.mark_stalled(cmid, reason=ev_info["reason"] or "stale_timeout", now=ts)
                    logger.warning("stale escalated claim alert mid=%s age=%ss reason=%s", cmid, int(age), ev_info["reason"])
                    if callable(self.on_stale_claim):
                        try:
                            self.on_stale_claim(cl, "alert", ev_info)
                        except Exception as exc:
                            logger.warning("on_stale_claim(alert) failed for %s: %s", cmid, exc)
                    origin_is_owner_dm = (
                        origin_chat_type == "p2p"
                        or (bool(self.owner_dm_chat_id) and origin_chat == self.owner_dm_chat_id)
                    )
                    if not (origin_is_owner_dm and cmid in self._escalated_notified):
                        dm_target = self.owner_dm_chat_id or (sorted(self.owners)[0] if self.owners else "")
                        dm_id_type = "chat_id" if self.owner_dm_chat_id else "open_id"
                        if dm_target:
                            chat_label = self._resolve_chat_name(origin_chat) if origin_chat else None
                            chat_display = f"{chat_label} ({origin_chat})" if chat_label else (origin_chat or "未知")
                            try:
                                self.client.send(
                                    chat_id=dm_target,
                                    text=(
                                        f"告警：{self.name} 有一条已接单消息滞留超过 {int(age)} 秒仍未回复"
                                        f"（会话：{chat_display}，消息：{cmid}，原因：{ev_info['reason'] or 'worker_stalled'}），"
                                        "已自动释放该会话队列锁避免阻塞后续消息；请检查本机 worker 唤醒通道。"
                                    ),
                                    receive_id_type=dm_id_type,
                                    idempotency_key=f"stale-alert:{cmid}",
                                    owner=self.owner_label,
                                )
                            except Exception as exc:
                                logger.warning("stale alert owner DM failed mid=%s err=%s", cmid, exc)
                    # Unblock per-chat single-flight queue so one stalled worker never deadlocks the whole chat.
                    if self.enable_chat_serial_queue and origin_chat and self._active_chat_claim.get(origin_chat) == cmid:
                        self._active_chat_claim.pop(origin_chat, None)
                        self._dispatched_turns.pop(cmid, None)
                        self._chat_queued_notified.discard(cmid)
                        queued = self.chat_queue.drain(origin_chat, now=ts)
                        if queued:
                            self._dispatch_queued_followups(origin_chat, queued)
        if self.enable_waiting_notice:
            ac, ad = self.client.list_claims(state="waiting")
            if ac == 200:
                for cl in ad.get("claims") or []:
                    cmid = str(cl.get("message_id") or "")
                    if not cmid or cmid in self._waiting_notified:
                        continue
                    since = cl.get("updated_at") or cl.get("created_at")
                    if not isinstance(since, (int, float)) or (ts - float(since)) < self.waiting_notice_seconds:
                        continue
                    extra = cl.get("extra") if isinstance(cl.get("extra"), dict) else {}
                    origin_chat = str(extra.get("chat_id") or "").strip()
                    if not origin_chat:
                        continue
                    # Strict origin-return: notify ONLY in the originating chat (DM never leaks to group!).
                    self._waiting_notified.add(cmid)
                    wait_sec = int(ts - float(since))
                    try:
                        send_res = self.client.send(
                            chat_id=origin_chat,
                            text=f"还在等同伴回复（已等待约 {wait_sec} 秒），请不用重复发；如需取消直接回「停止」即可。（无需回复）",
                            reply_to_message_id=cmid,
                            idempotency_key=f"waiting-notice:{cmid}",
                            owner=self.owner_label,
                        )
                        send_st, send_data = (
                            send_res if isinstance(send_res, tuple) and len(send_res) == 2 else (200, send_res)
                        )
                        if int(send_st) < 400 and (not isinstance(send_data, dict) or send_data.get("ok", True) is not False):
                            logger.info(
                                "waiting progress notice sent mid=%s chat_id=%s wait_sec=%s",
                                cmid, origin_chat, wait_sec,
                            )
                            self._merge_claim_extra(
                                cmid,
                                {
                                    "progress_notice": {
                                        "sent": True,
                                        "kind": "waiting",
                                        "sent_at": ts,
                                        "wait_sec": wait_sec,
                                        "chat_id": origin_chat,
                                        "message_ids": list(send_data.get("message_ids") or [])
                                        if isinstance(send_data, dict)
                                        else [],
                                    }
                                },
                            )
                        else:
                            err_msg = f"HTTP {send_st}: {send_data}"[:300]
                            logger.warning(
                                "waiting progress notice failed mid=%s chat_id=%s err=%s",
                                cmid, origin_chat, err_msg,
                            )
                            self._merge_claim_extra(
                                cmid,
                                {
                                    "progress_notice": {
                                        "sent": False,
                                        "kind": "waiting",
                                        "failed_at": ts,
                                        "wait_sec": wait_sec,
                                        "chat_id": origin_chat,
                                        "error": err_msg,
                                    }
                                },
                            )
                    except Exception as exc:
                        err_msg = str(exc)[:300]
                        logger.warning(
                            "waiting progress notice error mid=%s chat_id=%s err=%s",
                            cmid, origin_chat, err_msg,
                        )
                        self._merge_claim_extra(
                            cmid,
                            {
                                "progress_notice": {
                                    "sent": False,
                                    "kind": "waiting",
                                    "failed_at": ts,
                                    "wait_sec": wait_sec,
                                    "chat_id": origin_chat,
                                    "error": err_msg,
                                }
                            },
                        )
        wc, wd = self.client.list_claims(state="waiting", expired=True)
        if wc == 200:
            for cl in wd.get("claims") or []:
                logger.warning("expired waiting claim detected (check GET /messages before retry): %s", cl["message_id"])

    def process_event_batch(self, events: list[dict[str, Any]]) -> list[str]:
        """Process a batch of Bridge events, coalescing consecutive backfilled messages per (chat, sender) into one turn."""
        outcomes: list[str] = []
        for item in coalesce_backfill_events(events):
            if item["kind"] == "single":
                outcomes.append(self.process_event(item["event"]))
                continue

            run_events = list(item["superseded"]) + [item["anchor"]]
            eligible: list[dict[str, Any]] = []
            for ev in run_events:
                cid = str(ev.get("chat_id") or "")
                verdict = evaluate_inbound_event(
                    ev,
                    owner_open_ids=self.owners,
                    trusted_peer_open_ids=self.peers,
                    relay_used=self.relay_used.get(cid, 0),
                    relay_limit=self.relay_limit,
                )
                if verdict["action"] == "accept":
                    eligible.append(ev)
                else:
                    outcomes.append(self.process_event(ev))

            if not eligible:
                continue
            if len(eligible) == 1:
                outcomes.append(self.process_event(eligible[0]))
                continue

            anchor = eligible[-1]
            anchor_mid = str(anchor.get("message_id") or "")
            superseded_mids: list[str] = []
            for sup in eligible[:-1]:
                sup_mid = str(sup.get("message_id") or "")
                if sup_mid:
                    superseded_mids.append(sup_mid)
                    try:
                        self.client.claim(
                            message_id=sup_mid,
                            decision="silent",
                            owner=self.owner_label,
                            reason=f"backfill_coalesced_into:{anchor_mid}",
                        )
                    except Exception as exc:
                        logger.debug("backfill silent claim skipped for %s: %s", sup_mid, exc)
                outcomes.append("backfill_coalesced")

            re_coalesced = coalesce_backfill_events(eligible)
            summary = (
                re_coalesced[0]["summary"]
                if re_coalesced and re_coalesced[0].get("kind") == "coalesced"
                else item["summary"]
            )
            outcomes.append(
                self.process_event(
                    anchor,
                    coalesced_backfill={
                        "count": len(eligible),
                        "superseded_message_ids": superseded_mids,
                        "anchor_message_id": anchor_mid,
                        "summary": summary,
                    },
                )
            )
        return outcomes

    def run_forever(self) -> int:
        last_watchdog_at = 0.0
        stopping = False

        def _stop(*_: Any) -> None:
            nonlocal stopping
            stopping = True

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)
        logger.info("bridge-host started name=%s last_seq=%s", self.name, self.last_seq)
        self.notify_startup()

        try:
            while not stopping:
                try:
                    status, page = self.client.events(since_id=self.last_seq, limit=50, wait_seconds=15.0)
                except Exception as exc:
                    logger.warning("long-poll error: %s (retrying in 3s)", exc)
                    time.sleep(3.0)
                    continue
                if status != 200:
                    logger.warning("bridge /events returned HTTP %s: %s", status, page)
                    time.sleep(3.0)
                    continue
                if page.get("truncated"):
                    logger.warning("event log truncated (oldest_seq=%s > since_id=%s)", page.get("oldest_seq"), self.last_seq)

                evs = list(page.get("events") or [])
                if evs:
                    self.process_event_batch(evs)
                    self.last_seq = int(evs[-1]["seq"])
                    save_last_seq(self.seq_file, self.last_seq)

                now = time.monotonic()
                if now - last_watchdog_at >= 15.0:
                    last_watchdog_at = now
                    self.run_watchdog_once()
        finally:
            self.notify_shutdown()
            if self._owns_client and hasattr(self.client, "close"):
                self.client.close()
        return 0
