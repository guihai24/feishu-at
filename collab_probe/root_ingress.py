"""Root admission invoked only by the authenticated SDK receive callback."""
import json
import logging
import re
import time
from uuid import NAMESPACE_URL, uuid5

from .commands import parse_command
from .protocol import Envelope
from .lifecycle_messages import classify_peer_message, has_peer_message_declaration, is_interim_peer_progress
from .unbound_peer import UnboundPeerCooldown, build_unbound_peer_bind_card

logger = logging.getLogger(__name__)

BOT_HANDSHAKE_RE = re.compile(r"^大家好，我是\s*([^\s（）()]{1,48})（已就绪，无需回复）")


def build_bot_handshake_text(bot_name: str) -> str:
    label = (bot_name or "").strip() or "Agent"
    return f"大家好，我是 {label}（已就绪，无需回复）。"

def _is_closing_ack(text: str) -> bool:
    """Delegate to canonical `l1_rules.is_closing_ack` (single source of truth for L1 & L2)."""
    from .l1_rules import is_closing_ack

    return is_closing_ack(text)


def _collect_interactive_card_lines(node: object, out: list[str]) -> None:
    if isinstance(node, list):
        # Feishu receive_v1 often flattens interactive card elements into 2D rows: [[{tag: text, text: ...}]]
        if node and all(isinstance(item, dict) and item.get("tag") in {"text", "md", "a", "at"} for item in node):
            parts = []
            for item in node:
                tag = item.get("tag")
                if tag in {"text", "md"} and isinstance(item.get("text"), str):
                    parts.append(item["text"])
                elif tag == "a":
                    link_txt = item.get("text") or item.get("href") or ""
                    if isinstance(link_txt, str):
                        parts.append(link_txt)
            line = "".join(parts).strip()
            if line:
                out.append(line)
            return
        for item in node:
            _collect_interactive_card_lines(item, out)
        return
    if not isinstance(node, dict):
        return
    tag = str(node.get("tag") or "").strip().lower()
    if tag in {"markdown", "lark_md", "plain_text"}:
        val = node.get("content") if isinstance(node.get("content"), str) else node.get("text")
        if isinstance(val, str) and val.strip():
            out.append(val.strip())
        return
    if tag in {"text", "md"} and isinstance(node.get("text"), str):
        if node["text"].strip():
            out.append(node["text"].strip())
        return
    if tag == "a":
        link_txt = node.get("text") or node.get("href") or ""
        if isinstance(link_txt, str) and link_txt.strip():
            out.append(link_txt.strip())
        return
    if tag in {"button", "action", "select_static", "overflow", "date_picker", "picker"}:
        return
    for key in ("text", "content", "elements", "fields", "columns", "body", "card"):
        if key in node:
            val = node[key]
            if key == "content" and isinstance(val, str):
                if val.strip():
                    out.append(val.strip())
            else:
                _collect_interactive_card_lines(val, out)


def _extract_interactive_card_text(content: dict, mentions: list[dict]) -> str | None:
    if not isinstance(content, dict):
        return None
    lines: list[str] = []
    title = content.get("title")
    if isinstance(title, str) and title.strip():
        lines.append(title.strip())
    header = content.get("header")
    if isinstance(header, dict):
        ht = header.get("title")
        if isinstance(ht, dict) and isinstance(ht.get("content"), str) and ht["content"].strip():
            lines.append(ht["content"].strip())
        elif isinstance(ht, str) and ht.strip():
            lines.append(ht.strip())
    for key in ("elements", "body", "card"):
        if key in content:
            _collect_interactive_card_lines(content[key], lines)
    deduped: list[str] = []
    for line in lines:
        if line and (not deduped or deduped[-1] != line):
            deduped.append(line)
    text = "\n".join(deduped).strip()
    for m in mentions:
        key = m.get("key")
        if key:
            text = text.replace(key, "")
    return text.strip() or None


def _extract_natural_text(message: dict, mentions: list[dict]) -> str | None:
    msg_type = message.get("message_type")
    if msg_type == "text":
        text = json.loads(message["content"])["text"]
        for m in mentions:
            key = m.get("key")
            if key:
                text = text.replace(key, "")
        return text.strip()
    if msg_type == "post":
        content = json.loads(message["content"])
        post = content.get("zh_cn", content)
        rows = post.get("content") or []
        lines = []
        for row in rows:
            parts = []
            for item in row:
                if item.get("tag") in {"text", "md"} and isinstance(item.get("text"), str):
                    parts.append(item["text"])
                elif item.get("tag") == "a":
                    link_txt = item.get("text") or item.get("href") or ""
                    if isinstance(link_txt, str):
                        parts.append(link_txt)
            line = "".join(parts).strip()
            if line:
                lines.append(line)
        return "\n".join(lines).strip()
    if msg_type == "interactive":
        try:
            content = json.loads(message.get("content") or "{}")
        except (TypeError, ValueError):
            return None
        return _extract_interactive_card_text(content, mentions)
    return None


class RootIngress:
    def __init__(self, runtime, allowed_users, *, allow_dm=False, card_handler=None, card_patcher=None,
                 media_downloader=None, message_fetcher=None, prompt_unauthorized_group: bool = False,
                 max_group_relays: int = 10, group_relay_window_s: float = 0.0,
                 max_event_age_seconds: float | None = 1800.0, clock=time.time):
        self.runtime = runtime
        self.allowed_users = frozenset(allowed_users)
        self.allow_dm = bool(allow_dm)
        self.card_handler = card_handler
        self.card_patcher = card_patcher
        self.media_downloader = media_downloader
        self.message_fetcher = message_fetcher
        self.prompt_unauthorized_group = bool(prompt_unauthorized_group)
        self.max_group_relays = max(1, int(max_group_relays))
        self.group_relay_window_s = float(group_relay_window_s)
        self.max_event_age_seconds = (
            float(max_event_age_seconds)
            if max_event_age_seconds is not None and float(max_event_age_seconds) > 0
            else None
        )
        self.clock = clock
        self._peer_turn_times: dict[tuple[str, str], list[float]] = {}
        self._group_relay_local: dict[str, dict] = {}
        self._unbound_peer_cooldown = UnboundPeerCooldown(clock=clock)
        self.last_drop_reason: str | None = None

    def _is_stale_event(self, message: dict) -> tuple[bool, float | None]:
        """Return (is_stale, age_seconds) when create_time is a real epoch timestamp exceeding max_event_age_seconds."""
        limit = self.max_event_age_seconds
        if limit is None:
            return False, None
        raw_ct = message.get("create_time")
        if raw_ct is None or raw_ct == "":
            return False, None
        try:
            ts = float(raw_ct)
        except (TypeError, ValueError):
            return False, None
        if ts >= 1e11:
            ts = ts / 1000.0
        # Ignore small synthetic test timestamps (< 2001-09-09).
        if ts < 1_000_000_000:
            return False, None
        age = self.clock() - ts
        return (age > limit), age

    def _drop(self, reason: str) -> str:
        self.last_drop_reason = reason
        return "ignored"

    def _reset_group_relay_budget(self, chat_id: str, *, human_message_id: str) -> None:
        hmid = str(human_message_id or "").strip()
        for key in [k for k in self._peer_turn_times if k[0] == chat_id]:
            self._peer_turn_times.pop(key, None)
        shared_ledger = getattr(self.runtime, "shared_ledger", None)
        if shared_ledger is not None:
            try:
                shared_ledger.reset_group_relay_budget(chat_id, human_message_id=hmid)
                return
            except Exception:
                pass
        cur = self._group_relay_local.get(chat_id)
        if cur is not None and hmid and cur.get("last_human_message_id") == hmid:
            return
        self._group_relay_local[chat_id] = {
            "count": 0,
            "events": set(),
            "last_human_message_id": hmid,
            "notified": False,
        }

    def _peek_group_relay_budget(self, chat_id: str, *, source_message_id: str | None = None) -> tuple[bool, int]:
        mid = (source_message_id or "").strip()
        shared_ledger = getattr(self.runtime, "shared_ledger", None)
        if shared_ledger is not None and hasattr(shared_ledger, "peek_group_relay_budget"):
            try:
                return shared_ledger.peek_group_relay_budget(
                    chat_id, max_relays=self.max_group_relays, source_message_id=mid
                )
            except Exception:
                pass
        cur = self._group_relay_local.get(chat_id)
        if cur is None:
            return True, 0
        if mid and mid in cur["events"]:
            return True, cur["count"]
        return cur["count"] < self.max_group_relays, cur["count"]

    def _consume_group_relay_budget(self, chat_id: str, *, source_message_id: str | None = None) -> bool:
        mid = (source_message_id or "").strip()
        shared_ledger = getattr(self.runtime, "shared_ledger", None)
        if shared_ledger is not None:
            try:
                allowed, count = shared_ledger.consume_group_relay_budget(
                    chat_id,
                    max_relays=self.max_group_relays,
                    window_s=self.group_relay_window_s,
                    source_message_id=mid,
                )
                if not allowed:
                    logger.warning(
                        "group_relay_budget_exhausted chat_id=%s count=%s max=%s",
                        chat_id, count, self.max_group_relays,
                    )
                return allowed
            except Exception:
                pass
        cur = self._group_relay_local.setdefault(
            chat_id, {"count": 0, "events": set(), "last_human_message_id": "", "notified": False}
        )
        if mid and mid in cur["events"]:
            return True
        if cur["count"] >= self.max_group_relays:
            logger.warning(
                "group_relay_budget_exhausted chat_id=%s count=%s max=%s",
                chat_id, cur["count"], self.max_group_relays,
            )
            return False
        cur["count"] += 1
        if mid:
            cur["events"].add(mid)
        return True

    def _emit_relay_exhausted_notice_once(self, chat_id: str, *, trigger_message_id: str) -> None:
        """Emit at most one non-@ group pause notice per human cycle when relay cap is hit."""
        should_notify = False
        shared_ledger = getattr(self.runtime, "shared_ledger", None)
        if shared_ledger is not None and hasattr(shared_ledger, "claim_relay_exhausted_notice"):
            try:
                should_notify = bool(shared_ledger.claim_relay_exhausted_notice(chat_id))
            except Exception:
                should_notify = False
        else:
            cur = self._group_relay_local.setdefault(
                chat_id, {"count": 0, "events": set(), "last_human_message_id": "", "notified": False}
            )
            if not cur["notified"]:
                cur["notified"] = True
                should_notify = True
        if not should_notify:
            return
        sender = getattr(self.runtime, "sender", None)
        if sender is None:
            return
        try:
            from .feishu_format import build_human_reply_post
            from .transport import Outgoing

            notice = (
                f"本轮群内自动协作接力已达上限（{self.max_group_relays} 轮），"
                "已暂停自动响应以防循环；请群成员发言后自动重置继续（无需回复）。"
            )
            content = build_human_reply_post(notice, mention_user_id=None)
            msg_uuid = str(uuid5(NAMESPACE_URL, f"fac-relay-cap:{chat_id}:{trigger_message_id}"))
            sender.send(Outgoing(self.runtime.endpoint.app_id, chat_id, None, msg_uuid, content))
        except Exception:
            logger.debug("relay exhausted notice send failed chat_id=%s", chat_id, exc_info=True)

    def handle_bot_added(self, raw) -> str:
        """Handle `im.chat.member.bot.added_v1`: publish to shared roster and send one 4-element no-reply welcome."""
        try:
            endpoint = self.runtime.endpoint
            header = raw.get("header") or {}
            event = raw.get("event") or {}
            if header.get("app_id") != endpoint.app_id or header.get("event_type") != "im.chat.member.bot.added_v1":
                return "ignored"
            chat_id = event.get("chat_id")
            if not isinstance(chat_id, str) or not chat_id:
                return "ignored"
            from .l1_rules import bot_welcome_idempotency_key, build_group_welcome_text

            dedup_scope = f"{endpoint.app_id}:{chat_id}"
            window_key = bot_welcome_idempotency_key(chat_id, now=self.clock())
            dedup_id = f"{endpoint.app_id}:{window_key}"
            with self.runtime.ledger.transaction():
                if self.runtime.ledger.has_message_receipt(dedup_scope, dedup_id):
                    return "duplicate"
                inserted = self.runtime.ledger.db.execute(
                    "INSERT OR IGNORE INTO receipts(scope, message, event, payload) VALUES (?, ?, ?, ?)",
                    (dedup_scope, dedup_id, header.get("event_id") or dedup_id, json.dumps({"kind": "bot_added", "chat_id": chat_id})),
                ).rowcount == 1
                if not inserted:
                    return "duplicate"
            if hasattr(self.runtime, "sync_shared_roster"):
                self.runtime.sync_shared_roster(extra_chat_id=chat_id)
            bot_name = (
                self.runtime._bot_display_name()
                if hasattr(self.runtime, "_bot_display_name")
                else endpoint.agent
            )
            peer_names: list[str] = []
            scanner = getattr(self.runtime, "group_history_scanner", None)
            if callable(scanner):
                try:
                    found = scanner(chat_id)
                    if isinstance(found, list):
                        for item in found:
                            if isinstance(item, dict):
                                nm = item.get("display_name")
                                if isinstance(nm, str) and nm.strip():
                                    peer_names.append(nm.strip())
                except Exception:
                    pass
            try:
                self_alias = endpoint.agent
                for row in self.runtime.ledger.list_team_bindings(active_only=True):
                    if row.get("alias") == self_alias:
                        continue
                    nm = (row.get("display_name") or row.get("alias") or "").strip()
                    if nm:
                        peer_names.append(nm)
            except Exception:
                pass
            from .feishu_format import build_human_reply_post
            from .transport import Outgoing
            from .l1_rules import DEFAULT_ROLE_GATEWAY
            from .node_profile import ENGINE_PROFILES
            import platform as _platform

            engine_key = str(getattr(endpoint, "engine", "") or "").strip().lower()
            eng_label, eng_caps = ENGINE_PROFILES.get(engine_key, ("L2 网关", DEFAULT_ROLE_GATEWAY))
            sys_name = _platform.system()
            host_kind = "macOS 本地" if sys_name == "Darwin" else ("Linux 服务器" if sys_name == "Linux" else (sys_name or "本机"))
            welcome_text = build_group_welcome_text(
                bot_name,
                discovered_bot_names=peer_names,
                runtime_env=f"{eng_label} · {host_kind}",
                responsibilities=eng_caps,
                team_command_hint=True,
            )
            content = build_human_reply_post(welcome_text, mention_user_id=None)
            msg_uuid = str(uuid5(NAMESPACE_URL, f"fac-handshake:{endpoint.app_id}:{window_key}"))
            self.runtime.sender.send(
                Outgoing(endpoint.app_id, chat_id, None, msg_uuid, content)
            )
            return "handshake_sent"
        except Exception:
            logger.exception("handle_bot_added failed")
            return "error"

    def _allow_peer_turn(self, chat_id: str, peer_alias: str, *, max_turns: int = 4, window_s: float = 20.0) -> bool:
        now = time.monotonic()
        key = (chat_id, peer_alias)
        recent = [t for t in self._peer_turn_times.get(key, []) if now - t < window_s]
        if len(recent) >= max_turns:
            self._peer_turn_times[key] = recent
            logger.warning("peer_rate_limit_dropped chat_id=%s peer=%s max=%s window_s=%s", chat_id, peer_alias, max_turns, window_s)
            return False
        recent.append(now)
        self._peer_turn_times[key] = recent
        return True

    def _handle_natural_bot_message(self, raw) -> str | None:
        """Handle natural-language group messages from bound peer bots (silent reply match or peer task)."""
        if not getattr(getattr(self.runtime, "coordinator", None), "natural_collab", False):
            return None
        endpoint = self.runtime.endpoint
        header, event = raw["header"], raw["event"]
        if header.get("app_id") != endpoint.app_id or header.get("event_type") != "im.message.receive_v1":
            return None
        sender, message = event["sender"], event["message"]
        if sender.get("sender_type") not in {"bot", "app"}:
            return None
        chat_id = message.get("chat_id")
        if (message.get("chat_type") or "group") != "group" or not isinstance(chat_id, str) or not chat_id:
            return "ignored"
        chat_authorized = (
            self.runtime.is_chat_authorized(chat_id)
            if hasattr(self.runtime, "is_chat_authorized")
            else chat_id == endpoint.chat_id
        )
        if not chat_authorized:
            return "ignored"
        self_oid = endpoint.bindings.get(endpoint.agent)
        sender_oid = (sender.get("sender_id") or {}).get("open_id")
        if not sender_oid or sender_oid == self_oid:
            return "ignored"
        peer_alias = next(
            (alias for alias, oid in endpoint.bindings.items() if oid == sender_oid and alias != endpoint.agent),
            None,
        )
        if peer_alias is None:
            mentions = message.get("mentions") or []
            mentions_self = any((m.get("id") or {}).get("open_id") == self_oid for m in mentions)
            if mentions_self and self._unbound_peer_cooldown.should_notify(chat_id, sender_oid):
                clean_excerpt = _extract_natural_text(message, mentions) or ""
                owner_oid = next(iter(sorted(self.allowed_users)), "")
                card = build_unbound_peer_bind_card(
                    self_agent=endpoint.agent,
                    chat_id=chat_id,
                    peer_open_id=sender_oid,
                    peer_name=None,
                    message_excerpt=clean_excerpt,
                    owner_open_id=owner_oid,
                )
                notifier = getattr(self.runtime, "unbound_peer_notifier", None)
                if callable(notifier):
                    try:
                        notifier(owner_oid, card, chat_id, sender_oid, clean_excerpt)
                    except Exception:
                        pass
                elif owner_oid and callable(getattr(self.runtime, "team_card_sender", None)):
                    try:
                        self.runtime.team_card_sender(owner_oid, card, receive_id_type="open_id")
                    except TypeError:
                        try:
                            self.runtime.team_card_sender(chat_id, card)
                        except Exception:
                            pass
                    except Exception:
                        pass
            return self._drop("ignored:unbound_peer")

        mentions = message.get("mentions") or []
        clean_text = _extract_natural_text(message, mentions)
        if not clean_text:
            return self._drop("ignored:empty_text")

        msg_scope = f"{endpoint.app_id}:{chat_id}"
        msg_id = message["message_id"]
        if hasattr(self.runtime.ledger, "has_message_receipt") and self.runtime.ledger.has_message_receipt(msg_scope, msg_id):
            return self._drop("ignored:duplicate")
        parent_id = message.get("parent_id") or None
        mentions_self = any((m.get("id") or {}).get("open_id") == self_oid for m in mentions)
        reply_kind = classify_peer_message(clean_text)

        # 1) First check if this peer bot is replying to an open child task we dispatched to it!
        #    When shared_ledger is active, enforce strict fail-closed attribution:
        #    parent_id -> explicit short task_id -> unmatched (NEVER guesses latest task!).
        shared_ledger = getattr(self.runtime, "shared_ledger", None)
        if shared_ledger is not None:
            attribution = dict(
                chat_id=chat_id, from_bot=endpoint.app_id, to_agent=peer_alias,
                to_bot=endpoint.app_bindings.get(peer_alias, ""),
                parent_id=parent_id, text=clean_text,
                reply_message_id=message["message_id"], sender_open_id=sender_oid,
            )
            with shared_ledger.reply_guard(**attribution):
                effective_kind = reply_kind
                if (
                    effective_kind is None
                    and getattr(self.runtime.coordinator, "quiet_protocol", False)
                    and parent_id
                    and hasattr(shared_ledger, "has_matching_parent_dispatch")
                    and shared_ledger.has_matching_parent_dispatch(
                        chat_id=chat_id,
                        from_bot=endpoint.app_id,
                        to_agent=peer_alias,
                        parent_id=parent_id,
                        to_bot=endpoint.app_bindings.get(peer_alias, ""),
                    )
                ):
                    effective_kind = "running" if is_interim_peer_progress(clean_text) else "result"
                if effective_kind in {"result", "failed"}:
                    matched = shared_ledger.match_reply(**attribution, reply_kind=effective_kind)
                else:
                    progress = shared_ledger.record_peer_progress(**attribution, kind=effective_kind, body=clean_text)
                    if progress is not None:
                        return "progress"
                    matched = None
                if matched is not None and matched.get("local_child_id"):
                    child_row = self.runtime.ledger.db.execute(
                        """SELECT c.child, c.parent, b.root
                           FROM children c JOIN batches b ON b.parent=c.parent AND b.generation=c.generation
                           WHERE c.child=?""",
                        (matched["local_child_id"],),
                    ).fetchone()
                    if child_row is not None:
                        env = Envelope(
                            "nat_" + message["message_id"],
                            child_row["child"],
                            child_row["parent"],
                            child_row["root"],
                            effective_kind,
                            peer_alias,
                            endpoint.agent,
                            endpoint.agent,
                            clean_text,
                        )
                        self.runtime.ledger.accept(msg_scope, message["message_id"], env,
                                                  audit_only=matched.get('audit_only', False))
                        return "consumed"
            if shared_ledger.reply_references_terminal_task(
                chat_id=chat_id,
                from_bot=endpoint.app_id,
                to_agent=peer_alias,
                to_bot=endpoint.app_bindings.get(peer_alias, ""),
                parent_id=parent_id,
                text=clean_text,
            ):
                return self._drop("ignored:terminal_task_reply")
            # If we currently have an active waiting task to this peer and this message failed
            # fail-closed matching, do NOT mis-route an unattributed reply into a brand-new peer task!
            # Only suppress when the waiting child is genuinely active in shared_ledger (not a stale/expired orphan).
            waiting_local = self.runtime.ledger.find_waiting_child_for_worker(msg_scope, peer_alias)
            if waiting_local is not None:
                shared_waiting = (
                    shared_ledger.find_by_local_child(waiting_local["child"], from_bot=endpoint.app_id)
                    if hasattr(shared_ledger, "find_by_local_child")
                    else None
                )
                now_ts = time.time()
                is_live_wait = (
                    shared_waiting is not None
                    and not shared_ledger.is_cancelled_or_terminal(shared_waiting["task_id"], now=now_ts)
                    and (shared_waiting.get("expires_at") is None or float(shared_waiting["expires_at"]) > now_ts)
                )
                if is_live_wait:
                    return self._drop("ignored:live_wait_unmatched")
                logger.warning(
                    "ignoring stale local waiting child=%s for peer=%s in chat=%s (shared_status=%s)",
                    waiting_local["child"], peer_alias, chat_id,
                    (shared_waiting or {}).get("status", "missing"),
                )
        elif reply_kind in {"result", "failed"} and (parent_id or mentions_self):
            waiting = self.runtime.ledger.find_waiting_child_for_worker(
                msg_scope, peer_alias, reply_to_message_id=parent_id
            )
            if waiting is not None:
                env = Envelope(
                    "nat_" + message["message_id"],
                    waiting["child"],
                    waiting["parent"],
                    waiting["root"],
                    reply_kind,
                    peer_alias,
                    endpoint.agent,
                    endpoint.agent,
                    clean_text,
                )
                self.runtime.ledger.accept(msg_scope, message["message_id"], env)
                return "consumed"

        if reply_kind is not None or has_peer_message_declaration(clean_text):
            return self._drop("ignored:peer_declaration")

        # 2) Otherwise, check if this bound peer bot is explicitly asking US to do a task.
        #    Supports both single @self and guarded roundtable multi-@ (excluding @all).
        if any((m.get("id") or {}).get("open_id") == "all" or m.get("key") == "@_all" for m in mentions):
            return self._drop("ignored:mention_all")
        self_mentions = [m for m in mentions if (m.get("id") or {}).get("open_id") == self_oid]
        if len(self_mentions) != 1:
            return self._drop("ignored:mention_mismatch")
        other_non_human_mentions = [
            m for m in mentions
            if (m.get("id") or {}).get("open_id") not in {self_oid, *self.allowed_users}
        ]
        is_multi_broadcast = len(other_non_human_mentions) > 0
        if _is_closing_ack(clean_text):
            return self._drop("ignored:closing_ack")
        if not self._allow_peer_turn(chat_id, peer_alias):
            return self._drop("ignored:peer_rate_limit")
        has_budget, _ = self._peek_group_relay_budget(chat_id, source_message_id=msg_id)
        if not has_budget:
            self._emit_relay_exhausted_notice_once(chat_id, trigger_message_id=msg_id)
            return self._drop("ignored:relay_budget")
        peer_prompt = clean_text
        if parent_id and self.message_fetcher is not None:
            quoted = self.message_fetcher(parent_id)
            if isinstance(quoted, str) and quoted.strip():
                peer_prompt = f"[引用的原消息]\n{quoted.strip()}\n\n[当前消息]\n{clean_text}"
        admitted_task = self.runtime.run_peer_natural(
            peer_alias=peer_alias,
            peer_open_id=sender_oid,
            prompt=peer_prompt,
            message_id=msg_id,
            chat_id=chat_id,
            parent_message_id=parent_id,
            multi_target_broadcast=is_multi_broadcast,
        )
        if admitted_task is None:
            return self._drop("ignored:peer_admission_rejected")
        if not self._consume_group_relay_budget(chat_id, source_message_id=msg_id):
            self._emit_relay_exhausted_notice_once(chat_id, trigger_message_id=msg_id)
            return self._drop("ignored:relay_budget")
        self.last_drop_reason = None
        return "peer_natural"

    def _observe_group_bots(self, raw):
        """Passively record bots observed in any group this app belongs to (never auto-binds)."""
        try:
            endpoint = self.runtime.endpoint
            header, event = raw["header"], raw["event"]
            if header.get("app_id") != endpoint.app_id or header.get("event_type") != "im.message.receive_v1":
                return
            sender, message = event.get("sender") or {}, event.get("message") or {}
            if (message.get("chat_type") or "group") != "group":
                return
            chat_id = message.get("chat_id")
            if not isinstance(chat_id, str) or not chat_id:
                return
            self_oid = endpoint.bindings.get(endpoint.agent)
            if sender.get("sender_type") in {"bot", "app"}:
                s_oid = (sender.get("sender_id") or {}).get("open_id")
                if s_oid:
                    handshake_name = None
                    try:
                        txt = _extract_natural_text(message, message.get("mentions") or []) or ""
                        m = BOT_HANDSHAKE_RE.match(txt.strip())
                        if m:
                            handshake_name = m.group(1)
                    except Exception:
                        pass
                    self.runtime.ledger.record_discovered_bot(
                        s_oid,
                        display_name=handshake_name,
                        chat_id=chat_id,
                        self_open_id=self_oid,
                    )
            for mention in message.get("mentions") or []:
                m_id = mention.get("id") or {}
                m_oid = m_id.get("open_id")
                if not isinstance(m_oid, str) or not m_oid or m_oid == self_oid:
                    continue
                m_type = mention.get("mentioned_type")
                is_bot = (m_type in {"bot", "app"}) or (
                    m_oid not in self.allowed_users and not m_id.get("user_id")
                )
                if is_bot:
                    self.runtime.ledger.record_discovered_bot(
                        m_oid,
                        display_name=mention.get("name"),
                        chat_id=chat_id,
                        self_open_id=self_oid,
                    )
        except Exception:
            pass

    def ingest(self, raw):
        self.last_drop_reason = None
        self._observe_group_bots(raw)
        result = self.runtime.ingest(raw)
        if result != "ordinary":
            return result
        try:
            endpoint = self.runtime.endpoint
            header, event = raw["header"], raw["event"]
            sender, message = event["sender"], event["message"]
            if header["app_id"] != endpoint.app_id or header["event_type"] != "im.message.receive_v1":
                return "ignored"
            stale, age_s = self._is_stale_event(message)
            if stale:
                logger.warning(
                    "dropping stale redelivered Feishu event message_id=%s age=%.0fs limit=%.0fs",
                    message.get("message_id"),
                    age_s or 0.0,
                    self.max_event_age_seconds or 0.0,
                )
                return self._drop("stale_event")
            user = sender["sender_id"]["open_id"]
            if sender["sender_type"] in {"bot", "app"}:
                bot_verdict = self._handle_natural_bot_message(raw)
                return bot_verdict if bot_verdict is not None else "ignored"
            if sender["sender_type"] != "user" or user not in self.allowed_users:
                return "ignored"
            chat_id = message.get("chat_id")
            if not isinstance(chat_id, str) or not chat_id:
                return "ignored"
            chat_type = message.get("chat_type") or "group"
            if chat_type == "group":
                self._reset_group_relay_budget(chat_id, human_message_id=message.get("message_id") or "")
            mentions = message.get("mentions") or []
            self_oid = endpoint.bindings[endpoint.agent]
            extra_mentions = []
            is_first_mention = True
            if chat_type == "p2p":
                if not self.allow_dm:
                    return "ignored"
                if mentions:
                    if len(mentions) != 1 or mentions[0]["id"]["open_id"] != self_oid:
                        return "ignored"
            else:
                if chat_type != "group":
                    return "ignored"
                if any((m.get("id") or {}).get("open_id") == "all" or m.get("key") == "@_all" for m in mentions):
                    return "ignored"
                self_mentions = [m for m in mentions if (m.get("id") or {}).get("open_id") == self_oid]
                other_mentions = [m for m in mentions if (m.get("id") or {}).get("open_id") != self_oid]
                if len(self_mentions) != 1:
                    return "ignored"
                extra_mentions = other_mentions

            if message["message_type"] == "text":
                raw_text = json.loads(message["content"])["text"]
                if extra_mentions:
                    self_key = self_mentions[0].get("key") or ""
                    self_pos = raw_text.find(self_key) if self_key else -1
                    other_positions = [
                        raw_text.find(m.get("key") or "")
                        for m in extra_mentions
                        if m.get("key") and raw_text.find(m.get("key") or "") >= 0
                    ]
                    if self_pos >= 0 and other_positions:
                        is_first_mention = self_pos < min(other_positions)
                    else:
                        is_first_mention = (mentions[0].get("id") or {}).get("open_id") == self_oid
                text = raw_text
                for m in mentions:
                    key = m.get("key")
                    if key:
                        text = text.replace(key, "")
            elif message["message_type"] == "post":
                content = json.loads(message["content"])
                post = content.get("zh_cn", content)
                rows = post["content"]
                elements = [item for row in rows for item in row]
                ats = [item for item in elements if item.get("tag") == "at"]
                if chat_type == "group" or ats:
                    allowed_at_ids = {self_oid}
                    for m in mentions:
                        oid = (m.get("id") or {}).get("open_id")
                        if isinstance(oid, str) and oid:
                            allowed_at_ids.add(oid)
                        mkey = m.get("key")
                        if isinstance(mkey, str) and mkey:
                            allowed_at_ids.add(mkey)
                    expected_at_count = len(mentions) if mentions else 1
                    if len(ats) != expected_at_count or any(a.get("user_id") not in allowed_at_ids for a in ats):
                        return "ignored"
                    if extra_mentions:
                        self_ids = {self_oid}
                        skey = self_mentions[0].get("key")
                        if isinstance(skey, str) and skey:
                            self_ids.add(skey)
                        is_first_mention = ats[0].get("user_id") in self_ids
                allowed_tags = {"at", "text", "md", "a"}
                if self.media_downloader is not None:
                    allowed_tags.add("img")
                if any(item.get("tag") not in allowed_tags for item in elements):
                    return "ignored"
                lines = []
                title_text = post.get("title")
                if isinstance(title_text, str) and title_text.strip():
                    lines.append(title_text.strip())
                image_keys = []
                for row in rows:
                    parts = []
                    for item in row:
                        tag = item.get("tag")
                        if tag in {"text", "md"} and isinstance(item.get("text"), str):
                            parts.append(item["text"])
                        elif tag == "a":
                            link_txt = item.get("text") or item.get("href") or ""
                            if isinstance(link_txt, str):
                                parts.append(link_txt)
                        elif tag == "img":
                            ik = item.get("image_key")
                            if isinstance(ik, str) and ik.strip():
                                image_keys.append(ik.strip())
                    line = "".join(parts)
                    if line:
                        lines.append(line)
                text = "\n".join(line for line in lines if line)
                if image_keys and self.media_downloader is not None:
                    from .media import format_image_attachments
                    downloaded = []
                    for ik in image_keys:
                        path = self.media_downloader(message["message_id"], ik)
                        if path is not None:
                            downloaded.append(path)
                    if downloaded:
                        prefix = text.strip() or "用户发送了图片，请直接查看图片内容并结合当前对话上下文给出明确回应。"
                        text = prefix + "\n" + format_image_attachments(downloaded)
                    elif not text.strip():
                        text = "[系统提示：用户发送了图片，但网关下载图片资源失败，请明确告知用户图片下载失败并请重试。]"
            elif message["message_type"] == "image":
                if self.media_downloader is None or chat_type != "p2p":
                    return "ignored"
                image_key = json.loads(message["content"]).get("image_key")
                if not isinstance(image_key, str) or not image_key.strip():
                    return "ignored"
                from .media import format_image_attachments
                path = self.media_downloader(message["message_id"], image_key.strip())
                if path is not None:
                    text = (
                        "用户发送了一张图片，请直接查看图片内容并结合当前对话上下文给出明确回应。\n"
                        + format_image_attachments([path])
                    )
                else:
                    text = "[系统提示：用户发送了一张图片，但网关下载图片资源失败，请明确告知用户图片下载失败并请重试或改用文字描述。]"
            else:
                return "ignored"

            parent_message_id = message.get("parent_id") or None
            chat_authorized = (
                chat_type == "p2p"
                or (
                    self.runtime.is_chat_authorized(chat_id)
                    if hasattr(self.runtime, "is_chat_authorized")
                    else chat_id == endpoint.chat_id
                )
            )
            if self.card_handler is not None and parent_message_id and not extra_mentions and chat_authorized:
                reply_outcome = self.card_handler.handle_text_reply(
                    parent_id=parent_message_id,
                    chat_id=chat_id,
                    sender_open_id=user,
                    text=text,
                    patch_fn=self.card_patcher,
                )
                if reply_outcome is not None:
                    return "approval_reply"

            command, cmd_args = parse_command(text)
            # Slash commands with multiple mentions are ONLY permitted for `@Self /team add @TargetBot [alias]`
            # on the first-mentioned bot; ordinary non-command human messages allow multi-@ roundtable broadcasts.
            if extra_mentions and command is not None:
                first_arg = (cmd_args.split()[:1] or [""])[0].lower()
                if not (command == "/agents" and first_arg == "add" and len(extra_mentions) == 1 and is_first_mention):
                    return "ignored"
            # Unauthorized group chats only admit `/team`, or optionally prompt owner with enablement card.
            if chat_type == "group" and not chat_authorized:
                if command != "/agents":
                    if (
                        self.prompt_unauthorized_group
                        and not extra_mentions
                        and callable(getattr(self.runtime, "team_card_sender", None))
                        and hasattr(self.runtime, "send_group_enable_prompt")
                    ):
                        self.runtime.send_group_enable_prompt(
                            chat_id=chat_id,
                            requester=user,
                            message_id=message["message_id"],
                        )
                        return "group_prompt"
                    return "ignored"

            # Only this fully authenticated SDK branch can supply source facts.
            source_event = header.get("event_id")
            admit = self.runtime.run_local
            if source_event and hasattr(self.runtime, "_run_authenticated_human"):
                def admit(prompt, **kwargs):
                    return self.runtime._run_authenticated_human(prompt, source_app=header["app_id"],
                                                                 source_event=source_event, **kwargs)
            thread_key = f"{chat_type}:{chat_id}:{user}"
            if command == "/new":
                if not cmd_args:
                    self.runtime.reset_conversation(
                        thread_key,
                        requester=user,
                        message_id=message["message_id"],
                        chat_id=chat_id,
                        chat_type=chat_type,
                    )
                    return "root"
                admit(
                    cmd_args,
                    requester=user,
                    message_id=message["message_id"],
                    chat_id=chat_id,
                    chat_type=chat_type,
                    parent_message_id=None,
                    thread_key=thread_key,
                    reset_session=True,
                )
                return "root"
            if command in {"/help", "/cwd", "/status", "/stop", "/approvals", "/agents", "/model"}:
                self.runtime.handle_builtin_command(
                    command,
                    cmd_args,
                    requester=user,
                    message_id=message["message_id"],
                    chat_id=chat_id,
                    chat_type=chat_type,
                    thread_key=thread_key,
                    extra_mentions=extra_mentions,
                    parent_message_id=parent_message_id,
                    source_event_key=source_event,
                )
                return "root"

            body = text.strip()
            if not body:
                return "ignored"
            if (
                chat_type == "group"
                and not extra_mentions
                and callable(getattr(self.runtime, "roundtable_card_sender", None))
                and hasattr(self.runtime, "send_roundtable_confirm_prompt")
            ):
                from .roundtable_card import is_roundtable_trigger
                rt_matched, rt_topic = is_roundtable_trigger(body)
                if rt_matched:
                    self.runtime.send_roundtable_confirm_prompt(
                        chat_id=chat_id,
                        requester=user,
                        message_id=message["message_id"],
                        topic=rt_topic,
                    )
                    return "roundtable_prompt"
            if parent_message_id and self.message_fetcher is not None:
                quoted = self.message_fetcher(parent_message_id)
                if isinstance(quoted, str) and quoted.strip():
                    body = f"[用户引用的原消息]\n{quoted.strip()}\n\n[当前消息]\n{body}"
            if extra_mentions and chat_type == "group":
                body = (
                    "[群内多人同时被 @，请仅独立给出你自己的回答直接回复用户，"
                    "无需再通过 collab_dispatch 重复派发给已被用户直接 @ 的同伴]\n"
                    + body
                )
            admit(
                body,
                requester=user,
                message_id=message["message_id"],
                chat_id=chat_id,
                chat_type=chat_type,
                parent_message_id=parent_message_id,
                thread_key=thread_key,
                reset_session=False,
            )
            return "root"
        except (KeyError, TypeError, ValueError):
            return "ignored"
