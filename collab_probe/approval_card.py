"""Feishu interactive approval cards (approval-v10 style) and WebSocket card callback handler.

Security invariants preserved across card interactions:
1. Only the bound human requester (expected_user open_id) in the exact app/chat/message can decide.
2. Only single-use approve/reject actions are accepted; no session/permanent grant expansion.
3. First valid decision is immutable (and never overwrites an existing text-reply decision in the same ledger).
4. Consumed cards collapse in-place into a single-line tinted panel with all buttons removed.
"""
from hashlib import sha256
import json
import math
import re
import threading
import time
from uuid import uuid4

from .ledger import LedgerError
from .task_lifecycle import BusinessDeadline


MAX_CARD_BYTES = 30 * 1024
_ACTION_TO_DECISION = {"approve": "confirmed", "reject": "declined"}
_APPROVE_TEXT_REPLIES = frozenset({"同意", "批准", "确认", "允许", "yes", "y", "ok", "approve"})
_DECLINE_TEXT_REPLIES = frozenset({"不同意", "拒绝", "取消", "否", "no", "n", "reject", "deny", "cancel"})
_STATE_META = {
    "confirmed": ("同意", "green-50", "success", "已记录：同意"),
    "declined": ("不同意", "red-50", "info", "已记录：不同意"),
    "expired": ("已到截止时间", "grey-50", "warning", "已到截止时间，尚未开始的操作已停止"),
}


def _official_id(value, prefix, name):
    if not isinstance(value, str) or not re.fullmatch(prefix + r"[A-Za-z0-9_]{1,157}", value):
        raise LedgerError(f"valid {name} required")


def _sanitize_note_plain(text: str | None, *, max_len: int = 240) -> str:
    if not isinstance(text, str):
        return ""
    cleaned = re.sub(r"[\r\n\t]+", " ", text)
    cleaned = re.sub(r"[`*_~<>#\[\]]+", "", cleaned)
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    return cleaned[:max_len]


def _code_fence_safe(raw_cmd: str) -> str:
    safe = (raw_cmd or "").replace("```", "` ` `")
    return f"```bash\n{safe}\n```"


def _disclosure_markdown(disclosure: dict, business_deadline: BusinessDeadline | None = None) -> str:
    risk_labels = {"low": "低", "medium": "中", "high": "高", "unknown": "无法判断"}
    risk = risk_labels.get(disclosure.get("risk", "unknown"), "无法判断")
    if disclosure.get("raw_command"):
        lines = [
            f"**将执行**：{disclosure.get('purpose', '')}",
            f"**涉及范围**：{disclosure.get('impact', '')}",
            f"**风险与确认依据**：{risk} · {disclosure.get('risk_basis', '')}",
        ]
    else:
        lines = [
            f"**目的**：{disclosure.get('purpose', '')}",
            f"**影响**：{disclosure.get('impact', '')}",
        ]
        if disclosure.get("reason") and not disclosure.get("agent_note"):
            lines.append(f"**原因**：{_sanitize_note_plain(disclosure['reason'])}")
        lines.append(f"**风险判断**：{risk}（{disclosure.get('risk_basis', '')}）")
    if business_deadline is not None:
        from datetime import datetime
        from zoneinfo import ZoneInfo
        at = datetime.fromtimestamp(business_deadline.at, ZoneInfo("Asia/Shanghai"))
        lines.append(f"截止时间：{at:%Y-%m-%d %H:%M:%S}（Asia/Shanghai）；到期停止本任务尚未开始的操作")
    return "\n".join(lines)


def _details_panel(disclosure: dict, *, is_high_risk: bool) -> dict | None:
    raw_cmd = disclosure.get("raw_command")
    agent_note = _sanitize_note_plain(disclosure.get("agent_note"))
    if not raw_cmd and not agent_note:
        return None
    panel_elements: list[dict] = []
    truncated = False
    if isinstance(raw_cmd, str) and raw_cmd:
        total_chars = int(disclosure.get("raw_command_total_chars") or len(raw_cmd))
        truncated = total_chars > len(raw_cmd)
        header_title = (
            f"查看完整命令与留痕（已截断，原文共 {total_chars} 字符）"
            if truncated
            else f"查看完整命令与留痕（共 {total_chars} 字符）"
        )
        body_md = _code_fence_safe(raw_cmd)
        if truncated:
            body_md += f"\n⚠️ 命令过长已截断（原文共 {total_chars} 字符），请确认完整范围后再同意。"
        panel_elements.append({
            "tag": "markdown",
            "content": body_md,
        })
    else:
        header_title = "查看 Agent 自述与留痕"
    if agent_note:
        panel_elements.append({
            "tag": "note",
            "elements": [
                {
                    "tag": "plain_text",
                    "content": f"Agent 自述（未核验）：{agent_note}",
                }
            ],
        })
    expanded = bool(is_high_risk or disclosure.get("expand_details") or truncated)
    return {
        "tag": "collapsible_panel",
        "expanded": expanded,
        "header": {"title": {"tag": "plain_text", "content": header_title}},
        "elements": panel_elements,
    }


def build_approval_card(
    operation_key: str,
    disclosure: dict,
    *,
    title: str = "协作操作确认",
    allow_task_grant: bool = False,
    business_deadline: BusinessDeadline | None = None,
) -> dict:
    """Build an approval-v10 style interactive card with Approve / (optional Task Grant) / Reject buttons."""
    if not isinstance(operation_key, str) or not operation_key.strip():
        raise ValueError("nonempty operation_key required")
    if not isinstance(disclosure, dict) or not disclosure.get("purpose") or not disclosure.get("impact"):
        raise ValueError("complete disclosure required")
    if business_deadline is not None and not isinstance(business_deadline, BusinessDeadline):
        raise ValueError("typed business deadline required")
    is_high_risk = disclosure.get("risk") == "high"
    actions = [
        {
            "tag": "button",
            "text": {"tag": "plain_text", "content": "同意"},
            "type": "danger" if is_high_risk else "primary",
            "value": {"action": "approve", "operation_key": operation_key},
        },
    ]
    if allow_task_grant and not is_high_risk:
        actions.append({
            "tag": "button",
            "text": {"tag": "plain_text", "content": "本任务免再问"},
            "type": "default",
            "value": {"action": "approve_task", "operation_key": operation_key},
        })
    actions.append({
        "tag": "button",
        "text": {"tag": "plain_text", "content": "不同意"},
        "type": "default",
        "value": {"action": "reject", "operation_key": operation_key},
    })
    footer_note = (
        f"同意=仅本次生效 · 本任务免再问=仅限本任务内可确认的常规本地操作（高风险/外联仍需逐次确认）· 操作：{operation_key}"
        if (allow_task_grant and not is_high_risk)
        else f"同意=仅本次生效，不开启长期授权 · 操作：{operation_key}"
    )
    elements: list[dict] = [
        {
            "tag": "markdown",
            "content": _disclosure_markdown(disclosure, business_deadline),
        },
        {"tag": "hr"},
        {
            "tag": "action",
            "actions": actions,
        },
    ]
    details = _details_panel(disclosure, is_high_risk=is_high_risk)
    if details is not None:
        elements.append(details)
    elements.append({
        "tag": "note",
        "elements": [
            {
                "tag": "plain_text",
                "content": footer_note,
            }
        ],
    })
    card = {
        "config": {"wide_screen_mode": True},
        "header": {
            "title": {"tag": "plain_text", "content": title},
            "template": "red" if is_high_risk else "orange",
        },
        "elements": elements,
    }
    encoded = json.dumps(card, ensure_ascii=False).encode("utf-8")
    if len(encoded) > MAX_CARD_BYTES:
        raise ValueError("approval card exceeds 30 KB limit")
    return card


def build_consumed_card(
    title: str,
    disclosure: dict,
    state: str,
    *,
    operation_key: str = "",
    task_granted: bool = False,
) -> dict:
    """Collapse a decided or expired card into a single-line tinted panel without buttons."""
    if state not in _STATE_META:
        raise ValueError(f"unsupported terminal card state: {state}")
    label, bg_color, _, _ = _STATE_META[state]
    display_label = f"{label}（本任务免再问）" if (state == "confirmed" and task_granted) else label
    prefix = f"✓ {display_label}" if state in {"confirmed", "declined"} else display_label
    panel_title = f"{prefix} · {title}" if title else prefix
    summary_line = (
        f"已记录：**{display_label}**"
        if state in {"confirmed", "declined"}
        else f"状态：**{display_label}**（未执行）"
    )
    elements = [
        {"tag": "markdown", "content": summary_line},
        {"tag": "markdown", "content": _disclosure_markdown(disclosure)},
    ]
    raw_cmd = disclosure.get("raw_command")
    if isinstance(raw_cmd, str) and raw_cmd:
        elements.append({"tag": "markdown", "content": _code_fence_safe(raw_cmd)})
    agent_note = _sanitize_note_plain(disclosure.get("agent_note"))
    if agent_note:
        elements.append({
            "tag": "note",
            "elements": [{"tag": "plain_text", "content": f"Agent 自述（未核验）：{agent_note}"}],
        })
    option_text = "同意 / 本任务免再问 / 不同意" if task_granted else "同意 / 不同意"
    elements.append({
        "tag": "div",
        "text": {"tag": "lark_md", "content": f"选项：{option_text} · 结果：**{display_label}**"},
    })
    if operation_key:
        elements.append({
            "tag": "note",
            "elements": [{"tag": "plain_text", "content": f"操作：{operation_key}"}],
        })
    return {
        "config": {"wide_screen_mode": True},
        "elements": [
            {
                "tag": "collapsible_panel",
                "expanded": False,
                "background_color": bg_color,
                "header": {"title": {"tag": "plain_text", "content": panel_title}},
                "elements": elements,
            }
        ],
    }


def _response(toast_type: str, toast_text: str, card: dict | None = None):
    from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTriggerResponse

    payload = {"toast": {"type": toast_type, "content": toast_text}}
    if card is not None:
        payload["card"] = {"type": "raw", "data": card}
    return P2CardActionTriggerResponse(payload)


def _table_exists(db, name: str) -> bool:
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


class ApprovalCardHandler:
    """Persist interactive approval cards and authenticate Feishu card.action.trigger callbacks."""

    def __init__(self, ledger, app_id: str, *, on_decision=None, store=None):
        if not isinstance(app_id, str) or not app_id.strip():
            raise LedgerError("app_id required")
        self.ledger = ledger
        self.app_id = app_id
        self.on_decision = on_decision
        self._cond = threading.Condition()
        self._notification_generation = 0
        self._closed = threading.Event()
        from .approval_state import ApprovalStore
        self.store = store if store is not None else ApprovalStore(ledger)
        if self.store.ledger is not ledger:
            raise LedgerError("approval store must share the handler ledger")
        with ledger.transaction():
            ledger.db.execute(
                """CREATE TABLE IF NOT EXISTS approval_cards (
                    operation_key TEXT PRIMARY KEY,
                    app_id TEXT NOT NULL,
                    chat_id TEXT NOT NULL,
                    message_id TEXT NOT NULL UNIQUE,
                    expected_user TEXT NOT NULL,
                    title TEXT NOT NULL,
                    disclosure TEXT NOT NULL,
                    deadline REAL NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('pending','confirmed','declined','expired')),
                    decided_by TEXT,
                    decided_at_ms INTEGER,
                    callback_token_sha TEXT
                )"""
            )
            columns = {row["name"] for row in ledger.db.execute("PRAGMA table_info(approval_cards)")}
            for name, kind in (("business_deadline", "REAL"), ("deadline_source_app", "TEXT"),
                    ("deadline_source_user", "TEXT"), ("deadline_source_message", "TEXT"),
                    ("deadline_source_chat", "TEXT"), ("task_grant_disclosed", "INTEGER NOT NULL DEFAULT 0")):
                if name not in columns:
                    ledger.db.execute(f"ALTER TABLE approval_cards ADD COLUMN {name} {kind}")
            self.store.import_legacy_cards(self.app_id)

    def _bound_deadline(self, operation_key, supplied=None):
        bound = self.store.bound_business_deadline(operation_key)
        if supplied is not None and (not isinstance(supplied, BusinessDeadline) or supplied != bound):
            raise LedgerError("business deadline must match authenticated host binding")
        return bound

    def register_card(
        self,
        operation_key: str,
        *,
        chat_id: str,
        message_id: str,
        expected_user: str,
        disclosure: dict,
        business_deadline: BusinessDeadline | None = None,
        deadline: float | None = None,
        title: str = "协作操作确认",
    ) -> dict:
        if not isinstance(operation_key, str) or not operation_key.strip():
            raise LedgerError("operation_key required")
        _official_id(chat_id, "oc_", "chat_id")
        _official_id(message_id, "om_", "message_id")
        _official_id(expected_user, "ou_", "expected_user")
        if deadline is None:
            stored_deadline = 0.0
        else:
            if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
                raise LedgerError("finite positive deadline required")
            stored_deadline = float(deadline)
        disclosure_json = json.dumps(disclosure, ensure_ascii=False, sort_keys=True)
        with self.ledger.transaction():
            bound = self._bound_deadline(operation_key, business_deadline)
            intent = self.store.intent(operation_key)
            guard = self.store._guard(intent["task_id"]) if intent else None
            deadline_fields = (bound.at, bound.source_app, bound.source_user, bound.source_message,
                               guard["deadline_source_chat"]) if bound else (None, None, None, None, None)
            old = self.ledger.db.execute(
                "SELECT * FROM approval_cards WHERE operation_key=?", (operation_key,)
            ).fetchone()
            if old:
                if (
                    old["app_id"],
                    old["chat_id"],
                    old["message_id"],
                    old["expected_user"],
                    old["disclosure"],
                    old["title"],
                ) != (self.app_id, chat_id, message_id, expected_user, disclosure_json, title):
                    raise LedgerError("immutable approval card registration conflict")
                return dict(old)
            self.ledger.db.execute(
                """INSERT INTO approval_cards
                   (operation_key, app_id, chat_id, message_id, expected_user, title, disclosure, deadline,
                    business_deadline,deadline_source_app,deadline_source_user,deadline_source_message,deadline_source_chat,state)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,'pending')""",
                (operation_key, self.app_id, chat_id, message_id, expected_user, title, disclosure_json, stored_deadline, *deadline_fields),
            )
            return self.get(operation_key)

    def get(self, operation_key: str) -> dict | None:
        with self.ledger._lock:
            row = self.ledger.db.execute(
                "SELECT * FROM approval_cards WHERE operation_key=?", (operation_key,)
            ).fetchone()
            return dict(row) if row else None

    def get_by_message(self, message_id: str) -> dict | None:
        with self.ledger._lock:
            row = self.ledger.db.execute(
                "SELECT * FROM approval_cards WHERE message_id=?", (message_id,)
            ).fetchone()
            return dict(row) if row else None

    def close(self) -> None:
        self._closed.set()
        self.wake_waiters()

    def load_pending(self) -> list[dict]:
        """Load original pending cards without assigning any human decision."""
        with self.ledger.transaction():
            return [dict(row) for row in self.ledger.db.execute(
                "SELECT * FROM approval_cards WHERE app_id=? AND state='pending'", (self.app_id,)).fetchall()]

    def recover_orphaned_pending(self, patch_fn=None) -> list[dict]:
        """Compatibility read-only loader; process loss never expires a card."""
        return self.load_pending()

    def wait_decision(
        self,
        operation_key: str,
        *,
        timeout: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> str | None:
        """Block until the card reaches a terminal state, timeout expires, cancel fires, or handler closes."""
        deadline = (time.monotonic() + max(0.0, timeout)) if timeout is not None else None
        while True:
            # Condition coordinates notifications only. Never carry it into
            # the task gate, Ledger, expiry, or external decision callbacks.
            with self._cond:
                observed_generation = self._notification_generation
            with self.store._operation_gate(operation_key), self.ledger.transaction():
                row = self.get(operation_key)
                if row is not None and row["app_id"] == self.app_id:
                    self.store._expire_card(operation_key, time.time())
                    row = self.get(operation_key)
            if row is None:
                return None
            if row["state"] != "pending":
                return row["state"]
            if self._closed.is_set() or (cancel_event is not None and cancel_event.is_set()):
                return None
            now = time.time()
            bound = self.store.bound_business_deadline(operation_key)
            card_deadline = bound.at if bound else None
            if card_deadline is not None and now >= card_deadline:
                if self.expire(operation_key, now=now):
                    return self.get(operation_key)["state"]
            waits = [0.25]
            if deadline is not None:
                left_timeout = deadline - time.monotonic()
                if left_timeout <= 0:
                    return None
                waits.append(left_timeout)
            if card_deadline is not None and card_deadline > now:
                waits.append(card_deadline - now)
            with self._cond:
                # A decision/cancel/close between the durable read and wait
                # requires an immediate recheck, never a missed notification.
                if self._notification_generation == observed_generation:
                    self._cond.wait(min(waits))

    def wake_waiters(self) -> None:
        with self._cond:
            self._notification_generation += 1
            self._cond.notify_all()

    def expire(self, operation_key: str, *, now: float | None = None) -> bool:
        ts = time.time() if now is None else now
        with self.store._operation_gate(operation_key), self.ledger.transaction():
            row = self.get(operation_key)
            changed = bool(row and row["app_id"] == self.app_id and self.store._expire_card(operation_key, ts))
        if changed:
            self.wake_waiters()
        return changed

    def allow_task_grant_for(self, operation_key: str) -> None:
        """Record only an actually sent ordinary-task grant option, never legacy scope."""
        with self.ledger.transaction():
            intent = self.store.intent(operation_key)
            card = self.get(operation_key)
            if (intent and card and intent["task_grant_allowed"] and intent["provenance"] == "host_v1"
                    and json.loads(intent["disclosure"]).get("risk") in {"low", "medium"}
                    and self.store._owner_is_active(self.store._guard(intent["task_id"]))):
                self.ledger.db.execute("UPDATE approval_cards SET task_grant_disclosed=1 WHERE operation_key=? AND state='pending'", (operation_key,))

    def was_task_granted(self, operation_key: str) -> bool:
        with self.ledger.transaction():
            return self.ledger.db.execute("SELECT 1 FROM approval_grants WHERE source_operation_key=? AND revoked_at IS NULL", (operation_key,)).fetchone() is not None

    def _notify(self, operation_key, result):
        if not result["changed"]:
            return
        self.wake_waiters()
        if callable(self.on_decision):
            try:
                self.on_decision(operation_key, result["state"])
            except Exception:
                pass

    def handle_trigger(self, data):
        """Authenticate the exact original SDK card, then atomically record a decision."""
        header = getattr(data, "header", None)
        if getattr(header, "app_id", None) != self.app_id:
            return _response("error", "应用身份不匹配，已拒绝")
        event = getattr(data, "event", None)
        operator = getattr(event, "operator", None)
        context = getattr(event, "context", None)
        value = getattr(getattr(event, "action", None), "value", None)
        if not isinstance(value, dict):
            return _response("error", "无效的审批卡片参数")
        action, op_key = value.get("action"), value.get("operation_key")
        if action not in {"approve", "reject", "approve_task"} or not isinstance(op_key, str) or not op_key:
            return _response("error", "不支持的审批动作，仅支持单次同意或不同意")
        with self.store._operation_gate(op_key), self.ledger.transaction():
            row = self.get_by_message(getattr(context, "open_message_id", None))
            if not row:
                intent = self.store.intent(op_key)
                actor = getattr(operator, "open_id", None)
                if intent and intent["app_id"] == self.app_id and actor == intent["expected_user"]:
                    identity = getattr(header, "event_id", None) or getattr(event, "token", None) or "unmatched"
                    event_key = "unmatched:" + sha256(json.dumps([self.app_id, op_key,
                        getattr(context, "open_message_id", None), actor, str(identity)]).encode()).hexdigest()
                    self.store._audit(op_key, event_key, "unmatched_card_callback", actor, "original_card_not_registered")
                return _response("warning", "未找到对应的待审批操作")
            if (row["app_id"], row["operation_key"], row["chat_id"]) != (self.app_id, op_key, getattr(context, "open_chat_id", None)):
                return _response("error", "审批卡片上下文不匹配，已拒绝")
            actor = getattr(operator, "open_id", None)
            if actor != row["expected_user"]:
                return _response("warning", "仅原请求本人可操作此审批")
            token = getattr(event, "token", None)
            event_id = getattr(header, "event_id", None)
            identity = event_id or token or json.dumps([self.app_id, row["message_id"], actor, action])
            event_key = "card:" + sha256(json.dumps([self.app_id, op_key, row["message_id"], actor, str(identity)]).encode()).hexdigest()
            result = self.store.record_decision(op_key, decision="declined" if action == "reject" else "confirmed",
                actor=actor, event_key=event_key, selected_task_grant=action == "approve_task")
        self._notify(op_key, result)
        if result["state"] == "pending":
            if result["blocked_reason"] == "blocked_terminal_task":
                text = "任务已停止，已保留此次点击的审计事实"
            elif result["blocked_reason"] == "blocked_unverified_deadline_source":
                text = "截止来源待核对，已保留此次点击的审计事实"
            else:
                text = "此原卡未披露本任务授权，无法扩大范围"
            return _response("warning", text)
        consumed = build_consumed_card(
            row["title"],
            json.loads(row["disclosure"]),
            result["state"],
            operation_key=op_key,
            task_granted=(result["state"] == "confirmed" and self.was_task_granted(op_key)),
        )
        if result.get("text_first"):
            return _response("info", "该审批已通过回复完成，结果不可修改", consumed)
        if not result["changed"] and result["state"] != "expired":
            return _response("info", "该审批已记录，结果不可修改", consumed)
        _, _, toast_type, toast_text = _STATE_META[result["state"]]
        if result.get("blocked_reason"):
            toast_text += "；执行资格待核对"
        return _response(toast_type, toast_text, consumed)

    def handle_text_reply(self, *, parent_id: str, chat_id: str, sender_open_id: str, text: str, patch_fn=None) -> str | None:
        normalized = (text or "").strip().strip("。！!., ").lower()
        if normalized in _APPROVE_TEXT_REPLIES:
            decision = "confirmed"
        elif normalized in _DECLINE_TEXT_REPLIES:
            decision = "declined"
        else:
            return None
        row = self.get_by_message(parent_id)
        if not row:
            return None
        with self.store._operation_gate(row["operation_key"]), self.ledger.transaction():
            row = self.get_by_message(parent_id)
            if not row or (row["app_id"], row["chat_id"], row["expected_user"]) != (self.app_id, chat_id, sender_open_id):
                return None
            event_key = "text:" + sha256(json.dumps([parent_id, chat_id, sender_open_id, normalized]).encode()).hexdigest()
            result = self.store.record_decision(row["operation_key"], decision=decision, actor=sender_open_id, event_key=event_key)
        self._notify(row["operation_key"], result)
        if result["state"] == "pending":
            return "blocked"
        if result["changed"] and callable(patch_fn):
            try:
                patch_fn(row, result["state"])
            except Exception:
                pass
        return result["state"] if result["changed"] or result["state"] == "expired" else "already_resolved"


class FeishuApprovalCardSender:
    """Send an interactive approval card via official lark-oapi and register it with ApprovalCardHandler."""

    def __init__(self, app_id: str, client, handler: ApprovalCardHandler):
        self.app_id = app_id
        self.client = client
        self.handler = handler

    def send_dm(
        self,
        operation_key: str,
        *,
        user_open_id: str,
        disclosure: dict,
        business_deadline: BusinessDeadline | None = None,
        deadline: float | None = None,
        title: str | None = None,
        allow_task_grant: bool = False,
    ) -> dict:
        return self._send(
            operation_key,
            receive_id_type="open_id",
            receive_id=user_open_id,
            expected_user=user_open_id,
            disclosure=disclosure,
            business_deadline=business_deadline,
            deadline=deadline,
            title=title,
            allow_task_grant=allow_task_grant,
        )

    def send_group(
        self,
        operation_key: str,
        *,
        chat_id: str,
        expected_user: str,
        disclosure: dict,
        business_deadline: BusinessDeadline | None = None,
        deadline: float | None = None,
        title: str | None = None,
        allow_task_grant: bool = False,
    ) -> dict:
        return self._send(
            operation_key,
            receive_id_type="chat_id",
            receive_id=chat_id,
            expected_user=expected_user,
            disclosure=disclosure,
            business_deadline=business_deadline,
            deadline=deadline,
            title=title,
            allow_task_grant=allow_task_grant,
        )

    def _send(
        self,
        operation_key: str,
        *,
        receive_id_type: str,
        receive_id: str,
        expected_user: str,
        disclosure: dict,
        business_deadline: BusinessDeadline | None,
        deadline: float | None,
        title: str | None,
        allow_task_grant: bool = False,
    ) -> dict:
        from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody

        from .approval_state import ApprovalInterrupted
        store = self.handler.store
        if self.app_id != self.handler.app_id:
            raise LedgerError("sender and handler application must match")
        intent = store.intent(operation_key)
        if intent is None or intent["provenance"] != "host_v1":
            raise ApprovalInterrupted("blocked_missing_host_intent")
        title = intent["title"] if title is None else title
        if (intent["app_id"], intent["expected_user"], intent["title"]) != (self.app_id, expected_user, title):
            raise LedgerError("immutable card sender identity conflict")
        if not isinstance(disclosure, dict) or disclosure != json.loads(intent["disclosure"]):
            raise LedgerError("immutable card disclosure conflict")
        bound = self.handler._bound_deadline(operation_key, business_deadline)
        allow_task_grant = bool(allow_task_grant and intent["task_grant_allowed"] and disclosure.get("risk") in {"low", "medium"})
        card = build_approval_card(operation_key, disclosure, title=title,
                                  allow_task_grant=allow_task_grant, business_deadline=bound)
        owner_claim = uuid4().hex
        with store.ledger.transaction():
            saved = store._prepare_card_send(operation_key, app_id=self.app_id, expected_user=expected_user,
                receive_id_type=receive_id_type, receive_id=receive_id)
            if saved["state"] == "delivered":
                row = self.handler.get(operation_key)
                if row and (row["message_id"], row["chat_id"]) == (saved["message_id"], saved["card_chat_id"]):
                    return row
                raise ApprovalInterrupted("blocked_original_card_binding")
            if not store.claim_card_send(operation_key, owner_claim=owner_claim):
                raise ApprovalInterrupted("blocked_card_send_" + saved["state"])
        # Network happens once, after the actual destination, UUID and claim
        # are committed. UUID is only remote deduplication assistance.
        evidence = "sdk_create_exception"
        try:
            req = (CreateMessageRequest.builder().receive_id_type(saved["receive_id_type"])
                .request_body(CreateMessageRequestBody.builder().receive_id(saved["receive_id"])
                    .msg_type("interactive").content(json.dumps(card, ensure_ascii=False)).uuid(saved["uuid"]).build()).build())
            resp = self.client.im.v1.message.create(req)
            evidence = "sdk_create_rejected"
            if not resp.success():
                raise ApprovalInterrupted(evidence)
            evidence = "sdk_response_incomplete"
            data = getattr(resp, "data", None)
            message_id, chat_id = getattr(data, "message_id", None), getattr(data, "chat_id", None)
            _official_id(message_id, "om_", "message_id")
            _official_id(chat_id, "oc_", "chat_id")
            if saved["receive_id_type"] == "chat_id" and chat_id != saved["receive_id"]:
                raise ApprovalInterrupted(evidence)
            evidence = "local_card_bind_failed"
            with store.ledger.transaction():
                row = self.handler.register_card(operation_key, chat_id=chat_id, message_id=message_id,
                    expected_user=expected_user, disclosure=disclosure, business_deadline=bound,
                    deadline=deadline, title=title)
                if not store.finish_card_send(operation_key, owner_claim=owner_claim, message_id=message_id, chat_id=chat_id):
                    raise ApprovalInterrupted(evidence)
                if allow_task_grant:
                    self.handler.allow_task_grant_for(operation_key)
                if bound is not None:
                    store._audit(operation_key, "disclosure:" + operation_key, "disclosure", "host", "deadline_disclosure_delivered")
            return row
        except Exception:
            # Even a successful remote create cannot be repeated to repair a
            # failed local commit. If this write fails, attempting stays fenced.
            try:
                store.unknown_card_send(operation_key, owner_claim=owner_claim, evidence_code=evidence)
            except Exception:
                pass
            raise ApprovalInterrupted(evidence) from None
