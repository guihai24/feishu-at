"""Host-enforced interactive Feishu roundtable pre-meeting confirmation card and callback handler.

Intercepts roundtable requests before LLM execution so the owner can deterministically review
the topic, see bound participants with their sanitized capabilities, bind missing group bots
in one click, and launch a Feishu thread-folded (`reply_in_thread=True`) multi-agent discussion.
"""
import json
import logging
import re
import time
from uuid import uuid4

from .node_profile import format_roster_profile_summary

logger = logging.getLogger(__name__)

_ROUNDTABLE_CMD_RE = re.compile(r"^/roundtable(?:\s+(.*))?$", re.IGNORECASE | re.DOTALL)
_ROUNDTABLE_INTENT_RE = re.compile(
    r"(?:组织|发起|主持|开|安排|来|启动).{0,10}圆桌|圆桌(?:讨论|会议|评审|聊)"
)
_ROUNDTABLE_META_QUESTION_RE = re.compile(
    r"^(?:什么是|介绍一下|解释一下|怎么用|如何用|圆桌讨论是什么|圆桌功能)"
)


def is_roundtable_trigger(text: str) -> tuple[bool, str]:
    """Return `(matched, extracted_topic)` if human message requests starting a roundtable."""
    cleaned = (text or "").strip()
    if not cleaned:
        return False, ""
    cmd_m = _ROUNDTABLE_CMD_RE.match(cleaned)
    if cmd_m:
        topic = (cmd_m.group(1) or "").strip()
        return True, topic or "未指定具体议题（请补充或直接讨论当前项目）"
    if _ROUNDTABLE_META_QUESTION_RE.search(cleaned):
        return False, ""
    if _ROUNDTABLE_INTENT_RE.search(cleaned):
        topic = cleaned
        for prefix_re in (
            r"^(?:请|麻烦|帮我|帮忙|请你)?(?:组织|发起|主持|开|安排|来|启动)(?:一场|一次|一个|个)?圆桌(?:讨论|会议|评审)?(?:[，,：:\s]*)",
            r"^(?:聊一下|讨论一下|评审一下|聊聊|探讨一下)(?:[，,：:\s]*)",
        ):
            topic = re.sub(prefix_re, "", topic).strip()
        return True, topic or cleaned
    return False, ""


def _ensure_roundtable_table(ledger) -> None:
    with ledger.transaction():
        ledger.db.execute(
            """CREATE TABLE IF NOT EXISTS roundtable_proposals (
                proposal_id TEXT PRIMARY KEY,
                chat_id TEXT NOT NULL,
                source_message_id TEXT NOT NULL,
                expected_user TEXT NOT NULL,
                topic TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending',
                card_message_id TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )"""
        )


def create_roundtable_proposal(
    ledger,
    *,
    chat_id: str,
    source_message_id: str,
    expected_user: str,
    topic: str,
) -> dict:
    _ensure_roundtable_table(ledger)
    now = time.time()
    pid = uuid4().hex[:12]
    with ledger.transaction():
        ledger.db.execute(
            """INSERT INTO roundtable_proposals(
                   proposal_id, chat_id, source_message_id, expected_user, topic, state, created_at, updated_at
               ) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)""",
            (pid, chat_id, source_message_id, expected_user, topic, now, now),
        )
    return {
        "proposal_id": pid,
        "chat_id": chat_id,
        "source_message_id": source_message_id,
        "expected_user": expected_user,
        "topic": topic,
        "state": "pending",
    }


def get_roundtable_proposal(ledger, proposal_id: str) -> dict | None:
    _ensure_roundtable_table(ledger)
    with ledger._lock:
        row = ledger.db.execute(
            "SELECT * FROM roundtable_proposals WHERE proposal_id=?",
            (proposal_id,),
        ).fetchone()
    return dict(row) if row is not None else None


def find_roundtable_proposal_by_source(ledger, *, chat_id: str, source_message_id: str) -> dict | None:
    _ensure_roundtable_table(ledger)
    with ledger._lock:
        row = ledger.db.execute(
            "SELECT * FROM roundtable_proposals WHERE chat_id=? AND source_message_id=? LIMIT 1",
            (chat_id, source_message_id),
        ).fetchone()
    return dict(row) if row is not None else None


def transition_roundtable_proposal(ledger, proposal_id: str, *, expected_state: str, new_state: str) -> bool:
    _ensure_roundtable_table(ledger)
    with ledger.transaction():
        changed = ledger.db.execute(
            """UPDATE roundtable_proposals
               SET state=?, updated_at=?
               WHERE proposal_id=? AND state=?""",
            (new_state, time.time(), proposal_id, expected_state),
        ).rowcount
    return changed == 1


def build_roundtable_confirm_card(
    *,
    proposal_id: str,
    bot_name: str,
    self_agent: str,
    chat_id: str,
    expected_user: str,
    topic: str,
    bindings: list[dict],
    discovered: list[dict],
    roster_profiles: dict[str, dict] | None = None,
    state: str = "pending",
) -> dict:
    """Build Feishu 2.0 interactive roundtable pre-meeting confirmation card."""
    profiles = roster_profiles or {}
    bound_peers = [b for b in bindings if b.get("alias") != self_agent]

    elements: list[dict] = [
        {
            "tag": "markdown",
            "content": f"**讨论主题**\n{topic}",
        },
        {"tag": "hr"},
    ]

    if bound_peers:
        peer_lines = []
        for b in bound_peers:
            disp = (b.get("display_name") or b["alias"]).strip()
            prof = profiles.get(b["alias"]) or profiles.get(disp.lower())
            cap = format_roster_profile_summary(prof)
            peer_lines.append(f"- **{disp}**" + (f"（{cap}）" if cap else ""))
        elements.append(
            {
                "tag": "markdown",
                "content": f"**拟参会伙伴（已绑定 {len(bound_peers)} 位）**\n" + "\n".join(peer_lines),
            }
        )
    else:
        elements.append(
            {
                "tag": "markdown",
                "content": "**拟参会伙伴（当前 0 位）**\n暂未绑定任何协作伙伴，请先点击下方按钮绑定至少 1 位伙伴后再开始。",
            }
        )

    if state == "pending" and discovered:
        elements.append({"tag": "hr"})
        elements.append(
            {
                "tag": "markdown",
                "content": f"**群内尚未绑定（未参会 · {len(discovered)} 位）**\n如需拉入本次圆桌，直接点击右侧一键绑定：",
            }
        )
        for d in discovered[:6]:
            oid = d["open_id"]
            disp = (d.get("display_name") or oid[-8:]).strip()
            elements.append(
                {
                    "tag": "column_set",
                    "flex_mode": "none",
                    "columns": [
                        {
                            "tag": "column",
                            "width": "weighted",
                            "weight": 4,
                            "vertical_align": "center",
                            "elements": [{"tag": "markdown", "content": f"• {disp}"}],
                        },
                        {
                            "tag": "column",
                            "width": "weighted",
                            "weight": 2,
                            "vertical_align": "center",
                            "elements": [
                                {
                                    "tag": "button",
                                    "text": {"tag": "plain_text", "content": "+ 绑定并加入"},
                                    "type": "default",
                                    "size": "small",
                                    "value": {
                                        "kind": "roundtable_confirm",
                                        "action": "bind_peer",
                                        "proposal_id": proposal_id,
                                        "chat_id": chat_id,
                                        "expected_user": expected_user,
                                        "open_id": oid,
                                        "display_name": disp,
                                    },
                                }
                            ],
                        },
                    ],
                }
            )

    elements.append({"tag": "hr"})
    if state == "pending":
        elements.append(
            {
                "tag": "markdown",
                "content": "确认开始后，所有多轮讨论将自动折叠在原消息下方的**飞书话题区**（不刷屏主群），讨论结束后在主群输出最终整合结论。",
            }
        )
        action_cols = []
        if bound_peers:
            action_cols.append(
                {
                    "tag": "column",
                    "width": "weighted",
                    "weight": 3,
                    "elements": [
                        {
                            "tag": "button",
                            "text": {"tag": "plain_text", "content": "确认开始圆桌（话题折叠）"},
                            "type": "primary",
                            "value": {
                                "kind": "roundtable_confirm",
                                "action": "start",
                                "proposal_id": proposal_id,
                                "chat_id": chat_id,
                                "expected_user": expected_user,
                            },
                        }
                    ],
                }
            )
        action_cols.append(
            {
                "tag": "column",
                "width": "weighted",
                "weight": 2,
                "elements": [
                    {
                        "tag": "button",
                        "text": {"tag": "plain_text", "content": "取消"},
                        "type": "default",
                        "value": {
                            "kind": "roundtable_confirm",
                            "action": "cancel",
                            "proposal_id": proposal_id,
                            "chat_id": chat_id,
                            "expected_user": expected_user,
                        },
                    }
                ],
            }
        )
        elements.append({"tag": "column_set", "flex_mode": "none", "columns": action_cols})
        header_title = f"圆桌会前确认 · {bot_name}"
        header_template = "blue"
    elif state == "started":
        elements.append(
            {
                "tag": "markdown",
                "content": "**状态：已启动** · 正在原消息下方的飞书话题区逐个 @ 参会伙伴展开讨论，收敛后会在主群汇总最终结论。",
            }
        )
        header_title = f"圆桌已启动 · {bot_name}"
        header_template = "green"
    else:
        elements.append({"tag": "markdown", "content": "**状态：已取消** · 本次圆桌讨论未发起。"})
        header_title = f"圆桌已取消 · {bot_name}"
        header_template = "grey"

    return {
        "schema": "2.0",
        "config": {"wide_screen_mode": True},
        "header": {
            "title": {"tag": "plain_text", "content": header_title},
            "template": header_template,
        },
        "body": {"elements": elements},
    }


def _card_response(toast_type: str, toast_content: str, card: dict | None = None):
    from lark_oapi.event.callback.model.p2_card_action_trigger import (
        CallBackCard,
        CallBackToast,
        P2CardActionTriggerResponse,
    )

    resp = P2CardActionTriggerResponse()
    toast = CallBackToast()
    toast.type = toast_type
    toast.content = toast_content
    resp.toast = toast
    if card is not None:
        cb_card = CallBackCard()
        cb_card.type = "raw"
        cb_card.data = card
        resp.card = cb_card
    return resp


class RoundtableCardHandler:
    """Authenticate owner clicks on roundtable confirmation cards and trigger host-controlled threaded roundtables."""

    def __init__(self, runtime, app_id: str, *, bot_name: str):
        self.runtime = runtime
        self.app_id = app_id
        self.bot_name = bot_name

    def _roster_profiles_map(self) -> dict[str, dict]:
        shared = getattr(self.runtime, "shared_ledger", None)
        if shared is None or not hasattr(shared, "list_roster"):
            return {}
        out: dict[str, dict] = {}
        try:
            for entry in shared.list_roster():
                prof = entry.get("profile") or {}
                if not prof:
                    continue
                if entry.get("default_alias"):
                    out[entry["default_alias"]] = prof
                if entry.get("display_name"):
                    out[entry["display_name"].strip().lower()] = prof
        except Exception:
            pass
        return out

    def _render(self, proposal: dict, *, state: str) -> dict:
        return build_roundtable_confirm_card(
            proposal_id=proposal["proposal_id"],
            bot_name=self.bot_name,
            self_agent=self.runtime.endpoint.agent,
            chat_id=proposal["chat_id"],
            expected_user=proposal["expected_user"],
            topic=proposal["topic"],
            bindings=self.runtime.ledger.list_team_bindings(active_only=True),
            discovered=self.runtime.ledger.list_discovered_bots(exclude_bound=True),
            roster_profiles=self._roster_profiles_map(),
            state=state,
        )

    def handle_trigger(self, data):
        event = getattr(data, "event", None)
        operator = getattr(event, "operator", None)
        action_obj = getattr(event, "action", None)
        operator_open_id = getattr(operator, "open_id", None)
        value = getattr(action_obj, "value", None)
        if not isinstance(value, dict) or value.get("kind") != "roundtable_confirm":
            return _card_response("error", "无效的圆桌卡片参数")

        expected_user = value.get("expected_user")
        if not isinstance(expected_user, str) or operator_open_id != expected_user:
            return _card_response("warning", "仅发起本次圆桌的授权本人可操作")

        proposal_id = str(value.get("proposal_id") or "").strip()
        proposal = get_roundtable_proposal(self.runtime.ledger, proposal_id)
        if proposal is None:
            return _card_response("warning", "该圆桌确认单已过期或不存在")

        action = value.get("action")
        if proposal["state"] != "pending":
            return _card_response(
                "info",
                "本次圆桌已启动" if proposal["state"] == "started" else "本次圆桌已取消",
                self._render(proposal, state=proposal["state"]),
            )

        try:
            if action == "bind_peer":
                from .team_card import suggest_agent_alias

                oid = str(value.get("open_id") or "").strip()
                disp = str(value.get("display_name") or "").strip()
                existing = set(self.runtime.endpoint.bindings.keys())
                alias = suggest_agent_alias(disp, oid, existing)
                row = self.runtime.bind_team_member(
                    alias, oid, display_name=disp, chat_id=proposal["chat_id"]
                )
                is_local = callable(getattr(self.runtime, "is_colocated_peer", None)) and self.runtime.is_colocated_peer(row["alias"])
                toast = (
                    f"已加入参会：{row['display_name']}（已同步本机双向互认）"
                    if is_local
                    else f"已加入参会：{row['display_name']}（外部机器人请确认对方侧也已加白名单）"
                )
                return _card_response("success", toast, self._render(proposal, state="pending"))

            if action == "cancel":
                transition_roundtable_proposal(
                    self.runtime.ledger, proposal_id, expected_state="pending", new_state="cancelled"
                )
                return _card_response("info", "已取消本次圆桌讨论", self._render(proposal, state="cancelled"))

            if action == "start":
                bound_peers = [
                    b for b in self.runtime.ledger.list_team_bindings(active_only=True)
                    if b.get("alias") != self.runtime.endpoint.agent
                ]
                if not bound_peers:
                    return _card_response("warning", "请先至少绑定 1 位参会伙伴", self._render(proposal, state="pending"))
                if not transition_roundtable_proposal(
                    self.runtime.ledger, proposal_id, expected_state="pending", new_state="started"
                ):
                    return _card_response("info", "圆桌已启动", self._render(proposal, state="started"))
                self.runtime.start_confirmed_roundtable(proposal)
                return _card_response("success", "已启动圆桌，正在飞书话题区展开讨论", self._render(proposal, state="started"))
        except Exception as exc:
            logger.warning("Roundtable card action=%s failed (%s)", action, type(exc).__name__)
            return _card_response("error", f"操作失败：{type(exc).__name__}")

        return _card_response("error", "不支持的圆桌操作")
