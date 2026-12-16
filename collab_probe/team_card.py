"""Feishu interactive `/team` (`/agents`) manager card, bind confirmation card, and callback handler."""
import json
import re

from .ledger import LedgerError


def scan_group_history_bots(
    client,
    chat_id: str,
    *,
    self_open_id: str | None = None,
    excluded_user_ids: set[str] | frozenset[str] = frozenset(),
    page_size: int = 50,
) -> list[dict]:
    """Read recent group messages via Feishu REST API to discover previously @-mentioned bots without waking them.

    Excludes `self_open_id`, configured human `excluded_user_ids`, and any `open_id` observed as a
    human sender (`sender_type == "user"`) in the fetched window.
    """
    from lark_oapi.api.im.v1 import ListMessageRequest
    import lark_oapi as lark

    if not chat_id:
        return []
    req = (
        ListMessageRequest.builder()
        .container_id_type("chat")
        .container_id(chat_id)
        .sort_type("ByCreateTimeDesc")
        .page_size(max(1, min(int(page_size), 50)))
        .build()
    )
    resp = client.im.v1.message.list(req)
    if not resp.success() or resp.data is None:
        return []
    data = json.loads(lark.JSON.marshal(resp.data))
    items = data.get("items") or []

    human_oids = set(excluded_user_ids or ())
    if self_open_id:
        human_oids.add(self_open_id)
    for msg in items:
        sender = msg.get("sender") or {}
        if sender.get("sender_type") == "user" and sender.get("id_type") == "open_id":
            sid = sender.get("id")
            if isinstance(sid, str) and sid:
                human_oids.add(sid)

    found: dict[str, dict] = {}
    for msg in items:
        for m in msg.get("mentions") or []:
            oid = m.get("id")
            if not isinstance(oid, str) or not oid.startswith("ou_") or oid in human_oids:
                continue
            if m.get("id_type") not in {None, "", "open_id"}:
                continue
            name = (m.get("name") or "").strip()
            if oid not in found or (name and not found[oid]["display_name"]):
                found[oid] = {"open_id": oid, "display_name": name, "chat_id": chat_id}
    return list(found.values())


def _response(toast_type: str, toast_text: str, card: dict | None = None):
    from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTriggerResponse

    payload = {"toast": {"type": toast_type, "content": toast_text}}
    if card is not None:
        payload["card"] = {"type": "raw", "data": card}
    return P2CardActionTriggerResponse(payload)


def _chunk_buttons(buttons: list[dict], size: int = 3) -> list[list[dict]]:
    return [buttons[i:i + size] for i in range(0, len(buttons), size)]


def _mask_open_id(open_id: str) -> str:
    oid = (open_id or "").strip()
    if len(oid) <= 12:
        return oid
    return f"{oid[:6]}...{oid[-6:]}"


def suggest_agent_alias(display_name: str, open_id: str, existing_aliases: set[str] | None = None) -> str:
    """Default collaboration identifier to the Feishu bot's real display name (preserving prefixes & Unicode)."""
    existing = {a.lower() for a in (existing_aliases or set())}
    raw = (display_name or "").strip()
    cleaned = re.sub(r"\s+", "-", raw)
    cleaned = re.sub(r"[^\w.-]+", "-", cleaned).strip("-.")
    if not cleaned:
        tail = re.sub(r"[^a-z0-9]+", "", (open_id or "").lower())[-6:] or "node"
        cleaned = f"bot-{tail}"
    cleaned = cleaned[:44]
    if cleaned.lower() not in existing:
        return cleaned
    idx = 2
    while f"{cleaned}-{idx}".lower() in existing:
        idx += 1
    return f"{cleaned}-{idx}"


def sort_team_bindings(bindings: list[dict], *, self_agent: str) -> list[dict]:
    """Always place self node first, followed by other members ordered newest-bound first."""
    self_rows = [b for b in bindings if b.get("alias") == self_agent]
    others = [b for b in bindings if b.get("alias") != self_agent]
    others.sort(key=lambda b: (-float(b.get("updated_at") or 0.0), str(b.get("alias") or "").lower()))
    return self_rows + others


def build_team_manager_card(
    *,
    self_agent: str,
    bot_name: str,
    current_chat_id: str,
    current_chat_type: str,
    expected_user: str,
    bindings: list[dict],
    discovered: list[dict],
    chat_enabled: bool = True,
    primary_chat_id: str | None = None,
    authorized_chat_count: int = 1,
    prompt_reason: bool = False,
) -> dict:
    """Build interactive Feishu card showing bound team members, group status, and discovered unbound bots."""
    ordered = sort_team_bindings(bindings, self_agent=self_agent)
    bound_lines = []
    unbind_buttons = []
    for item in ordered:
        alias = item["alias"]
        disp = (item.get("display_name") or "").strip() or alias
        if alias == self_agent and disp.lower() == alias.lower() and bot_name:
            disp = bot_name
        chats = item.get("chat_ids") or []
        label_name = f"**{disp}**" if disp.lower() == alias.lower() else f"**{disp}**（`{alias}`）"
        if alias == self_agent:
            bound_lines.append(f"- {label_name} · 当前节点")
            continue
        if current_chat_type == "group":
            presence = "本群可用" if current_chat_id in chats else "暂未在本群确认（在本群发言或被 @ 一次即自动识别）"
        else:
            presence = f"已在 {len(chats)} 个群确认" if chats else "已绑定"
        bound_lines.append(f"- {label_name} · {presence}")
        btn_label = f"解绑 {disp}"
        if len(btn_label) > 22:
            btn_label = btn_label[:21] + "…"
        unbind_buttons.append({
            "tag": "button",
            "text": {"tag": "plain_text", "content": btn_label},
            "type": "default",
            "value": {
                "kind": "team_manager",
                "action": "unbind",
                "alias": alias,
                "display_name": disp,
                "chat_id": current_chat_id,
                "chat_type": current_chat_type,
                "expected_user": expected_user,
            },
        })

    elements: list[dict] = []
    if current_chat_type == "group":
        is_primary = bool(primary_chat_id and current_chat_id == primary_chat_id)
        if chat_enabled:
            scope_note = "主协作群 · 已启用" if is_primary else "已启用（可在本群直接 @ 派发任务与多 Agent 协作）"
            elements.append({
                "tag": "div",
                "text": {"tag": "lark_md", "content": f"**本群协作状态**：{scope_note}"},
            })
            if not is_primary:
                elements.append({
                    "tag": "action",
                    "actions": [{
                        "tag": "button",
                        "text": {"tag": "plain_text", "content": "停用本群协作"},
                        "type": "default",
                        "value": {
                            "kind": "team_manager",
                            "action": "disable_chat",
                            "chat_id": current_chat_id,
                            "chat_type": current_chat_type,
                            "expected_user": expected_user,
                        },
                    }],
                })
        else:
            notice = (
                "**本群尚未启用协作**（新群默认静默，不会执行刚才的消息）。\n"
                "点击下方「启用本群协作」后，即可直接在本群 @ 我发任务或与其他 Bot 协作（启用后请重发原消息）。"
                if prompt_reason
                else "**本群协作状态**：未启用（新群默认静默，点击下方按钮即可在本群开启任务与多 Agent 协作）"
            )
            elements.append({
                "tag": "div",
                "text": {
                    "tag": "lark_md",
                    "content": notice,
                },
            })
            elements.append({
                "tag": "action",
                "actions": [{
                    "tag": "button",
                    "text": {"tag": "plain_text", "content": "启用本群协作"},
                    "type": "primary",
                    "value": {
                        "kind": "team_manager",
                        "action": "enable_chat",
                        "chat_id": current_chat_id,
                        "chat_type": current_chat_type,
                        "expected_user": expected_user,
                    },
                }],
            })
        elements.append({"tag": "hr"})
    else:
        elements.append({
            "tag": "div",
            "text": {
                "tag": "lark_md",
                "content": f"**已启用协作群**：共 {authorized_chat_count} 个群（将 Bot 拉入新群后，在群里直接 `@本Bot` 即可弹出「启用本群协作」确认卡片）",
            },
        })
        elements.append({"tag": "hr"})

    elements.append({
        "tag": "div",
        "text": {
            "tag": "lark_md",
            "content": f"**已绑定协作成员（共 {len(ordered)} 个）**\n" + "\n".join(bound_lines),
        },
    })
    for row in _chunk_buttons(unbind_buttons, 3):
        elements.append({"tag": "action", "actions": row})

    elements.append({"tag": "hr"})

    top_disc = discovered[:8]
    if top_disc:
        disc_lines = []
        bind_buttons = []
        for idx, item in enumerate(top_disc, 1):
            oid = item["open_id"]
            disp = item.get("display_name") or _mask_open_id(oid)
            chats = item.get("chat_ids") or []
            if current_chat_type == "group":
                where = "在本群发现" if current_chat_id in chats else f"在其他共同群发现（{len(chats)} 个群）"
            else:
                where = f"在 {len(chats)} 个共同群发现"
            disc_lines.append(f"{idx}. **{disp}**（`{_mask_open_id(oid)}`）· {where}")
            btn_label = f"+ 绑定 {disp}"
            if len(btn_label) > 22:
                btn_label = btn_label[:21] + "…"
            bind_buttons.append({
                "tag": "button",
                "text": {"tag": "plain_text", "content": btn_label},
                "type": "primary",
                "value": {
                    "kind": "team_manager",
                    "action": "bind_discovered",
                    "open_id": oid,
                    "display_name": disp,
                    "chat_id": current_chat_id,
                    "chat_type": current_chat_type,
                    "expected_user": expected_user,
                },
            })
        elements.append({
            "tag": "div",
            "text": {
                "tag": "lark_md",
                "content": f"**共同群中近期发现的未绑定 Bot（共 {len(discovered)} 个）**\n" + "\n".join(disc_lines),
            },
        })
        for row in _chunk_buttons(bind_buttons, 3):
            elements.append({"tag": "action", "actions": row})
    else:
        elements.append({
            "tag": "div",
            "text": {
                "tag": "lark_md",
                "content": (
                    "**共同群中近期发现的未绑定 Bot**\n"
                    "暂未发现新的未绑定 Bot。在共同群里发 `@本Bot /team add @对方Bot` 可立即识别并确认绑定。"
                ),
            },
        })

    elements.append({
        "tag": "note",
        "elements": [{
            "tag": "plain_text",
            "content": "直绑指令：群内 @本Bot /team add @对方Bot [自定义别名] · 解绑：/team remove <别名>",
        }],
    })

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "title": {"tag": "plain_text", "content": f"{bot_name} · 协作团队管理"},
            "template": "indigo",
        },
        "elements": elements,
    }


def build_team_confirm_card(
    *,
    bot_name: str,
    alias: str,
    open_id: str,
    display_name: str,
    chat_id: str,
    expected_user: str,
    state: str = "pending",
    note: str | None = None,
) -> dict:
    """Build a confirmation card for `/team add @TargetBot [alias]`."""
    masked = _mask_open_id(open_id)
    if state == "confirmed":
        return {
            "config": {"wide_screen_mode": True},
            "header": {
                "title": {"tag": "plain_text", "content": f"✓ {bot_name} · 已绑定协作成员"},
                "template": "green",
            },
            "elements": [{
                "tag": "div",
                "text": {
                    "tag": "lark_md",
                    "content": (
                        f"已将 **{display_name}** 绑定为协作成员 **`{alias}`**（`{masked}`）。\n"
                        + (note or "现在可以直接在共同群内参与多 Agent 协作派发；如需解除可发 `/team remove " + alias + "`。")
                    ),
                },
            }],
        }
    if state == "cancelled":
        return {
            "config": {"wide_screen_mode": True},
            "header": {
                "title": {"tag": "plain_text", "content": f"{bot_name} · 已取消绑定"},
                "template": "grey",
            },
            "elements": [{
                "tag": "div",
                "text": {
                    "tag": "lark_md",
                    "content": f"已取消绑定 **{display_name}**（`{masked}`），团队成员列表未变更。",
                },
            }],
        }
    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "title": {"tag": "plain_text", "content": f"{bot_name} · 确认绑定协作成员"},
            "template": "blue",
        },
        "elements": [
            {
                "tag": "div",
                "text": {
                    "tag": "lark_md",
                    "content": (
                        f"识别到群内目标 Bot：\n"
                        f"- **名称**：{display_name}\n"
                        f"- **协作别名**：`{alias}`\n"
                        f"- **应用内身份**：`{masked}`\n"
                        f"- **登记群聊**：`{chat_id}`"
                    ),
                },
            },
            {
                "tag": "action",
                "actions": [
                    {
                        "tag": "button",
                        "text": {"tag": "plain_text", "content": "确认绑定"},
                        "type": "primary",
                        "value": {
                            "kind": "team_manager",
                            "action": "confirm_add",
                            "alias": alias,
                            "open_id": open_id,
                            "display_name": display_name,
                            "chat_id": chat_id,
                            "expected_user": expected_user,
                        },
                    },
                    {
                        "tag": "button",
                        "text": {"tag": "plain_text", "content": "取消"},
                        "type": "default",
                        "value": {
                            "kind": "team_manager",
                            "action": "cancel_add",
                            "alias": alias,
                            "open_id": open_id,
                            "display_name": display_name,
                            "chat_id": chat_id,
                            "expected_user": expected_user,
                        },
                    },
                ],
            },
            {
                "tag": "note",
                "elements": [{
                    "tag": "plain_text",
                    "content": "身份在当前 Bot 的所有群聊中全局复用，实际派发仅对确认同在目标群内的成员生效。",
                }],
            },
        ],
    }


class TeamCardHandler:
    """Authenticate and handle button clicks on `/team` manager and confirmation cards."""

    def __init__(self, runtime, app_id: str, *, bot_name: str):
        self.runtime = runtime
        self.app_id = app_id
        self.bot_name = bot_name

    def _rebuild_manager(self, *, chat_id: str, chat_type: str, expected_user: str) -> dict:
        return build_team_manager_card(
            self_agent=self.runtime.endpoint.agent,
            bot_name=self.bot_name,
            current_chat_id=chat_id,
            current_chat_type=chat_type,
            expected_user=expected_user,
            bindings=self.runtime.ledger.list_team_bindings(active_only=True),
            discovered=self.runtime.ledger.list_discovered_bots(exclude_bound=True),
            chat_enabled=self.runtime.is_chat_authorized(chat_id) if chat_type == "group" else True,
            primary_chat_id=self.runtime.endpoint.chat_id,
            authorized_chat_count=len(self.runtime.ledger.list_authorized_chats()),
        )

    def handle_trigger(self, data):
        header = getattr(data, "header", None)
        event_app_id = getattr(header, "app_id", None) if header is not None else None
        if event_app_id and event_app_id != self.app_id:
            return _response("error", "应用身份不匹配，已拒绝")

        event = getattr(data, "event", None)
        operator = getattr(event, "operator", None)
        action_obj = getattr(event, "action", None)
        operator_open_id = getattr(operator, "open_id", None)
        value = getattr(action_obj, "value", None)
        if not isinstance(value, dict) or value.get("kind") != "team_manager":
            return _response("error", "无效的团队卡片参数")

        expected_user = value.get("expected_user")
        if not isinstance(expected_user, str) or operator_open_id != expected_user:
            return _response("warning", "仅发起该面板的授权本人可修改团队成员")

        action = value.get("action")
        chat_id = str(value.get("chat_id") or self.runtime.endpoint.chat_id)
        chat_type = str(value.get("chat_type") or "group")

        try:
            if action == "enable_chat":
                self.runtime.enable_chat(chat_id)
                return _response(
                    "success",
                    "已启用本群协作",
                    self._rebuild_manager(chat_id=chat_id, chat_type=chat_type, expected_user=expected_user),
                )
            if action == "disable_chat":
                changed = self.runtime.disable_chat(chat_id)
                return _response(
                    "success" if changed else "info",
                    "已停用本群协作" if changed else "本群当前未启用协作",
                    self._rebuild_manager(chat_id=chat_id, chat_type=chat_type, expected_user=expected_user),
                )
            if action == "unbind":
                alias = str(value.get("alias") or "").strip()
                disp = str(value.get("display_name") or alias).strip()
                removed = self.runtime.unbind_team_member(alias)
                toast = f"已解绑成员：{disp}" if removed else f"成员 {disp} 当前未绑定"
                return _response(
                    "success" if removed else "info",
                    toast,
                    self._rebuild_manager(chat_id=chat_id, chat_type=chat_type, expected_user=expected_user),
                )
            if action == "ignore_unbound":
                disp = str(value.get("display_name") or value.get("open_id") or "未命名机器人").strip()
                collapsed = {
                    "config": {"wide_screen_mode": True},
                    "header": {
                        "template": "grey",
                        "title": {"tag": "plain_text", "content": "已暂不绑定该同伴"},
                    },
                    "elements": [
                        {
                            "tag": "div",
                            "text": {
                                "tag": "lark_md",
                                "content": f"已忽略 **{disp}** 的本次协作请求。如需稍后绑定，可随时发送 `/team`。",
                            },
                        }
                    ],
                }
                return _response("info", f"已暂不绑定：{disp}", collapsed)
            if action == "bind_discovered":
                oid = str(value.get("open_id") or "").strip()
                disp = str(value.get("display_name") or "").strip()
                existing = set(self.runtime.endpoint.bindings.keys())
                alias = suggest_agent_alias(disp, oid, existing)
                chat_for_bind = chat_id if chat_type == "group" else None
                row = self.runtime.bind_team_member(
                    alias, oid, display_name=disp, chat_id=chat_for_bind
                )
                is_local = callable(getattr(self.runtime, "is_colocated_peer", None)) and self.runtime.is_colocated_peer(row["alias"])
                toast = (
                    f"已绑定 {row['display_name']}（已同步本机双向互认）"
                    if is_local
                    else f"已绑定 {row['display_name']}（外部机器人需双向信任，请确认对方侧也已加白名单）"
                )
                return _response(
                    "success",
                    toast,
                    self._rebuild_manager(chat_id=chat_id, chat_type=chat_type, expected_user=expected_user),
                )
            if action == "confirm_add":
                alias = str(value.get("alias") or "").strip()
                oid = str(value.get("open_id") or "").strip()
                disp = str(value.get("display_name") or alias).strip()
                row = self.runtime.bind_team_member(
                    alias, oid, display_name=disp, chat_id=chat_id
                )
                card = build_team_confirm_card(
                    bot_name=self.bot_name,
                    alias=row["alias"],
                    open_id=row["open_id"],
                    display_name=row["display_name"],
                    chat_id=chat_id,
                    expected_user=expected_user,
                    state="confirmed",
                )
                is_local = callable(getattr(self.runtime, "is_colocated_peer", None)) and self.runtime.is_colocated_peer(row["alias"])
                toast = (
                    f"已绑定协作成员：{row['display_name']}（已同步本机双向互认）"
                    if is_local
                    else f"已绑定协作成员：{row['display_name']}（外部机器人需双向信任，请确认对方侧也已加白名单）"
                )
                return _response("success", toast, card)
            if action == "cancel_add":
                alias = str(value.get("alias") or "").strip()
                oid = str(value.get("open_id") or "").strip()
                disp = str(value.get("display_name") or alias).strip()
                card = build_team_confirm_card(
                    bot_name=self.bot_name,
                    alias=alias,
                    open_id=oid,
                    display_name=disp,
                    chat_id=chat_id,
                    expected_user=expected_user,
                    state="cancelled",
                )
                return _response("info", "已取消绑定", card)
        except LedgerError as exc:
            return _response("warning", str(exc))

        return _response("error", "不支持的团队操作")
