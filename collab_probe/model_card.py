"""Feishu interactive `/model` picker card and WebSocket callback handler."""
import json
import time
from uuid import NAMESPACE_URL, uuid5

from .commands import VALID_EFFORTS


def _response(toast_type: str, toast_text: str, card: dict | None = None):
    from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTriggerResponse

    payload = {"toast": {"type": toast_type, "content": toast_text}}
    if card is not None:
        payload["card"] = {"type": "raw", "data": card}
    return P2CardActionTriggerResponse(payload)


def _chunk_buttons(buttons: list[dict], size: int = 4) -> list[list[dict]]:
    return [buttons[i:i + size] for i in range(0, len(buttons), size)]


def build_model_picker_card(
    *,
    bot_name: str,
    thread_key: str,
    expected_user: str,
    current_model: str,
    current_effort: str,
    models: list[dict],
) -> dict:
    """Build an interactive Feishu card for one-click model & reasoning effort switching."""
    active_entry = next((m for m in models if m["id"] == current_model), None)
    if active_entry is None and models:
        active_entry = next((m for m in models if m.get("is_default")), models[0])
    efforts = (active_entry or {}).get("efforts") or ["low", "medium", "high"]

    list_lines = []
    for idx, m in enumerate(models, 1):
        mark = "（当前）" if m["id"] == current_model else ("（默认）" if m.get("is_default") else "")
        list_lines.append(f"{idx}. `{m['id']}` {mark}".strip())

    summary_md = (
        f"**当前模型**：`{current_model}` · **推理强度**：`{current_effort}`\n"
        + "\n".join(list_lines)
    )

    model_buttons = []
    for idx, m in enumerate(models, 1):
        is_current = m["id"] == current_model
        label = f"✓ {idx}. {m['display_name']}" if is_current else f"{idx}. {m['display_name']}"
        model_buttons.append({
            "tag": "button",
            "text": {"tag": "plain_text", "content": label},
            "type": "primary" if is_current else "default",
            "value": {
                "kind": "model_picker",
                "action": "select_model",
                "model": m["id"],
                "thread_key": thread_key,
                "expected_user": expected_user,
            },
        })

    effort_buttons = []
    for eff in efforts:
        is_current = eff == current_effort
        effort_buttons.append({
            "tag": "button",
            "text": {"tag": "plain_text", "content": f"✓ {eff}" if is_current else eff},
            "type": "primary" if is_current else "default",
            "value": {
                "kind": "model_picker",
                "action": "select_effort",
                "effort": eff,
                "thread_key": thread_key,
                "expected_user": expected_user,
            },
        })
    effort_buttons.append({
        "tag": "button",
        "text": {"tag": "plain_text", "content": "恢复默认"},
        "type": "default",
        "value": {
            "kind": "model_picker",
            "action": "reset",
            "thread_key": thread_key,
            "expected_user": expected_user,
        },
    })

    elements: list[dict] = [
        {"tag": "div", "text": {"tag": "lark_md", "content": summary_md}},
        {"tag": "hr"},
        {"tag": "div", "text": {"tag": "lark_md", "content": "**点击切换模型**"}},
    ]
    for row in _chunk_buttons(model_buttons, 4):
        elements.append({"tag": "action", "actions": row})
    elements.append({"tag": "div", "text": {"tag": "lark_md", "content": "**点击切换推理强度**"}})
    for row in _chunk_buttons(effort_buttons, 4):
        elements.append({"tag": "action", "actions": row})
    elements.append({
        "tag": "note",
        "elements": [{
            "tag": "plain_text",
            "content": "也支持文字切换：/model 序号 · /model high · /model reset（不清空当前对话上下文）",
        }],
    })

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "title": {"tag": "plain_text", "content": f"{bot_name} · 模型与推理强度"},
            "template": "blue",
        },
        "elements": elements,
    }


def send_model_picker_card(client, *, app_id: str, chat_id: str, card: dict, msg_uuid: str) -> str:
    from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody

    req = (
        CreateMessageRequest.builder()
        .receive_id_type("chat_id")
        .request_body(
            CreateMessageRequestBody.builder()
            .receive_id(chat_id)
            .msg_type("interactive")
            .content(json.dumps(card, ensure_ascii=False))
            .uuid(msg_uuid)
            .build()
        )
        .build()
    )
    resp = None
    for attempt in range(1, 5):
        try:
            resp = client.im.v1.message.create(req)
            break
        except (ConnectionError, TimeoutError, OSError):
            if attempt == 4:
                raise
            time.sleep(min(attempt, 3))
    if not resp.success():
        raise RuntimeError(f"Feishu model picker card failed code={resp.code}")
    mid = getattr(resp.data, "message_id", None)
    if not mid:
        raise RuntimeError("missing message_id on model picker card")
    return mid


class ModelPickerCardHandler:
    """Authenticate and handle one-click model/effort button clicks on `/model` cards."""

    def __init__(self, ledger, app_id: str, catalog, *, bot_name: str, default_model_fn):
        self.ledger = ledger
        self.app_id = app_id
        self.catalog = catalog
        self.bot_name = bot_name
        self.default_model_fn = default_model_fn

    def _effective(self, thread_key: str) -> tuple[str, str]:
        dm, de = self.default_model_fn()
        prefs = self.ledger.get_conversation_model_prefs(thread_key)
        if not prefs:
            return dm, de
        return prefs.get("model") or dm, prefs.get("reasoning_effort") or de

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
        if not isinstance(value, dict) or value.get("kind") != "model_picker":
            return _response("error", "无效的模型卡片参数")

        expected_user = value.get("expected_user")
        thread_key = value.get("thread_key")
        action = value.get("action")
        if not isinstance(thread_key, str) or not thread_key or not isinstance(expected_user, str):
            return _response("error", "缺少会话绑定信息")
        if operator_open_id != expected_user:
            return _response("warning", "仅发起该面板的本人可切换此会话模型")

        models = self.catalog.list_models()
        if action == "select_model":
            model_id = value.get("model")
            entry = self.catalog.get(model_id) if isinstance(model_id, str) else None
            if entry is None:
                return _response("error", "未找到该模型")
            _, cur_effort = self._effective(thread_key)
            efforts = entry.get("efforts") or []
            adjusted_effort = cur_effort if (not efforts or cur_effort in efforts) else efforts[0]
            self.ledger.set_conversation_model_prefs(
                thread_key, model=entry["id"], reasoning_effort=adjusted_effort
            )
            toast_text = f"已切换模型：{entry['display_name']}（{adjusted_effort}）"
        elif action == "select_effort":
            effort = str(value.get("effort") or "").lower()
            if effort not in VALID_EFFORTS:
                return _response("error", "不支持的推理强度")
            self.ledger.set_conversation_model_prefs(thread_key, reasoning_effort=effort)
            toast_text = f"已切换推理强度：{effort}"
        elif action == "reset":
            self.ledger.set_conversation_model_prefs(thread_key, clear=True)
            dm, de = self._effective(thread_key)
            toast_text = f"已恢复默认：{dm}（{de}）"
        else:
            return _response("error", "不支持的操作")

        cur_model, cur_effort = self._effective(thread_key)
        updated_card = build_model_picker_card(
            bot_name=self.bot_name,
            thread_key=thread_key,
            expected_user=expected_user,
            current_model=cur_model,
            current_effort=cur_effort,
            models=models,
        )
        return _response("success", toast_text, updated_card)
