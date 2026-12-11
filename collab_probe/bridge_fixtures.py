"""Synthetic offline event fixtures for `feishu-at bridge` and external L1 hosts.

All identifiers in this module are strictly synthetic (`cli_test_bridge`,
`oc_group_test`, `oc_dm_test`, `ou_bot_self`, `ou_bot_peer`, `ou_human_owner`).
"""
from __future__ import annotations

import json
import time
from typing import Any

SYNTHETIC_APP_ID = "cli_test_bridge"
SYNTHETIC_GROUP_CHAT_ID = "oc_group_test"
SYNTHETIC_DM_CHAT_ID = "oc_dm_test"
SYNTHETIC_SELF_OPEN_ID = "ou_bot_self"
SYNTHETIC_PEER_OPEN_ID = "ou_bot_peer"
SYNTHETIC_OWNER_OPEN_ID = "ou_human_owner"


def _make_message_event(
    *,
    event_id: str,
    message_id: str,
    chat_id: str,
    chat_type: str,
    sender_type: str,
    sender_open_id: str,
    text: str,
    create_time_ms: int,
    mentions: list[dict[str, Any]] | None = None,
    parent_id: str | None = None,
    root_id: str | None = None,
    message_type: str = "text",
) -> dict[str, Any]:
    msg: dict[str, Any] = {
        "message_id": message_id,
        "chat_id": chat_id,
        "chat_type": chat_type,
        "message_type": message_type,
        "content": json.dumps({"text": text}, ensure_ascii=False),
        "create_time": str(int(create_time_ms)),
    }
    if mentions is not None:
        msg["mentions"] = mentions
    if parent_id:
        msg["parent_id"] = parent_id
    if root_id:
        msg["root_id"] = root_id
    return {
        "schema": "2.0",
        "header": {
            "event_id": event_id,
            "event_type": "im.message.receive_v1",
            "app_id": SYNTHETIC_APP_ID,
            "create_time": str(int(create_time_ms)),
        },
        "event": {
            "sender": {
                "sender_type": sender_type,
                "sender_id": {"open_id": sender_open_id},
            },
            "message": msg,
        },
    }


def _self_mention(name: str = "TestBot") -> list[dict[str, Any]]:
    return [
        {
            "key": "@_user_1",
            "id": {"open_id": SYNTHETIC_SELF_OPEN_ID},
            "name": name,
        }
    ]


def build_synthetic_bridge_fixtures(*, now: float | None = None) -> list[dict[str, Any]]:
    """Build the 11 standard offline synthetic test cases (10 message + 1 bot_added).

    Covers every group-chat, DM, relay-budget, closing-ack, quoted anti-false-positive,
    stale redelivery, and bot-added edge case needed before joining a multi-bot group.
    """
    base_sec = time.time() if now is None else float(now)
    now_ms = int(base_sec * 1000)

    relay_events: list[dict[str, Any]] = []
    prev_mid = "om_relay_human_root"
    for hop in range(1, 12):
        mid = f"om_relay_hop_{hop:02d}"
        relay_events.append(
            _make_message_event(
                event_id=f"ev_relay_hop_{hop:02d}",
                message_id=mid,
                chat_id=SYNTHETIC_GROUP_CHAT_ID,
                chat_type="group",
                sender_type="app",
                sender_open_id=SYNTHETIC_PEER_OPEN_ID,
                text=f"@_user_1 第 {hop} 跳协作接力：请继续核对状态。",
                create_time_ms=now_ms - (12 - hop) * 1000,
                mentions=_self_mention(),
                parent_id=prev_mid,
                root_id="om_relay_human_root",
            )
        )
        prev_mid = mid

    bot_added_raw = {
        "schema": "2.0",
        "header": {
            "event_id": "ev_bot_added_01",
            "event_type": "im.chat.member.bot.added_v1",
            "app_id": SYNTHETIC_APP_ID,
            "create_time": str(now_ms),
        },
        "event": {
            "chat_id": SYNTHETIC_GROUP_CHAT_ID,
            "name": "Synthetic Collab Group",
            "operator_id": {"open_id": SYNTHETIC_OWNER_OPEN_ID},
        },
    }

    return [
        {
            "id": "01_group_human_no_mention",
            "description": "群聊人类普通消息（未 @自己）",
            "expected_host_action": "ignore",
            "expected_stale": False,
            "event_type": "im.message.receive_v1",
            "events": [
                _make_message_event(
                    event_id="ev_01_group_human_no_mention",
                    message_id="om_01_group_human_no_mention",
                    chat_id=SYNTHETIC_GROUP_CHAT_ID,
                    chat_type="group",
                    sender_type="user",
                    sender_open_id=SYNTHETIC_OWNER_OPEN_ID,
                    text="大家今天进展怎么样？",
                    create_time_ms=now_ms - 5000,
                    mentions=[],
                )
            ],
        },
        {
            "id": "02_group_human_at_self",
            "description": "群聊人类原生 @自己",
            "expected_host_action": "accept",
            "expected_stale": False,
            "event_type": "im.message.receive_v1",
            "events": [
                _make_message_event(
                    event_id="ev_02_group_human_at_self",
                    message_id="om_02_group_human_at_self",
                    chat_id=SYNTHETIC_GROUP_CHAT_ID,
                    chat_type="group",
                    sender_type="user",
                    sender_open_id=SYNTHETIC_OWNER_OPEN_ID,
                    text="@_user_1 帮我看一下今天几号",
                    create_time_ms=now_ms - 4000,
                    mentions=_self_mention(),
                )
            ],
        },
        {
            "id": "03_group_bot_no_mention",
            "description": "群聊 Bot 消息不带 @自己",
            "expected_host_action": "ignore",
            "expected_stale": False,
            "event_type": "im.message.receive_v1",
            "events": [
                _make_message_event(
                    event_id="ev_03_group_bot_no_mention",
                    message_id="om_03_group_bot_no_mention",
                    chat_id=SYNTHETIC_GROUP_CHAT_ID,
                    chat_type="group",
                    sender_type="app",
                    sender_open_id=SYNTHETIC_PEER_OPEN_ID,
                    text="大家好，我是同伴 Bot（已就绪，无需回复）。",
                    create_time_ms=now_ms - 3500,
                    mentions=[],
                )
            ],
        },
        {
            "id": "04_group_bot_at_self",
            "description": "群聊 Bot 消息带原生 @自己（真实派发）",
            "expected_host_action": "accept",
            "expected_stale": False,
            "event_type": "im.message.receive_v1",
            "events": [
                _make_message_event(
                    event_id="ev_04_group_bot_at_self",
                    message_id="om_04_group_bot_at_self",
                    chat_id=SYNTHETIC_GROUP_CHAT_ID,
                    chat_type="group",
                    sender_type="app",
                    sender_open_id=SYNTHETIC_PEER_OPEN_ID,
                    text="@_user_1 请协助核对最近一次构建产物哈希并回报。",
                    create_time_ms=now_ms - 3000,
                    mentions=_self_mention(),
                )
            ],
        },
        {
            "id": "05_group_bot_closing_ack",
            "description": "群聊 Bot 纯确认/免回复消息（应静默防死循环）",
            "expected_host_action": "silent",
            "expected_stale": False,
            "event_type": "im.message.receive_v1",
            "events": [
                _make_message_event(
                    event_id="ev_05_group_bot_closing_ack",
                    message_id="om_05_group_bot_closing_ack",
                    chat_id=SYNTHETIC_GROUP_CHAT_ID,
                    chat_type="group",
                    sender_type="app",
                    sender_open_id=SYNTHETIC_PEER_OPEN_ID,
                    text="@_user_1 收到，谢谢，无需回复。",
                    create_time_ms=now_ms - 2500,
                    mentions=_self_mention(),
                )
            ],
        },
        {
            "id": "06_group_quoted_no_reply_task",
            "description": "群聊带「无需回复」字样的真实任务（反误杀）",
            "expected_host_action": "accept",
            "expected_stale": False,
            "event_type": "im.message.receive_v1",
            "events": [
                _make_message_event(
                    event_id="ev_06_group_quoted_no_reply_task",
                    message_id="om_06_group_quoted_no_reply_task",
                    chat_id=SYNTHETIC_GROUP_CHAT_ID,
                    chat_type="group",
                    sender_type="user",
                    sender_open_id=SYNTHETIC_OWNER_OPEN_ID,
                    text="@_user_1 帮我查一下代码里「无需回复」这个过滤规则有没有误杀测试。",
                    create_time_ms=now_ms - 2000,
                    mentions=_self_mention(),
                )
            ],
        },
        {
            "id": "07_group_relay_11_hops",
            "description": "群聊 11 跳连续中继序列（1–10 跳放行，第 11 跳硬拦）",
            "expected_host_action": "block_on_11th_hop",
            "expected_stale": False,
            "event_type": "im.message.receive_v1",
            "events": relay_events,
        },
        {
            "id": "08_group_reply_to_reply",
            "description": "群聊多轮引用追问（reply_to_reply，带 parent_id/root_id）",
            "expected_host_action": "accept_keep_parent_id",
            "expected_stale": False,
            "event_type": "im.message.receive_v1",
            "events": [
                _make_message_event(
                    event_id="ev_08_group_reply_to_reply",
                    message_id="om_08_group_reply_to_reply",
                    chat_id=SYNTHETIC_GROUP_CHAT_ID,
                    chat_type="group",
                    sender_type="user",
                    sender_open_id=SYNTHETIC_OWNER_OPEN_ID,
                    text="@_user_1 顺着上一条继续追问：第 2 点具体耗时是多少？",
                    create_time_ms=now_ms - 1500,
                    mentions=_self_mention(),
                    parent_id="om_prev_bot_reply",
                    root_id="om_02_group_human_at_self",
                )
            ],
        },
        {
            "id": "09_dm_ordinary_text",
            "description": "私聊 p2p 普通文本（无 @，回归必过且允许贴 OK）",
            "expected_host_action": "accept_dm_and_react_ok",
            "expected_stale": False,
            "event_type": "im.message.receive_v1",
            "events": [
                _make_message_event(
                    event_id="ev_09_dm_ordinary_text",
                    message_id="om_09_dm_ordinary_text",
                    chat_id=SYNTHETIC_DM_CHAT_ID,
                    chat_type="p2p",
                    sender_type="user",
                    sender_open_id=SYNTHETIC_OWNER_OPEN_ID,
                    text="配对确认，回我一句即可。",
                    create_time_ms=now_ms - 1000,
                    mentions=None,
                )
            ],
        },
        {
            "id": "10_stale_redelivered_event",
            "description": "陈旧重推事件（create_time 一小时前，预期正常落库且 stale=true）",
            "expected_host_action": "skip_stale",
            "expected_stale": True,
            "event_type": "im.message.receive_v1",
            "events": [
                _make_message_event(
                    event_id="ev_10_stale_redelivered",
                    message_id="om_10_stale_redelivered",
                    chat_id=SYNTHETIC_DM_CHAT_ID,
                    chat_type="p2p",
                    sender_type="user",
                    sender_open_id=SYNTHETIC_OWNER_OPEN_ID,
                    text="一小时前发出的旧消息，被飞书重推。",
                    create_time_ms=now_ms - 3600 * 1000,
                    mentions=None,
                )
            ],
        },
        {
            "id": "11_bot_added_event",
            "description": "im.chat.member.bot.added_v1 进群事件（预期原样落库透传）",
            "expected_host_action": "passthrough_bot_added",
            "expected_stale": False,
            "event_type": "im.chat.member.bot.added_v1",
            "events": [bot_added_raw],
        },
    ]
