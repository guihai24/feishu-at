"""Offline unit tests for shared pure-stdlib `collab_probe/l1_rules.py`."""
from __future__ import annotations

import subprocess
import sys

from collab_probe.bridge_fixtures import (
    SYNTHETIC_GROUP_CHAT_ID,
    SYNTHETIC_OWNER_OPEN_ID,
    SYNTHETIC_PEER_OPEN_ID,
    SYNTHETIC_SELF_OPEN_ID,
    build_synthetic_bridge_fixtures,
)
from collab_probe.bridge import extract_normalized_event_fields
from collab_probe.l1_rules import (
    BOT_HANDSHAKE_RE,
    bot_welcome_idempotency_key,
    build_group_welcome_text,
    build_help_text,
    compute_chat_relay_budget,
    evaluate_inbound_event,
    is_closing_ack,
    is_help_command,
    is_human_stop_command,
)


def _norm_ev(raw: dict, *, stale: bool = False, seq: int = 1) -> dict:
    norm = extract_normalized_event_fields(raw, bot_open_id=SYNTHETIC_SELF_OPEN_ID)
    msg = (raw.get("event") or {}).get("message") or {}
    return {
        "seq": seq,
        "event_type": (raw.get("header") or {}).get("event_type", "im.message.receive_v1"),
        "message_id": msg.get("message_id"),
        "chat_id": msg.get("chat_id"),
        "chat_type": msg.get("chat_type"),
        "stale": stale,
        "received_at": 1700000000.0 + seq,
        **norm,
        "raw": raw,
    }


def test_l1_rules_module_is_pure_stdlib():
    code = (
        "import sys, collab_probe.l1_rules; "
        "bad = [m for m in ('lark_oapi', 'requests', 'yaml', 'sqlite3') if m in sys.modules]; "
        "assert not bad, f'unexpected imports: {bad}'"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_human_stop_command_positive_and_anti_false_positive():
    positives = [
        "/stop",
        "stop",
        "停",
        "停止",
        "停一下",
        "别数了",
        "结束",
        "结束了",
        "不用了",
        "取消任务",
        "结束，不用计数了",
        "好了，停吧",
        "@_user_1 停止",
    ]
    for s in positives:
        assert is_human_stop_command(s) is True, f"expected stop for {s!r}"

    negatives = [
        "会议结束了帮我总结",
        "帮我查停止服务的公告",
        "不用了先帮我改下代码",
        "请帮我取消这个定时任务的注释",
        "请问怎么停止服务？",
        "结束之后请你分析一下原因",
        "帮我写一个 stop 函数",
    ]
    for s in negatives:
        assert is_human_stop_command(s) is False, f"unexpected stop false-positive for {s!r}"


def test_closing_ack_and_group_welcome_compatibility():
    welcome = build_group_welcome_text(
        "Muse-2",
        discovered_bot_names=["Muse-1", "Mini-Hermes"],
        role="日常信息整理、长期记忆与跨群协同",
    )
    assert BOT_HANDSHAKE_RE.match(welcome) is not None
    assert BOT_HANDSHAKE_RE.match(welcome).group(1) == "Muse-2"
    assert is_closing_ack(welcome) is True
    # Plain language: names (not counts), role, trust boundary, 3 usage lines, how to add missing peers.
    assert "Muse-1、Mini-Hermes" in welcome
    assert "我擅长：日常信息整理、长期记忆与跨群协同" in welcome
    assert "仅响应主人与已确认的同伴" in welcome
    assert "OK 表情" in welcome and "停止" in welcome and "帮助" in welcome and "状态" in welcome
    assert "被 @ 一次即可识别" in welcome
    assert len(welcome.splitlines()) <= 8
    # No engineering jargon / internal ids leak into user-facing welcome.
    for jargon in ("骨架", "Bridge", "bridge", "uuid", "认领", "claim", "ou_", "cli_", "历史已发现", "可见 "):
        assert jargon not in welcome

    # 30-min chat-scoped dedupe key stability
    k1 = bot_welcome_idempotency_key("oc_g1", window_seconds=1800, now=1800 * 100 + 10)
    k2 = bot_welcome_idempotency_key("oc_g1", window_seconds=1800, now=1800 * 100 + 1799)
    k3 = bot_welcome_idempotency_key("oc_g1", window_seconds=1800, now=1800 * 101 + 1)
    assert k1 == k2 and k1 != k3

    # Anti-false-positive closing ack
    assert is_closing_ack("收到，谢谢，无需回复。") is True
    assert is_closing_ack("收到，第二轮请重新评审方案 B") is False
    assert is_closing_ack("帮我查一下代码里「无需回复」这个过滤规则有没有误杀测试。") is False

    # Help matcher & text
    assert is_help_command("帮助") is True
    assert is_help_command("/help") is True
    assert is_help_command("帮我写帮助文档") is False
    assert "10 次" in build_help_text("Muse-2", relay_limit=10)


def test_welcome_stays_silent_even_when_peer_names_contain_action_words():
    welcome = build_group_welcome_text(
        "Muse-2",
        discovered_bot_names=["数据分析助手", "代码检查Bot", "执行官"],
        role="请帮我分析并检查执行结果",
    )
    assert BOT_HANDSHAKE_RE.match(welcome)
    assert is_closing_ack(welcome) is True


def test_welcome_names_are_sanitized_deduped_truncated_and_never_ids():
    names = ["Alice", "Alice", "ou_abcdef123456", "cli_a1b2c3", "  ", "Muse-2"] + [f"Bot{i}" for i in range(10)]
    welcome = build_group_welcome_text("Muse-2", discovered_bot_names=names)
    assert "ou_" not in welcome and "cli_" not in welcome
    assert welcome.count("Alice") == 1
    assert "Muse-2、" not in welcome  # never lists itself
    assert "Bot6" in welcome and "Bot7" not in welcome  # Alice + Bot0..Bot6 = 8 listed
    assert "等共 11 位" in welcome  # truncated tail keeps the true total (Alice + Bot0..Bot9)

    empty = build_group_welcome_text("Muse-2")
    assert "暂时还没认识" in empty and "被 @ 一次即可识别" in empty

    l2 = build_group_welcome_text("Codex-1", team_command_hint=True)
    assert "/team" in l2 and "/stop" in l2 and "/status" in l2


def test_status_query_matcher_and_human_status_reply():
    from collab_probe.l1_rules import format_human_status_reply, humanize_decision_reason, is_status_query

    for q in ("状态", "刚才怎么没回", "怎么没回？", "为什么没回我", "在线吗"):
        assert is_status_query(q) is True
    for q in ("帮我查一下状态页面的代码", "状态码 409 是什么意思", "今天几号"):
        assert is_status_query(q) is False

    now = 10_000.0
    health = {"connected": True, "connected_since": now - 7200, "last_event_at": now - 30, "open_claims": 1, "waiting_claims": 2}
    audit = {
        "relay_budgets": {"oc_g1": {"exhausted": True}},
        "recent_items": [
            {"received_at": now - 600, "claim_decision": "silent", "claim_state": "completed", "claim_reason": "closing_ack", "stale": False},
            {"received_at": now - 100, "claim_decision": "blocked", "claim_state": "completed", "claim_reason": "relay_budget_exhausted", "stale": False},
            {"received_at": now - 50, "claim_decision": "fast", "claim_state": "completed", "claim_reason": "accepted_human", "stale": False},
        ],
    }
    text = format_human_status_reply(health, audit, now=now)
    assert "我在线" in text and "2 小时" in text
    assert "1 项任务在处理" in text and "2 项在等同伴回复" in text
    assert "接力已达上限" in text
    assert "最近一次没有回复的原因" in text and "自动接力次数已达上限" in text
    for jargon in ("claim", "relay_budget_exhausted", "silent", "409", "uuid"):
        assert jargon not in text

    # Host-side ignored verdicts (never claimed, so absent from /audit) win when newer.
    text2 = format_human_status_reply(
        health, audit, recent_decisions=[{"reason": "untrusted_peer_bot", "at": now - 10}], now=now
    )
    assert "还没经过主人确认的机器人" in text2

    down = format_human_status_reply({"connected": False, "reconnecting": False}, {}, now=now)
    assert "断开" in down and "联系运维" in down
    assert humanize_decision_reason("totally_unknown")[0]


def test_evaluate_inbound_strict_4_step_order():
    owners = frozenset({SYNTHETIC_OWNER_OPEN_ID})
    peers = frozenset({SYNTHETIC_PEER_OPEN_ID})
    fx = {c["id"]: c for c in build_synthetic_bridge_fixtures()}

    # Closing ack -> silent, MUST NOT react OK!
    v_silent = evaluate_inbound_event(
        _norm_ev(fx["05_group_bot_closing_ack"]["events"][0]),
        owner_open_ids=owners,
        trusted_peer_open_ids=peers,
    )
    assert v_silent["action"] == "silent"
    assert v_silent["should_react_ok"] is False
    assert v_silent["claim_decision"] == "silent"

    # Untrusted peer bot -> ignore, MUST NOT react OK!
    v_untrusted = evaluate_inbound_event(
        _norm_ev(fx["04_group_bot_at_self"]["events"][0]),
        owner_open_ids=owners,
        trusted_peer_open_ids=frozenset(),
    )
    assert v_untrusted["action"] == "ignore"
    assert v_untrusted["reason"] == "untrusted_peer_bot"
    assert v_untrusted["should_react_ok"] is False

    # Trusted peer at hop 10 -> blocked, MUST NOT react OK!
    v_budget = evaluate_inbound_event(
        _norm_ev(fx["04_group_bot_at_self"]["events"][0]),
        owner_open_ids=owners,
        trusted_peer_open_ids=peers,
        relay_used=10,
        relay_limit=10,
    )
    assert v_budget["action"] == "blocked"
    assert v_budget["should_react_ok"] is False

    # Human short stop in group WITHOUT @self still triggers stop!
    stop_raw = dict(fx["01_group_human_no_mention"]["events"][0])
    stop_raw = {
        **stop_raw,
        "event": {
            **stop_raw["event"],
            "message": {
                **stop_raw["event"]["message"],
                "content": '{"text": "结束，不用计数了"}',
            },
        },
    }
    v_stop = evaluate_inbound_event(
        _norm_ev(stop_raw),
        owner_open_ids=owners,
        trusted_peer_open_ids=peers,
    )
    assert v_stop["action"] == "stop"
    assert v_stop["should_react_ok"] is False

    # Quoted "无需回复" real task -> accept AND should_react_ok=True!
    v_accept = evaluate_inbound_event(
        _norm_ev(fx["06_group_quoted_no_reply_task"]["events"][0]),
        owner_open_ids=owners,
        trusted_peer_open_ids=peers,
    )
    assert v_accept["action"] == "accept"
    assert v_accept["should_react_ok"] is True
    assert v_accept["extra"]["chat_id"] == SYNTHETIC_GROUP_CHAT_ID
    assert v_accept["extra"]["reply_mention_user_id"] == SYNTHETIC_OWNER_OPEN_ID


def test_compute_chat_relay_budget_counts_only_mentioned_bot_messages():
    events = [
        {"event_type": "im.message.receive_v1", "message_id": "om_h1", "sender_type": "user", "mentions": [], "received_at": 100.0},
        # Bot echo WITHOUT @ -> must NOT burn relay budget
        {"event_type": "im.message.receive_v1", "message_id": "om_b_echo", "sender_type": "app", "mentions": [], "received_at": 101.0},
        # Bot dispatch WITH @ -> counts!
        {"event_type": "im.message.receive_v1", "message_id": "om_b1", "sender_type": "app", "mentions": [{"open_id": "ou_1"}], "received_at": 102.0},
        {"event_type": "im.message.receive_v1", "message_id": "om_b2", "sender_type": "app", "mentions": [{"open_id": "ou_2"}], "received_at": 103.0},
    ]
    b = compute_chat_relay_budget(events, relay_limit=10)
    assert b["anchor_message_id"] == "om_h1"
    assert b["used_with_at"] == 2
    assert b["total_bot_messages"] == 3
    assert b["exhausted"] is False

    # New human message resets budget
    events.append(
        {"event_type": "im.message.receive_v1", "message_id": "om_h2", "sender_type": "user", "mentions": [], "received_at": 200.0}
    )
    b2 = compute_chat_relay_budget(events, relay_limit=10)
    assert b2["anchor_message_id"] == "om_h2"
    assert b2["used_with_at"] == 0
