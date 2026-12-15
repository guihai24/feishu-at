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


def test_strip_reply_quote_prefix_single_nested_sequential_and_anti_false_positive():
    from collab_probe.l1_rules import strip_reply_quote_prefix

    long_quote = "这是一段长达数百字的原回答内容。" * 40
    quoted_ack = f'[Replying to: "{long_quote}"]\n\n收到，谢谢，无需回复'
    assert strip_reply_quote_prefix(quoted_ack) == "收到，谢谢，无需回复"
    assert is_closing_ack(quoted_ack) is True

    # Nested quotes (common when peer Bots quote each other's replies)
    nested = '[Replying to: "[Replying to: \\"inner\\"]\\n\\nouter reply"]\n\n好的，辛苦了'
    assert strip_reply_quote_prefix(nested) == "好的，辛苦了"
    assert is_closing_ack(nested) is True

    # Sequential stacked quote prefixes + human stop command
    stacked = '[Replying to: "msg1"]\n\n[Replying to: "msg2"]\n\n停止'
    assert strip_reply_quote_prefix(stacked) == "停止"
    assert is_human_stop_command(stacked) is True

    # Unbalanced `[` inside truncated quote payload
    unbalanced = '[Replying to: "see [section 1 truncated..."]\n\n收到'
    assert strip_reply_quote_prefix(unbalanced) == "收到"
    assert is_closing_ack(unbalanced) is True

    # Hermes own_message=True and scheduled cron delivery quote header variants
    own_msg = '[Replying to your previous message: "这是一段长回复..."]\n\n谢谢'
    assert strip_reply_quote_prefix(own_msg) == "谢谢"
    assert is_closing_ack(own_msg) is True

    cron_msg = '[Replying to an earlier scheduled cron delivery (daily-digest 08:00): "晨报内容"]\n\n收到，辛苦了'
    assert strip_reply_quote_prefix(cron_msg) == "收到，辛苦了"
    assert is_closing_ack(cron_msg) is True

    # Reverse anti-false-positive: quoting a "无需回复" message with a real follow-up task MUST NOT silence
    quoted_no_reply_real_task = '[Replying to: "大家好，我是同伴（已就绪，无需回复）。"]\n\n收到；请把任务 A1B2 重跑并发我'
    assert strip_reply_quote_prefix(quoted_no_reply_real_task) == "收到；请把任务 A1B2 重跑并发我"
    assert is_closing_ack(quoted_no_reply_real_task) is False

    # Inline mention of `[Replying to:` in the middle of a task must NOT be stripped
    inline_task = '帮我查一下 [Replying to: "foo"] 这个前缀的解析逻辑'
    assert strip_reply_quote_prefix(inline_task) == inline_task


def test_two_branch_closing_ack_and_pause_round_stop_routing():
    # Branch A: strict closed-set after stripping @_user_N
    assert is_closing_ack("@_user_1 收到") is True
    assert is_closing_ack("收到，谢谢。") is True
    assert is_closing_ack("好的，那就按 B 方案推进") is False
    assert is_closing_ack("好的，开始吧") is False
    assert is_closing_ack("行，按你说的做") is False

    # Branch B: stop phrase in final substantive clause with span-exclusion + trailing polite ACK strip
    assert is_closing_ack("收到，docs 搜索这一步要 Owner 直接授权，我转告他，你先不用继续这轮。") is True
    assert is_closing_ack("好的，先暂停本轮吧。") is True
    assert is_closing_ack("那先到这吧，辛苦了") is True
    assert is_closing_ack("好的，到此为止") is True
    assert is_closing_ack("好的，这轮先到这") is True
    # Stop phrase followed by a new directive MUST NOT silence
    assert is_closing_ack("收到，暂停本轮，改跑 B 方案") is False
    assert is_closing_ack("不用回了，但把 A1B2 的报表发我") is False

    # Human stop commands (including prefix + trailing polite ACK loop + non-empty guard)
    assert is_human_stop_command("暂停本轮") is True
    assert is_human_stop_command("到此为止") is True
    assert is_human_stop_command("这轮先到这") is True
    assert is_human_stop_command("暂停本轮，谢谢") is True
    assert is_human_stop_command("先暂停本轮吧，辛苦了") is True
    assert is_human_stop_command("收到，暂停本轮") is True
    assert is_human_stop_command("收到，暂停本轮，谢谢，辛苦了") is True
    assert is_human_stop_command("收到，暂停本轮，改跑 B 方案") is False
    # Non-empty guard: pure ACK-only message stays ack=True, stop=False without raising
    assert is_closing_ack("谢谢，辛苦了") is True
    assert is_human_stop_command("谢谢，辛苦了") is False

    raw_human_pause = {
        "header": {"event_type": "im.message.receive_v1", "app_id": "cli_test"},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_owner"}},
            "message": {
                "message_id": "om_h_pause",
                "chat_id": "oc_g1",
                "chat_type": "group",
                "message_type": "text",
                "content": '{"text":"暂停本轮"}',
            },
        },
    }
    human_pause = {
        "event_type": "im.message.receive_v1",
        "raw": raw_human_pause,
        **extract_normalized_event_fields(raw_human_pause, bot_open_id="ou_self"),
    }
    v_human = evaluate_inbound_event(human_pause, owner_open_ids={"ou_owner"}, trusted_peer_open_ids={"ou_peer"})
    assert v_human["action"] == "stop"

    raw_peer_pause = {
        "header": {"event_type": "im.message.receive_v1", "app_id": "cli_test"},
        "event": {
            "sender": {"sender_type": "app", "sender_id": {"open_id": "ou_peer"}},
            "message": {
                "message_id": "om_p_pause",
                "chat_id": "oc_g1",
                "chat_type": "group",
                "message_type": "text",
                "content": '{"text":"@_user_1 好的，先暂停本轮吧。"}',
                "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_self"}, "name": "Self"}],
            },
        },
    }
    peer_pause = {
        "event_type": "im.message.receive_v1",
        "raw": raw_peer_pause,
        **extract_normalized_event_fields(raw_peer_pause, bot_open_id="ou_self"),
    }
    v_peer = evaluate_inbound_event(peer_pause, owner_open_ids={"ou_owner"}, trusted_peer_open_ids={"ou_peer"})
    assert v_peer["action"] == "silent"
    assert v_peer["should_react_ok"] is False


def test_hermes_l1_hook_reference_seams(monkeypatch):
    import importlib.util
    from pathlib import Path
    from types import SimpleNamespace

    hook_path = Path(__file__).resolve().parents[1] / "examples" / "hermes-l1-hook" / "hermes_l1_hook.py"
    spec = importlib.util.spec_from_file_location("hermes_l1_hook_ref", hook_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)

    def _ev(text: str, *, chat_type: str = "group", mid: str = "om_1", user_id: str = "ou_peer1", raw_message=None):
        return SimpleNamespace(
            internal=False,
            text=text,
            message_id=mid,
            raw_message=raw_message,
            reply_expected=True,
            source=SimpleNamespace(
                platform=SimpleNamespace(value="feishu"),
                chat_type=chat_type,
                chat_id="oc_g1",
                user_id=user_id,
            ),
        )

    # 1. Quoted closing ack (including own_message=True variant) -> skip
    assert mod.pre_gateway_dispatch(_ev('[Replying to: "' + "很长的原消息" * 80 + '"]\n\n收到，谢谢，无需回复')) == {
        "action": "skip",
        "reason": "l1_closing_ack",
    }
    assert mod.pre_gateway_dispatch(_ev('[Replying to your previous message: "abc"]\n\n谢谢')) == {
        "action": "skip",
        "reason": "l1_closing_ack",
    }
    # 2. Bare ack & handshake -> skip
    assert mod.pre_gateway_dispatch(_ev("收到")) == {"action": "skip", "reason": "l1_closing_ack"}
    assert mod.pre_gateway_dispatch(_ev("大家好，我是 Muse（已就绪，无需回复）。")) == {
        "action": "skip",
        "reason": "l1_closing_ack",
    }
    # 3. Actionable directive starting with "收到" -> accept & set reply_expected=False + preserve source.user_id
    ev_task = _ev("收到；请把 A1B2 重跑并发我", mid="om_2", user_id="ou_peer1")
    assert mod.pre_gateway_dispatch(ev_task) is None
    assert ev_task.reply_expected is False
    assert mod.ORIGIN["oc_g1"]["mid"] == "om_2"
    assert mod.ORIGIN["oc_g1"]["at"] == "ou_peer1"

    # 4. transform_llm_output: send fail -> returns None (never swallows into [SILENT])
    monkeypatch.setattr(mod, "_chat_of", lambda sid: "oc_g1")
    monkeypatch.setattr(mod, "_send", lambda *a, **kw: None)
    assert mod.transform_llm_output(response_text="结果如下", session_id="s1", platform="feishu") is None

    # 5. transform_llm_output: stale ORIGIN (>6h) is discarded and does not reply to old message
    mod.ORIGIN["oc_g1"] = {"mid": "om_stale", "at": "ou_owner", "ts": mod.time.monotonic() - 22000.0}
    assert mod.transform_llm_output(response_text="结果如下", session_id="s_stale", platform="feishu") is None

    # 6. transform_llm_output: fresh ORIGIN (>5 min but <6h) + send succeeds -> returns [SILENT]
    mod.ORIGIN["oc_g1"] = {"mid": "om_3", "at": "ou_owner", "ts": mod.time.monotonic() - 1800.0}
    monkeypatch.setattr(mod, "_send", lambda *a, **kw: "om_sent_3")
    assert mod.transform_llm_output(response_text="结果如下", session_id="s2", platform="feishu") == "[SILENT]"

    # 7. _extract_sender_open_id: lark SDK object raw_message + non-ou_ tenant user_id -> peer ou_ (NOT owner)
    monkeypatch.setenv("FEISHU_OWNER_OPEN_ID", "ou_owner_fallback")
    lark_obj_raw = SimpleNamespace(
        event=SimpleNamespace(sender=SimpleNamespace(sender_id=SimpleNamespace(open_id="ou_peer_bot_real")))
    )
    ev_lark = _ev("请核查这份日志", mid="om_4", user_id="12345678", raw_message=lark_obj_raw)
    assert mod.pre_gateway_dispatch(ev_lark) is None
    assert mod.ORIGIN["oc_g1"]["at"] == "ou_peer_bot_real"

    # 8. pre_llm_call binds origin to session_id (no reactions, concurrent turns isolated),
    #    DM keeps reply_expected=True, and LLM-hallucinated `[SILENT]` without send is NEVER swallowed!
    assert mod.ORIGIN_TTL_SECONDS == 21600.0
    mod.pre_llm_call(platform="feishu", session_id="sess_A")
    assert mod.ORIGIN_BY_SESSION["sess_A"]["mid"] == "om_4"
    ev_b = _ev("另一条并发任务", mid="om_5", user_id="ou_peer2")
    mod.pre_gateway_dispatch(ev_b)
    mod.pre_llm_call(platform="feishu", session_id="sess_B")
    assert mod.ORIGIN_BY_SESSION["sess_A"]["mid"] == "om_4"
    assert mod.ORIGIN_BY_SESSION["sess_B"]["mid"] == "om_5"

    ev_dm = _ev("你好，在吗", chat_type="p2p", mid="om_dm_1", user_id="ou_owner")
    assert mod.pre_gateway_dispatch(ev_dm) is None
    assert ev_dm.reply_expected is True
    hal_res = mod.transform_llm_output(response_text="[SILENT]", session_id="s_unsent", platform="feishu")
    assert hal_res is not None and hal_res != "[SILENT]" and "静默标记" in hal_res


def test_welcome_runtime_env_responsibilities_and_hard_sanitization():
    from collab_probe.l1_rules import sanitize_welcome_field, truncate_head_tail

    dirty = (
        "Hermes · Linux 云服务器 /root/.hermes/secret.env "
        "token=abc12345 sk-proj1234567890abcdef 192.168.1.10 mybox.local "
        "https://internal.example.com:8443/api cli_a1b2c3d4e5f6 ou_1234567890abcdef"
    )
    clean = sanitize_welcome_field(dirty)
    assert "Hermes · Linux 云服务器" in clean
    for leaked in ("/root/", "token=", "abc12345", "sk-proj", "192.168.1.10", "mybox.local", "https://", "cli_", "ou_"):
        assert leaked not in clean

    welcome = build_group_welcome_text(
        "Ops-Hermes",
        discovered_bot_names=["Muse-1", "Mini-Codex"],
        runtime_env="Hermes · Linux 云服务器 10.0.0.8",
        responsibilities="负责官网维护、服务巡检与线上日志排障 /var/log/nginx",
    )
    assert BOT_HANDSHAKE_RE.match(welcome) is not None
    assert is_closing_ack(welcome) is True
    assert len(welcome.splitlines()) <= 8
    assert "- 运行环境：Hermes · Linux 云服务器（仅响应主人与已确认的同伴）" in welcome
    assert "- 负责业务：负责官网维护、服务巡检与线上日志排障" in welcome
    assert "10.0.0.8" not in welcome and "/var/log" not in welcome

    # Native-reaction frameworks can customize ack_emoji_label without promising OK
    w_native = build_group_welcome_text("Ops-Hermes", ack_emoji_label="接单表情")
    assert "贴上 接单表情" in w_native and "OK 表情" not in w_native

    # Head-tail truncation preserves both opening topic and closing question
    long_msg = "【方案讨论】给四个产品做环境头像。" + ("中间细节说明。" * 80) + "这个改法行吗？"
    short = truncate_head_tail(long_msg, max_chars=200, head_chars=80, tail_chars=80)
    assert "【方案讨论】给四个产品做环境头像。" in short
    assert "这个改法行吗？" in short
    assert "省略中间" in short


def test_bridge_host_collect_turn_context_live_parent_recent_work_and_fail_open(tmp_path):
    import importlib.util
    import json
    from pathlib import Path

    host_path = Path(__file__).resolve().parents[1] / "examples" / "bridge-host" / "host_daemon.py"
    spec = importlib.util.spec_from_file_location("bridge_host_ref", host_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)

    rw = tmp_path / "recent_work.jsonl"
    rw.write_text(
        json.dumps({"ts": "14:38", "topic": "iMac头像", "status": "done", "summary": "定版完成"}, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )

    long_bot_q = "【设计提案】给四个产品做环境头像。" + ("细节" * 200) + "这个改法行吗？"

    class FakeClient:
        def __init__(self, *, fail: bool = False):
            self.fail = fail
            self.timeouts: list[float] = []

        def list_messages(self, *, chat_id: str, page_size: int = 20, timeout: float = 20.0, **_):
            self.timeouts.append(timeout)
            if self.fail:
                raise TimeoutError("simulated 2s timeout")
            return 200, {
                "ok": True,
                "items": [
                    # ByCreateTimeDesc: newest first
                    {
                        "message_id": "om_2",
                        "msg_type": "text",
                        "body": {"content": json.dumps({"text": "Codex和deepseek harness"})},
                        "sender": {"sender_type": "user", "id": "ou_owner"},
                    },
                    {
                        "message_id": "om_1",
                        "msg_type": "text",
                        "body": {"content": json.dumps({"text": long_bot_q}, ensure_ascii=False)},
                        "sender": {"sender_type": "app", "id": "cli_self"},
                    },
                    {
                        "message_id": "om_0",
                        "msg_type": "text",
                        "body": {"content": json.dumps({"text": "同伴参考意见"}, ensure_ascii=False)},
                        "sender": {"sender_type": "app", "id": "cli_peer"},
                    },
                ],
            }

        def get_message(self, message_id: str, *, timeout: float = 15.0):
            self.timeouts.append(timeout)
            if self.fail:
                raise TimeoutError("simulated timeout")
            return 200, {
                "ok": True,
                "message": {
                    "message_id": message_id,
                    "msg_type": "text",
                    "body": {"content": json.dumps({"text": "更早的被引用原消息"}, ensure_ascii=False)},
                },
            }

    ev = {
        "chat_id": "oc_dm_1",
        "message_id": "om_2",
        "raw": {"event": {"message": {"parent_id": "om_older_parent"}}},
    }
    c_ok = FakeClient(fail=False)
    ctx = mod.collect_turn_context(
        c_ok,
        ev,
        owners={"ou_owner"},
        bot_app_id="cli_self",
        context_file=rw,
        timeout=2.0,
    )
    assert c_ok.timeouts == [2.0, 2.0]
    assert ctx["context_incomplete"] is False
    assert ctx["source"] == "bridge_api"
    assert [m["role"] for m in ctx["recent_messages"]] == ["[同伴]", "[自己]", "[主人]"]
    assert "这个改法行吗？" in ctx["recent_messages"][1]["text"]
    assert ctx["quoted_parent"] == {"message_id": "om_older_parent", "text": "更早的被引用原消息"}
    assert len(ctx["recent_work"]) == 1 and ctx["recent_work"][0]["topic"] == "iMac头像"

    # Fail-open on timeout: marks context_incomplete=True, falls back to buffer, never raises
    c_fail = FakeClient(fail=True)
    ctx_fail = mod.collect_turn_context(
        c_fail,
        ev,
        owners={"ou_owner"},
        fallback_buffer=[{"role": "[主人]", "message_id": "om_buf", "text": "缓冲记录"}],
        context_file=rw,
        timeout=2.0,
    )
    assert ctx_fail["context_incomplete"] is True
    assert ctx_fail["source"] == "fallback_buffer"
    assert ctx_fail["recent_messages"][0]["text"] == "缓冲记录"
    assert len(ctx_fail["recent_work"]) == 1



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


def test_intro_query_and_bind_peer_command_exact_boundaries():
    from collab_probe.l1_rules import is_intro_query, parse_bind_peer_command

    # Positive exact intro queries
    for q in ("你是谁", "你是谁？", "自我介绍", "介绍一下你自己", "介绍一下你", "@_user_1 你是谁"):
        assert is_intro_query(q) is True, q

    # Negative: loose "介绍" or real tasks MUST NOT trigger intro
    for non_q in ("帮我介绍一下 React", "介绍下这个项目", "介绍一下这个方案的优缺点", "请给我介绍北京天气"):
        assert is_intro_query(non_q) is False, non_q

    # Bind / unbind peer commands
    assert parse_bind_peer_command("@_user_1 绑定 @_user_2") == "bind"
    assert parse_bind_peer_command("绑定同伴") == "bind"
    assert parse_bind_peer_command("@_user_1 解绑 @_user_2") == "unbind"
    assert parse_bind_peer_command("取消绑定") == "unbind"
    assert parse_bind_peer_command("帮我绑定一下域名") is None
    assert parse_bind_peer_command("这个功能怎么绑定？") is None

    # evaluate_inbound_event routes `你是谁` to action="intro" when DM or group+@self, ignores group without @self
    import json
    owners = frozenset({SYNTHETIC_OWNER_OPEN_ID})
    dm_intro = {
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_dm_1",
        "chat_type": "p2p",
        "message_id": "om_intro_dm",
        "sender_type": "user",
        "sender_open_id": SYNTHETIC_OWNER_OPEN_ID,
        "message_type": "text",
        "mentions": [],
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "你是谁？"}, ensure_ascii=False)}}},
    }
    v_dm = evaluate_inbound_event(dm_intro, owner_open_ids=owners)
    assert v_dm["action"] == "intro" and v_dm["should_react_ok"] is False

    grp_no_at = {**dm_intro, "chat_id": "oc_g1", "chat_type": "group", "message_id": "om_intro_g0"}
    assert evaluate_inbound_event(grp_no_at, owner_open_ids=owners)["action"] == "ignore"

    grp_at = {**grp_no_at, "message_id": "om_intro_g1", "mentions": [{"open_id": "ou_self", "is_self": True}]}
    assert evaluate_inbound_event(grp_at, owner_open_ids=owners)["action"] == "intro"
