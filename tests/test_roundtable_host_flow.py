"""End-to-end verification of host-enforced roundtable confirmation card and Feishu thread folding."""
import json
import time
from types import SimpleNamespace

from collab_probe.node_profile import SafeNodeProfile, sanitize_public_profile_for_roster
from collab_probe.root_ingress import RootIngress
from collab_probe.roster import Endpoint
from collab_probe.roundtable_card import RoundtableCardHandler, is_roundtable_trigger
from collab_probe.runtime import EngineOutput, Runtime
from collab_probe.shared_ledger import SharedTaskLedger
from collab_probe.transport import FeishuSender


def test_roundtable_trigger_parsing():
    from pathlib import Path
    from collab_probe.commands import format_help_menu

    assert is_roundtable_trigger("组织一场圆桌讨论，聊一下 feishu-at 开源发布前最应该补齐哪 3 件事") == (
        True,
        "feishu-at 开源发布前最应该补齐哪 3 件事",
    )
    assert is_roundtable_trigger("/roundtable 架构选型评审") == (True, "架构选型评审")
    assert is_roundtable_trigger("什么是圆桌讨论？") == (False, "")
    assert is_roundtable_trigger("帮我查一下今天的日志") == (False, "")
    help_text = format_help_menu(bot_name="DemoBot", cwd=Path.home())
    assert "/roundtable" in help_text
    assert "话题区" in help_text


def _make_card_action(operator_open_id: str, value: dict):
    return SimpleNamespace(
        event=SimpleNamespace(
            operator=SimpleNamespace(open_id=operator_open_id),
            action=SimpleNamespace(value=value),
        )
    )


def test_full_host_enforced_roundtable_e2e_with_thread_folding_and_main_stream_summary(tmp_path):
    """Full end-to-end pipeline:
    human message -> host intercepts & sends confirmation card (0 LLM calls) ->
    owner binds missing bot right on card -> owner clicks start ->
    forgetful LLM calls collab_dispatch WITHOUT in_thread=True ->
    host FORCES reply_in_thread=True on every dispatch ->
    both peers reply cleanly via parent_id ->
    lead synthesizes final summary into main stream (reply_in_thread=False).
    """
    sl = SharedTaskLedger(tmp_path / "shared.sqlite3")
    for aid, disp, alias, eng, model, caps in (
        ("cli_codex", "Mini-Codex", "codex", "codex", "gpt-6.1-sol", "代码实现与单测"),
        ("cli_agy", "Mini-AGY", "agy", "agy", "gemini-4-neon", "架构设计与全栈调研"),
    ):
        prof = SafeNodeProfile(
            bot_name=disp, engine=eng, engine_label=eng.title(), capabilities=caps,
            active_model=model, host_name="Mac", os_label="macOS",
            cpu_cores=10, memory_gb=16, disk_free_gb=20, disk_total_gb=228, workspace=None,
        )
        sl.upsert_roster_entry(
            aid,
            display_name=disp,
            default_alias=alias,
            chat_ids=["oc_group1"],
            profile_json=json.dumps(sanitize_public_profile_for_roster(prof), ensure_ascii=False),
            is_local_gateway=True,
        )

    sent_sdk_replies = []
    sent_sdk_creates = []

    class FakeResp:
        def __init__(self, mid):
            self.data = SimpleNamespace(message_id=mid)
        def success(self):
            return True

    class FakeMsgApi:
        def reply(self, req):
            mid = f"om_reply_{len(sent_sdk_replies) + 1}"
            sent_sdk_replies.append((mid, req))
            return FakeResp(mid)
        def create(self, req):
            mid = f"om_create_{len(sent_sdk_creates) + 1}"
            sent_sdk_creates.append((mid, req))
            return FakeResp(mid)

    fake_client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=FakeMsgApi())))
    sender = FeishuSender("cli_claude", fake_client)

    engine_calls = []

    class ForgetfulRoundtableEngine:
        """Simulates an LLM that FORGETS to pass `in_thread=True` when calling collab_dispatch."""
        def __init__(self):
            self.tools = None
            self.session_started = None
        def prepare(self, task, attempt):
            return f"sess-{task}"
        def bind(self, ctx):
            pass
        def run(self, ctx, body):
            engine_calls.append(("run", body))
            # Deliberately OMIT in_thread=True to prove host enforces reply_in_thread!
            self.tools.call(
                "collab_dispatch",
                {
                    "tasks": [
                        {"agent": "codex", "body": "请给 3 个发布前改进建议"},
                        {"agent": "Mini-AGY", "body": "请从架构角度给 3 个建议"},
                    ]
                },
                ctx,
            )
            return EngineOutput("", [])
        def resume(self, ctx, history, payload):
            res = self.tools.call("collab_results", {"generation": payload["generation"]}, ctx)
            engine_calls.append(("resume", payload["generation"], res))
            return EngineOutput("【圆桌最终汇总】一致认为应先补齐：1. 文档；2. 测试；3. 权限提示。", [])
        def close(self):
            pass

    ep = Endpoint(
        app_id="cli_claude",
        chat_id="oc_group1",
        agent="claude-test",
        bindings={"claude-test": "ou_self", "codex": "ou_codex"},
        app_bindings={"claude-test": "cli_claude", "codex": "cli_codex"},
    )
    engine = ForgetfulRoundtableEngine()
    cards_sent = []

    with Runtime(
        ep,
        tmp_path / "state",
        engine,
        sender,
        bot_name="mini-claude code",
        binding_names={"claude-test": "mini-claude code", "codex": "Mini-Codex"},
        natural_collab=True,
        quiet_protocol=True,
        shared_ledger=sl,
    ) as rt:
        engine.tools = rt.tools
        rt.roundtable_card_sender = lambda cid, card, uid: (cards_sent.append((cid, card, uid)) or "om_card_1")
        rt.group_history_scanner = lambda cid: [
            {"open_id": "ou_agy", "display_name": "Mini-AGY", "chat_id": "oc_group1"},
        ]
        ingress = RootIngress(rt, allowed_users=("ou_owner",), allow_dm=True)
        handler = RoundtableCardHandler(rt, "cli_claude", bot_name="mini-claude code")

        # 1) Owner asks for a roundtable -> host intercepts immediately (0 LLM calls!)
        human_msg = {
            "header": {"event_type": "im.message.receive_v1", "app_id": "cli_claude", "event_id": "ev_rt_1"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_owner"}},
                "message": {
                    "message_id": "om_human_rt_1",
                    "chat_id": "oc_group1",
                    "chat_type": "group",
                    "message_type": "text",
                    "content": json.dumps({"text": "@_user_1 组织一场圆桌讨论，聊一下 feishu-at 开源发布前最应该补齐哪 3 件事"}),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_self"}, "name": "mini-claude code"}],
                },
            },
        }
        assert ingress.ingest(human_msg) == "roundtable_prompt"
        assert engine_calls == []
        assert len(cards_sent) == 1
        card_dump = json.dumps(cards_sent[0][1], ensure_ascii=False)
        assert "feishu-at 开源发布前最应该补齐哪 3 件事" in card_dump
        assert "Mini-Codex" in card_dump
        assert "Mini-AGY" in card_dump
        assert "+ 绑定并加入" in card_dump

        # Extract proposal_id from the card's start button
        start_val = None
        bind_val = None
        for el in cards_sent[0][1]["body"]["elements"]:
            if el.get("tag") == "column_set":
                for col in el.get("columns", []):
                    for child in col.get("elements", []):
                        val = child.get("value")
                        if isinstance(val, dict) and val.get("action") == "start":
                            start_val = val
                        if isinstance(val, dict) and val.get("action") == "bind_peer":
                            bind_val = val
        assert start_val is not None and bind_val is not None

        # 2) Non-owner cannot click buttons
        unauth = handler.handle_trigger(_make_card_action("ou_stranger", start_val))
        assert unauth.toast.type == "warning"

        # 3) Owner binds missing Mini-AGY right from the card -> card updates in-place
        bind_resp = handler.handle_trigger(_make_card_action("ou_owner", bind_val))
        assert bind_resp.toast.type == "success"
        assert "已同步本机双向互认" in bind_resp.toast.content
        assert "Mini-AGY" in json.dumps(bind_resp.card.data, ensure_ascii=False)
        assert "+ 绑定并加入" not in json.dumps(bind_resp.card.data, ensure_ascii=False)
        assert "Mini-AGY" in rt.endpoint.bindings

        # 4) Owner clicks Start -> starts roundtable (and double-click is idempotent)
        start_resp = handler.handle_trigger(_make_card_action("ou_owner", start_val))
        assert start_resp.toast.type == "success"
        assert "圆桌已启动" in start_resp.card.data["header"]["title"]["content"]
        dup_resp = handler.handle_trigger(_make_card_action("ou_owner", start_val))
        assert dup_resp.toast.type == "info"

        # Pump runtime until both dispatches are sent
        for _ in range(40):
            rt.tick()
            if len(sent_sdk_replies) >= 2:
                break
            time.sleep(0.02)

        assert len(sent_sdk_replies) == 2
        # CRITICAL: Both dispatches MUST be sent via ReplyMessageRequest with reply_in_thread=True!
        for mid, req in sent_sdk_replies:
            assert req.message_id == "om_human_rt_1"
            assert req.request_body.reply_in_thread is True
            assert "任务" not in req.request_body.content
            assert "完成时以结果：开头" not in req.request_body.content

        # 5) Both peers send clean natural quote-replies (parent_id == dispatch msg id)
        dispatch_by_peer = {}
        for mid, req in sent_sdk_replies:
            if "ou_codex" in req.request_body.content:
                dispatch_by_peer["codex"] = mid
            elif "ou_agy" in req.request_body.content:
                dispatch_by_peer["agy"] = mid
        assert set(dispatch_by_peer) == {"codex", "agy"}

        for peer_oid, dmid, text in (
            ("ou_codex", dispatch_by_peer["codex"], "@_user_1 我建议先补齐安装测试和权限文档。"),
            ("ou_agy", dispatch_by_peer["agy"], "@_user_1 架构上建议默认开启话题折叠和脱敏名册。"),
        ):
            reply_ev = {
                "header": {"event_type": "im.message.receive_v1", "app_id": "cli_claude"},
                "event": {
                    "sender": {"sender_type": "app", "sender_id": {"open_id": peer_oid}},
                    "message": {
                        "message_id": f"om_peer_ans_{peer_oid}",
                        "parent_id": dmid,
                        "chat_id": "oc_group1",
                        "chat_type": "group",
                        "message_type": "text",
                        "content": json.dumps({"text": text}),
                        "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_self"}, "name": "mini-claude code"}],
                    },
                },
            }
            assert ingress.ingest(reply_ev) == "consumed"

        # Pump runtime until lead synthesizes final answer into main group stream
        for _ in range(50):
            rt.tick()
            if len(sent_sdk_replies) >= 3:
                break
            time.sleep(0.02)

        assert len(sent_sdk_replies) == 3
        final_mid, final_req = sent_sdk_replies[2]
        assert final_req.message_id == "om_human_rt_1"
        # Final synthesis MUST land in main group stream (NOT hidden inside thread!)
        assert getattr(final_req.request_body, "reply_in_thread", None) in (None, False)
        assert "圆桌最终汇总" in final_req.request_body.content
        assert sent_sdk_creates == []


def test_roundtable_cancel_button_never_invokes_llm(tmp_path):
    sl = SharedTaskLedger(tmp_path / "shared.sqlite3")

    class NeverCalledEngine:
        def prepare(self, task, attempt): raise AssertionError("should not prepare")
        def bind(self, ctx): pass
        def run(self, ctx, body): raise AssertionError("should not run")
        def resume(self, ctx, generation, results): raise AssertionError("should not resume")
        def close(self): pass

    class DummySender:
        def send(self, req): return "om_1"

    ep = Endpoint(
        app_id="cli_claude", chat_id="oc_group1", agent="claude-test",
        bindings={"claude-test": "ou_self"}, app_bindings={"claude-test": "cli_claude"},
    )
    cards = []
    with Runtime(
        ep, tmp_path / "state", NeverCalledEngine(), DummySender(),
        bot_name="mini-claude code", natural_collab=True, quiet_protocol=True, shared_ledger=sl,
    ) as rt:
        rt.roundtable_card_sender = lambda cid, card, uid: (cards.append(card) or "om_c1")
        ingress = RootIngress(rt, allowed_users=("ou_owner",), allow_dm=True)
        handler = RoundtableCardHandler(rt, "cli_claude", bot_name="mini-claude code")
        ev = {
            "header": {"event_type": "im.message.receive_v1", "app_id": "cli_claude", "event_id": "ev_c"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_owner"}},
                "message": {
                    "message_id": "om_cancel_1",
                    "chat_id": "oc_group1",
                    "chat_type": "group",
                    "message_type": "text",
                    "content": json.dumps({"text": "@_user_1 /roundtable 测试取消"}),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_self"}, "name": "mini-claude code"}],
                },
            },
        }
        assert ingress.ingest(ev) == "roundtable_prompt"
        cancel_val = None
        for el in cards[0]["body"]["elements"]:
            if el.get("tag") == "column_set":
                for col in el.get("columns", []):
                    for child in col.get("elements", []):
                        val = child.get("value")
                        if isinstance(val, dict) and val.get("action") == "cancel":
                            cancel_val = val
        assert cancel_val is not None
        resp = handler.handle_trigger(_make_card_action("ou_owner", cancel_val))
        assert resp.toast.type == "info"
        assert "圆桌已取消" in resp.card.data["header"]["title"]["content"]


def test_clean_mode_multi_peer_dispatch_auto_folds_into_feishu_thread(tmp_path):
    """Even outside explicit roundtable trigger, any multi-peer dispatch (>=2 peers) in clean mode
    is automatically folded into a Feishu topic thread (`reply_in_thread=True`) by TargetQueue."""
    sl = SharedTaskLedger(tmp_path / "shared.sqlite3")
    sent_replies = []

    class FakeResp:
        def __init__(self, mid):
            self.data = SimpleNamespace(message_id=mid)
        def success(self):
            return True

    class FakeMsgApi:
        def reply(self, req):
            mid = f"om_r_{len(sent_replies) + 1}"
            sent_replies.append((mid, req))
            return FakeResp(mid)
        def create(self, req):
            raise AssertionError("multi-peer dispatch must use reply(reply_in_thread=True), not create()")

    sender = FeishuSender("cli_lead", SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=FakeMsgApi()))))

    class MultiDispatchEngine:
        def __init__(self):
            self.tools = None
        def prepare(self, task, attempt): return f"s-{task}"
        def bind(self, ctx): pass
        def run(self, ctx, body):
            res = self.tools.call(
                "collab_dispatch",
                {
                    "tasks": [
                        {"agent": "codex", "body": "检查后端接口"},
                        {"agent": "agy", "body": "检查前端交互"},
                    ]
                },
                ctx,
            )
            return EngineOutput("", [])
        def resume(self, ctx, generation, results):
            return EngineOutput("综合完成", [])
        def close(self): pass

    ep = Endpoint(
        app_id="cli_lead",
        chat_id="oc_g2",
        agent="lead",
        bindings={"lead": "ou_lead", "codex": "ou_codex", "agy": "ou_agy"},
        app_bindings={"lead": "cli_lead", "codex": "cli_codex", "agy": "cli_agy"},
    )
    eng = MultiDispatchEngine()
    with Runtime(
        ep, tmp_path / "state2", eng, sender,
        bot_name="LeadBot", natural_collab=True, quiet_protocol=True, shared_ledger=sl,
    ) as rt:
        eng.tools = rt.tools
        ingress = RootIngress(rt, allowed_users=("ou_owner",), allow_dm=True)
        ev = {
            "header": {"event_type": "im.message.receive_v1", "app_id": "cli_lead", "event_id": "ev_multi_1"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_owner"}},
                "message": {
                    "message_id": "om_multi_root",
                    "chat_id": "oc_g2",
                    "chat_type": "group",
                    "message_type": "text",
                    "content": json.dumps({"text": "@_user_1 帮我分别找 codex 和 agy 检查前后端"}),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_lead"}, "name": "LeadBot"}],
                },
            },
        }
        assert ingress.ingest(ev) == "root"
        for _ in range(40):
            rt.tick()
            if len(sent_replies) >= 2:
                break
            time.sleep(0.02)
        assert len(sent_replies) == 2
        for _, req in sent_replies:
            assert req.message_id == "om_multi_root"
            assert req.request_body.reply_in_thread is True
