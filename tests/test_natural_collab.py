"""Tests for natural-language multi-agent group collaboration, silent SQLite matching, anti-loop guard, and MCP auto-approval."""
import json

import pytest

from collab_probe.agy_engine import AgyEngine
from collab_probe.protocol import is_control_content
from collab_probe.root_ingress import RootIngress, _is_closing_ack
from collab_probe.roster import Endpoint
from collab_probe.runtime import EngineOutput, Runtime
from test_runtime import Sender, settle


AGY_EP = Endpoint(
    "agy",
    "cli_agy",
    "oc_team",
    {"agy": "ou_agy_self", "codex": "ou_codex_in_agy", "RN-Hermes": "ou_rnh_in_agy"},
    app_bindings={"codex": "cli_codex", "RN-Hermes": "cli_rnh"},
)
CODEX_EP = Endpoint(
    "codex",
    "cli_codex",
    "oc_team",
    {"codex": "ou_codex_self", "agy": "ou_agy_in_codex"},
    app_bindings={"agy": "cli_agy"},
)


class DispatchingAgyStub:
    def __init__(self, target="codex", body="请用两句话介绍一下你自己。"):
        self.target = target
        self.body = body
        self.tools = None
        self.resumed = []

    def prepare(self, task, attempt):
        return f"sess-{task}"

    def run(self, context, prompt):
        dispatched = self.tools.call("collab_dispatch", {"tasks": [{"agent": self.target, "body": self.body}]}, context)
        gen = dispatched["generation"]
        res = self.tools.call("collab_results", {"generation": gen, "wait_seconds": 0}, context)
        return EngineOutput(f"waiting gen={gen} state={res['state']}", [])

    def resume(self, context, history, notice):
        res = self.tools.call("collab_results", {"generation": notice["generation"], "wait_seconds": 0}, context)
        self.resumed.append(res)
        peer_reply = res["results"][0]["body"]
        return EngineOutput(f"已拿到对方自我介绍：{peer_reply}", history)

    def close(self):
        pass


class DirectAnswerCodexStub:
    def __init__(self, reply="我是 Mini-Codex，运行在本地 Mac 上的技术协作助手。"):
        self.reply = reply
        self.tools = None
        self.seen_prompts = []

    def prepare(self, task, attempt):
        return f"sess-{task}"

    def run(self, context, prompt):
        self.seen_prompts.append(prompt)
        return EngineOutput(self.reply, [])

    def resume(self, context, history, notice):
        return EngineOutput(self.reply, history)

    def close(self):
        pass


def _bot_post_event(app_id: str, mid: str, sender_oid: str, target_oid: str, content: str, *, parent_id: str | None = None):
    msg = {
        "message_id": mid,
        "chat_id": "oc_team",
        "chat_type": "group",
        "message_type": "post",
        "content": content,
        "mentions": [{"key": "@_user_1", "id": {"open_id": target_oid}, "mentioned_type": "bot"}],
    }
    if parent_id:
        msg["parent_id"] = parent_id
    return {
        "header": {"app_id": app_id, "event_type": "im.message.receive_v1"},
        "event": {
            "sender": {"sender_type": "bot", "sender_id": {"open_id": sender_oid}},
            "message": msg,
        },
    }


def test_natural_collab_end_to_end_between_agy_and_codex_with_zero_json_in_chat(tmp_path):
    agy_sender, codex_sender = Sender(), Sender()
    agy_engine = DispatchingAgyStub(target="codex", body="请用两句话介绍一下你自己。")
    codex_engine = DirectAnswerCodexStub()

    with (
        Runtime(AGY_EP, tmp_path / "agy", agy_engine, agy_sender, bot_name="Mini-AGY", natural_collab=True) as agy_rt,
        Runtime(CODEX_EP, tmp_path / "codex", codex_engine, codex_sender, bot_name="Mini-Codex", natural_collab=True) as codex_rt,
    ):
        agy_in = RootIngress(agy_rt, {"ou_owner_a"}, allow_dm=True)
        codex_in = RootIngress(codex_rt, {"ou_owner_c"}, allow_dm=True)

        # 1) Owner asks Mini-AGY to have Mini-Codex introduce itself.
        agy_rt.run_local("让 Mini-Codex 自我介绍", requester="ou_owner_a", message_id="om_owner_1", chat_id="oc_team")
        settle(agy_rt, lambda: len(agy_sender.sent) == 1)

        # Verify outgoing dispatch is 100% clean natural language with short task tag (NO COLLAB/0.1, NO JSON, NO 协作验证)!
        dispatch_out = agy_sender.sent[0]
        assert not is_control_content(dispatch_out.content)
        assert "协作验证" not in dispatch_out.content
        assert "event_id" not in dispatch_out.content
        assert "请用两句话介绍一下你自己。" in dispatch_out.content
        assert "任务" in dispatch_out.content
        assert "@Mini-AGY" in dispatch_out.content
        assert dispatch_out.mention_id == "ou_codex_in_agy"
        assert "完成时以结果：开头，进展用状态说明" in dispatch_out.content

        # 2) Deliver that clean natural post to Mini-Codex (with message_id matching agy_sender's "om_1").
        verdict = codex_in.ingest(
            _bot_post_event("cli_codex", "om_1", "ou_agy_in_codex", "ou_codex_self", dispatch_out.content)
        )
        assert verdict == "peer_natural"
        settle(codex_rt, lambda: len(codex_sender.sent) == 1)
        codex_reply = codex_sender.sent[0]
        assert not is_control_content(codex_reply.content)
        assert "我是 Mini-Codex" in codex_reply.content
        assert codex_reply.mention_id == "ou_agy_in_codex"
        # Host MUST enforce quote-reply parent_id AND echo short task tag!
        assert codex_reply.reply_to_message_id == "om_1"
        assert "任务" in codex_reply.content
        assert " · 结果）" in codex_reply.content

        # 3) Deliver Mini-Codex's natural reply back to Mini-AGY -> matched via parent_id in shared ledger!
        back_verdict = agy_in.ingest(
            _bot_post_event(
                "cli_agy",
                "om_codex_reply_1",
                "ou_codex_in_agy",
                "ou_agy_self",
                codex_reply.content,
                parent_id=codex_reply.reply_to_message_id,
            )
        )
        assert back_verdict == "consumed"
        settle(agy_rt, lambda: len(agy_sender.sent) == 2)
        final_to_owner = agy_sender.sent[1]
        assert final_to_owner.mention_id == "ou_owner_a"
        assert "我是 Mini-Codex" in final_to_owner.content


def test_natural_collab_works_with_unmodified_external_bot_like_rn_hermes_and_blocks_ack_loops(tmp_path):
    from collab_probe.shared_ledger import extract_short_task_ids

    agy_sender = Sender()
    agy_engine = DispatchingAgyStub(target="RN-Hermes", body="请用两句话介绍一下你自己。")
    with Runtime(AGY_EP, tmp_path / "agy", agy_engine, agy_sender, bot_name="Mini-AGY", natural_collab=True) as agy_rt:
        agy_in = RootIngress(agy_rt, {"ou_owner_a"}, allow_dm=True)
        agy_rt.run_local("让 RN-Hermes 自我介绍", requester="ou_owner_a", message_id="om_m_rnh", chat_id="oc_team")
        settle(agy_rt, lambda: len(agy_sender.sent) == 1)
        assert agy_sender.sent[0].mention_id == "ou_rnh_in_agy"
        short_ids = extract_short_task_ids(agy_sender.sent[0].content)
        assert len(short_ids) == 1
        stid = short_ids[0]

        # Fail-closed check: an unattributed reply WITHOUT parent_id AND WITHOUT short task_id MUST be ignored!
        unattributed = {
            "header": {"app_id": "cli_agy", "event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "app", "sender_id": {"open_id": "ou_rnh_in_agy"}},
                "message": {
                    "message_id": "om_rnh_ambiguous",
                    "chat_id": "oc_team",
                    "chat_type": "group",
                    "message_type": "text",
                    "content": json.dumps({"text": "@_user_1 随便插一句无关的话"}, ensure_ascii=False),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_agy_self"}}],
                },
            },
        }
        assert agy_in.ingest(unattributed) == "ignored"
        assert len(agy_rt.shared_ledger.list_unmatched(chat_id="oc_team")) == 1

        # External RN-Hermes replies in plain text echoing short task_id (even without parent_id!).
        rnh_text_event = {
            "header": {"app_id": "cli_agy", "event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "app", "sender_id": {"open_id": "ou_rnh_in_agy"}},
                "message": {
                    "message_id": "om_rnh_plain_1",
                    "chat_id": "oc_team",
                    "chat_type": "group",
                    "message_type": "text",
                    "content": json.dumps({"text": f"@_user_1 结果：任务{stid} 我是 RN-Hermes，跑在 RackNerd VPS 上的运维助手。"}, ensure_ascii=False),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_agy_self"}}],
                },
            },
        }
        assert agy_in.ingest(rnh_text_event) == "consumed"
        assert agy_rt.shared_ledger.get(stid)["match_source"] == "task_id"
        settle(agy_rt, lambda: len(agy_sender.sent) == 2)
        assert "RN-Hermes" in agy_sender.sent[1].content

        # Polite closing ack from RN-Hermes afterwards MUST be ignored (no infinite reply loop!).
        ack_event = {
            "header": {"app_id": "cli_agy", "event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "bot", "sender_id": {"open_id": "ou_rnh_in_agy"}},
                "message": {
                    "message_id": "om_rnh_ack",
                    "chat_id": "oc_team",
                    "chat_type": "group",
                    "message_type": "text",
                    "content": json.dumps({"text": "@_user_1 收到，介绍清楚了。有需要再找你。"}, ensure_ascii=False),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_agy_self"}}],
                },
            },
        }
        assert agy_in.ingest(ack_event) == "ignored"
        assert _is_closing_ack("收到，介绍清楚了。有需要再找你。")
        assert _is_closing_ack("谢谢！")
        assert not _is_closing_ack("请帮我查一下今天的日志？")


def test_agy_auto_approves_single_underscore_mcp_collaboration_tools_and_blocks_shell_spoof():
    assert AgyEngine._is_collab_mcp_tool({"name": "mcp_collaboration_collab_dispatch", "kind": "other"})
    assert AgyEngine._is_collab_mcp_tool({"name": "mcp_collaboration_collab_results", "kind": "other"})
    assert AgyEngine._is_collab_mcp_tool({"name": "mcp_collaboration_collab_report", "kind": "other"})
    assert not AgyEngine._is_collab_mcp_tool({"name": "run_command", "kind": "execute", "title": "echo collab_dispatch"})
