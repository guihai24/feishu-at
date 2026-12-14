"""Tests for reusable pure-stdlib `collab_probe.bridge_host.BridgeHostRuntime` (v0.2.3)."""
from __future__ import annotations

import json
import subprocess
import sys

from collab_probe.bridge import extract_normalized_event_fields
from collab_probe.bridge_host import BridgeHostRuntime


def _make_dm_event(mid: str, text: str, *, seq: int = 1, parent_id: str | None = None) -> dict:
    msg = {
        "message_id": mid,
        "chat_id": "oc_dm_1",
        "chat_type": "p2p",
        "message_type": "text",
        "content": json.dumps({"text": text}, ensure_ascii=False),
    }
    if parent_id:
        msg["parent_id"] = parent_id
    raw = {
        "header": {"event_type": "im.message.receive_v1", "app_id": "cli_self"},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_owner"}},
            "message": msg,
        },
    }
    return {
        "seq": seq,
        "event_type": "im.message.receive_v1",
        "message_id": mid,
        "chat_id": "oc_dm_1",
        "raw": raw,
        **extract_normalized_event_fields(raw, bot_open_id="ou_self"),
    }


def test_bridge_host_module_is_pure_stdlib():
    code = (
        "import sys, collab_probe.bridge_host; "
        "bad = [m for m in ('lark_oapi', 'requests', 'yaml', 'sqlite3') if m in sys.modules]; "
        "assert not bad, bad"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr


def test_dual_path_runtime_injects_same_context_into_fast_and_escalated_short_turns(tmp_path):
    """Both fast-path progress checks ('v0.2.2 落地了没有') and classifier-escalated short
    follow-ups ('再加上 DeepSeek 和 Kimi') receive complete turn_context, with OK strictly
    before list_messages and DONE after fast completion.
    """
    rw = tmp_path / "recent_work.jsonl"
    rw.write_text(
        json.dumps({"ts": "21:45", "topic": "v0.2.2", "status": "done", "summary": "双桥已上线"}, ensure_ascii=False)
        + "\n",
        encoding="utf-8",
    )

    call_log: list[str] = []

    class FakeBridgeClient:
        def __init__(self):
            self.claims: list[dict] = []
            self.reactions: list[tuple[str, str]] = []
            self.sent: list[dict] = []

        def health(self):
            return 200, {"connected": True, "app_id": "cli_self", "bot_open_id": "ou_self"}

        def audit(self, **_):
            return 200, {"relay_budgets": {}, "recent_items": []}

        def claim(self, **kw):
            call_log.append(f"claim:{kw['message_id']}:{kw['decision']}")
            self.claims.append(kw)
            return 201, {"ok": True}

        def react(self, *, message_id: str, emoji_type: str, **_):
            call_log.append(f"react:{message_id}:{emoji_type}")
            self.reactions.append((message_id, emoji_type))
            return 200, {"ok": True}

        def list_messages(self, *, chat_id: str, page_size: int = 10, timeout: float = 2.0, **_):
            call_log.append(f"list_messages:{chat_id}:{timeout}")
            return 200, {
                "ok": True,
                "items": [
                    {
                        "message_id": "om_prev",
                        "msg_type": "text",
                        "body": {"content": json.dumps({"text": "给三个产品画头像，这个改法行吗？"}, ensure_ascii=False)},
                        "sender": {"sender_type": "app", "id": "cli_self"},
                    },
                ],
            }

        def get_message(self, message_id: str, *, timeout: float = 2.0):
            return 200, {"ok": True, "message": {"message_id": message_id, "msg_type": "text", "body": {"content": '{"text":"旧消息"}'}}}

        def send(self, **kw):
            self.sent.append(kw)
            return 200, {"ok": True, "message_id": "om_sent"}

        def cancel_claims(self, **kw):
            return 200, {"ok": True, "cancelled_count": 1}

        def list_chat_peers(self, **kw):
            return 200, {"ok": True, "discovered_bots": [{"display_name": "Mini-Hermes"}]}

    client = FakeBridgeClient()
    fast_seen: list[dict] = []
    esc_seen: list[dict] = []

    def classify(ev, verdict, turn_ctx):
        # Host escape-hatch classifier: additive short follow-ups escalate to worker!
        if verdict["text"].startswith(("再加上", "加上", "还有", "补充一下")):
            return "escalated"
        return "fast"

    rt = BridgeHostRuntime(
        name="Muse-2",
        host_state_dir=tmp_path / "host_state",
        owner_open_ids={"ou_owner"},
        trusted_peer_open_ids={"ou_peer"},
        runtime_env="Muse · 云端沙盒",
        responsibilities="日常信息整理与多 Agent 协同",
        context_file=rw,
        on_fast_turn=lambda c, ev, v, ctx: fast_seen.append({"text": v["text"], "ctx": ctx}),
        on_escalated_turn=lambda c, ev, v, ctx: esc_seen.append({"text": v["text"], "ctx": ctx}),
        classify_turn=classify,
        client=client,
    )

    # 1. Short progress check -> fast path, STILL receives full recent_messages + recent_work!
    act1 = rt.process_event(_make_dm_event("om_prog", "v0.2.2 落地了没有", seq=1))
    assert act1 == "accept_fast"
    assert len(fast_seen) == 1 and len(esc_seen) == 0
    assert fast_seen[0]["ctx"]["recent_work"][0]["topic"] == "v0.2.2"
    assert fast_seen[0]["ctx"]["recent_messages"][0]["role"] == "[自己]"
    # Order invariant: claim -> OK -> list_messages -> DONE
    assert call_log.index("react:om_prog:OK") < call_log.index("list_messages:oc_dm_1:2.0")
    assert ("om_prog", "DONE") in client.reactions

    # 2. Additive short follow-up -> escalated via classify_turn escape hatch, receives same full context + atomic claim upgrade!
    act2 = rt.process_event(_make_dm_event("om_add", "再加上 DeepSeek 和 Kimi", seq=2))
    assert act2 == "accept_escalated"
    assert len(esc_seen) == 1
    assert "这个改法行吗？" in esc_seen[0]["ctx"]["recent_messages"][0]["text"]
    assert esc_seen[0]["ctx"]["recent_work"][0]["topic"] == "v0.2.2"
    assert any(c.get("allow_escalate_from") == "fast" and c["decision"] == "escalated" for c in client.claims)

    # 3. Group bot_added welcome uses sanitized runtime_env + responsibilities + peer names
    act3 = rt.process_event({"seq": 3, "event_type": "im.chat.member.bot.added_v1", "chat_id": "oc_g1"})
    assert act3 == "welcome"
    assert "运行环境：Muse · 云端沙盒" in client.sent[-1]["text"]
    assert "负责业务：日常信息整理与多 Agent 协同" in client.sent[-1]["text"]
    assert "Mini-Hermes" in client.sent[-1]["text"]

    # 4. Human stop -> cancels claims and replies without jargon
    act4 = rt.process_event(_make_dm_event("om_stop", "暂停本轮，谢谢", seq=4))
    assert act4 == "stop"
    assert "认领" not in client.sent[-1]["text"]
    assert "停下手头的任务" in client.sent[-1]["text"]


def test_single_channel_default_mode_disables_fast_path_and_routes_all_to_on_turn(tmp_path):
    """By default (`on_fast_turn=None`), BridgeHostRuntime runs in single-channel mode:
    all accepted messages go to `on_turn` with full `turn_context` and `escalated` claim.
    """
    claims: list[dict] = []
    seen: list[dict] = []

    class MiniClient:
        def health(self):
            return 200, {"connected": True, "app_id": "cli_self", "bot_open_id": "ou_self"}

        def claim(self, **kw):
            claims.append(kw)
            return 201, {"ok": True}

        def react(self, **_):
            return 200, {"ok": True}

        def list_messages(self, **_):
            return 200, {"ok": True, "items": []}

    rt = BridgeHostRuntime(
        name="Muse-1",
        host_state_dir=tmp_path / "st",
        owner_open_ids={"ou_owner"},
        on_turn=lambda c, ev, v, ctx: seen.append({"text": v["text"], "ctx": ctx}),
        auto_done=True,
        client=MiniClient(),
    )
    assert rt.on_fast_turn is None
    act = rt.process_event(_make_dm_event("om_single", "今天几号", seq=1))
    assert act == "accept"
    assert len(seen) == 1 and seen[0]["text"] == "今天几号"
    assert isinstance(seen[0]["ctx"].get("current_time"), str) and len(seen[0]["ctx"]["current_time"]) >= 16
    assert claims[0]["decision"] == "escalated"
