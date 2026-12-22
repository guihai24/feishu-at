"""Tests for reusable pure-stdlib `collab_probe.bridge_host.BridgeHostRuntime` (v0.2.3)."""
from __future__ import annotations

import json
import subprocess
import sys

from collab_probe.bridge import extract_normalized_event_fields
from collab_probe.bridge_host import BridgeHostRuntime
from collab_probe.l1_rules import evaluate_inbound_event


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


def test_v0234_owner_hot_bind_intro_lifecycle_and_90s_waiting_notice(tmp_path):
    """Covers v0.2.3.4 BridgeHostRuntime additions:
    1. Owner-only in-group `绑定 @某Bot` / `解绑 @某Bot` -> 0600 trusted_peers.json + owner DM receipt + reload persistence.
    2. Exact `你是谁` intro query -> sanitized runtime_env + responsibilities.
    3. Owner-DM-only lifecycle notices (brief clean restart suppressed; crash/interrupted reported; never sent to group).
    4. 90s waiting progress notice -> deduplicated, strictly sent to origin `extra["chat_id"]` (DM task NEVER leaks to group).
    """
    import os
    import stat

    class RichFakeClient:
        def __init__(self):
            self.sent: list[dict] = []
            self.claims: list[dict] = []
            self.waiting_claims: list[dict] = []
            self.open_claims: list[dict] = []

        def health(self):
            return 200, {"connected": True, "app_id": "cli_self", "bot_open_id": "ou_self"}

        def claim(self, **kw):
            self.claims.append(kw)
            return 201, {"ok": True}

        def send(self, **kw):
            self.sent.append(kw)
            return 200, {"ok": True, "message_id": f"om_sent_{len(self.sent)}"}

        def claim(self, **kw):
            return 201, {"ok": True}

        def react(self, **kw):
            return 200, {"ok": True}

        def list_chat_peers(self, *, chat_id: str, **_):
            return 200, {"ok": True, "humans": [], "discovered_bots": [{"open_id": "ou_peer_new", "display_name": "Mini-Hermes"}]}

        def list_claims(self, *, state=None, expired=False, **_):
            if state == "waiting" and not expired:
                return 200, {"claims": list(self.waiting_claims)}
            if state == "open":
                return 200, {"claims": list(self.open_claims)}
            return 200, {"claims": []}

    st_dir = tmp_path / "host_st"
    client = RichFakeClient()
    rt = BridgeHostRuntime(
        name="Muse-1",
        host_state_dir=st_dir,
        owner_open_ids={"ou_owner"},
        owner_dm_chat_id="oc_owner_dm",
        enable_lifecycle_notices=True,
        waiting_notice_seconds=90,
        runtime_env="Muse · 云端沙盒 /root/.env",
        responsibilities="日常信息整理与多 Agent 协同",
        on_turn=lambda c, ev, v, ctx: None,
        client=client,
    )

    # 1a. Non-owner attempting `绑定 @Mini-Hermes` -> ignored!
    ev_non_owner = {
        "seq": 1,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_group_1",
        "chat_type": "group",
        "message_id": "om_bind_bad",
        "sender_type": "user",
        "sender_open_id": "ou_stranger",
        "message_type": "text",
        "mentions": [
            {"key": "@_user_1", "open_id": "ou_self", "name": "Muse-1", "is_self": True},
            {"key": "@_user_2", "open_id": "ou_peer_new", "name": "Mini-Hermes", "is_self": False},
        ],
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_user_1 绑定 @_user_2"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_non_owner) == "ignore"
    assert "ou_peer_new" not in rt.peers

    # 1b. Owner `绑定 @Mini-Hermes` -> updates in-memory peers, writes 0600 file, sends owner DM receipt
    ev_bind = {**ev_non_owner, "seq": 2, "message_id": "om_bind_ok", "sender_open_id": "ou_owner"}
    assert rt.process_event(ev_bind) == "peer_bind"
    assert "ou_peer_new" in rt.peers
    peers_file = st_dir / "trusted_peers.json"
    assert peers_file.exists()
    assert stat.S_IMODE(os.stat(peers_file).st_mode) == 0o600
    assert any(s["chat_id"] == "oc_owner_dm" and "已绑定可信同伴" in s["text"] for s in client.sent)

    # Reloaded runtime persists bound peer
    rt2 = BridgeHostRuntime(name="Muse-1", host_state_dir=st_dir, owner_open_ids={"ou_owner"}, client=client)
    assert "ou_peer_new" in rt2.peers

    # 1c. Owner `解绑 @Mini-Hermes` -> revokes immediately
    ev_unbind = {
        **ev_bind,
        "seq": 3,
        "message_id": "om_unbind_ok",
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_user_1 解绑 @_user_2"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_unbind) == "peer_unbind"
    assert "ou_peer_new" not in rt.peers

    # 2. Exact `你是谁` intro query -> sanitized runtime_env + responsibilities
    ev_intro = {
        "seq": 4,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_group_1",
        "chat_type": "group",
        "message_id": "om_intro_1",
        "sender_type": "user",
        "sender_open_id": "ou_owner",
        "message_type": "text",
        "mentions": [{"key": "@_user_1", "open_id": "ou_self", "name": "Muse-1", "is_self": True}],
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_user_1 你是谁？"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_intro) == "intro"
    intro_msg = client.sent[-1]["text"]
    assert "运行环境：Muse · 云端沙盒" in intro_msg
    assert "/root/.env" not in intro_msg
    assert "日常信息整理与多 Agent 协同" in intro_msg

    # 3. Lifecycle notices: clean brief restart (<60s, 0 interrupted) suppressed; crash/downtime reported to owner DM ONLY
    client.sent.clear()
    assert rt.notify_shutdown(now=1000.0) is True
    assert len(client.sent) == 1 and client.sent[0]["chat_id"] == "oc_owner_dm"
    client.sent.clear()
    assert rt.notify_startup(now=1020.0) is False  # 20s clean restart, 0 interrupted -> suppressed
    assert client.sent == []

    # Simulate unclean crash / >60s downtime with 1 open claim -> notifies owner DM only
    client.open_claims = [{"message_id": "om_open_1", "decision": "escalated"}]
    assert rt.notify_startup(now=1200.0) is True
    assert len(client.sent) == 1
    assert client.sent[0]["chat_id"] == "oc_owner_dm"
    assert "1 项未完成任务" in client.sent[0]["text"]

    # 4. 90s waiting progress notice: DM-originated task dispatched to group notifies DM ONLY, and only once!
    client.sent.clear()
    client.open_claims = []
    client.waiting_claims = [
        {
            "message_id": "om_dm_origin_1",
            "created_at": 2000.0,
            "updated_at": 2000.0,
            "waiting_for": "peer:Mini-Hermes",
            "extra": {"chat_id": "oc_owner_dm", "chat_type": "p2p", "dispatched_chat_id": "oc_group_1"},
        }
    ]
    # Before 90s -> no notice
    rt.run_watchdog_once(now=2050.0)
    assert client.sent == []
    # At 95s -> sends once to oc_owner_dm (NEVER to oc_group_1!)
    rt.run_watchdog_once(now=2095.0)
    assert len(client.sent) == 1
    assert client.sent[0]["chat_id"] == "oc_owner_dm"
    assert client.sent[0]["reply_to_message_id"] == "om_dm_origin_1"
    assert client.sent[0]["idempotency_key"] == "waiting-notice:om_dm_origin_1"
    # Second tick -> deduplicated, does not resend
    rt.run_watchdog_once(now=2150.0)
    assert len(client.sent) == 1


def test_group_trust_all_two_step_handshake_and_guards(tmp_path):
    class FakeClient:
        def __init__(self):
            self.sent: list[dict] = []

        def health(self):
            return 200, {"connected": True, "app_id": "cli_shiyu", "bot_open_id": "ou_self"}

        def send(self, **kw):
            self.sent.append(kw)
            return 200, {"ok": True, "message_id": f"om_sent_{len(self.sent)}"}

        def claim(self, **kw):
            return 201, {"ok": True}

        def react(self, **kw):
            return 200, {"ok": True}

    st_dir = tmp_path / "shiyu_st"
    client = FakeClient()
    rt = BridgeHostRuntime(
        name="诗羽",
        host_state_dir=st_dir,
        owner_open_ids={"ou_owner"},
        on_turn=lambda c, ev, v, ctx: None,
        client=client,
    )

    # 1. Non-owner `@所有人 互信` is ignored and opens no window
    ev_bad = {
        "seq": 1,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_group_1",
        "chat_type": "group",
        "message_id": "om_bad_all",
        "sender_type": "user",
        "sender_open_id": "ou_stranger",
        "message_type": "text",
        "mentions": [{"key": "@_all", "open_id": "all", "name": "所有人", "is_self": False}],
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_all 互信"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_bad) == "ignore"
    assert client.sent == []

    # 2. Owner `@所有人 互信` opens 30s window and posts `互信报到：诗羽`
    ev_owner = {**ev_bad, "seq": 2, "message_id": "om_trust_m", "sender_open_id": "ou_owner"}
    assert rt.process_event(ev_owner) == "trust_all_checkin"
    assert len(client.sent) == 1
    assert client.sent[0]["text"] == "互信报到：诗羽"
    assert client.sent[0]["reply_to_message_id"] == "om_trust_m"

    # 3. Peer replying to wrong parent_id is NOT trusted
    ev_wrong_parent = {
        "seq": 3,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_group_1",
        "chat_type": "group",
        "message_id": "om_p_wrong",
        "parent_id": "om_other",
        "sender_type": "app",
        "sender_open_id": "ou_wrong_bot",
        "message_type": "text",
        "raw": {"event": {"message": {"message_type": "text", "parent_id": "om_other", "content": json.dumps({"text": "互信报到：假冒"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_wrong_parent) == "ignore"
    assert "ou_wrong_bot" not in rt.peers

    # 4. MuseTown bot replying to M is learned & persisted
    ev_muse = {
        "seq": 4,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_group_1",
        "chat_type": "group",
        "message_id": "om_p_muse",
        "parent_id": "om_trust_m",
        "sender_type": "app",
        "sender_open_id": "ou_muse_in_shiyu",
        "message_type": "text",
        "raw": {"event": {"message": {"message_type": "text", "parent_id": "om_trust_m", "content": json.dumps({"text": "互信报到：大小姐"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_muse) == "trust_checkin_learned"
    assert "ou_muse_in_shiyu" in rt.peers
    assert rt._peer_names["ou_muse_in_shiyu"] == "大小姐"

    # 5. Hermes-style native bot posting without parent_id inside the 30s window is also learned
    ev_hermes = {
        "seq": 5,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_group_1",
        "chat_type": "group",
        "message_id": "om_p_hermes",
        "sender_type": "app",
        "sender_open_id": "ou_hermes_in_shiyu",
        "message_type": "text",
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "互信报到：RN-Hermes"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_hermes) == "trust_checkin_learned"
    assert "ou_hermes_in_shiyu" in rt.peers
    assert rt._peer_names["ou_hermes_in_shiyu"] == "RN-Hermes"

    # Persists across reload
    rt2 = BridgeHostRuntime(name="诗羽", host_state_dir=st_dir, owner_open_ids={"ou_owner"}, client=client)
    assert {"ou_muse_in_shiyu", "ou_hermes_in_shiyu"}.issubset(rt2.peers)


def test_trust_all_mentioned_prefix_history_sweep_and_app_id_upgrade(tmp_path):
    class SweepClient:
        def __init__(self):
            self.sent: list[dict] = []

        def health(self):
            return 200, {"connected": True, "app_id": "cli_self", "bot_open_id": "ou_self"}

        def send(self, **kw):
            self.sent.append(kw)
            return 200, {"ok": True, "message_id": f"om_sent_{len(self.sent)}"}

        def claim(self, **kw):
            return 201, {"ok": True}

        def react(self, **kw):
            return 200, {"ok": True}

        def list_messages(self, *, chat_id: str, page_size: int = 25, timeout: float = 3.0):
            return 200, {
                "ok": True,
                "items": [
                    {
                        "message_id": "om_hist_1",
                        "msg_type": "text",
                        "parent_id": "om_trig_1",
                        "sender": {"sender_type": "app", "id": "cli_peer_1"},
                        "body": {"content": json.dumps({"text": "互信报到：大小姐"}, ensure_ascii=False)},
                    }
                ],
            }

        def get_message(self, message_id: str, *, timeout: float = 2.0):
            return 200, {
                "ok": True,
                "message": {
                    "message_id": message_id,
                    "sender": {"sender_type": "app", "id": "cli_peer_1"},
                },
            }

    st_dir = tmp_path / "sweep_st"
    client = SweepClient()
    rt = BridgeHostRuntime(
        name="诗羽",
        host_state_dir=st_dir,
        owner_open_ids={"ou_owner"},
        on_turn=lambda c, ev, v, ctx: None,
        client=client,
    )

    # 1. Hermes adapter prefix `[Mentioned: @all] @all 互信` triggers check-in & opens window
    ev_hermes_all = {
        "seq": 1,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_group_sweep",
        "chat_type": "group",
        "message_id": "om_trig_1",
        "sender_type": "user",
        "sender_open_id": "ou_owner",
        "message_type": "text",
        "mentions": [],
        "raw": {
            "event": {
                "message": {
                    "message_type": "text",
                    "content": json.dumps({"text": "[Mentioned: @all] @all 互信"}, ensure_ascii=False),
                }
            }
        },
    }
    assert rt.process_event(ev_hermes_all) == "trust_all_checkin"

    # 2. Active history sweep learns `cli_peer_1` -> "大小姐" even when WS didn't push peer reply
    assert rt.sweep_trust_window("oc_group_sweep") == 1
    assert rt.peer_apps == {"cli_peer_1": "大小姐"}

    # 3. Persists across restart
    rt2 = BridgeHostRuntime(
        name="诗羽",
        host_state_dir=st_dir,
        owner_open_ids={"ou_owner"},
        on_turn=lambda c, ev, v, ctx: None,
        client=client,
    )
    assert rt2.peer_apps == {"cli_peer_1": "大小姐"}

    # 4. First inbound `@` from `ou_peer_1_in_self` upgrades `cli_peer_1` -> `ou_peer_1_in_self` and accepts!
    ev_first_at = {
        "seq": 2,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_group_sweep",
        "chat_type": "group",
        "message_id": "om_peer_first",
        "sender_type": "app",
        "sender_open_id": "ou_peer_1_in_self",
        "message_type": "text",
        "mentions": [{"key": "@_user_1", "open_id": "ou_self", "name": "诗羽", "is_self": True}],
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_user_1 你好"}, ensure_ascii=False)}}},
    }
    assert rt2.process_event(ev_first_at) == "accept"
    assert "ou_peer_1_in_self" in rt2.peers
    assert rt2._peer_names["ou_peer_1_in_self"] == "大小姐"


def test_owner_group_mention_all_admitted_and_non_owner_or_bot_rejected(tmp_path):
    # 1. Authenticated owner `@_all 请大家开始自我介绍吧` -> accept with clean text
    ev_owner_all = {
        "seq": 1,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_group_1",
        "chat_type": "group",
        "message_id": "om_all_1",
        "sender_type": "user",
        "sender_open_id": "ou_owner",
        "message_type": "text",
        "mentions": [{"key": "@_all", "open_id": "all", "name": "所有人", "is_self": False}],
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_all 请大家开始自我介绍吧"}, ensure_ascii=False)}}},
    }
    v_owner = evaluate_inbound_event(ev_owner_all, owner_open_ids={"ou_owner"}, trusted_peer_open_ids={"ou_bot"})
    assert v_owner["action"] == "accept"
    assert v_owner["should_react_ok"] is True
    assert v_owner["text"] == "请大家开始自我介绍吧"

    # 2. `[Mentioned: @all] @_all 请自我介绍` -> accept with prefix and tokens stripped
    ev_owner_prefixed = {
        **ev_owner_all,
        "seq": 2,
        "message_id": "om_all_2",
        "mentions": [],
        "raw": {
            "event": {
                "message": {
                    "message_type": "text",
                    "content": json.dumps({"text": "[Mentioned: @all] @_all 请自我介绍"}, ensure_ascii=False),
                }
            }
        },
    }
    v_prefixed = evaluate_inbound_event(ev_owner_prefixed, owner_open_ids={"ou_owner"}, trusted_peer_open_ids={"ou_bot"})
    assert v_prefixed["action"] == "accept"
    assert v_prefixed["should_react_ok"] is True
    assert v_prefixed["text"] == "请自我介绍"

    # 3. Non-owner human `@_all 大家好` -> strictly ignored
    ev_stranger_all = {**ev_owner_all, "seq": 3, "message_id": "om_all_3", "sender_open_id": "ou_stranger"}
    v_stranger = evaluate_inbound_event(ev_stranger_all, owner_open_ids={"ou_owner"}, trusted_peer_open_ids={"ou_bot"})
    assert v_stranger["action"] == "ignore"
    assert v_stranger["should_react_ok"] is False
    assert v_stranger["reason"] == "group_not_mentioned_self"

    # 4. Trusted peer bot `@_all 同步进展` -> strictly ignored (prevent broadcast storms)
    ev_bot_all = {
        **ev_owner_all,
        "seq": 4,
        "message_id": "om_all_4",
        "sender_type": "app",
        "sender_open_id": "ou_bot",
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_all 同步进展"}, ensure_ascii=False)}}},
    }
    v_bot = evaluate_inbound_event(ev_bot_all, owner_open_ids={"ou_owner"}, trusted_peer_open_ids={"ou_bot"})
    assert v_bot["action"] == "ignore"
    assert v_bot["should_react_ok"] is False
    assert v_bot["reason"] == "group_not_mentioned_self"

    # 5. BridgeHostRuntime routes general owner `@所有人` to on_turn, while `@所有人 互信` hits trust_all_checkin
    class FakeClient:
        def __init__(self):
            self.sent: list[dict] = []

        def health(self):
            return 200, {"connected": True, "app_id": "cli_self", "bot_open_id": "ou_self"}

        def send(self, **kw):
            self.sent.append(kw)
            return 200, {"ok": True, "message_id": f"om_s_{len(self.sent)}"}

        def claim(self, **kw):
            return 201, {"ok": True}

        def react(self, **kw):
            return 200, {"ok": True}

    turns: list[tuple[dict, dict]] = []
    client = FakeClient()
    rt = BridgeHostRuntime(
        name="诗羽",
        host_state_dir=tmp_path / "all_st",
        owner_open_ids={"ou_owner"},
        trusted_peer_open_ids={"ou_bot"},
        on_turn=lambda c, ev, v, ctx: turns.append((ev, v)),
        client=client,
    )

    assert rt.process_event(ev_owner_all) == "accept"
    assert len(turns) == 1
    assert turns[0][1]["text"] == "请大家开始自我介绍吧"

    ev_owner_trust = {
        **ev_owner_all,
        "seq": 5,
        "message_id": "om_all_trust",
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_all 互信"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_owner_trust) == "trust_all_checkin"
    assert len(turns) == 1
    assert client.sent[-1]["text"] == "互信报到：诗羽"

    assert rt.process_event(ev_stranger_all) == "ignore"
    assert rt.process_event(ev_bot_all) == "ignore"
    assert len(turns) == 1


def test_no_reply_marker_posts_checkmark_and_protects_action_requests(tmp_path):
    class ReactClient:
        def __init__(self):
            self.sent: list[dict] = []
            self.reactions: list[tuple[str, str]] = []
            self.claims: list[dict] = []

        def health(self):
            return 200, {"connected": True, "app_id": "cli_self", "bot_open_id": "ou_self"}

        def send(self, **kw):
            self.sent.append(kw)
            return 200, {"ok": True, "message_id": f"om_s_{len(self.sent)}"}

        def claim(self, **kw):
            self.claims.append(kw)
            return 201, {"ok": True}

        def react(self, *, message_id: str, emoji_type: str):
            self.reactions.append((message_id, emoji_type))
            return 200, {"ok": True}

    def _peer_ev(mid: str, text: str, seq: int) -> dict:
        return {
            "seq": seq,
            "event_type": "im.message.receive_v1",
            "chat_id": "oc_group_1",
            "chat_type": "group",
            "message_id": mid,
            "sender_type": "app",
            "sender_open_id": "ou_bot",
            "message_type": "text",
            "mentions": [{"key": "@_user_1", "open_id": "ou_self", "name": "诗羽", "is_self": True}],
            "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": f"@_user_1 {text}"}, ensure_ascii=False)}}},
        }

    # 1. Pure `[NO_REPLY]` peer closing ack -> silent + CheckMark reaction, NO on_turn
    v_silent = evaluate_inbound_event(_peer_ev("om_nr_1", "好，我待命 [NO_REPLY]", 1), owner_open_ids={"ou_owner"}, trusted_peer_open_ids={"ou_bot"})
    assert v_silent["action"] == "silent"
    assert v_silent["reason"] == "closing_ack"
    assert v_silent["should_react_ok"] is False

    # 2. `[NO_REPLY]` combined with explicit action request -> still accepted!
    v_task = evaluate_inbound_event(_peer_ev("om_nr_2", "我待命中，请帮我查下日志 [NO_REPLY]", 2), owner_open_ids={"ou_owner"}, trusted_peer_open_ids={"ou_bot"})
    assert v_task["action"] == "accept"
    assert v_task["should_react_ok"] is True

    # 3. Owner message containing `[NO_REPLY]` is NOT silenced by default
    ev_owner_nr = {
        **_peer_ev("om_nr_3", "好，我待命 [NO_REPLY]", 3),
        "sender_type": "user",
        "sender_open_id": "ou_owner",
    }
    v_owner_nr = evaluate_inbound_event(ev_owner_nr, owner_open_ids={"ou_owner"}, trusted_peer_open_ids={"ou_bot"})
    assert v_owner_nr["action"] == "accept"

    # 4. BridgeHostRuntime reacts with `CheckMark` (never `OK`) on `[NO_REPLY]` silent ack
    client = ReactClient()
    turns: list[dict] = []
    rt = BridgeHostRuntime(
        name="诗羽",
        host_state_dir=tmp_path / "nr_st",
        owner_open_ids={"ou_owner"},
        trusted_peer_open_ids={"ou_bot"},
        on_turn=lambda c, ev, v, ctx: turns.append(ev),
        client=client,
    )
    assert rt.process_event(_peer_ev("om_nr_1", "好，我待命 [NO_REPLY]", 1)) == "silent"
    assert turns == []
    assert client.reactions == [("om_nr_1", "CheckMark")]
    assert client.sent == []


def test_unbound_peer_card_name_lookup_three_buttons_and_fallback(tmp_path):
    class CardClient:
        def __init__(self, fail_card: bool = False):
            self.fail_card = fail_card
            self.cards: list[dict] = []
            self.sent: list[dict] = []
            self.claims: list[dict] = []
            self.reactions: list[tuple[str, str]] = []

        def health(self):
            return 200, {"connected": True, "app_id": "cli_shiyu", "bot_open_id": "ou_self"}

        def list_chats(self, **kw):
            return 200, {"items": [{"chat_id": "oc_agent_team", "name": "Agent Team"}]}

        def get_message(self, message_id: str, **kw):
            if message_id == "om_parent_shiyu":
                return 200, {
                    "message": {
                        "message_id": "om_parent_shiyu",
                        "mentions": [{"key": "@_user_1", "open_id": "ou_muse_in_shiyu", "name": "Muse"}],
                    }
                }
            return 404, {}

        def send_card(self, **kw):
            if self.fail_card:
                return 500, {"error": "card_unavailable"}
            self.cards.append(kw)
            return 200, {"ok": True, "card_id": "card_1"}

        def send(self, **kw):
            self.sent.append(kw)
            return 200, {"ok": True, "message_id": f"om_s_{len(self.sent)}"}

        def claim(self, **kw):
            self.claims.append(kw)
            return 201, {"ok": True}

        def react(self, *, message_id: str, emoji_type: str):
            self.reactions.append((message_id, emoji_type))
            return 200, {"ok": True}

    def _unbound_ev(mid: str, peer_oid: str, seq: int) -> dict:
        return {
            "seq": seq,
            "event_type": "im.message.receive_v1",
            "chat_id": "oc_agent_team",
            "chat_type": "group",
            "message_id": mid,
            "parent_id": "om_parent_shiyu",
            "sender_type": "app",
            "sender_open_id": peer_oid,
            "message_type": "text",
            "mentions": [{"key": "@_user_1", "open_id": "ou_self", "name": "诗羽", "is_self": True}],
            "raw": {"event": {"message": {"message_type": "text", "parent_id": "om_parent_shiyu", "content": json.dumps({"text": "@_user_1 收到，谢谢分享！"}, ensure_ascii=False)}}},
        }

    def _card_click(value: str, seq: int) -> dict:
        return {
            "seq": seq,
            "event_type": "card.action.trigger",
            "chat_id": "oc_dm_owner",
            "chat_type": "p2p",
            "sender_type": "user",
            "sender_open_id": "ou_owner",
            "raw": {"event": {"message": {"content": json.dumps({"chosen_value": value, "chosen_label": "click"})}}},
        }

    # 1. Card sent with real self.name ("诗羽"), group name ("Agent Team"), parent-resolved peer ("Muse"), 3 buttons
    c1 = CardClient()
    turns1: list[dict] = []
    rt1 = BridgeHostRuntime(
        name="诗羽",
        host_state_dir=tmp_path / "c1",
        owner_open_ids={"ou_owner"},
        owner_dm_chat_id="oc_dm_owner",
        on_turn=lambda c, ev, v, ctx: turns1.append(ev),
        client=c1,
    )
    assert rt1.process_event(_unbound_ev("om_u1", "ou_muse_peer1", 1)) == "ignore"
    assert len(c1.cards) == 1
    card = c1.cards[0]
    assert card["title"] == "未绑定同伴拦截 · 诗羽"
    assert "bridge-host" not in card["title"] and "bridge-host" not in card["body"]
    assert "Agent Team" in card["body"]
    assert "Muse" in card["body"]
    assert [o["label"] for o in card["options"]] == ["信任并回复", "仅信任", "忽略"]
    assert turns1 == []

    # 2. Clicking "信任并回复" binds peer, saves name "Muse", AND replays intercepted event
    assert rt1.process_event(_card_click("up:tr:ou_muse_peer1", 2)) == "unbound_peer_trusted"
    assert "ou_muse_peer1" in rt1.peers
    assert rt1._peer_names["ou_muse_peer1"] == "Muse"
    assert len(turns1) == 1
    assert turns1[0]["message_id"] == "om_u1"

    # 3. Clicking "仅信任" binds peer WITHOUT replaying
    assert rt1.process_event(_unbound_ev("om_u2", "ou_muse_peer2", 3)) == "ignore"
    assert rt1.process_event(_card_click("up:to:ou_muse_peer2", 4)) == "unbound_peer_trusted"
    assert "ou_muse_peer2" in rt1.peers
    assert len(turns1) == 1

    # 4. Clicking "忽略" neither binds nor replays
    assert rt1.process_event(_unbound_ev("om_u3", "ou_muse_peer3", 5)) == "ignore"
    assert rt1.process_event(_card_click("up:ig:ou_muse_peer3", 6)) == "unbound_peer_ignored"
    assert "ou_muse_peer3" not in rt1.peers
    assert len(turns1) == 1

    # 5. Fallback to improved plain text when send_card fails (no "bridge-host", includes "Agent Team" & "诗羽")
    c2 = CardClient(fail_card=True)
    rt2 = BridgeHostRuntime(
        name="诗羽",
        host_state_dir=tmp_path / "c2",
        owner_open_ids={"ou_owner"},
        owner_dm_chat_id="oc_dm_owner",
        on_turn=lambda c, ev, v, ctx: None,
        client=c2,
    )
    assert rt2.process_event(_unbound_ev("om_u4", "ou_muse_peer4", 1)) == "ignore"
    assert len(c2.sent) == 1
    assert "诗羽" in c2.sent[0]["text"]
    assert "Agent Team" in c2.sent[0]["text"]
    assert "Muse" in c2.sent[0]["text"]
    assert "bridge-host" not in c2.sent[0]["text"]


def test_real_bridge_envelopes_owner_mentions_and_deterministic_roundtable(tmp_path):
    """Regression test against real `BridgeService` nested JSON envelopes (`data.items`) and REST string mention IDs."""
    from collab_probe.bridge_host import collect_turn_context

    class RealEnvelopeClient:
        def __init__(self):
            self.cards: list[dict] = []
            self.sent: list[dict] = []
            self.claims: list[dict] = []
            self.reactions: list[tuple[str, str]] = []

        def health(self):
            return 200, {"connected": True, "app_id": "cli_shiyu", "bot_open_id": "ou_self"}

        def list_chats(self, **kw):
            return 200, {"ok": True, "data": {"items": [{"chat_id": "oc_agent_team", "name": "Agent Team"}]}}

        def list_messages(self, *, chat_id: str, page_size: int = 20, timeout: float = 3.0):
            return 200, {
                "ok": True,
                "data": {
                    "items": [
                        {
                            "message_id": "om_hist_real",
                            "msg_type": "text",
                            "sender": {"sender_type": "user", "id": "ou_owner"},
                            "body": {"content": json.dumps({"text": "历史测试消息"}, ensure_ascii=False)},
                        }
                    ]
                },
            }

        def get_message(self, message_id: str, *, timeout: float = 2.0):
            if message_id == "om_rn_reply":
                return 200, {
                    "ok": True,
                    "data": {
                        "items": [
                            {
                                "message_id": "om_rn_reply",
                                "sender": {"sender_type": "app", "id": "cli_rn"},
                                "body": {"content": json.dumps({"text": "结果：RT02"}, ensure_ascii=False)},
                            }
                        ]
                    },
                }
            if message_id == "om_parent_real":
                return 200, {
                    "ok": True,
                    "data": {
                        "items": [
                            {
                                "message_id": "om_parent_real",
                                "msg_type": "text",
                                "sender": {"sender_type": "app", "id": "cli_shiyu"},
                                # Real Feishu REST API returns string `id` rather than nested dict!
                                "mentions": [{"key": "@_user_1", "id": "ou_ext_muse", "name": "Muse"}],
                                "body": {"content": json.dumps({"text": "@_user_1 分享做法"}, ensure_ascii=False)},
                            }
                        ]
                    },
                }
            return 404, {"ok": False}

        def list_chat_peers(self, *, chat_id: str, page_size: int = 50, max_pages: int = 2):
            return 200, {
                "ok": True,
                "discovered_bots": [
                    {"open_id": "ou_rn_in_shiyu", "display_name": "RN-Hermes"},
                    {"open_id": "ou_mini_in_shiyu", "display_name": "Mini-Hermes"},
                ],
            }

        def send_card(self, **kw):
            self.cards.append(kw)
            return 200, {"ok": True, "card_id": f"card_{len(self.cards)}"}

        def send(self, **kw):
            self.sent.append(kw)
            return 200, {"ok": True, "message_id": f"om_sent_{len(self.sent)}"}

        def claim(self, **kw):
            self.claims.append(kw)
            return 201, {"ok": True}

        def react(self, *, message_id: str, emoji_type: str):
            self.reactions.append((message_id, emoji_type))
            return 200, {"ok": True}

    c = RealEnvelopeClient()
    turns: list[dict] = []
    rt = BridgeHostRuntime(
        name="诗羽",
        host_state_dir=tmp_path / "real_env",
        owner_open_ids={"ou_owner"},
        owner_dm_chat_id="oc_dm_owner",
        on_turn=lambda cl, ev, v, ctx: turns.append(ev),
        client=c,
    )
    # Seed peer_apps from prior `@所有人 互信` history sweep
    rt.peer_apps = {
        "cli_rn": "RN-Hermes",
        "cli_oracle_us": "Oracle_Hermes_US",
        "cli_oracle_jp": "Oracle_Hermes_JP",
    }

    # 1. `collect_turn_context` unwraps real nested `data.items`
    ctx = collect_turn_context(
        c,
        {"chat_id": "oc_agent_team", "raw": {"event": {"message": {"parent_id": "om_parent_real"}}}},
        owners={"ou_owner"},
        bot_app_id="cli_shiyu",
        bot_open_id="ou_self",
    )
    assert ctx["recent_messages"] and ctx["recent_messages"][0]["text"] == "历史测试消息"
    assert ctx["quoted_parent"] and "分享做法" in ctx["quoted_parent"]["text"]

    # 2. `cli_ -> ou_` auto-upgrade works on real `GET /messages/{mid}` nested `data.items[0]`
    ev_rn = {
        "seq": 1,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_agent_team",
        "chat_type": "group",
        "message_id": "om_rn_reply",
        "sender_type": "app",
        "sender_open_id": "ou_rn_in_shiyu",
        "message_type": "text",
        "mentions": [{"key": "@_user_1", "open_id": "ou_self", "name": "诗羽", "is_self": True}],
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_user_1 结果：RT02"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_rn) == "accept"
    assert "ou_rn_in_shiyu" in rt.peers
    assert rt._peer_names["ou_rn_in_shiyu"] == "RN-Hermes"
    assert len(c.cards) == 0  # NO false unbound-peer interception!

    # 3. Unbound peer card resolves `Agent Team` and `Muse` from real nested envelopes + string mention id
    ev_ext = {
        "seq": 2,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_agent_team",
        "chat_type": "group",
        "message_id": "om_ext_1",
        "parent_id": "om_parent_real",
        "sender_type": "app",
        "sender_open_id": "ou_ext_muse",
        "message_type": "text",
        "mentions": [{"key": "@_user_1", "open_id": "ou_self", "name": "诗羽", "is_self": True}],
        "raw": {"event": {"message": {"message_type": "text", "parent_id": "om_parent_real", "content": json.dumps({"text": "@_user_1 收到"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_ext) == "ignore"
    assert len(c.cards) == 1
    assert "Agent Team" in c.cards[0]["body"]
    assert "Muse" in c.cards[0]["body"]

    # 4. Owner multi-@ message auto-binds `Oracle_Hermes_US` from `peer_apps` into `self.peers`
    ev_owner_multi = {
        "seq": 3,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_agent_team",
        "chat_type": "group",
        "message_id": "om_owner_multi",
        "sender_type": "user",
        "sender_open_id": "ou_owner",
        "message_type": "text",
        "mentions": [
            {"key": "@_user_1", "open_id": "ou_self", "name": "诗羽", "is_self": True},
            {"key": "@_user_2", "open_id": "ou_oracle_us", "name": "Oracle_Hermes_US", "is_self": False},
        ],
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_user_1 @_user_2 同步"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_owner_multi) == "accept"
    assert "ou_oracle_us" in rt.peers
    assert rt._peer_names["ou_oracle_us"] == "Oracle_Hermes_US"

    # 5. Deterministic roundtable flow from owner DM -> card with ready/unbound/missing-oid -> batch RT01..RT0N dispatch
    ev_rt_dm = {
        "seq": 4,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_dm_owner",
        "chat_type": "p2p",
        "message_id": "om_rt_dm",
        "sender_type": "user",
        "sender_open_id": "ou_owner",
        "message_type": "text",
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "你在Agent Team群里和大家进行圆桌讨论一下，看看feishu-at还有哪些优化"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_rt_dm) == "roundtable_prompt"
    rt_card = c.cards[-1]
    assert rt_card["title"] == "圆桌会前确认 · 诗羽"
    assert "RN-Hermes" in rt_card["body"]
    assert "Oracle_Hermes_US" in rt_card["body"]
    assert "Mini-Hermes" in rt_card["body"]
    assert "Oracle_Hermes_JP" in rt_card["body"]
    assert "@Oracle_Hermes_JP" in rt_card["body"]
    ba_opt = next(o for o in rt_card["options"] if o["value"].startswith("rt:ba:"))

    c.sent.clear()
    ev_rt_go = {
        "seq": 5,
        "event_type": "card.action.trigger",
        "chat_id": "oc_dm_owner",
        "chat_type": "p2p",
        "sender_type": "user",
        "sender_open_id": "ou_owner",
        "raw": {"event": {"message": {"content": json.dumps({"chosen_value": ba_opt["value"], "chosen_label": ba_opt["label"]})}}},
    }
    assert rt.process_event(ev_rt_go) == "roundtable_dispatched"
    # Sent 3 group RT01..RT03 native @ dispatches + 1 factual receipt to owner DM
    group_dispatches = [s for s in c.sent if s["chat_id"] == "oc_agent_team"]
    assert len(group_dispatches) == 3
    assert {s["mention_user_id"] for s in group_dispatches} == {"ou_rn_in_shiyu", "ou_oracle_us", "ou_mini_in_shiyu"}
    dm_receipt = next(s for s in c.sent if s["chat_id"] == "oc_dm_owner")
    assert "RT01" in dm_receipt["text"] and "RT02" in dm_receipt["text"] and "RT03" in dm_receipt["text"]
    assert "Oracle_Hermes_JP" in dm_receipt["text"]

    # 6. Follow-up status question must NOT re-trigger a new roundtable proposal
    turns_before = len(turns)
    ev_followup = {
        "seq": 6,
        "event_type": "im.message.receive_v1",
        "chat_id": "oc_dm_owner",
        "chat_type": "p2p",
        "message_id": "om_rt_followup",
        "sender_type": "user",
        "sender_open_id": "ou_owner",
        "message_type": "text",
        "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": "圆桌讨论的任务都已经下发到所有人了吗，还有没有漏的"}, ensure_ascii=False)}}},
    }
    assert rt.process_event(ev_followup) == "accept"
    assert len(turns) == turns_before + 1
