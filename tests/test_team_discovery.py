"""Tests for Milestone 2C: dual-channel /team discovery, confirmation cards, unbinding, and chat-scoped dispatch."""
import json
from types import SimpleNamespace as NS

import lark_oapi as lark
from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTrigger
import pytest

from collab_probe.protocol import ProtocolError
from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import Runtime
from collab_probe.team_card import TeamCardHandler, suggest_agent_alias
from test_coordinator import C
from test_dm_and_continuity import MultiTurnEngine, dm_event
from test_runtime import Sender, settle


def _card_action(app_id: str, operator_open_id: str, value: dict):
    return lark.JSON.unmarshal(
        json.dumps({
            "schema": "2.0",
            "header": {"app_id": app_id, "event_type": "card.action.trigger"},
            "event": {
                "operator": {"open_id": operator_open_id},
                "action": {"tag": "button", "value": value},
            },
        }),
        P2CardActionTrigger,
    )


def _group_msg(
    mid: str,
    text: str,
    *,
    chat_id: str = C.chat_id,
    sender_type: str = "user",
    sender_oid: str = "ou_user",
    mentions: list[dict] | None = None,
    msg_type: str = "text",
):
    if msg_type == "text":
        content = json.dumps({"text": text}, ensure_ascii=False)
    else:
        row = []
        for m in mentions or []:
            row.append({"tag": "at", "user_id": m["key"]})
        row.append({"tag": "text", "text": " " + text})
        content = json.dumps({"zh_cn": {"title": "", "content": [row]}}, ensure_ascii=False)
    return {
        "header": {"app_id": "cli_c", "event_type": "im.message.receive_v1"},
        "event": {
            "sender": {"sender_type": sender_type, "sender_id": {"open_id": sender_oid}},
            "message": {
                "message_id": mid,
                "chat_id": chat_id,
                "chat_type": "group",
                "message_type": msg_type,
                "content": content,
                "mentions": mentions or [],
            },
        },
    }


def test_suggest_agent_alias_normalizes_and_deduplicates():
    assert suggest_agent_alias("Mini-Hermes", "ou_123456") == "Mini-Hermes"
    assert suggest_agent_alias("Hermes-Ops", "ou_654321", {"Mini-Hermes"}) == "Hermes-Ops"
    assert suggest_agent_alias("Mini-Hermes", "ou_999999", {"Mini-Hermes"}) == "Mini-Hermes-2"
    assert suggest_agent_alias("Mini-Codex", "ou_123456") == "Mini-Codex"
    assert suggest_agent_alias("Muse", "ou_123456") == "Muse"
    assert suggest_agent_alias("法务Hermes", "ou_abcdef99") == "法务Hermes"


def test_passive_multigroup_discovery_never_auto_binds_and_blocks_normal_other_group_tasks(tmp_path):
    sender = Sender()
    engine = MultiTurnEngine()
    with Runtime(C, tmp_path, engine, sender) as runtime:
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)

        # Bot speaks in another group oc_group_2 -> passively discovered, NOT auto-bound.
        verdict = ingress.ingest(
            _group_msg(
                "om_bot_hello",
                "hello from muse",
                chat_id="oc_group_2",
                sender_type="bot",
                sender_oid="ou_muse_in_c",
            )
        )
        assert verdict == "ignored"
        disc = runtime.ledger.list_discovered_bots(exclude_bound=True)
        assert len(disc) == 1
        assert disc[0]["open_id"] == "ou_muse_in_c"
        assert disc[0]["chat_ids"] == ["oc_group_2"]
        assert "muse" not in runtime.endpoint.bindings

        # Human mentions Mini-Muse in oc_group_2 -> enriches display_name in discovered_bots!
        ingress.ingest(
            _group_msg(
                "om_mention_muse",
                "@_user_1 hi",
                chat_id="oc_group_2",
                sender_type="user",
                sender_oid="ou_user",
                mentions=[{"key": "@_user_1", "name": "Mini-Muse", "id": {"open_id": "ou_muse_in_c"}}],
            )
        )
        disc = runtime.ledger.list_discovered_bots(exclude_bound=True)
        assert disc[0]["display_name"] == "Mini-Muse"

        # Ordinary task in oc_group_2 mentioning self is STILL strictly ignored!
        assert ingress.ingest(
            _group_msg(
                "om_other_task",
                "@_user_1 run ls",
                chat_id="oc_group_2",
                mentions=[{"key": "@_user_1", "name": "Mini-Codex", "id": {"open_id": C.bindings["codex"]}}],
            )
        ) == "ignored"

        # Human multi-mention ordinary roundtable task in authorized primary group IS admitted!
        assert ingress.ingest(
            _group_msg(
                "om_multi_ordinary",
                "@_user_1 @_user_2 do something",
                chat_id=C.chat_id,
                mentions=[
                    {"key": "@_user_1", "name": "Mini-Codex", "id": {"open_id": C.bindings["codex"]}},
                    {"key": "@_user_2", "name": "Mini-Muse", "id": {"open_id": "ou_muse_in_c"}},
                ],
            )
        ) == "root"

        # Non-`/team add` multi-mention slash command in primary group is STILL strictly ignored!
        assert ingress.ingest(
            _group_msg(
                "om_multi_cmd",
                "@_user_1 @_user_2 /status",
                chat_id=C.chat_id,
                mentions=[
                    {"key": "@_user_1", "name": "Mini-Codex", "id": {"open_id": C.bindings["codex"]}},
                    {"key": "@_user_2", "name": "Mini-Muse", "id": {"open_id": "ou_muse_in_c"}},
                ],
            )
        ) == "ignored"


def test_team_add_confirm_card_and_cancel_flow_text_and_post(tmp_path):
    sender = Sender()
    engine = MultiTurnEngine()
    sent_cards = []
    with Runtime(C, tmp_path, engine, sender) as runtime:
        runtime.team_card_sender = lambda cid, card, uid: (sent_cards.append((cid, card)), f"om_tc_{len(sent_cards)}")[1]
        handler = TeamCardHandler(runtime, "cli_c", bot_name="Mini-Codex")
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)

        mentions = [
            {"key": "@_user_1", "name": "Mini-Codex", "id": {"open_id": C.bindings["codex"]}},
            {"key": "@_user_2", "name": "Mini-Muse", "id": {"open_id": "ou_muse_c"}},
        ]
        # Post-formatted group `/team add @Mini-Muse` works cleanly and defaults to real Feishu bot name!
        assert ingress.ingest(
            _group_msg("om_add_1", "/team add", chat_id=C.chat_id, mentions=mentions, msg_type="post")
        ) == "root"
        assert len(sent_cards) == 1
        card_json = json.dumps(sent_cards[0][1], ensure_ascii=False)
        assert "确认绑定协作成员" in card_json
        assert "`Mini-Muse`" in card_json
        # Not bound yet until confirmed!
        assert "Mini-Muse" not in runtime.endpoint.bindings

        # Unauthorized user click is rejected!
        confirm_val = sent_cards[0][1]["elements"][1]["actions"][0]["value"]
        bad_resp = handler.handle_trigger(_card_action("cli_c", "ou_stranger", confirm_val))
        assert bad_resp.toast.type == "warning"
        assert "Mini-Muse" not in runtime.endpoint.bindings

        # Cancel click keeps it unbound and turns card grey.
        cancel_val = sent_cards[0][1]["elements"][1]["actions"][1]["value"]
        cancel_resp = handler.handle_trigger(_card_action("cli_c", "ou_user", cancel_val))
        assert cancel_resp.toast.type == "info"
        assert cancel_resp.card.data["header"]["template"] == "grey"
        assert "Mini-Muse" not in runtime.endpoint.bindings

        # Authorized confirm click binds immediately under real Feishu bot name & refreshes card green!
        ok_resp = handler.handle_trigger(_card_action("cli_c", "ou_user", confirm_val))
        assert ok_resp.toast.type == "success"
        assert ok_resp.card.data["header"]["template"] == "green"
        assert runtime.endpoint.bindings["Mini-Muse"] == "ou_muse_c"
        assert runtime.coordinator.endpoint.bindings["Mini-Muse"] == "ou_muse_c"


def test_team_manager_card_chat_scoped_dispatch_and_unbind_persistence(tmp_path):
    sender = Sender()
    engine = MultiTurnEngine()
    sent_cards = []
    with Runtime(C, tmp_path, engine, sender) as runtime:
        runtime.team_card_sender = lambda cid, card, uid: (sent_cards.append((cid, card)), f"om_tm_{len(sent_cards)}")[1]
        handler = TeamCardHandler(runtime, "cli_c", bot_name="Mini-Codex")
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)

        # Discover a bot ONLY in another group oc_other_9.
        ingress.ingest(
            _group_msg(
                "om_other_bot",
                "@_user_1 hello",
                chat_id="oc_other_9",
                mentions=[{"key": "@_user_1", "name": "Mini-AGY", "id": {"open_id": "ou_agy_in_c"}}],
            )
        )

        # Open /team manager card in DM.
        assert ingress.ingest(dm_event("om_team_panel", "/team")) == "root"
        assert len(sent_cards) == 1
        panel = sent_cards[0][1]
        panel_json = json.dumps(panel, ensure_ascii=False)
        assert "协作团队管理" in panel_json
        assert "Mini-AGY" in panel_json

        # Find the "+ 绑定 Mini-AGY" button and click it.
        bind_btn = None
        unbind_hermes_btn = None
        for el in panel["elements"]:
            if el.get("tag") == "action":
                for btn in el["actions"]:
                    if btn["value"].get("action") == "bind_discovered":
                        bind_btn = btn
                    if btn["value"].get("action") == "unbind" and btn["value"].get("alias") == "hermes":
                        unbind_hermes_btn = btn
        assert bind_btn is not None and unbind_hermes_btn is not None

        bind_resp = handler.handle_trigger(_card_action("cli_c", "ou_user", bind_btn["value"]))
        assert bind_resp.toast.type == "success"
        assert runtime.endpoint.bindings["Mini-AGY"] == "ou_agy_in_c"

        # Chat-scoped dispatch guard: Mini-AGY was ONLY seen in oc_other_9, NOT in primary chat!
        parent = runtime.run_local("root task", requester="ou_user", message_id="om_root_scope")
        gen = runtime.coordinator.begin(parent, "sess-1", parent)
        with pytest.raises(ProtocolError, match="not confirmed in this group"):
            runtime.coordinator.dispatch(parent, gen, "Mini-AGY", "help me")

        # Once Mini-AGY is observed in primary chat, dispatch in primary chat immediately succeeds!
        ingress.ingest(
            _group_msg(
                "om_agy_in_oc1",
                "hi",
                chat_id=C.chat_id,
                sender_type="bot",
                sender_oid="ou_agy_in_c",
            )
        )
        env = runtime.coordinator.dispatch(parent, gen, "Mini-AGY", "help me now")
        assert env.to_agent == "Mini-AGY"

        # Unbind hermes via card button.
        unbind_resp = handler.handle_trigger(_card_action("cli_c", "ou_user", unbind_hermes_btn["value"]))
        assert unbind_resp.toast.type == "success"
        assert "hermes" not in runtime.endpoint.bindings

        # Self cannot be unbound.
        assert ingress.ingest(dm_event("om_rm_self", "/team remove codex")) == "root"
        settle(runtime, lambda: any("不能解绑当前节点自身" in m.content for m in sender.sent))

    # Restart Runtime on same state dir: dynamic bind (Mini-AGY) & unbind (hermes) MUST persist!
    with Runtime(C, tmp_path, MultiTurnEngine(), Sender(), bot_name="Mini-Codex") as runtime2:
        assert runtime2.endpoint.bindings["Mini-AGY"] == "ou_agy_in_c"
        assert "hermes" not in runtime2.endpoint.bindings
        assert runtime2.endpoint.bindings["codex"] == C.bindings["codex"]
        self_row = next(r for r in runtime2.ledger.list_team_bindings() if r["alias"] == "codex")
        assert self_row["display_name"] == "Mini-Codex"


def test_team_card_sorts_self_first_then_newest_bound_and_supports_multigroup_opt_in(tmp_path):
    import time

    from collab_probe.protocol import Envelope, render_post
    from collab_probe.team_card import sort_team_bindings

    sender = Sender()
    engine = MultiTurnEngine()
    sent_cards = []
    with Runtime(C, tmp_path, engine, sender, bot_name="Mini-Codex") as runtime:
        runtime.team_card_sender = lambda cid, card, uid: (sent_cards.append((cid, card)), f"om_mg_{len(sent_cards)}")[1]
        handler = TeamCardHandler(runtime, "cli_c", bot_name="Mini-Codex")
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)

        # Bind RN-Hermes AFTER seed -> even though 'RN-Hermes' < 'codex' in ASCII, self MUST stay #1 and RN-Hermes #2!
        time.sleep(0.02)
        runtime.bind_team_member("RN-Hermes", "ou_rn_hermes", display_name="RN-Hermes", chat_id="oc_project_rn")
        ordered = sort_team_bindings(runtime.ledger.list_team_bindings(), self_agent="codex")
        assert [r["alias"] for r in ordered[:2]] == ["codex", "RN-Hermes"]

        # New group oc_project_rn starts silent (ordinary task ignored).
        self_mention = [{"key": "@_user_1", "name": "Mini-Codex", "id": {"open_id": C.bindings["codex"]}}]
        assert ingress.ingest(
            _group_msg("om_rn_blocked", "@_user_1 hello", chat_id="oc_project_rn", mentions=self_mention)
        ) == "ignored"

        # Opening /team inside oc_project_rn shows "未启用" + "启用本群协作" button, with Mini-Codex #1 and RN-Hermes #2.
        assert ingress.ingest(
            _group_msg("om_rn_team", "@_user_1 /team", chat_id="oc_project_rn", mentions=self_mention)
        ) == "root"
        assert len(sent_cards) == 1
        card = sent_cards[0][1]
        card_json = json.dumps(card, ensure_ascii=False)
        assert "未启用" in card_json
        assert card_json.index("Mini-Codex") < card_json.index("RN-Hermes") < card_json.index("hermes")

        # Click "启用本群协作" button on the card.
        enable_btn = next(
            btn
            for el in card["elements"]
            if el.get("tag") == "action"
            for btn in el["actions"]
            if btn["value"].get("action") == "enable_chat"
        )
        en_resp = handler.handle_trigger(_card_action("cli_c", "ou_user", enable_btn["value"]))
        assert en_resp.toast.type == "success"
        assert runtime.is_chat_authorized("oc_project_rn")

        # Now ordinary tasks in oc_project_rn succeed and reply directly inside oc_project_rn!
        assert ingress.ingest(
            _group_msg("om_rn_task", "@_user_1 帮我检查RN项目", chat_id="oc_project_rn", mentions=self_mention)
        ) == "root"
        settle(runtime, lambda: any(m.chat_id == "oc_project_rn" for m in sender.sent))

        # Cross-agent dispatch from a task in oc_project_rn goes directly to oc_project_rn (NOT primary chat)!
        rn_parent = runtime.run_local(
            "rn collab root", requester="ou_user", message_id="om_rn_collab", chat_id="oc_project_rn", chat_type="group"
        )
        gen = runtime.coordinator.begin(rn_parent, "sess-rn", rn_parent)
        child_env = runtime.coordinator.dispatch(rn_parent, gen, "RN-Hermes", "check RN build")
        runtime.coordinator.seal(rn_parent, gen)
        runtime.coordinator.flush_one(sender)
        assert any(m.chat_id == "oc_project_rn" and m.mention_id == "ou_rn_hermes" for m in sender.sent)

        # Result from RN-Hermes inside oc_project_rn is accepted into oc_project_rn's batch!
        res_env = Envelope(
            "ev_rn_res", child_env.task_id, rn_parent, rn_parent, "result", "RN-Hermes", "codex", "codex", "RN OK"
        )
        res_raw = {
            "header": {"app_id": C.app_id, "event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "bot", "sender_id": {"open_id": "ou_rn_hermes"}},
                "message": {
                    "chat_id": "oc_project_rn",
                    "chat_type": "group",
                    "message_id": "om_rn_res_1",
                    "message_type": "post",
                    "content": json.dumps(render_post(res_env, C.bindings["codex"]), ensure_ascii=False),
                    "mentions": [{"id": {"open_id": C.bindings["codex"]}, "mentioned_type": "bot"}],
                },
            },
        }
        assert ingress.ingest(res_raw) == "consumed"
        assert runtime.ledger.batch(rn_parent, gen)["state"] == "ready"

        # Disabling oc_project_rn turns it silent again; primary chat cannot be disabled.
        assert runtime.disable_chat("oc_project_rn") is True
        assert not runtime.is_chat_authorized("oc_project_rn")
        assert ingress.ingest(
            _group_msg("om_rn_after_disable", "@_user_1 hello again", chat_id="oc_project_rn", mentions=self_mention)
        ) == "ignored"
        with pytest.raises(Exception, match="主协作群不可停用"):
            runtime.disable_chat(C.chat_id)


def test_team_add_ignores_target_bot_when_self_is_second_mention_and_history_scan_discovers_silently(tmp_path):
    from collab_probe.team_card import scan_group_history_bots

    sender = Sender()
    engine = MultiTurnEngine()
    sent_cards = []
    with Runtime(C, tmp_path, engine, sender, bot_name="Mini-Codex") as runtime:
        runtime.team_card_sender = lambda cid, card, uid: (sent_cards.append((cid, card)), f"om_hs_{len(sent_cards)}")[1]
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)

        # Case 1 (Bug fix): Owner sends `@Mini-AGY /team add @Mini-Codex`.
        # Mini-Codex is the SECOND mention -> MUST stay completely silent ("ignored")!
        reversed_mentions = [
            {"key": "@_user_1", "name": "Mini-AGY", "id": {"open_id": "ou_agy_in_c"}},
            {"key": "@_user_2", "name": "Mini-Codex", "id": {"open_id": C.bindings["codex"]}},
        ]
        assert ingress.ingest(
            _group_msg(
                "om_rev_text",
                "@_user_1 /team add @_user_2",
                chat_id=C.chat_id,
                mentions=reversed_mentions,
                msg_type="text",
            )
        ) == "ignored"
        assert ingress.ingest(
            _group_msg(
                "om_rev_post",
                "/team add",
                chat_id=C.chat_id,
                mentions=reversed_mentions,
                msg_type="post",
            )
        ) == "ignored"
        assert len(sent_cards) == 0

        # Case 2: Group history scan silently discovers RN-Hermes from past @-mentions while excluding humans & self.
        fake_data = NS(
            items=[
                NS(
                    sender=NS(sender_type="user", id_type="open_id", id="ou_colleague_human"),
                    mentions=[
                        NS(id="ou_rn_hermes_9", id_type="open_id", name="RN-Hermes"),
                        NS(id=C.bindings["codex"], id_type="open_id", name="Mini-Codex"),
                        NS(id="ou_user", id_type="open_id", name="Owner"),
                    ],
                ),
                NS(
                    sender=NS(sender_type="app", id_type="app_id", id="cli_other_bot"),
                    mentions=[NS(id="ou_colleague_human", id_type="open_id", name="Alice")],
                ),
            ]
        )
        fake_client = NS(
            im=NS(v1=NS(message=NS(list=lambda req: NS(success=lambda: True, data=fake_data))))
        )
        discovered = scan_group_history_bots(
            fake_client,
            C.chat_id,
            self_open_id=C.bindings["codex"],
            excluded_user_ids={"ou_user"},
        )
        assert discovered == [{"open_id": "ou_rn_hermes_9", "display_name": "RN-Hermes", "chat_id": C.chat_id}]

        # Wiring scanner into runtime surfaces RN-Hermes on `/team` card with ZERO @-mentions!
        runtime.group_history_scanner = lambda cid: discovered if cid == C.chat_id else []
        assert ingress.ingest(dm_event("om_team_scan", "/team")) == "root"
        assert len(sent_cards) == 1
        # Delayed Feishu retry of the exact same `/team` message_id MUST NOT resend the card!
        assert ingress.ingest(dm_event("om_team_scan", "/team")) == "root"
        assert len(sent_cards) == 1
        card_json = json.dumps(sent_cards[0][1], ensure_ascii=False)
        assert "RN-Hermes" in card_json
        assert "+ 绑定 RN-Hermes" in card_json


