"""Step 3 tests: cross-app app_id roster, bot join handshake, black-box relay budget, and reply mention polish."""
import json
import pytest

from collab_probe.root_ingress import BOT_HANDSHAKE_RE, RootIngress, build_bot_handshake_text
from collab_probe.roster import Endpoint
from collab_probe.runtime import EngineOutput, Runtime
from collab_probe.shared_ledger import SharedLedgerError, SharedTaskLedger
from test_runtime import Engine, Sender, settle


def _bot_added_event(*, app_id="cli_agy", chat_id="oc_new_group", event_id="ev_bot_add_1", event_type="im.chat.member.bot.added_v1"):
    return {
        "schema": "2.0",
        "header": {"event_id": event_id, "event_type": event_type, "app_id": app_id},
        "event": {"chat_id": chat_id, "name": "New Collab Group"},
    }


def _group_bot_msg(*, app_id, chat_id, sender_oid, text, mid, self_oid=None, mention_self=False):
    mentions = []
    if mention_self and self_oid:
        mentions.append({"key": "@_user_1", "id": {"open_id": self_oid}, "name": "Target"})
        text = f"@_user_1 {text}"
    return {
        "schema": "2.0",
        "header": {"event_id": f"ev_{mid}", "event_type": "im.message.receive_v1", "app_id": app_id},
        "event": {
            "sender": {"sender_type": "app", "sender_id": {"open_id": sender_oid}},
            "message": {
                "message_id": mid,
                "chat_id": chat_id,
                "chat_type": "group",
                "message_type": "text",
                "content": json.dumps({"text": text}, ensure_ascii=False),
                "mentions": mentions,
            },
        },
    }


def _group_human_msg(*, app_id, chat_id, user_oid, text, mid, mention_oid=None):
    mentions = []
    if mention_oid:
        mentions.append({"key": "@_user_1", "id": {"open_id": mention_oid}, "name": "Someone"})
        text = f"@_user_1 {text}"
    return {
        "schema": "2.0",
        "header": {"event_id": f"ev_{mid}", "event_type": "im.message.receive_v1", "app_id": app_id},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": user_oid}},
            "message": {
                "message_id": mid,
                "chat_id": chat_id,
                "chat_type": "group",
                "message_type": "text",
                "content": json.dumps({"text": text}, ensure_ascii=False),
                "mentions": mentions,
            },
        },
    }


def test_shared_bot_roster_rejects_open_id_and_resolves_unique_app_id(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as shared:
        with pytest.raises(SharedLedgerError):
            shared.upsert_roster_entry("ou_not_an_app_id", display_name="Bad", default_alias="bad")
        row = shared.upsert_roster_entry(
            "cli_codex", display_name="Mini-Codex", default_alias="codex", chat_ids=["oc_1"]
        )
        assert row["app_id"] == "cli_codex"
        assert row["chat_ids"] == ["oc_1"]
        # Merging a second chat_id preserves the first.
        row2 = shared.upsert_roster_entry(
            "cli_codex", display_name="Mini-Codex", default_alias="codex", chat_ids=["oc_2"]
        )
        assert row2["chat_ids"] == ["oc_1", "oc_2"]
        assert shared.resolve_roster_app_id("Mini-Codex", chat_id="oc_2") == "cli_codex"
        assert shared.resolve_roster_app_id("codex") == "cli_codex"

        # Ambiguous display names across two different app_ids fail closed (return None).
        shared.upsert_roster_entry("cli_dup_a", display_name="TwinBot", default_alias="twin_a", chat_ids=["oc_1"])
        shared.upsert_roster_entry("cli_dup_b", display_name="TwinBot", default_alias="twin_b", chat_ids=["oc_1"])
        assert shared.resolve_roster_app_id("TwinBot", chat_id="oc_1") is None


def test_two_gateways_sync_shared_roster_and_bind_resolves_global_app_id_with_local_open_id(tmp_path):
    shared_path = tmp_path / "shared.sqlite3"
    ep_agy = Endpoint("agy", "cli_agy", "oc_team", {"agy": "ou_agy_self"}, app_bindings={"agy": "cli_agy"})
    ep_codex = Endpoint("codex", "cli_codex", "oc_team", {"codex": "ou_codex_self"}, app_bindings={"codex": "cli_codex"})
    with (
        SharedTaskLedger(shared_path) as s1,
        SharedTaskLedger(shared_path) as s2,
        Runtime(ep_agy, tmp_path / "agy", Engine(), Sender(), bot_name="Mini-AGY", natural_collab=True, shared_ledger=s1) as rt_agy,
        Runtime(ep_codex, tmp_path / "codex", Engine(), Sender(), bot_name="Mini-Codex", natural_collab=True, shared_ledger=s2) as rt_codex,
    ):
        roster = {r["app_id"]: r for r in s1.list_roster()}
        assert set(roster) >= {"cli_agy", "cli_codex"}
        # Shared roster never contains any open_id.
        serialized = json.dumps(list(roster.values()), ensure_ascii=False)
        assert "ou_agy_self" not in serialized and "ou_codex_self" not in serialized

        # Mini-AGY binds Mini-Codex with AGY's own local open_id -> global app_id resolves automatically.
        rt_agy.bind_team_member("Mini-Codex", "ou_codex_seen_by_agy", display_name="Mini-Codex", chat_id="oc_team")
        assert rt_agy.endpoint.bindings["Mini-Codex"] == "ou_codex_seen_by_agy"
        assert rt_agy.endpoint.app_bindings["Mini-Codex"] == "cli_codex"


def test_bot_join_handshake_is_idempotent_and_observed_by_existing_bot_without_loop(tmp_path):
    shared_path = tmp_path / "shared.sqlite3"
    ep_new = Endpoint("codex", "cli_codex", "oc_primary", {"codex": "ou_codex_self"}, app_bindings={"codex": "cli_codex"})
    ep_old = Endpoint("agy", "cli_agy", "oc_new_group", {"agy": "ou_agy_self"}, app_bindings={"agy": "cli_agy"})
    with (
        SharedTaskLedger(shared_path) as s1,
        SharedTaskLedger(shared_path) as s2,
        Runtime(ep_new, tmp_path / "new", Engine(), Sender(), bot_name="Mini-Codex", natural_collab=True, shared_ledger=s1) as rt_new,
        Runtime(ep_old, tmp_path / "old", Engine(), Sender(), bot_name="Mini-AGY", natural_collab=True, shared_ledger=s2) as rt_old,
    ):
        ing_new = RootIngress(rt_new, {"ou_human"})
        ing_old = RootIngress(rt_old, {"ou_human"})

        # Wrong app_id is ignored.
        assert ing_new.handle_bot_added(_bot_added_event(app_id="cli_other", chat_id="oc_new_group")) == "ignored"
        assert len(rt_new.sender.sent) == 0

        # Legitimate join sends exactly one no-@ handshake and updates shared_bot_roster.
        assert ing_new.handle_bot_added(_bot_added_event(app_id="cli_codex", chat_id="oc_new_group")) == "handshake_sent"
        assert len(rt_new.sender.sent) == 1
        sent_req = rt_new.sender.sent[0]
        assert sent_req.chat_id == "oc_new_group"
        assert sent_req.mention_id is None
        assert "Mini-Codex" in sent_req.content and "无需回复" in sent_req.content
        assert "oc_new_group" in {r["app_id"]: r["chat_ids"] for r in s1.list_roster()}["cli_codex"]

        # Feishu retry is deduplicated (zero duplicate spam).
        assert ing_new.handle_bot_added(_bot_added_event(app_id="cli_codex", chat_id="oc_new_group", event_id="ev_retry")) == "duplicate"
        assert len(rt_new.sender.sent) == 1

        # Existing bot observes the handshake message -> captures local open_id + display_name, does NOT auto-bind or reply.
        handshake_text = build_bot_handshake_text("Mini-Codex")
        assert BOT_HANDSHAKE_RE.match(handshake_text)
        ev = _group_bot_msg(
            app_id="cli_agy", chat_id="oc_new_group", sender_oid="ou_codex_in_agy_scope",
            text=handshake_text, mid="om_handshake_1",
        )
        assert ing_old.ingest(ev) == "ignored"
        assert len(rt_old.sender.sent) == 0
        assert "Mini-Codex" not in rt_old.endpoint.bindings  # Never auto-authorizes without human /team bind.
        discovered = {d["open_id"]: d for d in rt_old.ledger.list_discovered_bots()}
        assert "ou_codex_in_agy_scope" in discovered
        assert discovered["ou_codex_in_agy_scope"]["display_name"] == "Mini-Codex"
        assert "oc_new_group" in discovered["ou_codex_in_agy_scope"]["chat_ids"]


def test_group_relay_budget_caps_blackbox_loops_across_gateways_and_resets_on_human_message(tmp_path):
    shared_path = tmp_path / "shared.sqlite3"
    ep_agy = Endpoint(
        "agy", "cli_agy", "oc_team",
        {"agy": "ou_agy_self", "muse": "ou_muse_a", "hermes": "ou_hermes_a"},
        app_bindings={"agy": "cli_agy", "muse": "cli_muse", "hermes": "cli_hermes"},
    )
    ep_codex = Endpoint(
        "codex", "cli_codex", "oc_team",
        {"codex": "ou_codex_self", "muse": "ou_muse_c", "hermes": "ou_hermes_c"},
        app_bindings={"codex": "cli_codex", "muse": "cli_muse", "hermes": "cli_hermes"},
    )
    with (
        SharedTaskLedger(shared_path) as s1,
        SharedTaskLedger(shared_path) as s2,
        Runtime(ep_agy, tmp_path / "agy", Engine(), Sender(), natural_collab=True, shared_ledger=s1) as rt_agy,
        Runtime(ep_codex, tmp_path / "codex", Engine(), Sender(), natural_collab=True, shared_ledger=s2) as rt_codex,
    ):
        ing_agy = RootIngress(rt_agy, {"ou_human_a"}, max_group_relays=3, group_relay_window_s=300.0)
        ing_codex = RootIngress(rt_codex, {"ou_human_c"}, max_group_relays=3, group_relay_window_s=300.0)

        # Alternating black-box bots hit both gateways: shared group budget caps at 3 total relays.
        assert ing_agy.ingest(_group_bot_msg(
            app_id="cli_agy", chat_id="oc_team", sender_oid="ou_muse_a",
            text="请核对第1步", mid="om_b1", self_oid="ou_agy_self", mention_self=True,
        )) == "peer_natural"
        assert ing_codex.ingest(_group_bot_msg(
            app_id="cli_codex", chat_id="oc_team", sender_oid="ou_hermes_c",
            text="请核对第2步", mid="om_b2", self_oid="ou_codex_self", mention_self=True,
        )) == "peer_natural"
        assert ing_agy.ingest(_group_bot_msg(
            app_id="cli_agy", chat_id="oc_team", sender_oid="ou_hermes_a",
            text="请核对第3步", mid="om_b3", self_oid="ou_agy_self", mention_self=True,
        )) == "peer_natural"

        # 4th automatic bot-to-bot relay is blocked across BOTH gateways even from a different peer!
        assert ing_codex.ingest(_group_bot_msg(
            app_id="cli_codex", chat_id="oc_team", sender_oid="ou_muse_c",
            text="请核对第4步（三角环）", mid="om_b4", self_oid="ou_codex_self", mention_self=True,
        )) == "ignored"

        # Unauthenticated human NEVER resets budget.
        assert ing_agy.ingest(_group_human_msg(
            app_id="cli_agy", chat_id="oc_team", user_oid="ou_stranger",
            text="冒充重置", mid="om_stranger", mention_oid="ou_muse_a",
        )) == "ignored"
        assert ing_codex.ingest(_group_bot_msg(
            app_id="cli_codex", chat_id="oc_team", sender_oid="ou_muse_c",
            text="仍应被拦", mid="om_b5", self_oid="ou_codex_self", mention_self=True,
        )) == "ignored"

        # Authenticated human speaking in the group (even @Muse, not @Mini-AGY) resets budget!
        assert ing_agy.ingest(_group_human_msg(
            app_id="cli_agy", chat_id="oc_team", user_oid="ou_human_a",
            text="让 Mini-Codex 再看一眼", mid="om_human_reset", mention_oid="ou_muse_a",
        )) == "ignored"
        assert ing_codex.ingest(_group_bot_msg(
            app_id="cli_codex", chat_id="oc_team", sender_oid="ou_muse_c",
            text="人类新指示，请核对", mid="om_b6", self_oid="ou_codex_self", mention_self=True,
        )) == "peer_natural"


def test_peer_natural_reply_strips_redundant_leading_at_mention_preserving_result_prefix(tmp_path):
    ep = Endpoint(
        "agy", "cli_agy", "oc_team",
        {"agy": "ou_agy_self", "muse": "ou_muse_a"},
        app_bindings={"agy": "cli_agy", "muse": "cli_muse"},
    )
    engine = Engine(lambda *_: EngineOutput("@Muse 今天是 2026 年 12 月 1 日（星期二）。", []))
    with Runtime(
        ep, tmp_path / "agy", engine, Sender(),
        bot_name="Mini-AGY", binding_names={"muse": "Muse"}, natural_collab=True,
    ) as rt:
        ing = RootIngress(rt, {"ou_human"})
        assert ing.ingest(_group_bot_msg(
            app_id="cli_agy", chat_id="oc_team", sender_oid="ou_muse_a",
            text="请告诉我今天是什么日期，回复请 @ Muse。", mid="om_ask_date",
            self_oid="ou_agy_self", mention_self=True,
        )) == "peer_natural"
        settle(rt, lambda: len(rt.sender.sent) == 1)
        sent = rt.sender.sent[0]
        assert sent.mention_id == "ou_muse_a"
        assert sent.reply_to_message_id == "om_ask_date"
        assert "结果：今天是 2026 年 12 月 1 日（星期二）。" in sent.content
        assert "结果：@Muse" not in sent.content


def test_dm_origin_dispatches_in_group_and_returns_quoted_to_dm_with_status_and_stop(tmp_path):
    shared_dir = tmp_path / "shared"
    shared_dir.mkdir(mode=0o700)
    shared_path = shared_dir / "shared.sqlite3"
    ep_agy = Endpoint(
        "agy", "cli_agy", "oc_team",
        {"agy": "ou_agy_self", "codex": "ou_codex_a"},
        app_bindings={"agy": "cli_agy", "codex": "cli_codex"},
    )
    ep_codex = Endpoint(
        "codex", "cli_codex", "oc_team",
        {"codex": "ou_codex_self", "agy": "ou_agy_c"},
        app_bindings={"codex": "cli_codex", "agy": "cli_agy"},
    )

    def agy_engine(tools, ctx, prompt):
        res = tools.call("collab_dispatch", {"tasks": [{"agent": "codex", "body": "请查 42"}]}, ctx)
        out = tools.call("collab_results", {"generation": res["generation"], "wait_seconds": 0}, ctx)
        if out["state"] == "ready":
            return EngineOutput("最终汇报：" + out["results"][0]["body"], [])
        return EngineOutput("", [{"role": "assistant", "content": "waiting"}])

    codex_engine = Engine(lambda *_: EngineOutput("codex_answer_42", []))
    with (
        SharedTaskLedger(shared_path) as s1,
        SharedTaskLedger(shared_path) as s2,
        Runtime(ep_agy, tmp_path / "agy", Engine(agy_engine), Sender(), bot_name="Mini-AGY", natural_collab=True, shared_ledger=s1) as rt_agy,
        Runtime(ep_codex, tmp_path / "codex", codex_engine, Sender(), bot_name="Mini-Codex", natural_collab=True, shared_ledger=s2) as rt_codex,
    ):
        ing_agy = RootIngress(rt_agy, {"ou_human"}, allow_dm=True)
        ing_codex = RootIngress(rt_codex, {"ou_human"}, allow_dm=True)

        # 1) Human sends a DM to Mini-AGY.
        dm_ev = {
            "schema": "2.0",
            "header": {"event_id": "ev_dm_1", "event_type": "im.message.receive_v1", "app_id": "cli_agy"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_human"}},
                "message": {
                    "message_id": "om_dm_origin_1",
                    "chat_id": "oc_dm_human",
                    "chat_type": "p2p",
                    "message_type": "text",
                    "content": json.dumps({"text": "让 codex 查一下 42"}, ensure_ascii=False),
                    "mentions": [],
                },
            },
        }
        assert ing_agy.ingest(dm_ev) == "root"
        # Mini-AGY dispatches to Mini-Codex in the collaboration group oc_team!
        settle(rt_agy, lambda: any(r.chat_id == "oc_team" for r in rt_agy.sender.sent))
        group_dispatch = next(r for r in rt_agy.sender.sent if r.chat_id == "oc_team")
        assert group_dispatch.mention_id == "ou_codex_a"

        # DM /status can see BOTH the DM root and the group-dispatched child!
        dm_status_ev = {
            "schema": "2.0",
            "header": {"event_id": "ev_dm_status", "event_type": "im.message.receive_v1", "app_id": "cli_agy"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_human"}},
                "message": {
                    "message_id": "om_dm_status_1",
                    "chat_id": "oc_dm_human",
                    "chat_type": "p2p",
                    "message_type": "text",
                    "content": json.dumps({"text": "/status"}, ensure_ascii=False),
                    "mentions": [],
                },
            },
        }
        assert ing_agy.ingest(dm_status_ev) == "root"
        status_text = rt_agy.ledger.execution(rt_agy.ledger.jobs()[-1]["task"])["final_response"]
        assert "等待codex" in status_text

        # 2) Mini-Codex receives the group dispatch and replies in the group @Mini-AGY.
        dispatch_text = json.loads(group_dispatch.content)["zh_cn"]["content"][1][0]["text"]
        assert ing_codex.ingest(_group_bot_msg(
            app_id="cli_codex", chat_id="oc_team", sender_oid="ou_agy_c",
            text=dispatch_text, mid="om_1", self_oid="ou_codex_self", mention_self=True,
        )) == "peer_natural"
        settle(rt_codex, lambda: len(rt_codex.sender.sent) == 1)
        codex_reply = rt_codex.sender.sent[0]
        assert codex_reply.chat_id == "oc_team"
        assert codex_reply.reply_to_message_id == "om_1"

        # 3) Mini-AGY consumes the group reply and delivers final answer back to DM, quoting om_dm_origin_1!
        codex_reply_text = json.loads(codex_reply.content)["zh_cn"]["content"][1][0]["text"]
        reply_ev = _group_bot_msg(
            app_id="cli_agy", chat_id="oc_team", sender_oid="ou_codex_a",
            text=codex_reply_text, mid="om_codex_reply_1", self_oid="ou_agy_self", mention_self=True,
        )
        reply_ev["event"]["message"]["parent_id"] = "om_1"
        assert ing_agy.ingest(reply_ev) == "consumed"
        settle(rt_agy, lambda: any(r.chat_id == "oc_dm_human" and "codex_answer_42" in r.content for r in rt_agy.sender.sent))
        dm_final = next(r for r in rt_agy.sender.sent if r.chat_id == "oc_dm_human" and "codex_answer_42" in r.content)
        assert dm_final.reply_to_message_id == "om_dm_origin_1"

        # 4) Second DM root cancelled via /stop in DM cancels BOTH DM root and its group-dispatched shared task!
        dm_ev2 = {
            "schema": "2.0",
            "header": {"event_id": "ev_dm_2", "event_type": "im.message.receive_v1", "app_id": "cli_agy"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_human"}},
                "message": {
                    "message_id": "om_dm_origin_2",
                    "chat_id": "oc_dm_human",
                    "chat_type": "p2p",
                    "message_type": "text",
                    "content": json.dumps({"text": "让 codex 再查一次"}, ensure_ascii=False),
                    "mentions": [],
                },
            },
        }
        assert ing_agy.ingest(dm_ev2) == "root"
        settle(rt_agy, lambda: sum(1 for r in rt_agy.sender.sent if r.chat_id == "oc_team") == 2)
        active_shared = [r for r in s1.db.execute("SELECT task_id,status FROM shared_tasks WHERE status NOT IN ('done','failed','cancelled','timed_out')").fetchall()]
        assert len(active_shared) == 1
        dm_stop_ev = {
            "schema": "2.0",
            "header": {"event_id": "ev_dm_stop", "event_type": "im.message.receive_v1", "app_id": "cli_agy"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_human"}},
                "message": {
                    "message_id": "om_dm_stop_2",
                    "chat_id": "oc_dm_human",
                    "chat_type": "p2p",
                    "parent_id": "om_dm_origin_2",
                    "message_type": "text",
                    "content": json.dumps({"text": "/stop"}, ensure_ascii=False),
                    "mentions": [],
                },
            },
        }
        assert ing_agy.ingest(dm_stop_ev) == "root"
        assert s1.get(active_shared[0]["task_id"])["status"] == "cancelled"


def test_group_human_final_reply_quotes_source_message_and_mentions_human(tmp_path):
    ep = Endpoint("agy", "cli_agy", "oc_team", {"agy": "ou_agy_self"}, app_bindings={"agy": "cli_agy"})
    with Runtime(ep, tmp_path / "agy", Engine(lambda *_: EngineOutput("搞定了", [])), Sender(), natural_collab=True) as rt:
        ing = RootIngress(rt, {"ou_human"})
        assert ing.ingest(_group_human_msg(
            app_id="cli_agy", chat_id="oc_team", user_oid="ou_human",
            text="帮我查一下状态", mid="om_human_group_1", mention_oid="ou_agy_self",
        )) == "root"
        settle(rt, lambda: len(rt.sender.sent) == 1)
        sent = rt.sender.sent[0]
        assert sent.chat_id == "oc_team"
        assert sent.mention_id == "ou_human"
        assert sent.reply_to_message_id == "om_human_group_1"
        assert "ou_human" in sent.content and "搞定了" in sent.content


def test_guarded_reply_falls_back_on_sync_rejection_but_not_network_error():
    from types import SimpleNamespace
    from contextlib import nullcontext
    from collab_probe.transport import FeishuSender, Outgoing
    from collab_probe.feishu_format import build_human_reply_post

    calls = []
    class FakeMsgApi:
        def __init__(self, *, reply_exc=None, reply_ok=False):
            self.reply_exc = reply_exc
            self.reply_ok = reply_ok
        def reply(self, req):
            calls.append("reply")
            if self.reply_exc:
                raise self.reply_exc
            return SimpleNamespace(success=lambda: self.reply_ok, code=230011, msg="recalled",
                                   data=SimpleNamespace(message_id="om_reply_ok") if self.reply_ok else None)
        def create(self, req):
            calls.append("create")
            return SimpleNamespace(success=lambda: True, code=0, msg="ok", data=SimpleNamespace(message_id="om_fallback_ok"))

    def make_client(api):
        return SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=api)))

    req = Outgoing("cli_agy", "oc_team", "ou_human", "uuid-1",
                   build_human_reply_post("结果", mention_user_id="ou_human"),
                   reply_to_message_id="om_recalled")

    # 1) Definite synchronous Feishu rejection on recalled message falls back once to create.
    sender = FeishuSender("cli_agy", make_client(FakeMsgApi(reply_ok=False)))
    assert sender.send(req, write_guard=nullcontext) == "om_fallback_ok"
    assert calls == ["reply", "create"]

    # 2) Unknown network error never retries or falls back.
    calls.clear()
    sender_err = FeishuSender("cli_agy", make_client(FakeMsgApi(reply_exc=OSError("net unknown"))))
    with pytest.raises(OSError, match="net unknown"):
        sender_err.send(req, write_guard=nullcontext)
    assert calls == ["reply"]

