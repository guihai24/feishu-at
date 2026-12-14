"""Tests for UX polish package: Markdown post rendering, /new /help /cwd /status, card reply fallback, setup-feishu."""
import json
from pathlib import Path
import stat
import threading
import time
from types import SimpleNamespace as NS

from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.feishu_format import (
    build_human_reply_post,
    build_markdown_post_rows,
    chunk_markdown_text,
    strip_markdown_plain,
)
from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import Runtime
from collab_probe.setup_feishu import DEFAULT_ADDONS, write_private_env
from collab_probe.transport import FeishuSender, Outgoing
from test_approval_card import DISCLOSURE
from test_coordinator import C
from test_dm_and_continuity import MultiTurnEngine, dm_event, group_event
from test_runtime import Sender, settle


def test_markdown_post_splits_fenced_code_blocks_and_chunks_long_replies():
    sample = "开头说明：\n```python\nprint('hi')\n```\n结尾总结 [link](https://example.com)"
    rows = build_markdown_post_rows(sample)
    assert len(rows) == 3
    assert rows[0][0] == {"tag": "md", "text": "开头说明："}
    assert rows[1][0]["tag"] == "md" and "print('hi')" in rows[1][0]["text"]
    assert rows[2][0]["text"].startswith("结尾总结")

    long_text = ("段落内容 " * 500 + "\n\n") * 5
    chunks = chunk_markdown_text(long_text, max_chars=2000)
    assert len(chunks) >= 4
    assert all(len(c) <= 2000 for c in chunks)

    # FeishuSender chunks long human replies and falls back to plain text on invalid post format.
    sent_bodies = []

    def create(req):
        sent_bodies.append((req.request_body.msg_type, req.request_body.content))
        return NS(success=lambda: True, code=0, msg="ok", data=NS(message_id=f"om_{len(sent_bodies)}"))

    client = NS(im=NS(v1=NS(message=NS(create=create))))
    sender = FeishuSender("cli_c", client)
    huge = "x" * 16000
    out = Outgoing("cli_c", "oc_dm_1", "ou_user", "uuid-1", build_human_reply_post(huge))
    mid = sender.send(out)
    assert mid == f"om_{len(sent_bodies)}"
    assert len(sent_bodies) >= 3
    assert all(mt == "post" for mt, _ in sent_bodies)

    # Post format rejection falls back to plain text for human replies.
    fb_calls = []

    def create_with_post_reject(req):
        fb_calls.append((req.request_body.msg_type, req.request_body.content))
        if req.request_body.msg_type == "post":
            return NS(success=lambda: False, code=230001, msg="content format of the post type is incorrect", data=None)
        return NS(success=lambda: True, code=0, msg="ok", data=NS(message_id="om_plain_ok"))

    sender_fb = FeishuSender("cli_c", NS(im=NS(v1=NS(message=NS(create=create_with_post_reject)))))
    mid_fb = sender_fb.send(
        Outgoing("cli_c", "oc_dm_1", "ou_user", "uuid-2", build_human_reply_post("**加粗** [a](https://x)"))
    )
    assert mid_fb == "om_plain_ok"
    assert [mt for mt, _ in fb_calls] == ["post", "text"]
    assert json.loads(fb_calls[1][1])["text"] == "加粗 a (https://x)"
    assert strip_markdown_plain("`code`") == "code"


def test_builtin_commands_new_help_cwd_status_preserve_context_correctly(tmp_path):
    project_dir = tmp_path / "my-project"
    project_dir.mkdir()
    sender = Sender()
    seen_cwds = []

    class CwdTrackingEngine(MultiTurnEngine):
        def __init__(self):
            super().__init__()
            self.workspace = None
            self.task_cwds = {}

        def set_task_cwd(self, task, cwd):
            self.task_cwds[task] = Path(cwd)

        def run(self, context, prompt):
            seen_cwds.append(self.task_cwds.get(context.task))
            return super().run(context, prompt)

    engine = CwdTrackingEngine()
    with Runtime(C, tmp_path, engine, sender) as runtime:
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)

        # Turn 1 creates thr-1.
        assert ingress.ingest(dm_event("om_1", "记住暗号 A1")) == "root"
        settle(runtime, lambda: len(sender.sent) == 1)
        assert seen_cwds[-1] is None  # default (~)

        # /help shows complete 8-command categorized list WITHOUT clearing session!
        assert ingress.ingest(dm_event("om_help", "/help")) == "root"
        settle(runtime, lambda: len(sender.sent) == 2)
        help_body = sender.sent[1].content
        for cmd in ("/new", "/stop", "/cwd", "/model", "/status", "/approvals", "/agents", "/help"):
            assert cmd in help_body
        assert len(engine.calls) == 1

        def _path_variants(p: Path) -> tuple[str, ...]:
            res = p.resolve()
            variants = [str(res)]
            try:
                variants.append(f"~/{res.relative_to(Path.home().resolve())}")
            except ValueError:
                pass
            return tuple(variants)

        # /cwd switches directory WITHOUT clearing session!
        assert ingress.ingest(dm_event("om_cwd", f"/cwd {project_dir}")) == "root"
        settle(runtime, lambda: len(sender.sent) == 3)
        assert any(v in sender.sent[2].content for v in _path_variants(project_dir))

        # /status reports active session & directory WITHOUT clearing session!
        assert ingress.ingest(dm_event("om_status", "/status")) == "root"
        settle(runtime, lambda: len(sender.sent) == 4)
        assert "进行中" in sender.sent[3].content
        assert any(v in sender.sent[3].content for v in _path_variants(project_dir))

        # Turn 2 STILL resumes thr-1 AND uses the new /cwd directory!
        assert ingress.ingest(dm_event("om_2", "暗号是什么")) == "root"
        settle(runtime, lambda: len(sender.sent) == 5)
        assert engine.calls[1]["thread_id"] == "thr-1"
        assert seen_cwds[-1] == project_dir.resolve()

        # Bare /new clears session AND shows ONLY compact top 3 commands + /help pointer!
        assert ingress.ingest(dm_event("om_new", "/new")) == "root"
        settle(runtime, lambda: len(sender.sent) == 6)
        new_body = sender.sent[5].content
        assert "已开启新对话" in new_body
        assert "/help" in new_body
        assert "/stop" in new_body
        assert "/cwd" in new_body
        assert "/approvals" not in new_body
        assert "/agents" not in new_body

        # /cwd reset restores default directory.
        assert ingress.ingest(dm_event("om_cwd_reset", "/cwd reset")) == "root"
        settle(runtime, lambda: len(sender.sent) == 7)
        assert "已恢复默认工作目录" in sender.sent[6].content

        # Turn 3 starts fresh thr-2 with default directory.
        assert ingress.ingest(dm_event("om_3", "新问题")) == "root"
        settle(runtime, lambda: len(sender.sent) == 8)
        assert engine.calls[2]["thread_id"] == "thr-2"
        assert seen_cwds[-1] is None


def test_quote_reply_to_approval_card_resolves_decision_and_patches_card(tmp_path):
    sender = Sender()
    engine = MultiTurnEngine()
    patched = []

    with Runtime(C, tmp_path, engine, sender) as runtime:
        handler = ApprovalCardHandler(runtime.ledger, "cli_c")
        handler.register_card(
            "op-fallback-1",
            chat_id="oc_dm_1",
            message_id="om_card_99",
            expected_user="ou_user",
            disclosure=DISCLOSURE,
            deadline=None,
            title="Mini-Codex 操作审批",
        )
        ingress = RootIngress(
            runtime,
            {"ou_user"},
            allow_dm=True,
            card_handler=handler,
            card_patcher=lambda row, dec: patched.append((row["operation_key"], dec)),
        )

        waited = []
        t = threading.Thread(target=lambda: waited.append(handler.wait_decision("op-fallback-1", timeout=5)))
        t.start()
        time.sleep(0.05)

        # Unauthorized user reply does not resolve the card.
        assert ingress.ingest(dm_event("om_bad", "同意", user="ou_other", parent_id="om_card_99")) == "ignored"
        assert handler.get("op-fallback-1")["state"] == "pending"

        # Bound user quote-replying "同意" resolves the card without invoking Codex engine!
        verdict = ingress.ingest(dm_event("om_ok", "同意", user="ou_user", parent_id="om_card_99"))
        t.join(timeout=2)
        assert verdict == "approval_reply"
        assert waited == ["confirmed"]
        assert patched == [("op-fallback-1", "confirmed")]
        assert len(engine.calls) == 0


def test_setup_feishu_defaults_and_private_env_writer(tmp_path):
    assert "im:message.p2p_msg:readonly" in DEFAULT_ADDONS["scopes"]["tenant"]
    assert "im:message.group_at_msg:readonly" in DEFAULT_ADDONS["scopes"]["tenant"]
    assert "im.message.receive_v1" in DEFAULT_ADDONS["events"]["items"]["tenant"]
    assert "card.action.trigger" in DEFAULT_ADDONS["callbacks"]["items"]

    env_path = tmp_path / "bot.env"
    write_private_env(env_path, "cli_demo", "sec_demo", prefix="FEISHU_")
    assert stat.S_IMODE(env_path.stat().st_mode) == 0o600
    assert env_path.read_text(encoding="utf-8") == "FEISHU_APP_ID=cli_demo\nFEISHU_APP_SECRET=sec_demo\n"


def test_stop_approvals_agents_and_model_commands(tmp_path):
    from collab_probe.codex_card_runner import TaskCancelledError
    import lark_oapi as lark
    from lark_oapi.api.im.v1 import P2ImMessageReceiveV1

    sender = Sender()
    started = threading.Event()
    cancelled = threading.Event()
    seen_model_prefs = []

    class InteractiveStubEngine(MultiTurnEngine):
        def __init__(self):
            super().__init__()
            self._prefs = {}

        def default_model_info(self):
            return ("gpt-6.1-sol", "low")

        def set_task_model_prefs(self, task, model, effort):
            self._prefs[task] = (model, effort)

        def cancel_task(self, task):
            cancelled.set()
            return True

        def run(self, context, prompt):
            seen_model_prefs.append(self._prefs.get(context.task))
            if prompt == "long_task":
                started.set()
                assert cancelled.wait(3)
                raise TaskCancelledError("stopped")
            return super().run(context, prompt)

    engine = InteractiveStubEngine()
    with Runtime(C, tmp_path, engine, sender) as runtime:
        handler = ApprovalCardHandler(runtime.ledger, "cli_c")
        handler.register_card(
            "op-list-1",
            chat_id="oc_dm_1",
            message_id="om_card_list_1",
            expected_user="ou_user",
            disclosure=DISCLOSURE,
            deadline=None,
            title="Mini-AGY 操作审批",
        )
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True, card_handler=handler)

        # /agents lists bound team members.
        assert ingress.ingest(dm_event("om_agents", "/agents")) == "root"
        settle(runtime, lambda: len(sender.sent) == 1)
        assert "codex" in sender.sent[0].content and "hermes" in sender.sent[0].content

        # /approvals lists pending approval cards.
        assert ingress.ingest(dm_event("om_approvals", "/approvals")) == "root"
        settle(runtime, lambda: len(sender.sent) == 2)
        assert "op-list-1" in sender.sent[1].content

        # /model high sets reasoning effort without clearing context.
        assert ingress.ingest(dm_event("om_model", "/model high")) == "root"
        settle(runtime, lambda: len(sender.sent) == 3)
        assert "high" in sender.sent[2].content

        assert ingress.ingest(dm_event("om_work", "普通问题")) == "root"
        settle(runtime, lambda: len(sender.sent) == 4)
        assert seen_model_prefs[-1] == (None, "high")

        # /stop interrupts an active running task cleanly without marking it unknown!
        long_event = dm_event("om_long", "long_task")
        long_event["schema"] = "2.0"
        long_event["header"]["event_id"] = "evt_ux_polish_long_task"
        long_event = json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(long_event), P2ImMessageReceiveV1)))
        try:
            assert ingress.ingest(long_event) == "root"
            assert runtime.ledger.db.execute("""SELECT COUNT(*) FROM approval_human_sources
                WHERE app_id='cli_c' AND user_id='ou_user' AND message_id='om_long' AND source_kind='human_root'""").fetchone()[0] == 1
            runtime.tick()
            assert started.wait(2)
            stop_event = dm_event('om_stop','/stop',parent_id='om_long')
            stop_event['header']['event_id'] = 'evt_ux_polish_stop'
            stop_event = json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(stop_event), P2ImMessageReceiveV1)))
            assert ingress.ingest(stop_event) == "root"
            settle(runtime, lambda: len(sender.sent) == 5)
            assert "取消已提交并完成共享同步" in sender.sent[4].content
            assert cancelled.is_set()
            # Wait briefly for cancelled worker to exit cleanly (not unknown).
            long_task = next(j['task'] for j in runtime.ledger.jobs() if json.loads(j['payload'])['body']=='long_task')
            settle(runtime, lambda: runtime.ledger.job(long_task)['state']=='cancelled')
            assert runtime.ledger.execution(long_task)['state']=='cancelled'
        finally:
            # Release only this test's stub worker if an assertion failed.
            cancelled.set()


def test_interactive_model_picker_card_and_numbered_selection(tmp_path):
    import lark_oapi as lark
    from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTrigger
    from collab_probe.model_card import ModelPickerCardHandler
    from collab_probe.model_catalog import ModelCatalog

    fake_models = [
        {"id": "gpt-6.1-sol", "display_name": "GPT-6.1-Sol", "is_default": True, "efforts": ["low", "medium", "high", "ultra"]},
        {"id": "gpt-5.5", "display_name": "GPT-5.5", "is_default": False, "efforts": ["low", "medium", "high"]},
    ]
    catalog = ModelCatalog(tmp_path, fetcher=lambda: fake_models)
    sent_cards = []
    sender = Sender()
    engine = MultiTurnEngine()

    with Runtime(C, tmp_path, engine, sender) as runtime:
        runtime.model_catalog = catalog
        runtime.model_picker_sender = lambda chat_id, card, uid: (sent_cards.append((chat_id, card)), "om_mcard_1")[1]
        picker = ModelPickerCardHandler(
            runtime.ledger,
            "cli_c",
            catalog,
            bot_name="Mini-AGY",
            default_model_fn=lambda: ("gpt-6.1-sol", "low"),
        )
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)

        # Bare /model sends interactive picker card directly!
        assert ingress.ingest(dm_event("om_m0", "/model")) == "root"
        assert len(sent_cards) == 1
        # Delayed Feishu retry of the EXACT same message_id MUST NOT send a second /model card!
        assert ingress.ingest(dm_event("om_m0", "/model")) == "root"
        assert len(sent_cards) == 1
        assert sent_cards[0][0] == "oc_dm_1"
        card_json = json.dumps(sent_cards[0][1], ensure_ascii=False)
        assert "GPT-6.1-Sol" in card_json and "GPT-5.5" in card_json and "ultra" in card_json

        # Clicking "ultra" effort updates session pref and refreshes card in-place!
        def make_click(operator, val):
            raw = {
                "schema": "2.0",
                "header": {"app_id": "cli_c", "event_type": "card.action.trigger"},
                "event": {
                    "operator": {"open_id": operator},
                    "token": "tok-m",
                    "action": {"tag": "button", "value": val},
                    "context": {"open_message_id": "om_mcard_1", "open_chat_id": "oc_dm_1"},
                },
            }
            return lark.JSON.unmarshal(json.dumps(raw), P2CardActionTrigger)

        tkey = "p2p:oc_dm_1:ou_user"
        # Foreign operator rejected!
        r_bad = picker.handle_trigger(make_click("ou_other", {
            "kind": "model_picker", "action": "select_effort", "effort": "ultra",
            "thread_key": tkey, "expected_user": "ou_user",
        }))
        assert json.loads(lark.JSON.marshal(r_bad))["toast"]["type"] == "warning"

        # Authorized click selects ultra effort.
        r_eff = picker.handle_trigger(make_click("ou_user", {
            "kind": "model_picker", "action": "select_effort", "effort": "ultra",
            "thread_key": tkey, "expected_user": "ou_user",
        }))
        assert runtime.ledger.get_conversation_model_prefs(tkey)["reasoning_effort"] == "ultra"
        assert json.loads(lark.JSON.marshal(r_eff))["toast"]["type"] == "success"

        # Switching to gpt-5.5 (which doesn't support ultra) cleanly clamps effort to "low".
        r_mod = picker.handle_trigger(make_click("ou_user", {
            "kind": "model_picker", "action": "select_model", "model": "gpt-5.5",
            "thread_key": tkey, "expected_user": "ou_user",
        }))
        prefs = runtime.ledger.get_conversation_model_prefs(tkey)
        assert prefs["model"] == "gpt-5.5" and prefs["reasoning_effort"] == "low"
        assert "GPT-5.5" in json.loads(lark.JSON.marshal(r_mod))["toast"]["content"]

        # Numbered text switch `/model 1 ultra` works too!
        assert ingress.ingest(dm_event("om_m1", "/model 1 ultra")) == "root"
        settle(runtime, lambda: len(sender.sent) == 1)
        prefs2 = runtime.ledger.get_conversation_model_prefs(tkey)
        assert prefs2["model"] == "gpt-6.1-sol" and prefs2["reasoning_effort"] == "ultra"


def test_merge_provider_and_codex_models_filters_phantom_cli_models():
    from collab_probe.model_catalog import merge_provider_and_codex_models

    codex_builtin = [
        {"id": "gpt-6.1-sol", "display_name": "GPT-6.1-Sol", "is_default": True, "efforts": ["low", "high", "ultra"]},
        {"id": "gpt-6-astra", "display_name": "GPT-6-Astra", "is_default": False, "efforts": ["low", "high"]},
        {"id": "gpt-5.5", "display_name": "GPT-5.5", "is_default": False, "efforts": ["low", "high"]},
    ]
    upstream_real = ["claude-opus-4-7", "gemini-4-carbon", "gpt-5-codex", "gpt-6-astra", "gpt-6-astra-cc-format", "gpt-6.1-sol"]
    merged = merge_provider_and_codex_models(
        configured_default="gpt-6.1-sol",
        wire_api="responses",
        upstream_ids=upstream_real,
        codex_models=codex_builtin,
    )
    assert [m["id"] for m in merged] == ["gpt-6.1-sol", "gpt-5-codex", "gpt-6-astra"]
    assert merged[0]["efforts"] == ["low", "high", "ultra"]
    assert merged[0]["is_default"] is True
    assert merged[1]["efforts"] == ["low", "medium", "high"]
    assert "gpt-5.5" not in [m["id"] for m in merged]
