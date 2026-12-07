"""Real SDK-shaped ingress separates attributed progress from child results."""
import json

import pytest

from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import Runtime
from collab_probe.shared_ledger import SharedTaskLedger
from test_natural_collab import AGY_EP, DispatchingAgyStub, DirectAnswerCodexStub, CODEX_EP, _bot_post_event
from test_runtime import Sender, settle


def event(body, mid="om_progress", parent="om_1", peer="ou_codex_in_agy"):
    raw = _bot_post_event("cli_agy", mid, peer, "ou_agy_self",
                          json.dumps({"text": "@_user_1 " + body}), parent_id=parent)
    raw["event"]["message"]["message_type"] = "text"
    return raw


def start_waiting(runtime, sender):
    root = runtime.run_local("请同伴执行", requester="ou_owner", message_id="om_human", chat_id="oc_team")
    settle(runtime, lambda: len(sender.sent) == 1)
    row = runtime.shared_ledger.find_by_dispatch_message("om_1")
    assert row is not None
    return root, row["task_id"]


@pytest.mark.parametrize("body,expected", [
    ("需本人审批\n（任务{tid} · 状态：等待审批）", "waiting_user"),
    ("等同伴\n（任务{tid} · 状态：等待同伴）", "waiting_agent"),
    ("交付未知\n（任务{tid} · 状态：恢复待核对）", "blocked"),
    ("在处理\n（任务{tid} · 状态：处理中）", "running"),
    ("收到", "acknowledged"),
    ("还没有最终结果", "pending"),
    ("结果：REAL\n（任务{tid} · 失败）", "pending"),
    ("REAL\n（任务{tid} · 结果）\n（任务{tid} · 结果）", "pending"),
])
def test_attributed_progress_preserves_child_and_durable_original_message(tmp_path, body, expected):
    sender, engine = Sender(), DispatchingAgyStub()
    with Runtime(AGY_EP, tmp_path / "agy", engine, sender, natural_collab=True) as runtime:
        root, tid = start_waiting(runtime, sender)
        ingress = RootIngress(runtime, {"ou_owner"})
        text = body.format(tid=tid)
        assert ingress.ingest(event(text)) == "progress"
        row = runtime.shared_ledger.get(tid)
        assert row["status"] == expected
        assert row["result_body"] is None and row["reply_message_id"] is None
        stored = runtime.shared_ledger.db.execute("SELECT * FROM peer_progress WHERE task_id=?", (tid,)).fetchall()
        assert len(stored) == 1
        assert stored[0]["body"] == text and stored[0]["message_id"] == "om_progress"
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 1
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1
        assert engine.resumed == [] and len(sender.sent) == 1
        assert runtime.ledger.job(root)["state"] != "completed"
        if expected in {"waiting_user", "waiting_agent", "blocked"}:
            assert row["waiting_reason"] == text
        if expected == "pending":
            assert row["health_state"] == "attention"


@pytest.mark.parametrize("kind,body,status", [
    ("result", "结果：REAL", "done"), ("failed", "失败：命令实际执行失败", "failed"),
])
def test_only_explicit_final_completes_original_child_once(tmp_path, kind, body, status):
    sender, engine = Sender(), DispatchingAgyStub()
    with Runtime(AGY_EP, tmp_path / "agy", engine, sender, natural_collab=True) as runtime:
        root, tid = start_waiting(runtime, sender)
        ingress = RootIngress(runtime, {"ou_owner"})
        assert ingress.ingest(event(f"等审批\n（任务{tid} · 状态：等待审批）")) == "progress"
        final = event(body, "om_final")
        assert ingress.ingest(final) == "consumed"
        row = runtime.shared_ledger.get(tid)
        assert row["status"] == status and row["terminal_reason"] == kind
        assert row["result_body"] == body and row["reply_message_id"] == "om_final"
        assert row["match_source"] == "parent_id"
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 2
        assert ingress.ingest(final) == "ignored"
        settle(runtime, lambda: len(sender.sent) == 2)
        assert runtime.ledger.job(root)["state"] == "completed"
        assert len(engine.resumed) == 1
        assert engine.resumed[0]["results"][0]["kind"] == kind
        assert body in sender.sent[1].content


@pytest.mark.parametrize("body", ["结果：REAL", "需审批\n（任务{tid} · 状态：等待审批）"])
@pytest.mark.parametrize("mismatch", ["app", "chat", "peer", "target_app", "missing_ref", "cancelled"])
def test_wrong_scope_missing_reference_or_cancelled_notifications_never_complete_or_spawn(tmp_path, mismatch, body):
    sender, engine = Sender(), DispatchingAgyStub()
    with Runtime(AGY_EP, tmp_path / "agy", engine, sender, natural_collab=True) as runtime:
        _, tid = start_waiting(runtime, sender)
        incoming = event(body.format(tid=tid), peer="ou_rnh_in_agy" if mismatch == "peer" else "ou_codex_in_agy",
                         parent=None if mismatch == "missing_ref" else "om_1")
        if mismatch == "missing_ref": incoming["event"]["message"]["content"] = json.dumps({"text": "@_user_1 无最终类型的进展"})
        if mismatch == "app": incoming["header"]["app_id"] = "cli_other"
        if mismatch == "chat": incoming["event"]["message"]["chat_id"] = "oc_other"
        if mismatch == "target_app":
            runtime.shared_ledger.db.execute("UPDATE shared_tasks SET to_bot='cli_other' WHERE task_id=?", (tid,))
        if mismatch == "cancelled": runtime.shared_ledger.cancel(tid)
        RootIngress(runtime, {"ou_owner"}).ingest(incoming)
        assert runtime.shared_ledger.get(tid)["status"] == ("cancelled" if mismatch == "cancelled" else "pending")
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 1
        assert engine.resumed == [] and len(sender.sent) == 1


@pytest.mark.parametrize("body", ["结果：REAL", "失败：REAL", "收到", "等审批\n（任务ABCD · 状态：等待审批）",
                                  "REAL\n（任务ABCD · 结果）\n（任务ABCD · 失败）"])
def test_unmatched_declared_notifications_never_create_peer_root(tmp_path, body):
    engine = DirectAnswerCodexStub()
    with Runtime(AGY_EP, tmp_path / "agy", engine, Sender(), natural_collab=True) as runtime:
        assert RootIngress(runtime, {"ou_owner"}).ingest(event(body, parent=None)) == "ignored"
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
        assert engine.seen_prompts == []


def test_ack_and_duplicate_message_cannot_clear_wait_or_promote_prior_progress(tmp_path):
    sender = Sender()
    with Runtime(AGY_EP, tmp_path / "agy", DispatchingAgyStub(), sender, natural_collab=True) as runtime:
        _, tid = start_waiting(runtime, sender)
        ingress = RootIngress(runtime, {"ou_owner"})
        assert ingress.ingest(event(f"等审批\n（任务{tid} · 状态：等待审批）")) == "progress"
        assert ingress.ingest(event("收到", "om_ack")) == "progress"
        ingress.ingest(event(f"执行中\n（任务{tid} · 状态：处理中）", "om_ack"))
        ingress.ingest(event("结果：篡改同一消息", "om_progress"))
        assert runtime.shared_ledger.get(tid)["status"] == "waiting_user"
        assert runtime.shared_ledger.db.execute("SELECT COUNT(*) FROM peer_progress").fetchone()[0] == 2
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1


def test_shared_matcher_rejects_nonfinal_kind_and_progress_keeps_terminal_immutable(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        ledger.create_dispatch(task_id="ABCD", root_id="root", parent_task_id=None, chat_id="oc_team",
                               from_bot="cli_agy", to_bot="cli_codex", from_agent="agy", to_agent="codex")
        ledger.bind_dispatch_message(task_id="ABCD", message_id="om_dispatch")
        attrs = dict(chat_id="oc_team", from_bot="cli_agy", to_agent="codex", parent_id="om_dispatch",
                     text="收到", reply_message_id="om_ack")
        assert ledger.match_reply(**attrs, reply_kind="ack") is None
        assert ledger.get("ABCD")["status"] == "pending"
        ledger.cancel("ABCD")
        before = ledger.get("ABCD")
        assert ledger.record_peer_progress(**attrs, kind="running", body="执行中") is None
        assert ledger.get("ABCD") == before
        assert ledger.db.execute("SELECT COUNT(*) FROM peer_progress").fetchone()[0] == 0


def test_host_peer_output_marks_final_with_actual_reference_and_single_native_mention(tmp_path):
    sender = Sender()
    with Runtime(CODEX_EP, tmp_path / "codex", DirectAnswerCodexStub("我是同伴。"), sender, natural_collab=True) as runtime:
        incoming = _bot_post_event("cli_codex", "om_dispatch", "ou_agy_in_codex", "ou_codex_self",
                                  json.dumps({"text": "@_user_1 任务ABCD 请介绍自己。"}))
        incoming["event"]["message"]["message_type"] = "text"
        assert RootIngress(runtime, {"ou_owner"}).ingest(incoming) == "peer_natural"
        settle(runtime, lambda: len(sender.sent) == 1)
        output = sender.sent[0]
        post = json.loads(output.content)["zh_cn"]["content"]
        assert sum(item.get("tag") == "at" for line in post for item in line) == 1
        assert "（任务ABCD · 结果）" in output.content
        assert output.reply_to_message_id == "om_dispatch"


def test_progress_survives_connection_reopen_and_duplicate_does_not_retype_it(tmp_path):
    path = tmp_path / "shared.sqlite3"
    attrs = dict(chat_id="oc_team", from_bot="cli_agy", to_bot="cli_codex", to_agent="codex",
                 parent_id=None, text="任务ABCD 仍需核对", reply_message_id="om_real")
    with SharedTaskLedger(path) as first:
        first.create_dispatch(task_id="ABCD", root_id="root", parent_task_id=None, chat_id="oc_team",
                              from_bot="cli_agy", to_bot="cli_codex", from_agent="agy", to_agent="codex")
        assert first.record_peer_progress(**attrs, kind=None, body="任务ABCD 仍需核对")["status"] == "pending"
    with SharedTaskLedger(path) as second:
        stored = second.db.execute("SELECT * FROM peer_progress").fetchone()
        assert stored["body"] == "任务ABCD 仍需核对" and stored["message_id"] == "om_real"
        assert stored["kind"] is None
        second.record_peer_progress(**attrs, kind="running", body="改写同一消息")
        assert second.get("ABCD")["status"] == "pending"
        assert second.match_reply(**attrs, reply_kind="result") is None
        assert second.db.execute("SELECT COUNT(*) FROM peer_progress").fetchone()[0] == 1


@pytest.mark.parametrize("kind,label", [("result", "结果"), ("failed", "失败")])
@pytest.mark.parametrize("short_tag", [None, "ABCD"])
def test_natural_transport_final_kind_is_host_declared_without_changing_body_or_native_at(kind, label, short_tag):
    from collab_probe.protocol import Envelope
    from collab_probe.transport import prepare_natural
    from collab_probe.lifecycle_messages import classify_peer_message
    envelope = Envelope("event", "child", "parent", "root", kind, "agy", "codex", "codex", "实际结果")
    request = prepare_natural(AGY_EP, envelope, short_task_id=short_tag, reply_to_message_id="om_dispatch")
    rows = json.loads(request.content)["zh_cn"]["content"]
    assert [item["user_id"] for row in rows for item in row if item.get("tag") == "at"] == ["ou_codex_in_agy"]
    text = "\n".join(item["text"] for row in rows for item in row if item.get("tag") == "md")
    assert text == (f"实际结果\n\n（任务ABCD · {label}）" if short_tag else f"{label}：实际结果")
    assert classify_peer_message(text) == kind
    assert request.reply_to_message_id == "om_dispatch"


def test_unclassified_message_keeps_attention_when_host_observes_health(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        ledger.create_dispatch(task_id="ABCD", root_id="root", parent_task_id=None, chat_id="oc_team",
                               from_bot="cli_agy", to_bot="cli_codex", from_agent="agy", to_agent="codex", now=1000)
        attrs = dict(chat_id="oc_team", from_bot="cli_agy", to_bot="cli_codex", to_agent="codex",
                     parent_id=None, text="任务ABCD 无明确最终类型", reply_message_id="om_unknown")
        ledger.record_peer_progress(**attrs, kind=None, body="任务ABCD 无明确最终类型", now=1001)
        ledger.observe_health(now=1002)
        assert ledger.get("ABCD")["health_state"] == "attention"
        assert ledger.get("ABCD")["status"] == "pending"
        ledger.record_peer_progress(**dict(attrs, reply_message_id="om_running"), kind="running", body="明确处理中", now=1003)
        ledger.observe_health(now=1004)
        assert ledger.get("ABCD")["status"] == "running"
        assert ledger.get("ABCD")["health_state"] == "healthy"


def outgoing_text(request):
    rows = json.loads(request.content)["zh_cn"]["content"]
    return "\n".join(item["text"] for row in rows for item in row if item.get("tag") in {"text", "md"})


@pytest.mark.parametrize("short_tag", [None, "ABCD"])
@pytest.mark.parametrize("reply,kind", [
    ("失败：实际命令执行失败", "failed"),
    ("实际结果\n（任务ABCD · 结果）", "result"),
    ("失败：实际命令执行失败\n（任务ABCD · 失败）", "failed"),
])
def test_actual_runtime_final_preserves_failure_and_existing_terminal_declaration(tmp_path, short_tag, reply, kind):
    from collab_probe.lifecycle_messages import classify_peer_message
    sender = Sender()
    with Runtime(CODEX_EP, tmp_path / "codex", DirectAnswerCodexStub(reply), sender, natural_collab=True) as runtime:
        prompt = f"任务{short_tag} 请执行。" if short_tag else "请执行。"
        incoming = _bot_post_event("cli_codex", "om_dispatch", "ou_agy_in_codex", "ou_codex_self",
                                  json.dumps({"text": "@_user_1 " + prompt}))
        incoming["event"]["message"]["message_type"] = "text"
        assert RootIngress(runtime, {"ou_owner"}).ingest(incoming) == "peer_natural"
        settle(runtime, lambda: len(sender.sent) == 1)
        text = outgoing_text(sender.sent[0])
        assert classify_peer_message(text) == kind
        assert text.count(" · 结果）") + text.count(" · 失败）") <= 1
        assert sender.sent[0].reply_to_message_id == "om_dispatch"
        if " · " in reply:
            if short_tag:
                assert text == reply
            else:
                assert text == {
                    "实际结果\n（任务ABCD · 结果）": "结果：实际结果",
                    "失败：实际命令执行失败\n（任务ABCD · 失败）": "失败：实际命令执行失败",
                }[reply]


@pytest.mark.parametrize("kind,label", [("result", "结果"), ("failed", "失败")])
@pytest.mark.parametrize("declaration", ["prefix", "suffix", "both"])
@pytest.mark.parametrize("short_tag", [None, "ABCD"])
def test_actual_transport_declared_final_is_idempotent(kind, label, declaration, short_tag):
    from dataclasses import replace
    from collab_probe.protocol import Envelope
    from collab_probe.transport import prepare_natural
    from collab_probe.lifecycle_messages import classify_peer_message
    body = f"{label}：实际命令输出" if declaration in {"prefix", "both"} else "实际命令输出"
    if declaration in {"suffix", "both"}:
        body += f"\n（任务ABCD · {label}）"
    envelope = Envelope("event", "child", "parent", "root", kind, "agy", "codex", "codex", body)
    first = prepare_natural(AGY_EP, envelope, short_task_id=short_tag)
    text = outgoing_text(first)
    second = prepare_natural(AGY_EP, replace(envelope, body=text), short_task_id=short_tag)
    assert classify_peer_message(text) == kind
    assert outgoing_text(second) == text
    assert text.count(" · 结果）") + text.count(" · 失败）") <= 1
    if short_tag is None:
        assert text == f"{label}：实际命令输出"


@pytest.mark.parametrize("body", [
    "结果：输出\n（任务ABCD · 失败）",
    "输出\n（任务ABCD · 结果）\n（任务ABCD · 结果）",
    "输出\n（任务ABCD · 状态：未知状态）",
])
def test_actual_runtime_does_not_turn_invalid_declarations_into_success(tmp_path, body):
    from collab_probe.lifecycle_messages import classify_peer_message
    sender = Sender()
    with Runtime(CODEX_EP, tmp_path / "codex", DirectAnswerCodexStub(body), sender, natural_collab=True) as runtime:
        incoming = _bot_post_event("cli_codex", "om_dispatch", "ou_agy_in_codex", "ou_codex_self",
                                  json.dumps({"text": "@_user_1 请执行。"}))
        incoming["event"]["message"]["message_type"] = "text"
        assert RootIngress(runtime, {"ou_owner"}).ingest(incoming) == "peer_natural"
        settle(runtime, lambda: len(sender.sent) == 1)
        assert classify_peer_message(outgoing_text(sender.sent[0])) is None
        assert outgoing_text(sender.sent[0]) == body


def test_two_real_runtimes_return_remote_failure_and_parent_reads_it_once(tmp_path):
    owner_sender, peer_sender = Sender(), Sender()
    owner_engine = DispatchingAgyStub()
    with (SharedTaskLedger(tmp_path / "shared.sqlite3") as shared,
          SharedTaskLedger(tmp_path / "shared.sqlite3") as peer_shared,
          Runtime(AGY_EP, tmp_path / "owner", owner_engine, owner_sender, natural_collab=True, shared_ledger=shared) as owner,
          Runtime(CODEX_EP, tmp_path / "peer", DirectAnswerCodexStub("失败：实际命令执行失败"), peer_sender,
                  natural_collab=True, shared_ledger=peer_shared) as peer):
        root, tid = start_waiting(owner, owner_sender)
        dispatch = _bot_post_event("cli_codex", "om_1", "ou_agy_in_codex", "ou_codex_self", owner_sender.sent[0].content)
        assert RootIngress(peer, {"ou_peer_owner"}).ingest(dispatch) == "peer_natural"
        settle(peer, lambda: len(peer_sender.sent) == 1)
        result = _bot_post_event("cli_agy", "om_failed_reply", "ou_codex_in_agy", "ou_agy_self",
                                 peer_sender.sent[0].content, parent_id=peer_sender.sent[0].reply_to_message_id)
        ingress = RootIngress(owner, {"ou_owner"})
        assert ingress.ingest(result) == "consumed"
        assert shared.get(tid)["status"] == "failed"
        assert shared.get(tid)["terminal_reason"] == "failed"
        assert shared.get(tid)["reply_message_id"] == "om_failed_reply"
        settle(owner, lambda: owner.ledger.job(root)["state"] == "completed")
        assert len(owner_engine.resumed) == 1
        assert owner_engine.resumed[0]["results"][0]["kind"] == "failed"
        assert "实际命令执行失败" in owner_engine.resumed[0]["results"][0]["body"]
        assert ingress.ingest(result) == "ignored"
        assert len(owner_sender.sent) == 2


@pytest.mark.parametrize("host_kind,body", [("result", "失败：实际失败"), ("failed", "结果：实际结果")])
def test_actual_transport_rejects_valid_declaration_conflicting_with_host_kind(host_kind, body):
    from collab_probe.protocol import Envelope
    from collab_probe.transport import prepare_natural
    envelope = Envelope("event", "child", "parent", "root", host_kind, "agy", "codex", "codex", body)
    with pytest.raises(ValueError):
        prepare_natural(AGY_EP, envelope, short_task_id="ABCD")


@pytest.mark.parametrize("kind,label", [("result", "结果"), ("failed", "失败")])
def test_actual_runtime_existing_tail_uses_the_genuine_host_tag(tmp_path, kind, label):
    from collab_probe.lifecycle_messages import classify_peer_message
    sender = Sender()
    with Runtime(CODEX_EP, tmp_path / "codex", DirectAnswerCodexStub(f"实际命令输出\n（任务ABCD · {label}）"),
                 sender, natural_collab=True) as runtime:
        incoming = _bot_post_event("cli_codex", "om_dispatch", "ou_agy_in_codex", "ou_codex_self",
                                  json.dumps({"text": "@_user_1 任务WXYZ 请执行。"}))
        incoming["event"]["message"]["message_type"] = "text"
        assert RootIngress(runtime, {"ou_owner"}).ingest(incoming) == "peer_natural"
        settle(runtime, lambda: len(sender.sent) == 1)
        text = outgoing_text(sender.sent[0])
        assert text == f"实际命令输出\n（任务WXYZ · {label}）"
        assert classify_peer_message(text) == kind
        assert sender.sent[0].reply_to_message_id == "om_dispatch"


@pytest.mark.parametrize("kind,label", [("result", "结果"), ("failed", "失败")])
@pytest.mark.parametrize("host_tag", [None, "WXYZ"])
def test_actual_transport_existing_tail_is_routed_by_host_context(kind, label, host_tag):
    from dataclasses import replace
    from collab_probe.protocol import Envelope
    from collab_probe.transport import prepare_natural
    from collab_probe.lifecycle_messages import classify_peer_message
    envelope = Envelope("event", "child", "parent", "root", kind, "agy", "codex", "codex",
                        f"实际命令输出\n（任务ABCD · {label}）")
    output = prepare_natural(AGY_EP, envelope, short_task_id=host_tag)
    text = outgoing_text(output)
    assert text == (f"实际命令输出\n（任务WXYZ · {label}）" if host_tag else f"{label}：实际命令输出")
    assert classify_peer_message(text) == kind
    assert outgoing_text(prepare_natural(AGY_EP, replace(envelope, body=text), short_task_id=host_tag)) == text


def test_two_real_runtimes_use_genuine_short_tag_fallback_for_predeclared_failure(tmp_path):
    owner_sender, peer_sender = Sender(), Sender()
    owner_engine = DispatchingAgyStub()
    with (SharedTaskLedger(tmp_path / "shared.sqlite3") as shared,
          SharedTaskLedger(tmp_path / "shared.sqlite3") as peer_shared,
          Runtime(AGY_EP, tmp_path / "owner", owner_engine, owner_sender, natural_collab=True, shared_ledger=shared) as owner,
          Runtime(CODEX_EP, tmp_path / "peer", DirectAnswerCodexStub("实际失败内容\n（任务FAKE · 失败）"), peer_sender,
                  natural_collab=True, shared_ledger=peer_shared) as peer):
        root, tid = start_waiting(owner, owner_sender)
        assert tid != "FAKE"  # Production IDs are hexadecimal; FAKE is a valid but foreign human tag.
        dispatch = _bot_post_event("cli_codex", "om_1", "ou_agy_in_codex", "ou_codex_self", owner_sender.sent[0].content)
        assert RootIngress(peer, {"ou_peer_owner"}).ingest(dispatch) == "peer_natural"
        settle(peer, lambda: len(peer_sender.sent) == 1)
        text = outgoing_text(peer_sender.sent[0])
        assert text == f"实际失败内容\n（任务{tid} · 失败）"
        result = _bot_post_event("cli_agy", "om_fallback_result", "ou_codex_in_agy", "ou_agy_self", peer_sender.sent[0].content)
        assert RootIngress(owner, {"ou_owner"}).ingest(result) == "consumed"
        row = shared.get(tid)
        assert row["status"] == "failed" and row["match_source"] == "task_id"
        assert row["reply_message_id"] == "om_fallback_result"
        settle(owner, lambda: owner.ledger.job(root)["state"] == "completed")
        assert len(owner_engine.resumed) == 1
        assert owner_engine.resumed[0]["results"][0]["kind"] == "failed"
        assert "实际失败内容" in owner_engine.resumed[0]["results"][0]["body"]
