from dataclasses import replace
import json

import pytest

from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.approval_state import ApprovalStore
from collab_probe.ledger import Ledger
from approval_recovery_fixtures import make_deadline_host, send_host_card
from test_approval_card import make_trigger


def test_disclosed_task_grant_is_atomic_durable_and_bound_to_task_identity(tmp_path):
    runtime, handler, store, intent, _ = make_deadline_host(tmp_path, grant_allowed=True)
    path = runtime.state / "ledger.sqlite3"
    with runtime:
        _, sent = send_host_card(handler, intent, grant=True)
        assert "本任务免再问" in sent[0].request_body.content
        handler.handle_trigger(make_trigger(action="approve_task"))
        assert handler.get(intent.operation_key)["state"] == "confirmed"
        assert store.has_task_grant(intent.binding)
        handler.handle_trigger(make_trigger(action="approve_task", token="duplicate"))
        assert store.ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 1
    with Ledger(path) as ledger:
        store = ApprovalStore(ledger)
        assert store.has_task_grant(intent.binding)
        assert ApprovalCardHandler(ledger, "cli_test_app").was_task_granted(intent.operation_key)
        for field, value in [("app_id", "cli_other"), ("root_id", "other"), ("task_id", "other"),
                             ("expected_user", "ou_other"), ("cwd", str(tmp_path / "other")),
                             ("boundary_json", intent.binding.boundary_json.replace("workspace-write", "read-only"))]:
            assert not store.has_task_grant(replace(intent.binding, **{field: value}))
        with ledger.transaction():
            ledger.db.execute("UPDATE approval_grants SET policy_version='unsupported'")
        assert not store.has_task_grant(intent.binding)


@pytest.mark.parametrize("mode", ["approve", "text", "not_disclosed", "high_risk", "intent_not_allowed"])
def test_only_disclosed_allowed_ordinary_task_selection_grants(tmp_path, mode):
    runtime, handler, store, intent, _ = make_deadline_host(tmp_path,
        grant_allowed=mode != "intent_not_allowed", risk="high" if mode == "high_risk" else "medium")
    with runtime:
        send_host_card(handler, intent, grant=mode != "not_disclosed")
        if mode == "text":
            handler.handle_text_reply(parent_id="om_card_1", chat_id="oc_dm_1", sender_open_id="ou_owner_1", text="同意")
        else:
            handler.handle_trigger(make_trigger(action="approve" if mode == "approve" else "approve_task"))
        assert not store.has_task_grant(intent.binding)
        assert store.ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 0


def test_stop_task_revokes_existing_grant_without_rewriting_human_decision(tmp_path):
    runtime, handler, store, intent, _ = make_deadline_host(tmp_path, grant_allowed=True)
    with runtime:
        send_host_card(handler, intent, grant=True)
        handler.handle_trigger(make_trigger(action="approve_task"))
        assert store.has_task_grant(intent.binding)
        assert store.stop_task(intent.binding.task_id, reason="user_cancel")
        assert not store.has_task_grant(intent.binding)
        assert handler.get(intent.operation_key)["state"] == "confirmed"


@pytest.mark.parametrize("reopen_bridge", [False, True])
def test_bridge_without_current_binding_blocks_saved_grant_instead_of_accept_or_new_card(tmp_path, reopen_bridge):
    from collab_probe.approval_state import ApprovalInterrupted
    from collab_probe.codex_card_runner import CardApprovalBridge
    from test_codex_card_runner import build_bridge
    host, handler, bridge, sent, patched = build_bridge(tmp_path, click_actions=["approve_task"], approval_timeout=.2)
    request = {"id": 1, "method": "item/commandExecution/requestApproval", "params": {
        "kind": "command", "command": "echo 1 > one.txt", "cwd": str(tmp_path)}}
    with host:
        assert bridge.decide(host._approval_test_task, request) == "accept"
        assert handler.store.ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 1
        if reopen_bridge:
            bridge = CardApprovalBridge(bridge.card_sender, handler, lambda task: "ou_marco", approval_timeout=.02)
        next_request = {"id": 2, "method": request["method"], "params": {
            "kind": "command", "command": "echo 2 > two.txt", "cwd": str(tmp_path / "another")}}
        with pytest.raises(ApprovalInterrupted, match="current_grant_boundary"):
            bridge.decide(host._approval_test_task, next_request)
        assert len(sent) == 1
        assert handler.get(sent[0]["op_key"])["state"] == "confirmed"
        assert handler.store.ledger.db.execute("SELECT revoked_at FROM approval_grants").fetchone()[0] is None
