"""One actual SDK create boundary; real local ledger and approval components."""
import json
import threading
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from approval_recovery_fixtures import make_sender, make_deadline_host
from collab_probe.approval_card import ApprovalCardHandler, FeishuApprovalCardSender
from collab_probe.approval_state import ApprovalInterrupted, ApprovalStore, canonical_operation
from collab_probe.codex_card_runner import CardApprovalBridge
from collab_probe.ledger import Ledger, LedgerError


def response(*, message_id="om_card_1", chat_id="oc_dm_1", success=True):
    return SimpleNamespace(success=lambda: success, code=0 if success else 1001,
                           msg="private transport diagnostic", data=SimpleNamespace(message_id=message_id, chat_id=chat_id))


def send(sender, intent, *, group=False):
    kwargs = dict(disclosure=json.loads(intent.disclosure_json), title=intent.title)
    if group:
        return sender.send_group(intent.operation_key, chat_id="oc_team_1", expected_user="ou_owner_1", **kwargs)
    return sender.send_dm(intent.operation_key, user_open_id="ou_owner_1", **kwargs)


@pytest.mark.parametrize("group", [False, True])
def test_unknown_card_create_is_not_retried(tmp_path, group):
    calls = []
    def create(req):
        calls.append(req)
        raise TimeoutError("test transport outcome unknown")
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=create)
    with ledger:
        with pytest.raises(ApprovalInterrupted):
            send(sender, intent, group=group)
        assert store.card_send(intent.operation_key)["state"] == "unknown"
        with pytest.raises(ApprovalInterrupted):
            send(sender, intent, group=group)
        assert len(calls) == 1
        assert handler.get(intent.operation_key) is None
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        assert "test transport" not in store.card_send(intent.operation_key)["evidence_code"]


@pytest.mark.parametrize("bad_response", [response(message_id=None), response(chat_id=None),
                                          response(message_id="bad"), response(chat_id="bad"),
                                          response(success=False), response(chat_id="oc_wrong")])
def test_invalid_sdk_result_stays_unknown_without_synthetic_card(tmp_path, bad_response):
    calls = []
    def create(req):
        calls.append(req)
        return bad_response
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=create)
    with ledger:
        for _ in range(2):
            with pytest.raises(ApprovalInterrupted):
                send(sender, intent, group=True)
        assert len(calls) == 1
        assert store.card_send(intent.operation_key)["state"] == "unknown"
        assert handler.get(intent.operation_key) is None


def test_local_bind_failure_rolls_back_registration_and_prevents_resend(tmp_path, monkeypatch):
    calls = []
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=lambda req: calls.append(req) or response())
    with ledger:
        def fail(*args, **kwargs):
            raise LedgerError("test immutable conflict")
        monkeypatch.setattr(store, "bind_card", fail)
        with pytest.raises(ApprovalInterrupted):
            send(sender, intent)
        assert handler.get(intent.operation_key) is None
        assert store.card_send(intent.operation_key)["state"] == "unknown"
        with pytest.raises(ApprovalInterrupted):
            send(sender, intent)
        assert len(calls) == 1


@pytest.mark.parametrize("group", [False, True])
def test_delivered_card_reopens_with_original_binding_and_saved_sdk_target(tmp_path, group):
    calls = []
    def create(req):
        calls.append(req)
        return response(chat_id="oc_team_1" if group else "oc_dm_1")
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=create)
    with ledger:
        row = send(sender, intent, group=group)
        saved = store.card_send(intent.operation_key)
        assert saved["state"] == "delivered"
        assert calls[0].receive_id_type == ("chat_id" if group else "open_id")
        assert calls[0].request_body.receive_id == ("oc_team_1" if group else "ou_owner_1")
        assert calls[0].request_body.uuid == saved["uuid"]
        store.put_intent(intent)
        assert store.card_send(intent.operation_key) == saved
    with Ledger(tmp_path / "sender.db") as reopened:
        next_handler = ApprovalCardHandler(reopened, "cli_test_app")
        next_sender = FeishuApprovalCardSender("cli_test_app", sender.client, next_handler)
        assert send(next_sender, intent, group=group) == row
        assert len(calls) == 1
        with pytest.raises((LedgerError, ApprovalInterrupted)):
            send(next_sender, intent, group=not group)
        assert len(calls) == 1


@pytest.mark.parametrize("conflict", ["user", "app", "disclosure", "title", "group"])
def test_identity_or_destination_conflict_is_rejected_before_create(tmp_path, conflict):
    calls = []
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=lambda req: calls.append(req) or response())
    kwargs = dict(user_open_id="ou_owner_1", disclosure=json.loads(intent.disclosure_json), title=intent.title)
    if conflict == "user": kwargs["user_open_id"] = "ou_other"
    if conflict == "app": sender.app_id = "cli_other"
    if conflict == "disclosure": kwargs["disclosure"] = {"purpose": "different"}
    if conflict == "title": kwargs["title"] = "different"
    with ledger:
        with pytest.raises((LedgerError, ApprovalInterrupted)):
            if conflict == "group":
                sender.send_group(intent.operation_key, chat_id="oc_other", expected_user="ou_owner_1",
                                  disclosure=kwargs["disclosure"], title=intent.title)
            else:
                sender.send_dm(intent.operation_key, **kwargs)
        assert calls == []
        assert store.card_send(intent.operation_key)["state"] == "not_sent"


def test_unpersisted_operation_is_blocked_before_create(tmp_path):
    calls = []
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=lambda req: calls.append(req) or response())
    with ledger:
        with pytest.raises(ApprovalInterrupted):
            sender.send_dm("missing", user_open_id="ou_owner_1", disclosure={})
        assert calls == []


def test_two_connections_claim_only_one_without_reopen_stealing_owner(tmp_path):
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=lambda req: response())
    with ledger, Ledger(tmp_path / "sender.db") as other:
        other_store = ApprovalStore(other)
        gate = threading.Barrier(2)
        results = []
        def claim(candidate, owner):
            gate.wait()
            results.append(candidate.claim_card_send(intent.operation_key, owner_claim=owner))
        threads = [threading.Thread(target=claim, args=(candidate, owner)) for candidate, owner in
                   ((store, "owner_1"), (other_store, "owner_2"))]
        for thread in threads: thread.start()
        for thread in threads: thread.join()
        assert sorted(results) == [False, True]
        ApprovalCardHandler(other, "cli_test_app")
        assert other_store.card_send(intent.operation_key)["state"] == "attempting"
        with pytest.raises(ApprovalInterrupted): send(sender, intent)


def test_confirmed_lost_owner_card_attempt_becomes_unknown_on_exclusive_startup(tmp_path):
    calls = []
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=lambda req: calls.append(req) or response())
    with ledger:
        assert store.claim_card_send(intent.operation_key, owner_claim="dead_owner")
    with Ledger(tmp_path / "sender.db") as reopened:
        store = ApprovalStore(reopened)
        assert store._recover_interrupted_card_sends("cli_test_app", lost_owner_claims={"different_owner"}) == []
        assert store.card_send(intent.operation_key)["state"] == "attempting"
        recovered = store._recover_interrupted_card_sends("cli_test_app", lost_owner_claims={"dead_owner"})
        assert [row["operation_key"] for row in recovered] == [intent.operation_key]
        assert store.card_send(intent.operation_key)["state"] == "unknown"
        handler = ApprovalCardHandler(reopened, "cli_test_app")
        sender = FeishuApprovalCardSender("cli_test_app", sender.client, handler)
        with pytest.raises(ApprovalInterrupted): send(sender, intent)
        assert calls == []
        assert handler.get(intent.operation_key) is None


def test_callback_before_sdk_response_is_sanitized_without_fabricating_card(tmp_path):
    from test_approval_card import make_trigger
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=lambda req: response())
    with ledger:
        handler.handle_trigger(make_trigger(operation_key=intent.operation_key, message_id="om_early", action="approve"))
        assert handler.get(intent.operation_key) is None
        audit = ledger.db.execute("SELECT kind,evidence_code FROM approval_audit WHERE operation_key=?",
                                  (intent.operation_key,)).fetchall()
        assert [tuple(row) for row in audit] == [("unmatched_card_callback", "original_card_not_registered")]
        assert store.card_send(intent.operation_key)["state"] == "not_sent"
        send(sender, intent)
        assert handler.get(intent.operation_key)["state"] == "pending"


@pytest.mark.parametrize("acp", [False, True])
def test_bridge_preserves_unknown_send_without_declining_or_second_typeerror_call(tmp_path, acp):
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    calls = []
    cwd = intent.binding.cwd
    if acp:
        method = "session/request_permission"
        params = {"options": [{"optionId": "allow_once", "kind": "allow_once"},
                               {"optionId": "reject_once", "kind": "reject_once"}],
                  "toolCall": {"name": "write", "kind": "edit", "title": "write file",
                               "args": {"command": "touch proof.txt"}}}
    else:
        method = "item/commandExecution/requestApproval"
        params = {"kind": "command", "command": "touch proof.txt", "cwd": cwd}
    def create(req):
        calls.append(req)
        raise TypeError("unknown after transport side effect")
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create))))
    sender = FeishuApprovalCardSender("cli_test_app", client, handler)
    bridge = CardApprovalBridge(sender, handler, lambda task: source.user_id, allowed_roots=(Path(cwd),))
    frame = {"id": 7, "method": method, "params": params}
    if acp:
        _, disclosure, title, _ = bridge._classify_acp(intent.binding.task_id, frame, cwd=cwd, legacy_grant_hint=True)
    else:
        _, disclosure, title, _ = bridge._classify_codex(intent.binding.task_id, frame, legacy_grant_hint=True)
    canonical, digest = canonical_operation(method, params, cwd=cwd, boundary_json=intent.binding.boundary_json)
    intent = replace(intent, operation_key="bridge_once", operation_type=json.loads(canonical)["operation_type"],
                     canonical_json=canonical, operation_digest=digest, title=title,
                     position_json=json.dumps({"method": method, "params": params}),
                     disclosure_json=json.dumps(disclosure))
    store.put_intent(intent)
    with runtime:
        for _ in range(2):
            with pytest.raises(ApprovalInterrupted):
                if acp: bridge.decide_acp(intent.binding.task_id, frame, cwd=cwd, operation_key=intent.operation_key)
                else: bridge.decide(intent.binding.task_id, frame, operation_key=intent.operation_key)
        assert len(calls) == 1
        assert store.card_send(intent.operation_key)["state"] == "unknown"
        assert handler.get(intent.operation_key) is None
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        with pytest.raises(ApprovalInterrupted):
            if acp: bridge.decide_acp(intent.binding.task_id, frame, cwd=cwd)
            else: bridge.decide(intent.binding.task_id, frame)
        assert len(calls) == 1


def test_file_change_without_host_intent_interrupts_before_sender(tmp_path):
    calls = []
    ledger, store, handler, sender, intent = make_sender(tmp_path, create=lambda req: calls.append(req) or response())
    bridge = CardApprovalBridge(sender, handler, lambda task: "ou_owner_1", allowed_roots=(tmp_path,))
    with ledger:
        with pytest.raises(ApprovalInterrupted, match="missing_host_intent"):
            bridge.decide("task_1", {"id": 7, "method": "item/fileChange/requestApproval", "params": {}},
                item_context={"type": "fileChange", "changes": [{"path": str(tmp_path / "proof.txt"),
                    "kind": {"type": "add"}, "diff": "+ok"}]})
        assert calls == []


def test_bridge_cannot_borrow_key_for_another_original_request_position(tmp_path):
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    calls = []
    params = json.loads(intent.position_json)["params"]
    frame = {"id": 7, "method": "item/commandExecution/requestApproval", "params": {**params, "threadId": "different_thread"}}
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=lambda req: calls.append(req) or response()))))
    bridge = CardApprovalBridge(FeishuApprovalCardSender("cli_test_app", client, handler), handler, lambda task: source.user_id)
    with runtime:
        with pytest.raises(ApprovalInterrupted, match="blocked_card_intent_operation"):
            bridge._send_card_once(intent.operation_key, intent.binding.task_id, frame, cwd=intent.binding.cwd,
                item_context=None, approver=source.user_id, disclosure=json.loads(intent.disclosure_json),
                title=intent.title, allow_task_grant=False)
        assert calls == []
        assert store.card_send(intent.operation_key)["state"] == "not_sent"


@pytest.mark.parametrize("position_shape", ["method_only", "params_only", "flat_location", "unknown_envelope", "invalid_params", "extra_unknown_field"])
def test_partial_or_unknown_original_position_blocks_sdk_side_effect(tmp_path, position_shape):
    runtime, handler, store, original, source = make_deadline_host(tmp_path)
    method = "item/commandExecution/requestApproval"
    params = json.loads(original.position_json)["params"]
    positions = {
        "method_only": {"method": method},
        "params_only": {"params": params},
        "flat_location": {"threadId": "thread_1", "turnId": "turn_1", "itemId": "item_1"},
        "unknown_envelope": {"location": {"threadId": "thread_1"}},
        "invalid_params": {"method": method, "params": "unverified"},
        "extra_unknown_field": {"method": method, "params": params, "unknown": "unverified"},
    }
    intent = replace(original, operation_key="partial_position", position_json=json.dumps(positions[position_shape]))
    calls = []
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=lambda req: calls.append(req) or response()))))
    bridge = CardApprovalBridge(FeishuApprovalCardSender("cli_test_app", client, handler), handler, lambda task: source.user_id)
    current_params = {**params, "threadId": "different_thread"} if position_shape == "method_only" else params
    frame = {"id": 7, "method": method, "params": current_params}
    canonical, digest = canonical_operation(method, current_params, cwd=intent.binding.cwd,
        boundary_json=intent.binding.boundary_json)
    assert canonical == intent.canonical_json
    assert digest == intent.operation_digest
    with runtime:
        # Task1 admission deliberately accepts nonempty position JSON; the
        # sending consumer must independently require a provable schema.
        store.put_intent(intent)
        before = handler.get(intent.operation_key)
        with pytest.raises(ApprovalInterrupted, match="blocked_card_intent_operation"):
            bridge._send_card_once(intent.operation_key, intent.binding.task_id, frame, cwd=intent.binding.cwd,
                item_context=None, approver=source.user_id, disclosure=json.loads(intent.disclosure_json),
                title=intent.title, allow_task_grant=False)
        assert calls == []
        assert store.card_send(intent.operation_key)["state"] == "not_sent"
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        assert handler.get(intent.operation_key) == before


@pytest.mark.parametrize("missing", ["threadId", "turnId", "itemId", "approvalId"])
def test_current_request_missing_original_location_blocks_sdk_side_effect(tmp_path, missing):
    runtime, handler, store, original, source = make_deadline_host(tmp_path)
    method = "item/commandExecution/requestApproval"
    params = {**json.loads(original.position_json)["params"], "approvalId": "approval_1"}
    canonical, digest = canonical_operation(method, params, cwd=original.binding.cwd,
        boundary_json=original.binding.boundary_json)
    intent = replace(original, operation_key="missing_location", canonical_json=canonical, operation_digest=digest,
                     position_json=json.dumps({"method": method, "params": params}))
    current_params = {key: value for key, value in params.items() if key != missing}
    calls = []
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=lambda req: calls.append(req) or response()))))
    bridge = CardApprovalBridge(FeishuApprovalCardSender("cli_test_app", client, handler), handler, lambda task: source.user_id)
    with runtime:
        store.put_intent(intent)
        with pytest.raises(ApprovalInterrupted, match="blocked_card_intent_operation"):
            bridge._send_card_once(intent.operation_key, intent.binding.task_id,
                {"id": 7, "method": method, "params": current_params}, cwd=intent.binding.cwd,
                item_context=None, approver=source.user_id, disclosure=json.loads(intent.disclosure_json),
                title=intent.title, allow_task_grant=False)
        assert calls == []
        assert store.card_send(intent.operation_key)["state"] == "not_sent"
        assert handler.get(intent.operation_key) is None


def test_unprovable_original_position_does_not_modify_confirmed_original_card(tmp_path):
    runtime, handler, store, original, source = make_deadline_host(tmp_path)
    method = "item/commandExecution/requestApproval"
    params = json.loads(original.position_json)["params"]
    intent = replace(original, operation_key="confirmed_partial", position_json=json.dumps({"method": method}))
    calls = []
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=lambda req: calls.append(req) or response()))))
    bridge = CardApprovalBridge(FeishuApprovalCardSender("cli_test_app", client, handler), handler, lambda task: source.user_id)
    with runtime:
        store.put_intent(intent)
        handler.register_card(intent.operation_key, chat_id="oc_dm_1", message_id="om_original",
            expected_user=source.user_id, disclosure=json.loads(intent.disclosure_json), title=intent.title)
        store.bind_card(intent.operation_key, message_id="om_original", chat_id="oc_dm_1")
        store.record_decision(intent.operation_key, decision="confirmed", actor=source.user_id, event_key="original_confirmed")
        before = handler.get(intent.operation_key)
        assert before["state"] == "confirmed"
        with pytest.raises(ApprovalInterrupted, match="blocked_card_intent_operation"):
            bridge._send_card_once(intent.operation_key, intent.binding.task_id,
                {"id": 7, "method": method, "params": {**params, "threadId": "different_thread"}}, cwd=intent.binding.cwd,
                item_context=None, approver=source.user_id, disclosure=json.loads(intent.disclosure_json),
                title=intent.title, allow_task_grant=False)
        assert calls == []
        assert handler.get(intent.operation_key) == before
        assert store.card_send(intent.operation_key)["state"] == "delivered"
