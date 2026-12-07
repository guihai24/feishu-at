"""Real SQLite/approval-card producers shared by durable approval tests."""
import json

from collab_probe.approval_card import ApprovalCardHandler


def make_intent(tmp_path, operation_key="op-key-1", command="echo ok > proof.txt"):
    from collab_probe.approval_state import ApprovalBinding, ApprovalIntent, canonical_operation

    cwd = str(tmp_path / "work")
    boundary_json = json.dumps({
        "workspace": cwd,
        "strict_workspace_fence": True,
        "execution_identity": {"engine": "codex", "user": "local_owner", "sandbox": "workspace-write"},
    }, sort_keys=True)
    params = {"command": command, "cwd": cwd, "kind": "command", "commandActions": [],
              "threadId": "thread_1", "turnId": "turn_1", "itemId": "item_1"}
    canonical_json, operation_digest = canonical_operation(
        "item/commandExecution/requestApproval", params, cwd=cwd, boundary_json=boundary_json)
    binding = ApprovalBinding(
        "cli_test_app", "oc_team_1", "root_1", "task_1", "ou_owner_1", "att_1", "codex",
        "session_1", "process_1", cwd, boundary_json)
    return ApprovalIntent(
        operation_key, binding, "commandExecution", canonical_json, operation_digest,
        json.dumps({"type": "int", "value": 7}),
        json.dumps({"method": "item/commandExecution/requestApproval", "params": params}),
        json.dumps({"purpose": command, "impact": cwd, "risk": "medium"}),
        "同一个审批标题", False)


def seed_intent(store, intent):
    store.put_intent(intent)
    handler = ApprovalCardHandler(store.ledger, intent.binding.app_id)
    card = handler.register_card(
        intent.operation_key, chat_id="oc_dm_1", message_id="om_card_1",
        expected_user=intent.binding.expected_user, disclosure=json.loads(intent.disclosure_json),
        title=intent.title)
    store.bind_card(intent.operation_key, message_id=card["message_id"], chat_id=card["chat_id"])
    return handler, card


def human_event(*, body="请执行任务", message_id="om_root_1", event_id="evt_root_1"):
    """Roundtrip the official SDK event model at the network replacement boundary."""
    import lark_oapi as lark
    from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
    raw = {"schema": "2.0", "header": {"app_id": "cli_test_app", "event_type": "im.message.receive_v1",
            "event_id": event_id, "create_time": "1795968000000"},
        "event": {"sender": {"sender_type": "user", "sender_id": {"open_id": "ou_owner_1"}},
            "message": {"chat_id": "oc_team_1", "chat_type": "group", "message_id": message_id,
                "message_type": "text", "content": json.dumps({"text": "@_user_1 " + body}),
                "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_bot_1"}, "name": "Test Bot"}]}}}
    return json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(raw), P2ImMessageReceiveV1)))


def make_deadline_host(tmp_path, *, grant_allowed=False, risk="medium", operation_key="op-key-1"):
    from dataclasses import replace
    from types import SimpleNamespace
    from collab_probe.approval_state import ApprovalStore
    from collab_probe.root_ingress import RootIngress
    from collab_probe.runtime import Runtime
    from collab_probe.roster import Endpoint
    from test_runtime import Engine, Sender
    runtime = Runtime(Endpoint("codex", "cli_test_app", "oc_team_1", {"codex": "ou_bot_1"}),
                      tmp_path / "host", Engine(), Sender())
    assert RootIngress(runtime, {"ou_owner_1"}).ingest(human_event()) == "root"
    task = runtime.ledger.jobs()[0]["task"]
    intent = make_intent(tmp_path, operation_key=operation_key)
    intent = replace(intent, binding=replace(intent.binding, task_id=task, root_id=task),
        task_grant_allowed=grant_allowed,
        disclosure_json=json.dumps({"purpose": "写工作区文件", "impact": "工作区内一个文件", "risk": risk}))
    store = ApprovalStore(runtime.ledger)
    store.put_intent(intent)
    handler = ApprovalCardHandler(runtime.ledger, "cli_test_app")
    handler._test_deadline_host = runtime
    return runtime, handler, store, intent, SimpleNamespace(app_id="cli_test_app", user_id="ou_owner_1", message_id="om_root_1")


def send_host_card(handler, intent, *, grant=False, business_deadline=None, create=None):
    from types import SimpleNamespace
    from collab_probe.approval_card import FeishuApprovalCardSender
    requests = []
    def create_message(request):
        requests.append(request)
        if create is not None:
            return create(request)
        return SimpleNamespace(success=lambda: True, code=0, msg="ok",
            data=SimpleNamespace(message_id="om_card_1", chat_id="oc_dm_1"))
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create_message))))
    row = FeishuApprovalCardSender("cli_test_app", client, handler).send_dm(intent.operation_key,
        user_open_id=intent.binding.expected_user, disclosure=json.loads(intent.disclosure_json),
        title=intent.title, allow_task_grant=grant, business_deadline=business_deadline)
    return row, requests


def seed_human_deadline(handler, tmp_path, *, operation_key, message_id, at):
    """Consume the real Runtime/router producer already attached by this fixture."""
    from collab_probe.task_lifecycle import BusinessDeadline
    runtime = handler._test_deadline_host
    intent = handler.store.intent(operation_key)
    assert runtime.ledger is handler.ledger
    deadline = BusinessDeadline(at, "cli_test_app", "ou_owner_1", "om_root_1")
    assert runtime.record_human_deadline(intent["task_id"], deadline)
    return deadline


def make_sender(tmp_path, *, create, intent=None):
    from types import SimpleNamespace
    from collab_probe.approval_card import FeishuApprovalCardSender
    from collab_probe.approval_state import ApprovalStore
    from collab_probe.ledger import Ledger
    ledger = Ledger(tmp_path / "sender.db")
    store = ApprovalStore(ledger)
    intent = intent or make_intent(tmp_path)
    store.put_intent(intent)
    handler = ApprovalCardHandler(ledger, intent.binding.app_id)
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create))))
    sender = FeishuApprovalCardSender(intent.binding.app_id, client, handler)
    return ledger, handler.store, handler, sender, intent
