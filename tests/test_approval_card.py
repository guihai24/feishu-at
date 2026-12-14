"""Unit tests for Feishu interactive approval cards (approval-v10 style) and callback handling."""
import json
from types import SimpleNamespace
import threading
import time

import lark_oapi as lark
from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTrigger
import pytest

from collab_probe.approval_card import (
    ApprovalCardHandler,
    FeishuApprovalCardSender,
    build_approval_card,
    build_consumed_card,
)
from collab_probe.ledger import Ledger
from collab_probe.receiver import FeishuReceiver


DISCLOSURE = {
    "category": "confirmation_required",
    "required_action": "confirm_current",
    "purpose": "单次宿主命令：/bin/zsh -lc '/usr/bin/touch /private/tmp/demo/proof.txt'",
    "impact": "将在 /private/tmp/demo/proof.txt 创建零字节普通文件",
    "reason": "当前宿主已请求这一条命令的单次决定",
    "risk": "unknown",
    "risk_basis": "操作范围已与当前宿主核对，执行风险需本人判断",
}


def make_trigger(
    *,
    app_id="cli_test_app",
    operator_open_id="ou_owner_1",
    message_id="om_card_1",
    chat_id="oc_dm_1",
    action="approve",
    operation_key="op-key-1",
    token="tok-1",
):
    raw = {
        "schema": "2.0",
        "header": {"app_id": app_id, "event_type": "card.action.trigger"},
        "event": {
            "operator": {"open_id": operator_open_id},
            "token": token,
            "action": {"tag": "button", "value": {"action": action, "operation_key": operation_key}},
            "context": {"open_message_id": message_id, "open_chat_id": chat_id},
        },
    }
    return lark.JSON.unmarshal(json.dumps(raw), P2CardActionTrigger)


def test_build_approval_card_and_consumed_variants():
    card = build_approval_card("op-1", DISCLOSURE)
    assert card["header"]["template"] == "orange"
    actions = [el for el in card["elements"] if el["tag"] == "action"]
    assert len(actions) == 1
    buttons = actions[0]["actions"]
    assert [(b["text"]["content"], b["value"]["action"]) for b in buttons] == [
        ("同意", "approve"),
        ("不同意", "reject"),
    ]

    for state, bg, prefix in [
        ("confirmed", "green-50", "✓ 同意"),
        ("declined", "red-50", "✓ 不同意"),
        ("expired", "grey-50", "已到截止时间"),
    ]:
        consumed = build_consumed_card("协作操作确认", DISCLOSURE, state, operation_key="op-1")
        assert len(consumed["elements"]) == 1
        panel = consumed["elements"][0]
        assert panel["tag"] == "collapsible_panel"
        assert panel["expanded"] is False
        assert panel["background_color"] == bg
        assert panel["header"]["title"]["content"].startswith(prefix)
        assert '"button"' not in json.dumps(consumed, ensure_ascii=False)


def test_card_approve_wakes_waiter_collapses_card_and_blocks_second_click(tmp_path):
    decisions = []
    with Ledger(tmp_path / "ledger.db") as ledger:
        handler = ApprovalCardHandler(
            ledger, "cli_test_app", on_decision=lambda k, d: decisions.append((k, d))
        )
        handler.register_card(
            "op-key-1",
            chat_id="oc_dm_1",
            message_id="om_card_1",
            expected_user="ou_owner_1",
            disclosure=DISCLOSURE,
        )

        waited = []
        worker = threading.Thread(target=lambda: waited.append(handler.wait_decision("op-key-1", timeout=5)))
        worker.start()
        time.sleep(0.05)

        resp = handler.handle_trigger(make_trigger(action="approve"))
        worker.join(timeout=2)

        assert waited == ["confirmed"]
        assert decisions == [("op-key-1", "confirmed")]
        assert handler.get("op-key-1")["state"] == "confirmed"
        marshaled = json.loads(lark.JSON.marshal(resp))
        assert marshaled["toast"]["type"] == "success"
        assert marshaled["card"]["type"] == "raw"
        assert marshaled["card"]["data"]["elements"][0]["background_color"] == "green-50"

        # Second opposite click cannot overwrite the immutable first decision.
        second = handler.handle_trigger(make_trigger(action="reject"))
        assert handler.get("op-key-1")["state"] == "confirmed"
        assert len(decisions) == 1
        second_json = json.loads(lark.JSON.marshal(second))
        assert second_json["toast"]["type"] == "info"
        assert second_json["card"]["data"]["elements"][0]["background_color"] == "green-50"


def test_card_reject_records_declined_and_returns_red_collapsed_panel(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        handler.register_card(
            "op-key-2",
            chat_id="oc_dm_1",
            message_id="om_card_2",
            expected_user="ou_owner_1",
            disclosure=DISCLOSURE,
        )
        resp = handler.handle_trigger(
            make_trigger(message_id="om_card_2", operation_key="op-key-2", action="reject")
        )
        assert handler.get("op-key-2")["state"] == "declined"
        marshaled = json.loads(lark.JSON.marshal(resp))
        assert marshaled["card"]["data"]["elements"][0]["background_color"] == "red-50"


@pytest.mark.parametrize(
    "overrides",
    [
        {"operator_open_id": "ou_other_user"},
        {"app_id": "cli_other_app"},
        {"chat_id": "oc_other_chat"},
        {"operation_key": "op-other"},
        {"action": "approve_always"},
    ],
)
def test_unauthorized_or_mismatched_card_click_is_refused_without_mutating_state(tmp_path, overrides):
    with Ledger(tmp_path / "ledger.db") as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        handler.register_card(
            "op-key-1",
            chat_id="oc_dm_1",
            message_id="om_card_1",
            expected_user="ou_owner_1",
            disclosure=DISCLOSURE,
        )
        resp = handler.handle_trigger(make_trigger(**overrides))
        assert handler.get("op-key-1")["state"] == "pending"
        marshaled = json.loads(lark.JSON.marshal(resp))
        assert marshaled["toast"]["type"] in {"warning", "error"}
        assert marshaled.get("card") is None


def test_human_business_deadline_refuses_late_approval(tmp_path):
    from approval_recovery_fixtures import make_deadline_host, seed_human_deadline
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    with runtime:
        deadline = seed_human_deadline(handler, tmp_path, operation_key=intent.operation_key,
                                      message_id="om_card_1", at=time.time() - 1)
        handler.register_card(intent.operation_key, chat_id="oc_dm_1", message_id="om_card_1",
            expected_user="ou_owner_1", disclosure=json.loads(intent.disclosure_json),
            title=intent.title, business_deadline=deadline)
        resp = handler.handle_trigger(make_trigger(action="approve"))
        assert handler.get(intent.operation_key)["state"] == "expired"
        marshaled = json.loads(lark.JSON.marshal(resp))
        assert marshaled["toast"]["type"] == "warning"
        assert "截止时间" in marshaled["toast"]["content"]
        assert marshaled["card"]["data"]["elements"][0]["background_color"] == "grey-50"


def test_legacy_raw_deadline_does_not_expire_pending_card(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        handler.register_card("op-key-1", chat_id="oc_dm_1", message_id="om_card_1",
            expected_user="ou_owner_1", disclosure=DISCLOSURE, deadline=time.time() - 1)
        assert not handler.expire("op-key-1", now=time.time() + 86400)
        assert handler.get("op-key-1")["state"] == "pending"
        handler.handle_trigger(make_trigger())
        assert handler.get("op-key-1")["state"] == "confirmed"


def test_card_click_does_not_overwrite_existing_text_reply_decision(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        with ledger.transaction():
            ledger.db.execute(
                "CREATE TABLE decision_channel_decisions (key TEXT PRIMARY KEY, decision TEXT NOT NULL)"
            )
            ledger.db.execute(
                "INSERT INTO decision_channel_decisions VALUES ('op-shared', 'declined')"
            )
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        handler.register_card(
            "op-shared",
            chat_id="oc_dm_1",
            message_id="om_card_shared",
            expected_user="ou_owner_1",
            disclosure=DISCLOSURE,
        )
        resp = handler.handle_trigger(
            make_trigger(message_id="om_card_shared", operation_key="op-shared", action="approve")
        )
        assert handler.get("op-shared")["state"] == "declined"
        marshaled = json.loads(lark.JSON.marshal(resp))
        assert marshaled["card"]["data"]["elements"][0]["background_color"] == "red-50"


def test_card_sender_builds_interactive_request_and_registers_binding(tmp_path):
    sent = []

    def create(request):
        sent.append(request)
        return SimpleNamespace(
            success=lambda: True,
            code=0,
            msg="ok",
            data=SimpleNamespace(message_id="om_sent_card_1", chat_id="oc_dm_9"),
        )

    fake_client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create))))
    with Ledger(tmp_path / "ledger.db") as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        sender = FeishuApprovalCardSender("cli_test_app", fake_client, handler)
        from dataclasses import replace
        from approval_recovery_fixtures import make_intent
        intent = replace(make_intent(tmp_path, operation_key="op-send-1"),
                         title="协作操作确认", disclosure_json=json.dumps(DISCLOSURE))
        handler.store.put_intent(intent)
        row = sender.send_dm(
            "op-send-1",
            user_open_id="ou_owner_1",
            disclosure=DISCLOSURE,
        )
        assert len(sent) == 1
        assert sent[0].receive_id_type == "open_id"
        assert sent[0].request_body.msg_type == "interactive"
        assert row["message_id"] == "om_sent_card_1"
        assert row["chat_id"] == "oc_dm_9"
        assert row["state"] == "pending"


def test_receiver_registers_card_action_callback(tmp_path):
    captured = {}

    class FakeWSClient:
        def __init__(self, app_id, secret, *, event_handler, log_level):
            captured["handler"] = event_handler
            self._conn = object()
            self._auto_reconnect = True

        async def _connect(self):
            return None

        async def _ping_loop(self):
            import asyncio
            await asyncio.Future()

        async def _disconnect(self):
            return None

    with FeishuReceiver(
        "cli_test_app",
        "secret",
        lambda data: None,
        factory=FakeWSClient,
        lease_dir=tmp_path,
        on_card_action=lambda event: event,
    ) as receiver:
        assert receiver.connected.wait(timeout=2)
        assert "p2.card.action.trigger" in captured["handler"]._callback_processor_map


def test_receiver_marks_failed_when_ping_loop_exits_cleanly(tmp_path):
    """Guard v0.2.0.5 invariant: a cleanly exiting `_ping_loop` MUST trip `failed`."""

    class EarlyExitPingWSClient:
        def __init__(self, app_id, secret, *, event_handler, log_level):
            self._conn = object()
            self._auto_reconnect = True

        async def _connect(self):
            return None

        async def _ping_loop(self):
            return None  # Exits cleanly immediately -> must be treated as failure

        async def _disconnect(self):
            return None

    with FeishuReceiver(
        "cli_test_app",
        "secret",
        lambda data: None,
        factory=EarlyExitPingWSClient,
        lease_dir=tmp_path,
    ) as receiver:
        assert receiver.failed.wait(timeout=3)
        snap = receiver.health_snapshot()
        assert snap["failed"] is True
        assert "_ping_loop" in str(snap.get("last_error") or "")


def test_no_timeout_card_waits_until_clicked_or_closed(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        row = handler.register_card(
            "op-forever-1",
            chat_id="oc_dm_1",
            message_id="om_card_forever_1",
            expected_user="ou_owner_1",
            disclosure=DISCLOSURE,
            deadline=None,
        )
        assert row["deadline"] == 0.0

        waited = []
        t = threading.Thread(target=lambda: waited.append(handler.wait_decision("op-forever-1", timeout=None)))
        t.start()
        time.sleep(0.1)
        assert waited == []
        handler.handle_trigger(
            make_trigger(message_id="om_card_forever_1", operation_key="op-forever-1", action="approve")
        )
        t.join(timeout=2)
        assert waited == ["confirmed"]

        # close() unblocks indefinite waiter immediately.
        handler.register_card(
            "op-close-1",
            chat_id="oc_dm_1",
            message_id="om_card_close_1",
            expected_user="ou_owner_1",
            disclosure=DISCLOSURE,
            deadline=None,
        )
        waited2 = []
        t2 = threading.Thread(target=lambda: waited2.append(handler.wait_decision("op-close-1", timeout=None)))
        t2.start()
        time.sleep(0.05)
        handler.close()
        t2.join(timeout=2)
        assert waited2 == [None]


def test_pending_cards_load_without_patch_or_expiration_and_accept_original_click(tmp_path):
    path = tmp_path / "ledger.db"
    with Ledger(path) as ledger:
        ApprovalCardHandler(ledger, "cli_test_app").register_card("op-key-1", chat_id="oc_dm_1",
            message_id="om_card_1", expected_user="ou_owner_1", disclosure=DISCLOSURE)
    with Ledger(path) as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        patched = []
        assert len(handler.load_pending()) == 1
        assert len(handler.recover_orphaned_pending(lambda row: patched.append(row))) == 1
        assert patched == []
        assert not handler.expire("op-key-1", now=time.time() + 86400)
        handler.handle_trigger(make_trigger())
        assert handler.get("op-key-1")["state"] == "confirmed"
