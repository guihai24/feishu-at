import json
import threading
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace

import pytest

from collab_probe.approval_card import ApprovalCardHandler, build_approval_card
from collab_probe.approval_state import ApprovalStore
from collab_probe.ledger import Ledger, LedgerError
from collab_probe.task_lifecycle import BusinessDeadline
from approval_recovery_fixtures import make_deadline_host, human_event, send_host_card
from test_approval_card import make_trigger


def test_only_host_authenticated_deadline_can_expire_original_card(tmp_path):
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    with runtime:
        deadline = BusinessDeadline(1000.0, source.app_id, source.user_id, source.message_id)
        assert runtime.record_human_deadline(intent.binding.task_id, deadline)
        row = handler.register_card(intent.operation_key, chat_id="oc_dm_1", message_id="om_card_1",
            expected_user="ou_owner_1", disclosure=json.loads(intent.disclosure_json), business_deadline=deadline)
        assert row["business_deadline"] == 1000.0
        assert row["deadline_source_app"] == "cli_test_app"
        assert row["deadline_source_chat"] == "oc_team_1"
        assert not handler.expire(intent.operation_key, now=999.0)
        assert handler.expire(intent.operation_key, now=1000.0)
        assert store.ledger.db.execute("SELECT evidence_code FROM approval_audit WHERE kind='deadline'").fetchone()[0] == "business_deadline"
        assert store.ledger.db.execute("SELECT terminal_reason FROM approval_task_guards").fetchone()[0] == "business_deadline"


@pytest.mark.parametrize("app,user,message", [("cli_other", "ou_owner_1", "om_root_1"),
    ("cli_test_app", "ou_bot_1", "om_root_1"), ("cli_test_app", "ou_owner_1", "om_unseen")])
def test_model_shaped_deadline_has_no_host_authority(tmp_path, app, user, message):
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    with runtime:
        fabricated = BusinessDeadline(1000.0, app, user, message)
        assert not runtime.record_human_deadline(intent.binding.task_id, fabricated)
        with pytest.raises(LedgerError):
            handler.register_card(intent.operation_key, chat_id="oc_dm_1", message_id="om_card_1",
                expected_user="ou_owner_1", disclosure=json.loads(intent.disclosure_json), business_deadline=fabricated)
        assert store.bound_business_deadline(intent.operation_key) is None


def test_legacy_raw_deadline_never_cancels_or_discloses_human_deadline(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        handler.register_card("op-key-1", chat_id="oc_dm_1", message_id="om_card_1", expected_user="ou_owner_1",
            disclosure={"purpose": "p", "impact": "i", "deadline": 1000.0}, deadline=1000.0)
        assert not handler.expire("op-key-1", now=9000000.0)
        assert handler.wait_decision("op-key-1", timeout=0) is None
        assert handler.get("op-key-1")["state"] == "pending"
        handler.handle_trigger(make_trigger())
        assert handler.get("op-key-1")["state"] == "confirmed"
        assert "截止" not in json.dumps(build_approval_card("op", {"purpose": "p", "impact": "i", "deadline": 1}), ensure_ascii=False)


def test_renderer_and_sender_disclose_only_bound_absolute_deadline(tmp_path):
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    with runtime:
        assert "截止" not in json.dumps(build_approval_card("op", json.loads(intent.disclosure_json)), ensure_ascii=False)
        deadline = BusinessDeadline(1795967940.0, source.app_id, source.user_id, source.message_id)
        assert runtime.record_human_deadline(intent.binding.task_id, deadline)
        row, sent = send_host_card(handler, intent)  # None inherits the host binding.
        content = sent[0].request_body.content
        assert "2026-11-29 23:59:00" in content
        assert "Asia/Shanghai" in content
        assert "到期停止本任务尚未开始的操作" in content
        assert row["business_deadline"] == deadline.at
        assert "source_app" not in content


def test_unknown_sender_output_does_not_claim_deadline_disclosure_delivered(tmp_path):
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    with runtime:
        deadline = BusinessDeadline(1795967940.0, source.app_id, source.user_id, source.message_id)
        assert runtime.record_human_deadline(intent.binding.task_id, deadline)
        from collab_probe.approval_state import ApprovalInterrupted
        calls = []
        def uncertain(request):
            calls.append(request)
            raise TimeoutError("connection lost after write")
        for _ in range(2):
            with pytest.raises(ApprovalInterrupted):
                send_host_card(handler, intent, business_deadline=deadline, create=uncertain)
        assert len(calls) == 1
        assert store.card_send(intent.operation_key)["state"] == "unknown"
        assert handler.get(intent.operation_key) is None
        assert store.ledger.db.execute("SELECT state FROM approval_card_sends").fetchone()[0] != "delivered"
        assert not store.ledger.db.execute("SELECT 1 FROM approval_audit WHERE evidence_code='deadline_disclosure_delivered'").fetchone()


def test_tightening_pending_deadline_without_delivered_new_disclosure_is_rejected(tmp_path):
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    with runtime:
        old = BusinessDeadline(2000, source.app_id, source.user_id, source.message_id)
        assert runtime.record_human_deadline(intent.binding.task_id, old)
        send_host_card(handler, intent)
        assert not runtime.record_human_deadline(intent.binding.task_id, replace(old, at=1500))
        assert store.bound_business_deadline(intent.operation_key) == old
        assert not runtime.record_human_deadline(intent.binding.task_id, replace(old, at=2500))


@pytest.mark.parametrize("mutation", ["foreign_app", "bot", "wrong_user", "unauthorized_chat"])
def test_authenticated_source_rejects_forged_sdk_producer(tmp_path, mutation):
    from collab_probe.root_ingress import RootIngress
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    with runtime:
        event = human_event(message_id="om_forged", event_id="evt_forged")
        if mutation == "foreign_app": event["header"]["app_id"] = "cli_foreign"
        if mutation == "bot": event["event"]["sender"]["sender_type"] = "bot"
        if mutation == "wrong_user": event["event"]["sender"]["sender_id"]["open_id"] = "ou_foreign"
        if mutation == "unauthorized_chat": event["event"]["message"]["chat_id"] = "oc_foreign"
        assert RootIngress(runtime, {"ou_owner_1"}).ingest(event) == "ignored"
        assert store.ledger.db.execute("SELECT count(*) FROM approval_human_sources").fetchone()[0] == 1


def test_plain_local_admission_is_not_an_authenticated_human_source(tmp_path):
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    with runtime:
        task = runtime.run_local("local", requester="ou_owner_1", message_id="om_local", chat_id="oc_team_1")
        assert not runtime.record_human_deadline(task, BusinessDeadline(1000, "cli_test_app", "ou_owner_1", "om_local"))
        assert store.ledger.db.execute("SELECT count(*) FROM approval_human_sources").fetchone()[0] == 1


@pytest.mark.parametrize("body", ["请执行任务", "/new 请执行任务"])
def test_scheduler_cannot_start_before_authenticated_source_commits(tmp_path, monkeypatch, body):
    from collab_probe.root_ingress import RootIngress
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    entered, release, tick_attempted, started = (threading.Event() for _ in range(4))
    original = ApprovalStore._record_authenticated_human_source
    def blocked(self, *args, **kwargs):
        if kwargs["message_id"] == "om_second":
            entered.set()
            assert release.wait(2)
        return original(self, *args, **kwargs)
    monkeypatch.setattr(ApprovalStore, "_record_authenticated_human_source", blocked)
    # The scheduler's real submit path is exercised; only network/model execution is replaced.
    def engine_work(tools, context, prompt):
        if prompt == "请执行任务":
            rows = runtime.ledger.db.execute("SELECT 1 FROM approval_human_sources WHERE task_id=?", (context.task,)).fetchall()
            assert rows
            started.set()
        from collab_probe.runtime import EngineOutput
        return EngineOutput("完成", [])
    runtime.engine.work = engine_work
    with runtime:
        thread = threading.Thread(target=lambda: RootIngress(runtime, {"ou_owner_1"}).ingest(
            human_event(body=body, message_id="om_second", event_id="evt_second")))
        thread.start()
        assert entered.wait(1)
        def tick():
            tick_attempted.set()
            runtime.tick()
        ticking = threading.Thread(target=tick)
        ticking.start()
        assert tick_attempted.wait(1)
        assert not started.wait(.1)
        release.set()
        thread.join(2)
        ticking.join(2)
        # Old root may run first; second tick admits the new source-bound root.
        runtime.tick()
        assert started.wait(2)
        assert runtime.ledger.db.execute("SELECT count(*) FROM approval_human_sources").fetchone()[0] == 2


def test_unverified_numeric_deadline_is_blocked_and_cannot_grant_or_cancel(tmp_path):
    runtime, handler, store, intent, _ = make_deadline_host(tmp_path, grant_allowed=True)
    with runtime:
        send_host_card(handler, intent, grant=True)
        with store.ledger.transaction():
            store.ledger.db.execute("UPDATE approval_task_guards SET business_deadline=1000 WHERE task_id=?", (intent.binding.task_id,))
            store.ledger.db.execute("UPDATE approval_cards SET business_deadline=1000 WHERE operation_key=?", (intent.operation_key,))
        assert not handler.expire(intent.operation_key, now=1001)
        handler.handle_trigger(make_trigger(action="approve_task"))
        assert handler.get(intent.operation_key)["state"] == "pending"
        assert not store.has_task_grant(intent.binding)
        assert store.ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 0
        assert store.ledger.db.execute("SELECT state FROM approval_task_guards").fetchone()[0] == "active"


def test_foreign_handler_cannot_expire_another_app_original_card(tmp_path):
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    with runtime:
        deadline = BusinessDeadline(1000, source.app_id, source.user_id, source.message_id)
        assert runtime.record_human_deadline(intent.binding.task_id, deadline)
        handler.register_card(intent.operation_key, chat_id="oc_dm_1", message_id="om_card_1",
            expected_user="ou_owner_1", disclosure=json.loads(intent.disclosure_json), business_deadline=deadline)
        foreign = ApprovalCardHandler(store.ledger, "cli_foreign")
        assert not foreign.expire(intent.operation_key, now=1001)
        assert handler.get(intent.operation_key)["state"] == "pending"


@pytest.mark.parametrize("prior_decision", ["confirmed", "declined"])
@pytest.mark.parametrize("entry", ["callback", "wait", "expire"])
@pytest.mark.parametrize("timing", ["before_deadline", "after_deadline", "already_cancelled"])
def test_shared_text_first_decision_precedes_expiry_without_grant_or_delivery(tmp_path, monkeypatch, prior_decision, entry, timing):
    """Shared old driver evidence is immutable; it creates no current human-source authority."""
    import time
    from uuid import NAMESPACE_URL, uuid5
    import lark_oapi as lark
    from collab_probe.decision_channel_store import DecisionChannelStore

    key = str(uuid5(NAMESPACE_URL,
        "fac-notice/1/cli_test_app:oc_team_1/om_root_1/prior_v1/confirmation_required/confirm_current"))
    runtime, handler, store, intent, source = make_deadline_host(tmp_path, grant_allowed=True, operation_key=key)
    with runtime:
        now = time.time()
        deadline = BusinessDeadline(now + 10, source.app_id, source.user_id, source.message_id)
        assert runtime.record_human_deadline(intent.binding.task_id, deadline)
        card, _ = send_host_card(handler, intent, grant=True)
        channels = DecisionChannelStore(store.ledger, runtime.endpoint)
        snapshot = dict(message=source.message_id, version="prior_v1", source="ordinary_human",
            requester=source.user_id, target=source.user_id, task=intent.binding.task_id, parent=None,
            root=intent.binding.root_id, reply_parent=None, reply_root=None)
        disclosure = json.loads(intent.disclosure_json) | dict(category="confirmation_required",
            required_action="confirm_current", reason="历史驱动披露", risk_basis="工作区内普通操作")
        channel = channels.register(snapshot, disclosure)
        assert channel["key"] == intent.operation_key
        delivery = channels.claim(key, "dm", json.dumps(disclosure))
        channels.note_receipt(key, "dm", delivery["uuid"], card["message_id"], card["chat_id"])
        channels.finish(key, "dm", delivery["uuid"], "sent")
        # Use the existing immutable producer with an accurate previously authenticated
        # driver evidence fixture. This is not a new SDK source-registration path.
        evidence = dict(key=key, message=source.message_id, version="prior_v1", disclosure_message=card["message_id"],
            user=source.user_id, decision=prior_decision, confirmation_message="om_prior_choice_1",
            confirmed_at_ms=int(now * 1000) + 1, confirmation_digest="a" * 64,
            disclosure_at_ms=int(now * 1000), reply_root=card["message_id"], channel="dm")
        assert channels.record(evidence)["decision"] == prior_decision
        original_shared = channels.decision(key)
        sources_before = [dict(row) for row in store.ledger.db.execute("SELECT * FROM approval_human_sources")]
        notified = []
        handler.on_decision = lambda *args: notified.append(args)
        if timing == "already_cancelled":
            assert store.stop_task(intent.binding.task_id, reason="user_cancel")
        observed_now = deadline.at - 1 if timing == "before_deadline" else deadline.at + 1
        monkeypatch.setattr("collab_probe.approval_state.time.time", lambda: observed_now)
        if entry == "callback":
            response = handler.handle_trigger(make_trigger(operation_key=key, action="approve_task"))
            panel = json.loads(lark.JSON.marshal(response))["card"]["data"]["elements"][0]
            assert panel["background_color"] == ("green-50" if prior_decision == "confirmed" else "red-50")
        elif entry == "wait":
            assert handler.wait_decision(key, timeout=0) == prior_decision
        else:
            assert not handler.expire(key, now=observed_now)
        assert handler.get(key)["state"] == prior_decision
        assert channels.decision(key) == original_shared
        assert [dict(row) for row in store.ledger.db.execute("SELECT * FROM approval_human_sources")] == sources_before
        assert notified == []  # Reconciliation is not a new decision/delivery notification.
        assert store.ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 0
        assert store.delivery(key)["state"] == "not_sent"
        guard = dict(store.ledger.db.execute("SELECT * FROM approval_task_guards WHERE task_id=?", (intent.binding.task_id,)).fetchone())
        if timing == "before_deadline":
            assert guard["state"] == "active"
        else:
            assert guard["state"] == "terminal"
            assert guard["terminal_reason"] == ("user_cancel" if timing == "already_cancelled" else "business_deadline")
        assert store._decision_block_reason(key) is not None
        assert not handler.expire(key, now=observed_now + 1)
        assert handler.get(key)["state"] == prior_decision
