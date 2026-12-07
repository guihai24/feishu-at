import json
import threading
from dataclasses import replace

import pytest

from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.approval_state import ApprovalStore
from collab_probe.ledger import Ledger
from approval_recovery_fixtures import make_intent, seed_intent, make_deadline_host, send_host_card
from test_approval_card import make_trigger


def test_original_card_decision_survives_reopen_and_duplicate(tmp_path):
    path = tmp_path / "ledger.db"
    with Ledger(path) as ledger:
        store = ApprovalStore(ledger)
        seed_intent(store, make_intent(tmp_path))
    with Ledger(path) as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        patched = []
        handler.recover_orphaned_pending(lambda row: patched.append(row))
        assert handler.get("op-key-1")["state"] == "pending"
        assert patched == []
        handler.handle_trigger(make_trigger(action="approve"))
        handler.handle_trigger(make_trigger(action="reject", token="duplicate"))
        assert handler.get("op-key-1")["state"] == "confirmed"
        assert ApprovalStore(ledger).delivery("op-key-1")["state"] == "not_sent"
    with Ledger(path) as ledger:
        assert ApprovalCardHandler(ledger, "cli_test_app").get("op-key-1")["state"] == "confirmed"


@pytest.mark.parametrize("overrides", [{"operator_open_id": "ou_wrong"}, {"app_id": "cli_wrong"},
    {"app_id": ""}, {"chat_id": "oc_wrong"}, {"message_id": "om_wrong"},
    {"operation_key": "wrong"}, {"action": "approve_always"}, {"action": "approve_task"}])
def test_reopen_authentication_matrix_cannot_change_decision_grant_or_delivery(tmp_path, overrides):
    path = tmp_path / "ledger.db"
    with Ledger(path) as ledger:
        seed_intent(ApprovalStore(ledger), make_intent(tmp_path))
    with Ledger(path) as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        handler.handle_trigger(make_trigger(**overrides))
        assert handler.get("op-key-1")["state"] == "pending"
        assert ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 0
        assert ApprovalStore(ledger).delivery("op-key-1")["state"] == "not_sent"


def test_text_and_click_race_records_only_one_decision_and_notification(tmp_path):
    runtime, handler, store, intent, _ = make_deadline_host(tmp_path)
    with runtime:
        send_host_card(handler, intent)
        seen = []
        handler.on_decision = lambda *args: seen.append(args)
        barrier = threading.Barrier(3)
        def click():
            barrier.wait()
            handler.handle_trigger(make_trigger())
        def reply():
            barrier.wait()
            handler.handle_text_reply(parent_id="om_card_1", chat_id="oc_dm_1", sender_open_id="ou_owner_1", text="不同意")
        threads = [threading.Thread(target=click), threading.Thread(target=reply)]
        for thread in threads: thread.start()
        barrier.wait()
        for thread in threads: thread.join(2)
        assert len(seen) == 1
        assert handler.get(intent.operation_key)["state"] == seen[0][1]
        assert store.delivery(intent.operation_key)["state"] == "not_sent"


def test_legacy_decision_is_retained_but_missing_guard_is_blocked(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        handler.register_card("op-key-1", chat_id="oc_dm_1", message_id="om_card_1", expected_user="ou_owner_1",
            disclosure={"purpose": "p", "impact": "i", "risk": "medium"})
        handler.handle_trigger(make_trigger())
        assert handler.get("op-key-1")["state"] == "confirmed"
        assert ledger.db.execute("SELECT evidence_code FROM approval_audit WHERE kind='decision'").fetchone()[0] == "blocked_missing_task_guard"
        assert not handler.was_task_granted("op-key-1")


def test_terminal_task_late_decision_only_audits_and_revokes_grant(tmp_path):
    runtime, handler, store, intent, _ = make_deadline_host(tmp_path, grant_allowed=True)
    with runtime:
        send_host_card(handler, intent, grant=True)
        assert store.stop_task(intent.binding.task_id, reason="user_cancel")
        seen = []
        handler.on_decision = lambda *args: seen.append(args)
        handler.handle_trigger(make_trigger(action="approve_task"))
        assert handler.get(intent.operation_key)["state"] == "pending"
        assert not store.has_task_grant(intent.binding)
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        assert seen == []
        assert ledger_state(store, intent.binding.task_id) == "terminal"


def ledger_state(store, task):
    return store.ledger.db.execute("SELECT state FROM approval_task_guards WHERE task_id=?", (task,)).fetchone()[0]


def test_callback_token_is_scoped_to_original_card_not_other_card(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        for operation_key, message_id in [("op-key-1", "om_card_1"), ("op-key-2", "om_card_2")]:
            handler.register_card(operation_key, chat_id="oc_dm_1", message_id=message_id,
                expected_user="ou_owner_1", disclosure={"purpose": "p", "impact": "i"})
            handler.handle_trigger(make_trigger(operation_key=operation_key, message_id=message_id))
            assert handler.get(operation_key)["state"] == "confirmed"


def test_unknown_operation_decision_rejects_cleanly(tmp_path):
    from collab_probe.ledger import LedgerError
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = ApprovalStore(ledger)
        ApprovalCardHandler(ledger, "cli_test_app")
        with pytest.raises(LedgerError):
            store.record_decision("missing", decision="confirmed", actor="ou_owner_1", event_key="evt")


def test_cancel_and_task_approval_race_cannot_leave_executable_grant(tmp_path):
    runtime, handler, store, intent, _ = make_deadline_host(tmp_path, grant_allowed=True)
    with runtime:
        send_host_card(handler, intent, grant=True)
        barrier = threading.Barrier(3)
        errors = []
        def run(action):
            try:
                barrier.wait()
                action()
            except Exception as exc:
                errors.append(exc)
        threads = [threading.Thread(target=run, args=(lambda: handler.handle_trigger(make_trigger(action="approve_task")),)),
                   threading.Thread(target=run, args=(lambda: store.stop_task(intent.binding.task_id, reason="user_cancel"),))]
        for thread in threads: thread.start()
        barrier.wait()
        for thread in threads: thread.join(2)
        assert errors == []
        assert all(not thread.is_alive() for thread in threads)
        assert ledger_state(store, intent.binding.task_id) == "terminal"
        assert not store.has_task_grant(intent.binding)
        assert handler.get(intent.operation_key)["state"] in {"pending", "confirmed"}
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        assert not store.ledger.db.execute("SELECT 1 FROM approval_grants WHERE revoked_at IS NULL").fetchone()
