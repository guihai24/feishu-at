"""Cancellation commits, exact writer gate and consistent lock order; no native I/O."""
from contextlib import contextmanager
from dataclasses import replace
import threading
import time

import pytest

from collab_probe.approval_state import ApprovalStore
from collab_probe.ledger import Ledger
from collab_probe.task_lifecycle import BusinessDeadline
from test_approval_delivery_claim import audits, claim, delivery_host
from test_approval_card import make_trigger


def joined(*threads):
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(4)
        assert not thread.is_alive(), "task gate/ledger lock deadlock"


@pytest.mark.parametrize("approval_first", [False, True])
def test_committed_cancel_wins_before_new_claim(tmp_path, approval_first):
    runtime, handler, store, intent = delivery_host(tmp_path, decision=None, grant=True)
    errors = []
    barrier = threading.Barrier(2)
    try:
        with Ledger(tmp_path / "host" / "ledger.sqlite3") as ledger:
            other = ApprovalStore(ledger)
            def cancel():
                try:
                    if approval_first:
                        barrier.wait(timeout=3)
                    assert other.stop_task(intent.binding.task_id, reason="user_cancel")
                    if not approval_first:
                        barrier.wait(timeout=3)
                except BaseException as error:
                    errors.append(error)
            def approve():
                try:
                    if not approval_first:
                        barrier.wait(timeout=3)
                    handler.handle_trigger(make_trigger(action="approve_task"))
                    if approval_first:
                        barrier.wait(timeout=3)
                except BaseException as error:
                    errors.append(error)
            joined(threading.Thread(target=cancel), threading.Thread(target=approve))
            assert errors == []
            assert not claim(store, intent)
            assert not store.has_task_grant(intent.binding)
            assert store.ledger.job(intent.binding.task_id)["state"] == "bound"
            assert store._guard(intent.binding.task_id)["state"] == "terminal"
            assert handler.get(intent.operation_key)["state"] == ("confirmed" if approval_first else "pending")
            handler.handle_trigger(make_trigger(action="approve_task", token="late_after_stop"))
            handler.handle_trigger(make_trigger(action="approve_task", token="late_after_stop"))
            late = [a for a in audits(store, intent.operation_key) if a["kind"] == "late_approval"]
            assert len(late) == (1 if approval_first else 2)
            assert all(a["evidence_code"] == "blocked_terminal_task" for a in late)
            assert store.ledger.db.execute("SELECT count(*) FROM approval_grants WHERE revoked_at IS NULL").fetchone()[0] == 0
    finally:
        runtime.close()


def test_stop_after_claim_before_writer_cannot_write_acceptance(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    output = []
    try:
        assert claim(store, intent)
        with Ledger(tmp_path / "host" / "ledger.sqlite3") as ledger:
            assert ApprovalStore(ledger).stop_task(intent.binding.task_id, reason="user_cancel")
        with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
            if resolution is not None:
                output.append(resolution.wire_result)
        assert output == []
    finally:
        runtime.close()


def test_stop_after_write_authorization_records_unknown_stop_pending(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        assert claim(store, intent)
        with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
            assert resolution is not None
            assert not store.ledger.db.in_transaction
        assert store.stop_task(intent.binding.task_id, reason="user_cancel")
        row = store.delivery(intent.operation_key)
        assert (row["state"], row["evidence_code"]) == ("unknown", "stop_pending")
        assert not store.finish_delivery(intent.operation_key, owner_claim="owner-a")
    finally:
        runtime.close()


@pytest.mark.parametrize("terminal", ["completed", "failed", "cancelled", "timed_out", "operator_aborted"])
@pytest.mark.parametrize("table", ["jobs", "executions", "roots"])
def test_all_explicit_task_or_root_terminal_facts_block_claim(tmp_path, terminal, table):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        with store.ledger.transaction():
            store.ledger.db.execute("UPDATE " + table + " SET state=? WHERE task=?", (terminal, intent.binding.task_id))
        assert not claim(store, intent)
    finally:
        runtime.close()


def test_operator_root_abort_record_alone_blocks_delivery(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        with store.ledger.transaction():
            store.ledger.db.execute("INSERT INTO root_aborts VALUES (?,?,'utc','operator','{}')", (store.ledger.job(intent.binding.task_id)["scope"], intent.binding.root_id))
        assert not claim(store, intent)
    finally:
        runtime.close()


@pytest.mark.parametrize("linked", [False, True])
def test_peer_or_shared_execution_requires_proven_stop_sync(tmp_path, linked):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        if linked:
            store.ledger.record_peer_link(intent.binding.task_id, root_id=intent.binding.root_id, shared_task_id="shared-task-1",
                source_message_id="om_peer", peer_alias="peer", source_app_id="cli_peer", chat_id="oc_team_1")
        else:
            with store.ledger.transaction():
                store.ledger.db.execute("UPDATE root_channels SET thread_key='peer:oc_team_1:peer'")
        assert not claim(store, intent)
        assert any(a["kind"] == "blocked" and "shared" in a["evidence_code"] for a in audits(store, intent.operation_key))
    finally:
        runtime.close()


def test_no_default_deadline_survives_overnight(tmp_path, monkeypatch):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        monkeypatch.setattr("collab_probe.approval_state.time.time", lambda: time.time_ns() / 1e9 + 86400)
        assert claim(store, intent)
    finally:
        runtime.close()


def test_authenticated_deadline_arrival_blocks_new_claim(tmp_path, monkeypatch):
    at = time.time() + 600
    deadline = BusinessDeadline(at, "cli_test_app", "ou_owner_1", "om_root_1")
    runtime, handler, store, intent = delivery_host(tmp_path, deadline=deadline)
    try:
        monkeypatch.setattr("collab_probe.approval_state.time.time", lambda: at)
        assert not claim(store, intent)
        assert store._guard(intent.binding.task_id)["state"] == "terminal"
        assert handler.get(intent.operation_key)["state"] == "confirmed"
    finally:
        runtime.close()


def test_decline_only_current_operation_does_not_cancel_task_or_grant(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path, grant=True)
    try:
        from approval_recovery_fixtures import send_host_card
        from collab_probe.approval_card import ApprovalCardHandler
        other_intent = replace(intent, operation_key="op-other")
        store.put_intent(other_intent)
        handler = ApprovalCardHandler(store.ledger, intent.binding.app_id)
        from types import SimpleNamespace
        send_host_card(handler, other_intent, create=lambda request: SimpleNamespace(success=lambda: True, code=0, msg="ok",
            data=SimpleNamespace(message_id="om_card_other", chat_id="oc_dm_1")))
        handler.handle_trigger(make_trigger(action="reject", operation_key="op-other", message_id="om_card_other"))
        assert claim(store, other_intent, "decline-owner")
        assert store.has_task_grant(intent.binding)
        assert store._guard(intent.binding.task_id)["state"] == "active"
    finally:
        runtime.close()


@pytest.mark.parametrize("path", ["expire", "wait", "callback", "text"])
def test_handler_never_takes_task_gate_after_ledger_lock(tmp_path, path):
    at = time.time() + 600
    runtime, handler, store, intent = delivery_host(tmp_path, decision=None,
        deadline=BusinessDeadline(at, "cli_test_app", "ou_owner_1", "om_root_1"))
    errors, observed = [], []
    barrier = threading.Barrier(2)
    original_tx, original_expire = store.ledger.transaction, handler.store._expire_card
    first_handler_read = [True]
    @contextmanager
    def transaction_interleave():
        with original_tx():
            if threading.current_thread().name == "handler-entry" and first_handler_read[0]:
                first_handler_read[0] = False
                barrier.wait(timeout=3)
            yield
    def inspect_expiry(operation_key, now):
        observed.append(store._task_gate_owned(intent.binding.task_id))
        return original_expire(operation_key, now)
    store.ledger.transaction, handler.store._expire_card = transaction_interleave, inspect_expiry
    try:
        with Ledger(tmp_path / "host" / "ledger.sqlite3") as other_ledger:
            writer_store = ApprovalStore(other_ledger)
            def writer():
                try:
                    with writer_store._task_gate(intent.binding.task_id):
                        barrier.wait(timeout=3)
                        # The writer needs the same Ledger connection after the
                        # handler starts its first read. Old expiry retained it
                        # while taking stop_task's task lock: a real inversion.
                        with store.ledger.transaction():
                            assert store._guard(intent.binding.task_id)["state"] == "active"
                except BaseException as error:
                    errors.append(error)
            def enter_handler():
                try:
                    if path == "expire":
                        handler.expire(intent.operation_key, now=at)
                    elif path == "wait":
                        handler.wait_decision(intent.operation_key, timeout=0)
                    elif path == "text":
                        handler.handle_text_reply(parent_id="om_card_1", chat_id="oc_dm_1",
                            sender_open_id="ou_owner_1", text="同意")
                    else:
                        handler.handle_trigger(make_trigger())
                except BaseException as error:
                    errors.append(error)
            joined(threading.Thread(target=writer, daemon=True),
                   threading.Thread(target=enter_handler, name="handler-entry", daemon=True))
            assert errors == []
            assert observed and all(observed)
    finally:
        store.ledger.transaction, handler.store._expire_card = original_tx, original_expire
        runtime.close()


def test_same_task_gate_serializes_writer_and_other_store_stop(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    entered, stop_requested = threading.Barrier(2), threading.Barrier(2)
    output, errors = [], []
    try:
        assert claim(store, intent)
        with Ledger(tmp_path / "host" / "ledger.sqlite3") as other_ledger:
            other = ApprovalStore(other_ledger)
            def writer():
                try:
                    with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
                        entered.wait(timeout=3)
                        stop_requested.wait(timeout=3)
                        assert store._guard(intent.binding.task_id)["state"] == "active"
                        output.append(resolution.wire_result)
                except BaseException as error:
                    errors.append(error)
            def stop():
                try:
                    entered.wait(timeout=3)
                    stop_requested.wait(timeout=3)
                    assert other.stop_task(intent.binding.task_id, reason="user_cancel")
                except BaseException as error:
                    errors.append(error)
            joined(threading.Thread(target=writer), threading.Thread(target=stop))
            assert errors == []
            assert output == [{"decision": "accept"}]
            assert store.delivery(intent.operation_key)["state"] == "unknown"
            assert store.delivery(intent.operation_key)["evidence_code"] == "stop_pending"
    finally:
        runtime.close()


def test_late_distinct_card_callback_audit_does_not_notify_or_restore_grant(tmp_path):
    runtime, handler, store, intent = delivery_host(tmp_path, grant=True)
    notified = []
    handler.on_decision = lambda *args: notified.append(args)
    try:
        assert store.stop_task(intent.binding.task_id, reason="user_cancel")
        handler.handle_trigger(make_trigger(action="approve_task", token="late-one"))
        handler.handle_trigger(make_trigger(action="approve_task", token="late-one"))
        handler.handle_trigger(make_trigger(action="reject", token="late-two"))
        assert notified == []
        assert handler.get(intent.operation_key)["state"] == "confirmed"
        assert not store.has_task_grant(intent.binding)
        assert len([a for a in audits(store, intent.operation_key) if a["kind"] == "late_approval"]) == 1
        assert len([a for a in audits(store, intent.operation_key) if a["kind"] == "late_decision"]) == 1
    finally:
        runtime.close()
