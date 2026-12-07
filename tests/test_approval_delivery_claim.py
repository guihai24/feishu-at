"""Real authenticated host facts and SQLite delivery ownership; no native writer proof."""
from dataclasses import FrozenInstanceError, replace
import json
import threading

import pytest

from approval_recovery_fixtures import human_event, make_intent, seed_intent, send_host_card
from collab_probe.approval_state import ApprovalStore, canonical_operation
from collab_probe.ledger import Ledger
from test_approval_card import make_trigger


def delivery_host(tmp_path, *, decision="confirmed", grant=False, deadline=None, native_session="thread_1",
                   acp=False, permission_params=None):
    from collab_probe.approval_card import ApprovalCardHandler
    from collab_probe.root_ingress import RootIngress
    from collab_probe.runtime import Runtime
    from collab_probe.roster import Endpoint
    from test_runtime import Engine, Sender
    runtime = Runtime(Endpoint("codex", "cli_test_app", "oc_team_1", {"codex": "ou_bot_1"}),
                      tmp_path / "host", Engine(), Sender())
    assert RootIngress(runtime, {"ou_owner_1"}).ingest(human_event()) == "root"
    ledger = runtime.ledger
    task = ledger.jobs()[0]["task"]
    original = make_intent(tmp_path)
    intent = replace(original, binding=replace(original.binding, task_id=task, root_id=task,
                     engine_session=native_session), task_grant_allowed=grant,
                     request_id_json=json.dumps({"type": "int", "value": 1}))
    if acp:
        boundary = json.loads(intent.binding.boundary_json)
        boundary["execution_identity"]["engine"] = "acp"
        binding = replace(intent.binding, engine_kind="acp", boundary_json=json.dumps(boundary, sort_keys=True))
        params = acp_permission_params() if permission_params is None else permission_params
        canonical, digest = canonical_operation("session/request_permission", params,
            cwd=binding.cwd, boundary_json=binding.boundary_json)
        intent = replace(intent, binding=binding, operation_type="acp", canonical_json=canonical,
            operation_digest=digest, position_json=json.dumps({"method": "session/request_permission", "params": params}))
    assert ledger.claim_job(task, intent.binding.attempt)
    ledger.record_job_started(task, intent.binding.attempt, "host_session_1")
    ledger.record_execution_session(task, intent.binding.attempt, native_session, None if acp else "turn_1")
    store = ApprovalStore(ledger)
    store.put_intent(intent)
    handler = ApprovalCardHandler(ledger, intent.binding.app_id, store=store)
    if deadline is not None:
        assert runtime.record_human_deadline(task, deadline)
    send_host_card(handler, intent, grant=grant, business_deadline=deadline)
    if decision:
        handler.handle_trigger(make_trigger(action="reject" if decision == "declined" else "approve_task" if grant else "approve"))
        assert handler.get(intent.operation_key)["state"] == decision
    return runtime, handler, store, intent


def claim(store, intent, owner="owner-a", **changes):
    params = dict(binding=intent.binding, operation_digest=intent.operation_digest,
                  position_json=intent.position_json, request_id_json=intent.request_id_json, owner_claim=owner)
    params.update(changes)
    return store.claim_delivery(intent.operation_key, **params)


def audits(store, operation_key):
    with store.ledger.transaction():
        return [dict(row) for row in store.ledger.db.execute("SELECT * FROM approval_audit WHERE operation_key=?", (operation_key,))]


def test_confirmed_operation_has_one_delivery_owner(tmp_path):
    runtime, handler, sa, intent = delivery_host(tmp_path)
    try:
        with Ledger(tmp_path / "host" / "ledger.sqlite3") as other:
            sb = ApprovalStore(other)
            assert claim(sa, intent)
            assert not claim(sb, intent, "owner-b")
            assert not sb.finish_delivery(intent.operation_key, owner_claim="owner-b")
            assert sa.finish_delivery(intent.operation_key, owner_claim="owner-a")
            assert not sa.finish_delivery(intent.operation_key, owner_claim="owner-a")
            assert not claim(sb, intent, "owner-b")
            handler.handle_trigger(make_trigger(token="after_delivered"))
            sb.recover_interrupted(intent.binding.app_id)
            assert sb.delivery(intent.operation_key)["state"] == "delivered"
    finally:
        runtime.close()


@pytest.mark.parametrize("field,value", [
    ("attempt", "new-attempt"), ("process_key", "new-process"), ("engine_session", "new-session"),
    ("generation", 1), ("generation", True), ("engine_kind", "acp"), ("app_id", "cli_other"),
    ("origin_chat_id", "oc_other"), ("root_id", "other-root"), ("task_id", "other-task"),
    ("expected_user", "ou_other"), ("cwd", "/private/tmp/other"),
    ("boundary_json", '{"workspace":"/private/tmp/other","strict_workspace_fence":true,"execution_identity":{"user":"other"}}'),
])
def test_changed_binding_cannot_claim(tmp_path, field, value):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        assert not claim(store, intent, binding=replace(intent.binding, **{field: value}))
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        assert any(a["kind"] == "blocked" for a in audits(store, intent.operation_key))
    finally:
        runtime.close()


@pytest.mark.parametrize("changes", [
    {"operation_digest": "0" * 64}, {"position_json": '{"method":"item/commandExecution/requestApproval","params":{"command":"other"}}'},
    {"request_id_json": '{"type":"str","value":"1"}'}, {"request_id_json": '{"type":"int","value":true}'},
    {"position_json": '{"params":{"command":"echo ok > proof.txt"}}'}, {"binding": {}}, {"owner_claim": ""},
])
def test_incomplete_or_different_request_cannot_claim(tmp_path, changes):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        assert not claim(store, intent, **changes)
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
    finally:
        runtime.close()


@pytest.mark.parametrize("missing", ["guard", "source", "execution", "session", "canonical", "card", "text_reconciled", "native_owner"])
def test_missing_persistent_evidence_blocks_delivery(tmp_path, missing):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        with store.ledger.transaction():
            if missing == "canonical":
                store.ledger.db.execute("UPDATE approval_intents SET canonical_json='{}' WHERE operation_key=?", (intent.operation_key,))
            elif missing == "card":
                store.ledger.db.execute("UPDATE approval_card_sends SET state='unknown' WHERE operation_key=?", (intent.operation_key,))
            elif missing == "text_reconciled":
                store._audit(intent.operation_key, "text-first", "reconciled_decision", "ou_owner_1", "blocked_shared_text_reconciliation")
            elif missing == "native_owner":
                store.ledger.db.execute("UPDATE native_session_claims SET confirmed=0")
            else:
                table = {"guard": "approval_task_guards", "source": "approval_human_sources", "execution": "executions", "session": "execution_sessions"}[missing]
                store.ledger.db.execute("DELETE FROM " + table)
        assert not claim(store, intent)
        assert any(a["kind"] == "blocked" for a in audits(store, intent.operation_key))
    finally:
        runtime.close()


def test_fixture_without_authenticated_execution_cannot_claim(tmp_path):
    with Ledger(tmp_path / "db") as ledger:
        store = ApprovalStore(ledger)
        intent = make_intent(tmp_path)
        seed_intent(store, intent)
        store.record_decision(intent.operation_key, decision="confirmed", actor="ou_owner_1", event_key="click")
        assert not claim(store, intent)


@pytest.mark.parametrize("decision", [None, "declined", "confirmed"])
def test_decision_and_card_send_are_separate_from_claim(tmp_path, decision):
    runtime, _, store, intent = delivery_host(tmp_path, decision=decision)
    try:
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        assert claim(store, intent) is bool(decision)
        if decision:
            from collab_probe.approval_state import ApprovalResolution
            with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
                assert isinstance(resolution, ApprovalResolution)
                assert resolution.decision == decision
                assert resolution.wire_result == {"decision": "accept" if decision == "confirmed" else "decline"}
                assert resolution.request_id_json == intent.request_id_json
                with pytest.raises(FrozenInstanceError):
                    resolution.decision = "confirmed"
    finally:
        runtime.close()


def test_lost_owner_recovery_is_explicit_and_unknown_is_not_retryable(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        assert claim(store, intent)
        with Ledger(tmp_path / "host" / "ledger.sqlite3") as ledger:
            other = ApprovalStore(ledger)
            other.recover_interrupted(intent.binding.app_id)
            assert other.delivery(intent.operation_key)["state"] == "attempting"
            assert other._recover_interrupted_deliveries("cli_other", lost_owner_claims={"owner-a"}) == []
            assert other._recover_interrupted_deliveries(intent.binding.app_id, lost_owner_claims={"owner-b"}) == []
            recovered = other._recover_interrupted_deliveries(intent.binding.app_id, lost_owner_claims={"owner-a"})
            assert recovered[0]["state"] == "unknown"
            assert recovered[0]["owner_claim"] == "owner-a"
            assert recovered[0]["process_key"] == "process_1"
            assert not claim(other, intent, "owner-b")
            assert not other.finish_delivery(intent.operation_key, owner_claim="owner-a")
            assert other.intent(intent.operation_key)["operation_digest"] == intent.operation_digest
            assert other.ledger.db.execute("SELECT state FROM approval_cards").fetchone()[0] == "confirmed"
    finally:
        runtime.close()


def test_unknown_delivery_preserves_owner_and_refuses_wrong_owner(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        assert claim(store, intent)
        assert not store.unknown_delivery(intent.operation_key, owner_claim="other", evidence_code="writer_exception")
        assert store.unknown_delivery(intent.operation_key, owner_claim="owner-a", evidence_code="writer_exception")
        assert store.delivery(intent.operation_key)["state"] == "unknown"
        assert store.delivery(intent.operation_key)["request_id_json"] == intent.request_id_json
        assert not claim(store, intent)
    finally:
        runtime.close()


@pytest.mark.parametrize("mismatch", ["native_turn", "request_thread"])
def test_original_request_position_requires_matching_persistent_session(tmp_path, mismatch):
    runtime, _, store, intent = delivery_host(tmp_path, native_session="other-thread" if mismatch == "request_thread" else "thread_1")
    try:
        if mismatch == "native_turn":
            with store.ledger.transaction():
                store.ledger.db.execute("UPDATE execution_sessions SET native_turn='other-turn'")
        assert not claim(store, intent)
    finally:
        runtime.close()


def test_final_writer_gate_rechecks_original_claim_identity(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        assert claim(store, intent)
        with store.ledger.transaction():
            store.ledger.db.execute("UPDATE approval_deliveries SET request_id_json=?", ('{"type":"str","value":"1"}',))
        with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
            assert resolution is None
    finally:
        runtime.close()


def test_unknown_writer_exception_never_retries_or_finishes(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        assert claim(store, intent)
        with pytest.raises(OSError):
            with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
                assert resolution is not None
                raise OSError("unverified partial write")
        assert store.delivery(intent.operation_key)["state"] == "unknown"
        assert not claim(store, intent, "owner-b")
        assert not store.finish_delivery(intent.operation_key, owner_claim="owner-a")
    finally:
        runtime.close()


def test_writer_gate_wrong_owner_or_reentry_never_produces_response(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        assert claim(store, intent)
        with store._delivery_writer_gate(intent.operation_key, owner_claim="other") as resolution:
            assert resolution is None
        with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
            assert resolution is not None
        with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
            assert resolution is None
    finally:
        runtime.close()


def test_simultaneous_claims_have_exactly_one_sqlite_owner(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    barrier, owners, errors = threading.Barrier(2), [], []
    try:
        with Ledger(tmp_path / "host" / "ledger.sqlite3") as ledger:
            other = ApprovalStore(ledger)
            def acquire(candidate, owner):
                try:
                    barrier.wait(timeout=3)
                    if claim(candidate, intent, owner):
                        owners.append(owner)
                except BaseException as error:
                    errors.append(error)
            threads = [threading.Thread(target=acquire, args=(store, "a")),
                       threading.Thread(target=acquire, args=(other, "b"))]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(4)
                assert not thread.is_alive()
            assert errors == []
            assert len(owners) == 1
            assert store.delivery(intent.operation_key)["owner_claim"] == owners[0]
    finally:
        runtime.close()


@pytest.mark.parametrize("table,column", [("approval_cards", "disclosure"), ("jobs", "payload")])
def test_corrupt_persistent_evidence_returns_blocked_without_claim(tmp_path, table, column):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        with store.ledger.transaction():
            store.ledger.db.execute("UPDATE " + table + " SET " + column + "='invalid-json'")
        assert not claim(store, intent)
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        assert any(a["kind"] == "blocked" for a in audits(store, intent.operation_key))
    finally:
        runtime.close()


def test_corrupt_evidence_after_claim_cannot_produce_wire_resolution(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path)
    try:
        assert claim(store, intent)
        with store.ledger.transaction():
            store.ledger.db.execute("UPDATE approval_cards SET disclosure='invalid-json'")
        with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
            assert resolution is None
        assert any(a["kind"] == "blocked" for a in audits(store, intent.operation_key))
    finally:
        runtime.close()


def acp_permission_params():
    return {"sessionId": "thread_1", "toolCall": {
        "toolCallId": "tool_call_1", "kind": "execute", "title": "write proof", "status": "pending",
        "rawInput": {"command": "echo ok > proof.txt"}}, "options": [
            {"kind": "allow_always", "optionId": "permanent-allow", "name": "Always allow"},
            {"kind": "reject_always", "optionId": "permanent-reject", "name": "Always reject"},
            {"kind": "allow_once", "optionId": "original-allow-id", "name": "Allow once"},
            {"kind": "reject_once", "optionId": "original-reject-id", "name": "Reject once"}]}


@pytest.mark.parametrize("decision,option_id", [
    ("confirmed", "original-allow-id"), ("declined", "original-reject-id")])
def test_original_resident_acp_delivers_exact_once_option_without_cold_eligibility(tmp_path, decision, option_id):
    runtime, _, store, intent = delivery_host(tmp_path, acp=True, decision=decision)
    try:
        assert store.intent(intent.operation_key)["recovery_eligibility"] == "unverifiable_operation"
        assert store.ledger.execution_session(intent.binding.task_id)["native_turn"] is None
        assert claim(store, intent)
        with Ledger(tmp_path / "host" / "ledger.sqlite3") as ledger:
            assert not claim(ApprovalStore(ledger), intent, "owner-b")
        with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
            assert resolution is not None
            assert resolution.decision == decision
            assert resolution.wire_result == {"outcome": {"outcome": "selected", "optionId": option_id}}
            assert resolution.position_json == intent.position_json
            assert resolution.request_id_json == '{"type": "int", "value": 1}'
        assert store.finish_delivery(intent.operation_key, owner_claim="owner-a")
        assert not claim(store, intent, "owner-b")
    finally:
        runtime.close()


@pytest.mark.parametrize("field,value", [
    ("process_key", "cold-process"), ("engine_session", "cold-session"),
    ("attempt", "cold-attempt"), ("generation", 1), ("engine_kind", "unknown")])
def test_acp_cold_or_different_binding_never_reuses_original_request(tmp_path, field, value):
    runtime, _, store, intent = delivery_host(tmp_path, acp=True)
    try:
        assert not claim(store, intent, binding=replace(intent.binding, **{field: value}))
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        assert any(a["kind"] == "blocked" for a in audits(store, intent.operation_key))
    finally:
        runtime.close()


def test_acp_changed_typed_request_id_cannot_claim_or_write(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path, acp=True)
    try:
        assert not claim(store, intent, request_id_json='{"type":"str","value":"1"}')
        assert claim(store, intent)
        with store.ledger.transaction():
            store.ledger.db.execute("UPDATE approval_deliveries SET request_id_json=?", ('{"type":"str","value":"1"}',))
        with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
            assert resolution is None
    finally:
        runtime.close()


def test_acp_lost_original_owner_is_unknown_and_cannot_cold_recover(tmp_path):
    runtime, _, store, intent = delivery_host(tmp_path, acp=True)
    try:
        assert claim(store, intent)
        with Ledger(tmp_path / "host" / "ledger.sqlite3") as ledger:
            other = ApprovalStore(ledger)
            assert other.recover_interrupted(intent.binding.app_id)[0]["state"] == "attempting"
            assert other._recover_interrupted_deliveries(intent.binding.app_id,
                lost_owner_claims={"owner-a"})[0]["state"] == "unknown"
            assert not claim(other, intent, "cold-owner")
            with other._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
                assert resolution is None
            assert other.intent(intent.operation_key)["recovery_eligibility"] == "unverifiable_operation"
            assert other.delivery(intent.operation_key)["request_id_json"] == intent.request_id_json
    finally:
        runtime.close()


@pytest.mark.parametrize("missing", ["guard", "source", "execution", "session", "native_owner"])
def test_acp_missing_authenticated_persistent_evidence_stays_blocked(tmp_path, missing):
    runtime, _, store, intent = delivery_host(tmp_path, acp=True)
    try:
        with store.ledger.transaction():
            table = {"guard": "approval_task_guards", "source": "approval_human_sources", "execution": "executions",
                     "session": "execution_sessions", "native_owner": "native_session_claims"}[missing]
            store.ledger.db.execute("DELETE FROM " + table)
        assert not claim(store, intent)
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
    finally:
        runtime.close()


@pytest.mark.parametrize("missing", ["sessionId", "toolCall", "toolCallId", "rawInput", "options"])
def test_acp_incomplete_original_snapshot_stays_blocked(tmp_path, missing):
    params = acp_permission_params()
    del (params["toolCall"] if missing in {"toolCallId", "rawInput"} else params)[missing]
    runtime, _, store, intent = delivery_host(tmp_path, acp=True, permission_params=params)
    try:
        assert not claim(store, intent)
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
    finally:
        runtime.close()


@pytest.mark.parametrize("changed", ["request_session", "persistent_session"])
def test_acp_session_position_must_match_original_persistent_native_session(tmp_path, changed):
    params = acp_permission_params()
    if changed == "request_session":
        params["sessionId"] = "other-session"
    runtime, _, store, intent = delivery_host(tmp_path, acp=True, permission_params=params)
    try:
        if changed == "persistent_session":
            with store.ledger.transaction():
                store.ledger.db.execute("UPDATE execution_sessions SET native_session='other-session'")
        assert not claim(store, intent)
    finally:
        runtime.close()


@pytest.mark.parametrize("decision", ["confirmed", "declined"])
@pytest.mark.parametrize("invalid", ["missing_allow", "missing_reject", "duplicate_allow", "duplicate_reject",
    "duplicate_id", "non_string_id", "session_fallback", "malformed"])
def test_acp_missing_or_ambiguous_once_options_never_authorize_delivery(tmp_path, decision, invalid):
    params = acp_permission_params()
    options = params["options"]
    if invalid in {"missing_allow", "missing_reject"}:
        options.pop(2 if invalid == "missing_allow" else 3)
    elif invalid in {"duplicate_allow", "duplicate_reject"}:
        options.append({"kind": "allow_once" if invalid == "duplicate_allow" else "reject_once", "optionId": "other-id"})
    elif invalid == "duplicate_id":
        options[0]["optionId"] = options[2]["optionId"]
    elif invalid == "non_string_id":
        options[2]["optionId"] = 1
    elif invalid == "session_fallback":
        options[2]["kind"] = "allow_session"
    else:
        options.append("allow_once")
    runtime, _, store, intent = delivery_host(tmp_path, acp=True, decision=decision, permission_params=params)
    try:
        assert not claim(store, intent)
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
        with store._delivery_writer_gate(intent.operation_key, owner_claim="owner-a") as resolution:
            assert resolution is None
    finally:
        runtime.close()
