"""Durable operation identity through real SQLite and the existing card producer."""
from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
from hashlib import sha256
import json

import pytest

from approval_recovery_fixtures import make_intent, seed_intent
from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.ledger import Ledger, LedgerError


def state_module():
    from collab_probe import approval_state
    return approval_state


def canonical(tmp_path, *, method="item/commandExecution/requestApproval", params=None,
              cwd=None, boundary=None, item_context=None):
    original = make_intent(tmp_path)
    return state_module().canonical_operation(
        method, params if params is not None else {"command": "echo ok > proof.txt", "cwd": original.binding.cwd},
        cwd=cwd or original.binding.cwd, boundary_json=boundary or original.binding.boundary_json,
        item_context=item_context)


def test_intent_is_saved_before_any_card_and_survives_reopen(tmp_path):
    store_type = state_module().ApprovalStore
    path = tmp_path / "ledger.db"
    intent = make_intent(tmp_path)
    with Ledger(path) as ledger:
        store = store_type(ledger)
        assert store.put_intent(intent)["operation_digest"] == intent.operation_digest
        assert ledger.pending_approval_count() == 0
    with Ledger(path) as ledger:
        row = store_type(ledger).intent(intent.operation_key)
        assert row["canonical_json"] == intent.canonical_json
        assert row["process_key"] == "process_1"
        assert row["origin_chat_id"] == "oc_team_1"
        assert row["request_id_json"] == intent.request_id_json
        assert row["position_json"] == intent.position_json
        assert row["recovery_eligibility"] == "verifiable_operation"


def test_intent_creates_all_companions_atomically_and_nested_rollback_leaves_none(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        intent = make_intent(tmp_path)
        with pytest.raises(RuntimeError, match="rollback"):
            with ledger.transaction():
                store.put_intent(intent)
                raise RuntimeError("rollback")
        for table in ("approval_intents", "approval_card_sends", "approval_deliveries", "approval_task_guards"):
            assert ledger.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
        store.put_intent(intent)
        send = dict(ledger.db.execute("SELECT * FROM approval_card_sends").fetchone())
        delivery = dict(ledger.db.execute("SELECT * FROM approval_deliveries").fetchone())
        guard = dict(ledger.db.execute("SELECT * FROM approval_task_guards").fetchone())
        assert (send["state"], send["message_id"], send["card_chat_id"]) == ("not_sent", None, None)
        assert (send["receive_id_type"], send["receive_id"]) == ("open_id", "ou_owner_1")
        assert (delivery["state"], delivery["process_key"], delivery["request_id_json"], delivery["attempt"], delivery["generation"]) == (
            "not_sent", "process_1", intent.request_id_json, "att_1", 0)
        assert (guard["task_id"], guard["state"], guard["business_deadline"], guard["version"]) == ("task_1", "active", None, 0)
        assert "decision" not in store.intent(intent.operation_key)


@pytest.mark.parametrize("change", ["command", "cwd", "content", "host", "protocol", "identity", "fence", "array", "whitespace"])
def test_same_title_cannot_hide_an_operation_change(tmp_path, change):
    intent = make_intent(tmp_path)
    cwd = intent.binding.cwd
    boundary = json.loads(intent.binding.boundary_json)
    params = {"command": "echo ok > proof.txt", "cwd": cwd, "title": "同一个审批标题", "commandActions": ["a", "b"],
              "networkApprovalContext": {"host": "one.example", "protocol": "https"}}
    first = canonical(tmp_path, params=params)[1]
    other = deepcopy(params)
    if change == "command":
        other["command"] = "touch proof.txt"
    elif change == "cwd":
        cwd = str(tmp_path / "elsewhere")
        other["cwd"] = cwd
    elif change == "content":
        other["command"] = "echo changed > proof.txt"
    elif change in {"host", "protocol"}:
        other["networkApprovalContext"][change] = "two.example" if change == "host" else "http"
    elif change == "identity":
        boundary["execution_identity"]["user"] = "other_owner"
    elif change == "fence":
        boundary["strict_workspace_fence"] = False
    elif change == "array":
        other["commandActions"].reverse()
    elif change == "whitespace":
        other["command"] = "echo  ok > proof.txt"
    assert canonical(tmp_path, params=other, cwd=cwd, boundary=json.dumps(boundary))[1] != first


def test_canonical_order_is_stable_without_changing_raw_shell_or_array_order(tmp_path):
    params = {"command": "echo  中文 > proof.txt", "commandActions": [], "environmentId": "env_1"}
    text, digest = canonical(tmp_path, params=params)
    assert canonical(tmp_path, params=dict(reversed(list(params.items())))) == (text, digest)
    assert sha256(text.encode("utf-8")).hexdigest() == digest
    assert "echo  中文 > proof.txt" in text
    assert json.dumps(json.loads(text), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False) == text


def test_transport_identity_time_and_token_are_outside_operation_digest(tmp_path):
    first = {"command": "echo ok", "threadId": "thread_1", "turnId": "turn_1", "itemId": "item_1",
             "approvalId": "approval_1", "startedAtMs": 1000}
    second = dict(first, threadId="thread_2", turnId="turn_2", itemId="item_2", approvalId="approval_2", startedAtMs=2000)
    assert canonical(tmp_path, params=first) == canonical(tmp_path, params=second)
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        integer = make_intent(tmp_path)
        text = replace(integer, operation_key="op-key-2", request_id_json='{"type": "str", "value": "7"}')
        store.put_intent(integer)
        store.put_intent(text)
        assert store.intent(integer.operation_key)["request_id_json"] != store.intent(text.operation_key)["request_id_json"]


def test_file_change_identity_includes_concrete_paths_full_diff_and_context(tmp_path):
    context = {"type": "fileChange", "id": "item_1", "changes": [
        {"path": str(tmp_path / "work" / "proof.txt"), "kind": {"type": "add"}, "diff": "+full\n+content\n"}]}
    original = canonical(tmp_path, method="item/fileChange/requestApproval", params={"grantRoot": str(tmp_path / "work")}, item_context=context)
    for changed in ("path", "diff"):
        other = deepcopy(context)
        other["changes"][0][changed] += "different"
        assert canonical(tmp_path, method="item/fileChange/requestApproval", params={"grantRoot": str(tmp_path / "work")}, item_context=other)[1] != original[1]
    assert json.loads(original[0])["item_context"] == context
    assert json.loads(original[0])["recovery_eligibility"] == "verifiable_operation"
    context["changes"][0].pop("diff")
    assert json.loads(canonical(tmp_path, method="item/fileChange/requestApproval", params={}, item_context=context)[0])["recovery_eligibility"] == "unverifiable_operation"


@pytest.mark.parametrize("params,method", [
    ({"toolCall": {"title": "写入 proof.txt", "kind": "edit", "rawInput": {"toolSummary": "保存文件"}}}, "session/request_permission"),
    ({"command": "echo ok", "future_execution_option": {"sensitive": "retain-me"}}, "item/commandExecution/requestApproval"),
])
def test_incomplete_or_unknown_operations_remain_private_and_cannot_claim_verifiability(tmp_path, params, method):
    canonical_json, digest = canonical(tmp_path, method=method, params=params)
    payload = json.loads(canonical_json)
    assert payload["recovery_eligibility"] == "unverifiable_operation"
    assert payload["params"] == params
    intent = replace(make_intent(tmp_path), operation_type=payload["operation_type"], canonical_json=canonical_json, operation_digest=digest)
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        assert store.put_intent(intent)["recovery_eligibility"] == "unverifiable_operation"


@pytest.mark.parametrize("field", [
    "operation_type", "canonical_json", "operation_digest", "request_id_json", "position_json", "disclosure_json", "title", "task_grant_allowed", "provenance",
    "app_id", "origin_chat_id", "root_id", "task_id", "expected_user", "attempt", "engine_kind", "engine_session", "process_key", "cwd", "boundary_json", "generation",
])
def test_duplicate_intent_is_immutable_across_two_real_connections(tmp_path, field):
    path = tmp_path / "ledger.db"
    intent = make_intent(tmp_path)
    with Ledger(path) as first, Ledger(path) as second:
        a, b = state_module().ApprovalStore(first), state_module().ApprovalStore(second)
        before = a.put_intent(intent)
        assert b.put_intent(intent) == before
        if hasattr(intent.binding, field):
            value = getattr(intent.binding, field)
            changed = replace(intent, binding=replace(intent.binding, **{field: value + 1 if type(value) is int else value + " changed"}))
        else:
            value = getattr(intent, field)
            changed = replace(intent, **{field: not value if type(value) is bool else value + " changed"})
        with pytest.raises(LedgerError):
            b.put_intent(changed)
        assert a.intent(intent.operation_key) == before
        assert first.db.execute("SELECT count(*) FROM approval_card_sends").fetchone()[0] == 1


def test_host_intent_cannot_supply_empty_binding_or_tampered_canonical_digest(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        intent = make_intent(tmp_path)
        with pytest.raises(FrozenInstanceError):
            intent.title = "changed"
        with pytest.raises(FrozenInstanceError):
            intent.binding.task_id = "changed"
        for value in (replace(intent, binding=replace(intent.binding, task_id="")),
                      replace(intent, binding=replace(intent.binding, boundary_json="{}")),
                      replace(intent, operation_digest="0" * 64),
                      replace(intent, request_id_json='{"type":"int","value":"7"}'),
                      replace(intent, request_id_json='{"type":"bool","value":true}'),
                      replace(intent, provenance="legacy_unverified")):
            with pytest.raises(LedgerError):
                store.put_intent(value)
        assert store.intent(intent.operation_key) is None


def test_canonical_rejects_nonfinite_json_and_mismatched_effective_cwd(tmp_path):
    with pytest.raises(LedgerError):
        canonical(tmp_path, params={"command": "echo ok", "future": float("nan")})
    with pytest.raises(LedgerError):
        canonical(tmp_path, params={"command": "echo ok", "cwd": str(tmp_path / "other")})


def test_card_binding_requires_real_card_and_keeps_origin_separate_from_card_chat(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        intent = make_intent(tmp_path)
        store.put_intent(intent)
        with pytest.raises(LedgerError):
            store.bind_card(intent.operation_key, message_id="om_card_1", chat_id="oc_dm_1")
        handler, card = seed_intent(store, intent)
        bound = store.bind_card(intent.operation_key, message_id="om_card_1", chat_id="oc_dm_1")
        assert (bound["message_id"], bound["card_chat_id"], bound["state"]) == ("om_card_1", "oc_dm_1", "delivered")
        with pytest.raises(LedgerError):
            store.bind_card(intent.operation_key, message_id="om_other", chat_id="oc_dm_1")
        assert handler.get(intent.operation_key) == card
        assert store.intent(intent.operation_key)["origin_chat_id"] == "oc_team_1"
        assert ledger.pending_approvals(app_id="cli_test_app", expected_user="ou_owner_1") == [card]


def test_wrong_card_app_user_or_disclosure_cannot_bind_intent(tmp_path):
    for field, value in (("app_id", "cli_other_app"), ("expected_user", "ou_other"), ("disclosure", {"impact": "another operation"})):
        with Ledger(tmp_path / f"{field}.db") as ledger:
            store = state_module().ApprovalStore(ledger)
            intent = make_intent(tmp_path)
            store.put_intent(intent)
            args = dict(expected_user=intent.binding.expected_user, disclosure=json.loads(intent.disclosure_json))
            app_id = value if field == "app_id" else intent.binding.app_id
            if field != "app_id":
                args[field] = value
            ApprovalCardHandler(ledger, app_id).register_card(intent.operation_key, chat_id="oc_dm_1", message_id="om_card_1", title=intent.title, **args)
            with pytest.raises(LedgerError):
                store.bind_card(intent.operation_key, message_id="om_card_1", chat_id="oc_dm_1")
            assert ledger.db.execute("SELECT state FROM approval_card_sends").fetchone()[0] == "not_sent"


def test_new_intent_does_not_reset_existing_guard_or_cross_task_ownership(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        intent = make_intent(tmp_path)
        store.put_intent(intent)
        with ledger.transaction():
            ledger.db.execute("UPDATE approval_task_guards SET state='terminal', terminal_reason='cancelled', version=3 WHERE task_id='task_1'")
        store.put_intent(replace(intent, operation_key="op-key-2"))
        guard = dict(ledger.db.execute("SELECT * FROM approval_task_guards").fetchone())
        assert (guard["state"], guard["terminal_reason"], guard["version"]) == ("terminal", "cancelled", 3)
        with pytest.raises(LedgerError):
            store.put_intent(replace(intent, operation_key="op-key-3", binding=replace(intent.binding, expected_user="ou_other")))
        assert store.intent("op-key-3") is None


def test_legacy_import_preserves_every_card_field_and_never_invents_task_or_operation(tmp_path):
    path = tmp_path / "ledger.db"
    with Ledger(path) as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        for name in ("pending", "confirmed", "declined", "expired"):
            handler.register_card(f"op_{name}", chat_id="oc_dm_1", message_id=f"om_{name}", expected_user="ou_owner_1",
                                  disclosure={"purpose": "摘要", "cwd": "/never/use/global"}, title="task_1 看起来像任务", deadline=1.0 if name == "expired" else None)
            if name != "pending":
                # Existing old-version history, not proof of a new user authorization.
                # Modern callbacks correctly create companions, so seed this prior snapshot directly.
                with ledger.transaction():
                    ledger.db.execute("""UPDATE approval_cards SET state=?,decided_by=?,decided_at_ms=?,callback_token_sha=?
                        WHERE operation_key=?""", (name, "ou_owner_1" if name != "expired" else None,
                        1234567890000 if name != "expired" else None, "a" * 64 if name != "expired" else None, f"op_{name}"))
        before = [dict(row) for row in ledger.db.execute("SELECT * FROM approval_cards ORDER BY operation_key")]
        columns = [row[1] for row in ledger.db.execute("PRAGMA table_info(approval_cards)")]
    for expected_count in (4, 0, 0):
        with Ledger(path) as ledger:
            store = state_module().ApprovalStore(ledger)
            imported = store.import_legacy_cards("cli_test_app")
            assert len(imported) == expected_count
            if expected_count:
                assert imported == [store.intent(card["operation_key"]) for card in before]
            else:
                assert imported == []
            assert [dict(row) for row in ledger.db.execute("SELECT * FROM approval_cards ORDER BY operation_key")] == before
            assert [row[1] for row in ledger.db.execute("PRAGMA table_info(approval_cards)")] == columns
            for card in before:
                row = store.intent(card["operation_key"])
                assert row["provenance"] == "legacy_unverified"
                assert row["recovery_eligibility"] == "unverifiable_operation"
                assert all(row[key] is None for key in ("task_id", "root_id", "origin_chat_id", "cwd", "canonical_json", "operation_digest", "process_key", "request_id_json", "position_json"))
                assert (row["app_id"], row["expected_user"], row["disclosure"], row["title"]) == (card["app_id"], card["expected_user"], card["disclosure"], card["title"])
            assert ledger.pending_approval_count() == 1
            assert ledger.pending_approvals()[0]["operation_key"] == "op_pending"
            assert ledger.pending_approvals(app_id="cli_other_app") == []
            assert ledger.db.execute("SELECT count(*) FROM approval_card_sends").fetchone()[0] == 4
            assert ledger.db.execute("SELECT count(*) FROM approval_deliveries").fetchone()[0] == 0
            assert ledger.db.execute("SELECT count(*) FROM approval_task_guards").fetchone()[0] == 0


def test_legacy_import_does_not_downgrade_existing_host_intent(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        intent = make_intent(tmp_path)
        seed_intent(store, intent)
        before = store.intent(intent.operation_key)
        assert store.import_legacy_cards("cli_test_app") == []
        assert store.intent(intent.operation_key) == before


@pytest.mark.parametrize("method", ["session/request_permission", "future/approval", "item/commandExecution/requestApproval"])
def test_unknown_token_id_time_fields_are_operation_evidence_not_transport(tmp_path, method):
    params = {"command": "echo ok", "token": "operation-token", "requestId": "target-id", "time": "schedule", "id": "object-id",
              "future": {"token": "nested-token", "itemId": "target-item"}}
    original = canonical(tmp_path, method=method, params=params)
    payload = json.loads(original[0])
    assert payload["params"] == params
    assert payload["recovery_eligibility"] == "unverifiable_operation"
    for key in ("token", "requestId", "time", "id"):
        changed = dict(params, **{key: "changed"})
        assert canonical(tmp_path, method=method, params=changed)[1] != original[1]


@pytest.mark.parametrize("params", [
    {"command": "echo ok", "networkApprovalContext": {"host": "one.example", "protocol": "https", "future": "unknown"}},
    {"command": "echo ok", "commandActions": [{"type": "future", "command": "echo ok", "token": "execution-secret"}]},
    {"command": "echo ok", "additionalPermissions": {"future": "unknown"}},
])
def test_nested_unknown_operation_evidence_is_retained_but_unverifiable(tmp_path, params):
    payload = json.loads(canonical(tmp_path, params=params)[0])
    assert payload["params"] == params
    assert payload["recovery_eligibility"] == "unverifiable_operation"


@pytest.mark.parametrize("request_id", [
    '{"type":"int","value":-7}', '{"type":"int","value":9007199254740993}', '{"type":"str","value":""}',
])
def test_original_typed_request_id_preserves_actual_protocol_values(tmp_path, request_id):
    intent = replace(make_intent(tmp_path), request_id_json=request_id)
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        assert store.put_intent(intent)["request_id_json"] == request_id


def test_migration_keeps_later_legacy_producer_and_existing_pending_list_working(tmp_path):
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        assert store.import_legacy_cards("cli_test_app") == []
        card = ApprovalCardHandler(ledger, "cli_test_app").register_card(
            "op_later", chat_id="oc_dm_1", message_id="om_later", expected_user="ou_owner_1", disclosure={"purpose": "原生产者"})
        assert ledger.pending_approvals() == [card]
        imported = store.import_legacy_cards("cli_test_app")
        assert imported == [store.intent("op_later")]
        assert ledger.pending_approvals() == [card]
        assert ledger.db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_unknown_nested_file_kind_is_retained_as_unverifiable_evidence(tmp_path):
    context = {"type": "fileChange", "changes": [{
        "path": str(tmp_path / "work" / "proof.txt"), "diff": "+full content",
        "kind": {"type": {"future": "operation"}},
    }]}
    payload = json.loads(canonical(tmp_path, method="item/fileChange/requestApproval", params={}, item_context=context)[0])
    assert payload["item_context"] == context
    assert payload["recovery_eligibility"] == "unverifiable_operation"


def test_legacy_import_is_scoped_to_each_app_and_returns_only_new_side_records(tmp_path):
    path = tmp_path / "two_apps.db"
    apps = (("cli_test_app", "a", "ou_owner_1"), ("cli_other_app", "b", "ou_owner_2"))
    with Ledger(path) as ledger:
        store = state_module().ApprovalStore(ledger)
        host = make_intent(tmp_path, operation_key="host_op")
        seed_intent(store, host)
        original_host = store.intent(host.operation_key)
        for app, tag, owner in apps:
            handler = ApprovalCardHandler(ledger, app)
            for name in ("pending", "confirmed", "declined", "expired"):
                handler.register_card(f"{tag}_{name}", chat_id=f"oc_dm_{tag}", message_id=f"om_{tag}_{name}",
                                      expected_user=owner, disclosure={"purpose": f"{app} 原操作"},
                                      deadline=1.0 if name == "expired" else None)
                if name != "pending":
                    # Synthetic pre-upgrade decided rows exercise migration, not current authorization.
                    with ledger.transaction():
                        ledger.db.execute("""UPDATE approval_cards SET state=?,decided_by=?,decided_at_ms=?,callback_token_sha=?
                            WHERE operation_key=?""", (name, owner if name != "expired" else None,
                            1234567890000 if name != "expired" else None, "b" * 64 if name != "expired" else None, f"{tag}_{name}"))
        cards_before = [dict(row) for row in ledger.db.execute("SELECT * FROM approval_cards ORDER BY operation_key")]
        pending_before = {app: ledger.pending_approvals(app_id=app) for app, _, _ in apps}
    with Ledger(path) as ledger:
        store = state_module().ApprovalStore(ledger)
        imported = store.import_legacy_cards("cli_test_app")
        assert {row["operation_key"] for row in imported} == {f"a_{name}" for name in ("pending", "confirmed", "declined", "expired")}
        assert all(row["app_id"] == "cli_test_app" and row["provenance"] == "legacy_unverified" for row in imported)
        assert imported == [store.intent(row["operation_key"]) for row in imported]
        for name in ("pending", "confirmed", "declined", "expired"):
            assert store.intent(f"b_{name}") is None
            assert ledger.db.execute("SELECT * FROM approval_card_sends WHERE operation_key=?", (f"b_{name}",)).fetchone() is None
        assert store.intent(host.operation_key) == original_host
        assert store.import_legacy_cards("cli_missing_app") == []
        first_import = imported
    with Ledger(path) as ledger:
        store = state_module().ApprovalStore(ledger)
        assert store.import_legacy_cards("cli_test_app") == []
        assert [store.intent(row["operation_key"]) for row in first_import] == first_import
        imported = store.import_legacy_cards("cli_other_app")
        assert {row["operation_key"] for row in imported} == {f"b_{name}" for name in ("pending", "confirmed", "declined", "expired")}
        assert all(row["app_id"] == "cli_other_app" and row["provenance"] == "legacy_unverified" for row in imported)
        assert imported == [store.intent(row["operation_key"]) for row in imported]
        assert store.import_legacy_cards("cli_other_app") == []
        assert store.intent(host.operation_key) == original_host
        assert [dict(row) for row in ledger.db.execute("SELECT * FROM approval_cards ORDER BY operation_key")] == cards_before
        assert {app: ledger.pending_approvals(app_id=app) for app, _, _ in apps} == pending_before
        assert ledger.db.execute("PRAGMA foreign_key_check").fetchall() == []


@pytest.mark.parametrize("app_id", [None, "", "   ", 7])
def test_legacy_import_requires_an_explicit_nonempty_app_boundary(tmp_path, app_id):
    with Ledger(tmp_path / "ledger.db") as ledger:
        store = state_module().ApprovalStore(ledger)
        ApprovalCardHandler(ledger, "cli_test_app").register_card(
            "op_pending", chat_id="oc_dm_1", message_id="om_card_1", expected_user="ou_owner_1", disclosure={"purpose": "原操作"})
        with pytest.raises(LedgerError):
            store.import_legacy_cards(app_id)
        assert store.intent("op_pending") is None
        assert ledger.pending_approval_count() == 1


@pytest.mark.parametrize("case", ["command_item_actions", "file_grant_root"])
def test_unknown_nested_context_or_target_is_unverifiable_and_persists(tmp_path, case):
    intent = make_intent(tmp_path)
    if case == "command_item_actions":
        method = "item/commandExecution/requestApproval"
        params = {"command": "echo ok"}
        context = {"type": "commandExecution", "command": "echo ok", "commandActions": [
            {"type": "future", "command": "echo ok", "future_execution_option": {"target": "other-host"}}]}
    else:
        method = "item/fileChange/requestApproval"
        params = {"grantRoot": {"future_target": "other-host"}}
        context = {"type": "fileChange", "changes": [
            {"path": intent.binding.cwd + "/proof.txt", "kind": {"type": "add"}, "diff": "+complete file content"}]}
    encoded, digest = canonical(tmp_path, method=method, params=params, item_context=context)
    payload = json.loads(encoded)
    assert payload["params"] == params
    assert payload["item_context"] == context
    assert payload["recovery_eligibility"] == "unverifiable_operation"
    intent = replace(intent, operation_type=payload["operation_type"], canonical_json=encoded,
                     operation_digest=digest, position_json=json.dumps({"params": params, "item_context": context}))
    path = tmp_path / "ledger.db"
    with Ledger(path) as ledger:
        row = state_module().ApprovalStore(ledger).put_intent(intent)
        assert row["canonical_json"] == encoded
        assert row["position_json"] == intent.position_json
    with Ledger(path) as ledger:
        row = state_module().ApprovalStore(ledger).intent(intent.operation_key)
        persisted = json.loads(row["canonical_json"])
        assert persisted["params"] == params
        assert persisted["item_context"] == context
        assert row["recovery_eligibility"] == "unverifiable_operation"


def test_codex_0172_command_approval_available_decisions_and_execpolicy_hint_are_verifiable(tmp_path):
    intent = make_intent(tmp_path)
    params = {
        "availableDecisions": [
            "accept",
            {"acceptWithExecpolicyAmendment": {"execpolicy_amendment": ["/bin/zsh", "-lc", "printf %s OK > proof.txt"]}},
            "cancel",
        ],
        "command": "/bin/zsh -lc 'printf %s OK > proof.txt'",
        "commandActions": [{"command": "printf %s OK > proof.txt", "type": "unknown"}],
        "cwd": intent.binding.cwd,
        "environmentId": "local",
        "itemId": "exec-item-1",
        "kind": "command",
        "proposedExecpolicyAmendment": ["/bin/zsh", "-lc", "printf %s OK > proof.txt"],
        "reason": "创建 proof.txt",
        "startedAtMs": 1795968778889,
        "threadId": "thread_1",
        "turnId": "turn_1",
    }
    item_context = {
        "aggregatedOutput": None,
        "command": params["command"],
        "commandActions": params["commandActions"],
        "completedAtMs": None,
        "cwd": intent.binding.cwd,
        "durationMs": None,
        "exitCode": None,
        "id": "exec-item-1",
        "pluginId": None,
        "processId": None,
        "scriptPath": None,
        "source": "agent",
        "startedAtMs": 1795968778889,
        "status": "inProgress",
        "type": "commandExecution",
    }
    encoded, digest = canonical(tmp_path, params=params, item_context=item_context)
    payload = json.loads(encoded)
    assert payload["recovery_eligibility"] == "verifiable_operation"
    assert payload["params"]["availableDecisions"] == params["availableDecisions"]
    assert payload["params"]["proposedExecpolicyAmendment"] == params["proposedExecpolicyAmendment"]
    assert payload["item_context"] == item_context
    # Changing either field must change the canonical digest.
    mutated = deepcopy(params)
    mutated["proposedExecpolicyAmendment"] = ["/bin/zsh", "-lc", "printf %s OTHER > proof.txt"]
    assert canonical(tmp_path, params=mutated, item_context=item_context)[1] != digest
    # Unknown field inside item_context still fails closed as unverifiable.
    bad_ctx = dict(item_context, futureUnknownField="nope")
    assert json.loads(canonical(tmp_path, params=params, item_context=bad_ctx)[0])["recovery_eligibility"] == "unverifiable_operation"


@pytest.mark.parametrize("bad_override", [
    {"availableDecisions": ["cancel"]},
    {"availableDecisions": ["accept", {"futureDecision": {"x": 1}}]},
    {"availableDecisions": ["accept", {"acceptWithExecpolicyAmendment": {"execpolicy_amendment": [123]}}]},
    {"proposedExecpolicyAmendment": [123]},
    {"proposedNetworkPolicyAmendments": [{"host": "example.com", "action": "allow"}]},
    {"additionalPermissions": {"fileSystem": {"write": ["/tmp"]}}},
])
def test_codex_0172_invalid_decision_or_permission_proposals_stay_unverifiable(tmp_path, bad_override):
    intent = make_intent(tmp_path)
    params = {"command": "echo ok", "cwd": intent.binding.cwd, **bad_override}
    payload = json.loads(canonical(tmp_path, params=params)[0])
    assert payload["recovery_eligibility"] == "unverifiable_operation"

