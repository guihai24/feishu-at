"""Anonymous old-schema rollout evidence; no live database or protocol replay."""
import json
import sqlite3
from types import SimpleNamespace

import pytest

from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.approval_recovery import ApprovalRecovery
from collab_probe.approval_state import ApprovalStore
from collab_probe.ledger import Ledger
from approval_recovery_fixtures import make_intent, seed_intent, make_deadline_host, send_host_card
from test_approval_card import make_trigger


LEGACY_KEY = "legacy-bound:request-7"
OLD_COLUMNS = ("operation_key", "app_id", "chat_id", "message_id", "expected_user",
               "title", "disclosure", "deadline", "state", "decided_by",
               "decided_at_ms", "callback_token_sha")


def old_register(db, key, message, *, app="cli_test_app", chat="oc_dm_1", owner="ou_owner_1"):
    """The 9f596df producer's registration contract, without loading old runtime."""
    disclosure = json.dumps({"purpose": "匿名原操作", "impact": "未保存的原参数",
                             "risk": "medium"}, ensure_ascii=False, sort_keys=True)
    db.execute("""INSERT INTO approval_cards
        (operation_key,app_id,chat_id,message_id,expected_user,title,disclosure,deadline,state)
        VALUES (?,?,?,?,?,?,?,0,'pending')""",
        (key, app, chat, message, owner, "legacy-bound 看起来像任务", disclosure))


def card_projection(db):
    return [tuple(row) for row in db.execute(
        "SELECT " + ",".join(OLD_COLUMNS) + " FROM approval_cards ORDER BY operation_key")]


def execution_projection(db):
    return ([tuple(row) for row in db.execute("SELECT * FROM jobs ORDER BY task")],
            [tuple(row) for row in db.execute("SELECT * FROM executions ORDER BY task")])


@pytest.fixture
def old_snapshot(tmp_path):
    path = tmp_path / "old-ledger.db"
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE approval_cards (
                operation_key TEXT PRIMARY KEY, app_id TEXT NOT NULL, chat_id TEXT NOT NULL,
                message_id TEXT NOT NULL UNIQUE, expected_user TEXT NOT NULL, title TEXT NOT NULL,
                disclosure TEXT NOT NULL, deadline REAL NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('pending','confirmed','declined','expired')),
                decided_by TEXT, decided_at_ms INTEGER, callback_token_sha TEXT);
            CREATE TABLE jobs (task TEXT PRIMARY KEY, scope TEXT NOT NULL, payload TEXT NOT NULL,
                session TEXT, state TEXT NOT NULL, report TEXT);
            CREATE TABLE executions (task TEXT PRIMARY KEY REFERENCES jobs(task), attempt TEXT NOT NULL,
                state TEXT NOT NULL, final_response TEXT, history TEXT NOT NULL DEFAULT '[]');
        """)
        old_register(db, LEGACY_KEY, "om_card_1")
        for state in ("confirmed", "declined", "expired"):
            key = "history_" + state
            old_register(db, key, "om_" + state)
            db.execute("""UPDATE approval_cards SET state=?,decided_by=?,decided_at_ms=?,callback_token_sha=?
                WHERE operation_key=?""", (state, "ou_owner_1" if state != "expired" else None,
                1234567890000 if state != "expired" else None, "a" * 64 if state != "expired" else None, key))
        for task, state in (("legacy-bound", "bound"), ("old-done", "completed"),
                            ("old-failed", "failed"), ("old-cancelled", "cancelled")):
            db.execute("INSERT INTO jobs VALUES (?,?,?,?,?,?)",
                (task, "cli_test_app:old", '{"root_task_id":"anonymous-root"}', "old-host", state, None))
            db.execute("INSERT INTO executions VALUES (?,?,?,?,?)",
                (task, "old-attempt", state, None, '[{"body":"anonymous history"}]'))
        cards, executions = card_projection(db), execution_projection(db)
        assert len(db.execute("PRAGMA table_info(approval_cards)").fetchall()) == 12
        assert db.execute("SELECT count(*) FROM approval_cards WHERE state='pending'").fetchone()[0] == 1
    return path, cards, executions


def cold_observer(ledger, app="cli_test_app"):
    return ApprovalRecovery(SimpleNamespace(ledger=ledger,
        endpoint=SimpleNamespace(app_id=app, bindings={"codex": "ou_bot_1"}),
        engine=SimpleNamespace(approval_bridge=None)))


def legacy_trigger(**overrides):
    return make_trigger(**dict({"operation_key": LEGACY_KEY}, **overrides))


def test_old_schema_reopen_preserves_card_bytes_and_independent_execution_facts(old_snapshot):
    path, cards, executions = old_snapshot
    for _ in range(2):
        with Ledger(path) as ledger:
            handler = ApprovalCardHandler(ledger, "cli_test_app")
            recovery = cold_observer(ledger)
            rows = recovery.cold_start("cli_test_app")
            patched = []
            handler.recover_orphaned_pending(patched.append)
            assert patched == []
            assert card_projection(ledger.db) == cards
            assert execution_projection(ledger.db) == executions
            assert ledger.pending_approval_count() == 1
            assert ledger.pending_approvals()[0]["operation_key"] == LEGACY_KEY
            assert not handler.expire(LEGACY_KEY, now=10**12)
            assert all(row["recovery_state"] == "blocked" and row["reason"] == "legacy_operation_unverified"
                       for row in rows)
            for row in rows:
                intent = handler.store.intent(row["operation_key"])
                assert intent["provenance"] == "legacy_unverified"
                assert all(intent[field] is None for field in ("task_id", "root_id", "cwd", "attempt",
                    "canonical_json", "request_id_json", "position_json", "boundary_json", "process_key"))
            assert ledger.db.execute("SELECT count(*) FROM approval_deliveries").fetchone()[0] == 0
            assert ledger.db.execute("SELECT count(*) FROM approval_task_guards").fetchone()[0] == 0
            assert ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 0
            assert ledger.db.execute("SELECT count(*) FROM sends").fetchone()[0] == 0
            assert not handler.store.claim_card_send(LEGACY_KEY, owner_claim="new-sender")
            assert not handler.store.claim_delivery(LEGACY_KEY, binding=make_intent(path.parent).binding,
                operation_digest="invented", position_json="{}", request_id_json="{}", owner_claim="new-process")
            assert execution_projection(ledger.db) == executions


@pytest.mark.parametrize("channel", ["button", "reply", "task_button"])
def test_exact_original_legacy_choice_is_retained_once_without_execution_or_expanded_grant(old_snapshot, channel):
    path, cards, executions = old_snapshot
    with Ledger(path) as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        if channel == "reply":
            assert handler.handle_text_reply(parent_id="om_card_1", chat_id="oc_dm_1",
                sender_open_id="ou_owner_1", text="同意") == "confirmed"
        else:
            handler.handle_trigger(legacy_trigger(action="approve_task" if channel == "task_button" else "approve"))
        card = handler.get(LEGACY_KEY)
        assert card["state"] == "confirmed"
        assert card["decided_by"] == "ou_owner_1"
        assert tuple(card[field] for field in OLD_COLUMNS[:8]) == next(row[:8] for row in cards if row[0] == LEGACY_KEY)
        audit = ledger.db.execute("SELECT kind,actor,evidence_code FROM approval_audit WHERE operation_key=? AND kind='decision'",
            (LEGACY_KEY,)).fetchall()
        assert [tuple(row) for row in audit] == [("decision", "ou_owner_1",
            "legacy_grant_scope_unverified" if channel == "task_button" else "blocked_missing_task_guard")]
        first = handler.get(LEGACY_KEY)
        handler.handle_trigger(legacy_trigger(action="reject", token="later-opposite"))
        handler.handle_trigger(legacy_trigger(action="approve_task"))
        assert handler.get(LEGACY_KEY) == first
        assert ledger.db.execute("SELECT count(*) FROM approval_audit WHERE operation_key=? AND kind='decision'", (LEGACY_KEY,)).fetchone()[0] == 1
        assert execution_projection(ledger.db) == executions
        assert ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 0
        assert ledger.db.execute("SELECT count(*) FROM approval_deliveries").fetchone()[0] == 0
    with Ledger(path) as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        assert handler.get(LEGACY_KEY) == first
        status = cold_observer(ledger).status(LEGACY_KEY)
        assert status == {"operation_key": LEGACY_KEY, "decision": "confirmed", "delivery_state": None,
                          "recovery_state": "blocked", "reason": "legacy_operation_unverified"}
        assert execution_projection(ledger.db) == executions


@pytest.mark.parametrize("overrides", [{"operator_open_id": "ou_wrong"}, {"app_id": "cli_wrong"},
    {"chat_id": "oc_wrong"}, {"message_id": "om_wrong"}, {"operation_key": "wrong-key"}])
def test_legacy_task_choice_authenticates_original_card_identity(old_snapshot, overrides):
    path, cards, executions = old_snapshot
    with Ledger(path) as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        handler.handle_trigger(legacy_trigger(action="approve_task", **overrides))
        assert card_projection(ledger.db) == cards
        assert execution_projection(ledger.db) == executions
        assert ledger.db.execute("SELECT count(*) FROM approval_audit WHERE kind='decision'").fetchone()[0] == 0
        assert ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 0


def test_old_schema_import_only_adds_companions_for_the_selected_app(old_snapshot):
    path, _, _ = old_snapshot
    with sqlite3.connect(path) as db:
        old_register(db, "other-app-pending", "om_other", app="cli_other_app", chat="oc_other", owner="ou_other")
        before = card_projection(db)
    with Ledger(path) as ledger:
        store = ApprovalStore(ledger)
        assert len(store.import_legacy_cards("cli_test_app")) == 4
        assert store.intent("other-app-pending") is None
        assert ledger.pending_approval_count("cli_test_app") == 1
        assert ledger.pending_approval_count("cli_other_app") == 1
        assert store.import_legacy_cards("cli_test_app") == []
        assert len(store.import_legacy_cards("cli_other_app")) == 1
        assert card_projection(ledger.db) == before


@pytest.mark.parametrize("state", ["confirmed", "declined", "expired"])
def test_old_terminal_cards_never_change_from_later_task_choice(old_snapshot, state):
    path, cards, executions = old_snapshot
    with Ledger(path) as ledger:
        handler = ApprovalCardHandler(ledger, "cli_test_app")
        handler.handle_trigger(make_trigger(operation_key="history_" + state,
            message_id="om_" + state, action="approve_task"))
        assert card_projection(ledger.db) == cards
        assert execution_projection(ledger.db) == executions
        assert ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 0


def test_released_cold_start_blocks_only_a_genuinely_associated_execution(old_snapshot, tmp_path):
    path, _, executions = old_snapshot
    runtime, handler, store, intent, _ = make_deadline_host(tmp_path / "modern", grant_allowed=True)
    with runtime:
        send_host_card(handler, intent, grant=True)
        with runtime.ledger.transaction():
            runtime.ledger.db.execute("INSERT INTO executions(task,attempt,state,history) VALUES (?,?,'bound','[]')",
                (intent.binding.task_id, intent.binding.attempt))
            runtime.ledger.db.execute("UPDATE jobs SET state='bound',session=? WHERE task=?",
                ("host_1", intent.binding.task_id))
        assert cold_observer(runtime.ledger).cold_start("cli_test_app")[0]["reason"] == "original_approval_process_lost"
        assert runtime.ledger.execution(intent.binding.task_id)["state"] == "blocked"
        assert runtime.ledger.db.execute("SELECT reason FROM execution_blocks WHERE task=?",
            (intent.binding.task_id,)).fetchone()[0] == "original_approval_process_lost"
        assert handler.get(intent.operation_key)["state"] == "pending"
        assert store.delivery(intent.operation_key)["state"] == "not_sent"
    with Ledger(path) as ledger:
        ApprovalCardHandler(ledger, "cli_test_app")
        cold_observer(ledger).cold_start("cli_test_app")
        assert execution_projection(ledger.db) == executions


def test_legacy_choice_exception_does_not_accept_undisclosed_modern_task_grant(tmp_path):
    with Ledger(tmp_path / "modern.db") as ledger:
        store = ApprovalStore(ledger)
        handler, _ = seed_intent(store, make_intent(tmp_path))
        handler.handle_trigger(make_trigger(action="approve_task"))
        assert handler.get("op-key-1")["state"] == "pending"
        assert store.delivery("op-key-1")["state"] == "not_sent"
        assert ledger.db.execute("SELECT count(*) FROM approval_grants").fetchone()[0] == 0
