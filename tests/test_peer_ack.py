"""Native OK events acknowledge only the owned, pending shared dispatch."""
import asyncio
import json
import logging
from pathlib import Path
import signal
import sqlite3
import tempfile
from types import SimpleNamespace

import lark_oapi as lark
from lark_oapi.api.im.v1 import P2ImMessageReactionCreatedV1
import pytest

from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.receiver import FeishuReceiver
from collab_probe.roster import Endpoint
from collab_probe.runtime import Runtime
from collab_probe.shared_ledger import SharedTaskLedger, SingleFlightBusyError
from collab_probe.task_lifecycle import BusinessDeadline
from test_runtime import Engine, Sender


EP = Endpoint("sender", "cli_sender", "oc_primary", {"sender": "ou_self", "target": "ou_local_peer"})


def reaction():
    return {
        "schema": "2.0",
        "header": {"app_id": "cli_sender", "event_type": "im.message.reaction.created_v1"},
        "event": {"message_id": "om_dispatch", "operator_type": "app", "app_id": "cli_target",
                  "reaction_type": {"emoji_type": "OK"}, "action_time": "125000"},
    }


def dispatch(shared, *, task_id="ABCD", from_bot="cli_sender", to_bot="cli_target", message_id="om_dispatch", now=100):
    row = shared.create_dispatch(
        task_id=task_id, root_id="root", parent_task_id=None, chat_id="oc_team",
        from_bot=from_bot, to_bot=to_bot, from_agent="sender", to_agent="target", now=now,
    )
    shared.bind_dispatch_message(task_id=task_id, message_id=message_id)
    return shared.get(row["task_id"])


def ingress(runtime):
    from collab_probe.peer_ack import PeerAckIngress
    return PeerAckIngress(runtime)


@pytest.fixture
def runtime(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as shared:
        with Runtime(EP, tmp_path / "runtime", Engine(), Sender(), natural_collab=True, shared_ledger=shared) as rt:
            rt.enable_chat("oc_team")
            dispatch(shared)
            handler = ApprovalCardHandler(rt.ledger, EP.app_id)
            handler.register_card("pending-op", chat_id="oc_team", message_id="om_approval",
                                  expected_user="ou_owner", disclosure={"purpose": "test", "impact": "test"},
                                  deadline=280)
            yield rt


def local_snapshot(runtime):
    tables = [r[0] for r in runtime.ledger.db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
    return {table: [tuple(row) for row in runtime.ledger.db.execute(f'SELECT * FROM "{table}"')] for table in tables}


def assert_no_local_effect(runtime, before):
    assert local_snapshot(runtime) == before
    assert runtime.sender.sent == []
    assert runtime._futures == {}
    assert runtime.ledger.pending_approval_count(EP.app_id) == 1


def test_ok_acknowledges_without_execution_approval_result_or_ttl_change(runtime):
    before = local_snapshot(runtime)
    old = runtime.shared_ledger.get("ABCD")
    assert ingress(runtime).ingest(reaction(), now=126) == "acknowledged"
    row = runtime.shared_ledger.get("ABCD")
    assert row == {**old, "status": "acknowledged", "updated_at": 126}
    assert row["expires_at"] == 280
    assert row["reply_message_id"] is None
    assert row["result_body"] is None
    assert_no_local_effect(runtime, before)
    with pytest.raises(SingleFlightBusyError):
        dispatch(runtime.shared_ledger, task_id="NEXT", now=127)


@pytest.mark.parametrize("emoji_type", ["Typing", "OnIt"])
def test_typing_and_onit_reactions_acknowledge_external_peers_and_prevent_unack_sweep(runtime, emoji_type):
    """Hermes emits `Typing` and OpenClaw emits `Typing`/`OnIt` on processing start; both must
    count as valid receipt ACKs and shield long-running turns from `sweep_unacknowledged`."""
    raw = reaction()
    raw["event"]["reaction_type"]["emoji_type"] = emoji_type
    assert ingress(runtime).ingest(raw, now=126) == "acknowledged"
    row = runtime.shared_ledger.get("ABCD")
    assert row["status"] == "acknowledged"
    assert runtime.shared_ledger.sweep_unacknowledged(grace_s=150.0, now=1000.0) == []
    assert runtime.shared_ledger.get("ABCD")["status"] == "acknowledged"


@pytest.mark.parametrize("path,value", [
    (("header", "app_id"), "cli_foreign"),
    (("header", "event_type"), "im.message.reaction.deleted_v1"),
    (("event", "operator_type"), "user"),
    (("event", "app_id"), "cli_foreign"),
    (("event", "app_id"), ""),
    (("event", "app_id"), None),
    (("event", "app_id"), 1),
    (("event", "reaction_type", "emoji_type"), "THUMBSUP"),
    (("event", "reaction_type", "emoji_type"), "CrossMark"),
    (("event", "message_id"), "om_other"),
    (("event", "message_id"), ""),
    (("event", "message_id"), None),
    (("event", "message_id"), []),
    (("event", "action_time"), None),
    (("event", "action_time"), ""),
    (("event", "action_time"), "invalid"),
    (("event", "action_time"), 125000),
    (("event", "action_time"), 125000.0),
    (("event", "action_time"), "125000.0"),
    (("event", "action_time"), "125e3"),
    (("event", "action_time"), "-125000"),
    (("event", "action_time"), "+125000"),
    (("event", "action_time"), " 125000"),
    (("event", "action_time"), "125000\n"),
    (("event", "action_time"), "１２５０００"),
    (("event", "action_time"), "١٢٥٠٠٠"),
    (("event", "action_time"), "9" * 5000),
    (("event", "action_time"), "126001"),
    (("event", "action_time"), "99999"),
    (("event", "action_time"), "130000"),
])
def test_invalid_event_field_never_changes_pending_or_local_state(runtime, path, value):
    raw = reaction()
    node = raw
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = value
    before, old = local_snapshot(runtime), runtime.shared_ledger.get("ABCD")
    assert ingress(runtime).ingest(raw, now=126) == "ignored"
    assert runtime.shared_ledger.get("ABCD") == old
    assert_no_local_effect(runtime, before)


@pytest.mark.parametrize("path", [("header", "app_id"), ("header", "event_type"), ("event", "operator_type"),
                                  ("event", "app_id"), ("event", "message_id"), ("event", "action_time"),
                                  ("event", "reaction_type", "emoji_type")])
def test_missing_required_event_field_is_ignored(runtime, path):
    raw = reaction()
    node = raw
    for key in path[:-1]:
        node = node[key]
    del node[path[-1]]
    old = runtime.shared_ledger.get("ABCD")
    assert ingress(runtime).ingest(raw, now=126) == "ignored"
    assert runtime.shared_ledger.get("ABCD") == old


@pytest.mark.parametrize("raw", [None, [], "payload", {}, {"header": [], "event": {}},
                                 {"header": {}, "event": []}, {"header": None, "event": None}])
def test_malformed_event_dictionaries_are_ignored(runtime, raw):
    before, old = local_snapshot(runtime), runtime.shared_ledger.get("ABCD")
    assert ingress(runtime).ingest(raw, now=126) == "ignored"
    assert runtime.shared_ledger.get("ABCD") == old
    assert_no_local_effect(runtime, before)


@pytest.mark.parametrize("reaction_type", [None, [], "OK"])
def test_malformed_reaction_type_is_ignored(runtime, reaction_type):
    raw = reaction()
    raw["event"]["reaction_type"] = reaction_type
    assert ingress(runtime).ingest(raw, now=126) == "ignored"
    assert runtime.shared_ledger.get("ABCD")["status"] == "pending"


@pytest.mark.parametrize("mismatch", ["disabled_chat", "unknown_chat", "owner", "target"])
def test_ledger_scope_must_match_the_authorized_group_and_both_global_apps(runtime, mismatch):
    if mismatch == "disabled_chat":
        runtime.disable_chat("oc_team")
    else:
        column, value = {"unknown_chat": ("chat_id", "oc_unknown"), "owner": ("from_bot", "cli_foreign"),
                         "target": ("to_bot", "cli_foreign")}[mismatch]
        runtime.shared_ledger.db.execute(f"UPDATE shared_tasks SET {column}=? WHERE task_id='ABCD'", (value,))
    before, old = local_snapshot(runtime), runtime.shared_ledger.get("ABCD")
    assert ingress(runtime).ingest(reaction(), now=126) == "ignored"
    assert runtime.shared_ledger.get("ABCD") == old
    assert_no_local_effect(runtime, before)


@pytest.mark.parametrize("now", [float("nan"), float("inf"), float("-inf")])
def test_receiving_at_nonfinite_time_is_ignored(runtime, now):
    old = runtime.shared_ledger.get("ABCD")
    assert ingress(runtime).ingest(reaction(), now=now) == "ignored"
    assert runtime.shared_ledger.get("ABCD") == old


@pytest.mark.parametrize("status", ["done", "failed", "timed_out", "cancelled", "running", "acknowledged",
                                  "waiting_user", "waiting_agent", "blocked"])
def test_nonpending_states_cannot_be_reopened_by_an_ok(runtime, status):
    runtime.shared_ledger.db.execute("UPDATE shared_tasks SET status=? WHERE task_id='ABCD'", (status,))
    before, old = local_snapshot(runtime), runtime.shared_ledger.get("ABCD")
    assert ingress(runtime).ingest(reaction(), now=126) == "ignored"
    assert runtime.shared_ledger.get("ABCD") == old
    assert_no_local_effect(runtime, before)


def test_repeated_ok_is_idempotent(runtime):
    handler = ingress(runtime)
    assert handler.ingest(reaction(), now=126) == "acknowledged"
    old = runtime.shared_ledger.get("ABCD")
    assert handler.ingest(reaction(), now=127) == "ignored"
    assert runtime.shared_ledger.get("ABCD") == old


def test_atomic_timeout_committed_by_another_connection_wins_over_stale_lookup(runtime):
    assert runtime.shared_ledger.set_business_deadline("ABCD",
        BusinessDeadline(130, "cli_sender", "ou_owner", "om_explicit_deadline"))
    with SharedTaskLedger(runtime.shared_ledger.path) as competing:
        old = runtime.shared_ledger.find_by_dispatch_message("om_dispatch")
        assert old["status"] == "pending"
        assert competing.sweep_expired(now=130)[0]["status"] == "timed_out"
        # The UPDATE must test status rather than trusting an earlier lookup.
        assert not runtime.shared_ledger.acknowledge_reaction(
            message_id="om_dispatch", from_bot="cli_sender", to_bot="cli_target", action_time=125, now=126)
        assert ingress(runtime).ingest(reaction(), now=126) == "ignored"
        assert runtime.shared_ledger.get("ABCD")["status"] == "timed_out"


def test_ack_does_not_extend_explicit_business_deadline(runtime):
    assert runtime.shared_ledger.set_business_deadline("ABCD",
        BusinessDeadline(280, "cli_sender", "ou_owner", "om_explicit_deadline"))
    assert ingress(runtime).ingest(reaction(), now=126) == "acknowledged"
    assert runtime.shared_ledger.sweep_expired(now=279.999) == []
    assert runtime.shared_ledger.get("ABCD")["status"] == "acknowledged"
    assert runtime.shared_ledger.sweep_expired(now=280)[0]["status"] == "timed_out"


def test_no_shared_ledger_mode_ignores_event(tmp_path):
    with Runtime(EP, tmp_path / "runtime", Engine(), Sender()) as runtime:
        assert runtime.shared_ledger is None
        before = local_snapshot(runtime)
        assert ingress(runtime).ingest(reaction(), now=126) == "ignored"
        assert local_snapshot(runtime) == before
        assert runtime.sender.sent == []


@pytest.mark.parametrize("overrides", [
    {"message_id": "om_wrong"}, {"from_bot": "cli_wrong"}, {"to_bot": "cli_wrong"},
    {"action_time": 99.999}, {"action_time": 126.001}, {"action_time": 130, "now": 130},
    {"now": 130}, {"now": 131}, {"action_time": float("nan")}, {"action_time": float("inf")},
    {"action_time": float("-inf")}, {"now": float("nan")}, {"now": float("inf")}, {"now": float("-inf")},
])
def test_atomic_ledger_ack_rejects_wrong_identity_and_time(runtime, overrides):
    assert runtime.shared_ledger.set_business_deadline("ABCD",
        BusinessDeadline(130, "cli_sender", "ou_owner", "om_explicit_deadline"))
    kwargs = {"message_id": "om_dispatch", "from_bot": "cli_sender", "to_bot": "cli_target", "action_time": 125, "now": 126}
    kwargs.update(overrides)
    old = runtime.shared_ledger.get("ABCD")
    assert not runtime.shared_ledger.acknowledge_reaction(**kwargs)
    assert runtime.shared_ledger.get("ABCD") == old


@pytest.mark.parametrize("action_time,now", [(100, 100), (125, 125), (129.999, 129.999),
                                                (130, 130), (86499, 86500)])
def test_atomic_ledger_ack_accepts_unix_seconds_and_inclusive_creation_and_receiving_boundaries(runtime, action_time, now):
    old = runtime.shared_ledger.get("ABCD")
    assert runtime.shared_ledger.acknowledge_reaction(
        message_id="om_dispatch", from_bot="cli_sender", to_bot="cli_target", action_time=action_time, now=now)
    assert runtime.shared_ledger.get("ABCD") == {**old, "status": "acknowledged", "updated_at": now}


def test_sdk_callback_marshals_model_and_logs_only_message_id_and_verdict(runtime, monkeypatch, caplog):
    import collab_probe.peer_ack as peer_ack
    monkeypatch.setattr(peer_ack.time, "time", lambda: 126)
    raw = reaction()
    raw["event"]["user_id"] = {"open_id": "ou_do_not_log"}
    data = lark.JSON.unmarshal(json.dumps(raw), P2ImMessageReactionCreatedV1)
    before = local_snapshot(runtime)
    with caplog.at_level(logging.INFO, logger="collab_probe.peer_ack"):
        ingress(runtime).receive_sdk(data)
    assert runtime.shared_ledger.get("ABCD")["status"] == "acknowledged"
    assert_no_local_effect(runtime, before)
    assert caplog.messages == ["incoming reaction message_id=om_dispatch verdict=acknowledged"]
    assert "ou_do_not_log" not in caplog.text


def test_sdk_callback_swallows_serialization_failure_without_logging_payload(runtime, caplog):
    class BrokenModel:
        @property
        def __dict__(self):
            raise ValueError("PRIVATE_PAYLOAD_DO_NOT_LOG")
    before, old = local_snapshot(runtime), runtime.shared_ledger.get("ABCD")
    with caplog.at_level(logging.INFO, logger="collab_probe.peer_ack"):
        ingress(runtime).receive_sdk(BrokenModel())
    assert runtime.shared_ledger.get("ABCD") == old
    assert_no_local_effect(runtime, before)
    assert caplog.messages == ["incoming reaction message_id=None verdict=ignored"]
    assert "PRIVATE_PAYLOAD_DO_NOT_LOG" not in caplog.text
    assert all(record.exc_info is None for record in caplog.records)


class LocalClient(lark.ws.Client):
    """Keep SDK dispatch real; replace only the external WebSocket connection."""
    async def _connect(self):
        self._conn = object()

    async def _disconnect(self):
        self._conn = None

    async def _ping_loop(self):
        await asyncio.Event().wait()


@pytest.mark.parametrize("deleted", [False, True])
def test_receiver_real_sdk_dispatcher_reaches_atomic_ack_but_ignores_deletion(runtime, tmp_path, monkeypatch, deleted):
    import collab_probe.peer_ack as peer_ack
    monkeypatch.setattr(peer_ack.time, "time", lambda: 126)
    raw = reaction()
    if deleted:
        raw["header"]["event_type"] = "im.message.reaction.deleted_v1"
    before, old = local_snapshot(runtime), runtime.shared_ledger.get("ABCD")
    with FeishuReceiver("cli_sender", "test-secret", lambda _: None, factory=LocalClient,
                        lease_dir=tmp_path / "leases", on_reaction_created=ingress(runtime).receive_sdk) as receiver:
        assert receiver.connected.wait(1)
        receiver.client._event_handler._do_without_validation(json.dumps(raw).encode())
    if deleted:
        assert runtime.shared_ledger.get("ABCD") == old
    else:
        assert runtime.shared_ledger.get("ABCD") == {**old, "status": "acknowledged", "updated_at": 126}
    assert_no_local_effect(runtime, before)


def test_receiver_defaults_to_noop_for_reaction_created(runtime, tmp_path):
    old = runtime.shared_ledger.get("ABCD")
    with FeishuReceiver("cli_sender", "test-secret", lambda _: None, factory=LocalClient,
                        lease_dir=tmp_path / "leases") as receiver:
        assert receiver.connected.wait(1)
        receiver.client._event_handler._do_without_validation(json.dumps(reaction()).encode())
    assert runtime.shared_ledger.get("ABCD") == old


@pytest.fixture
def socket_state():
    # macOS sockaddr_un requires a short path even with sandbox approval.
    with tempfile.TemporaryDirectory(prefix="fac-ack-", dir="/private/tmp" if Path("/private/tmp").is_dir() else "/tmp") as path:
        yield Path(path) / "gateway"


def test_gateway_passes_real_sdk_callback_through_receiver_to_shared_sqlite(tmp_path, monkeypatch, socket_state):
    import collab_probe.__main__ as gateway
    import collab_probe.codex_engine as codex_engine
    import collab_probe.model_catalog as model_catalog
    import collab_probe.shared_ledger as shared_module
    import collab_probe.peer_ack as peer_ack
    monkeypatch.setattr(peer_ack.time, "time", lambda: 126)
    shared_path, state = tmp_path / "gateway_shared.sqlite3", socket_state
    with SharedTaskLedger(shared_path) as shared:
        dispatch(shared)
    endpoint = Endpoint("sender", "cli_sender", "oc_team", {"sender": "ou_self", "target": "ou_local_peer"})
    class ModelEngine(Engine):
        cli_path = "unused-model-cli"
        def __init__(self, *args, **kwargs):
            super().__init__()
        def default_model_info(self):
            return {}
    class ModelCatalogStub:
        def __init__(self, *args, **kwargs):
            pass
        def warm_async(self):
            pass
    class NoNetwork:
        def __getattr__(self, name):
            raise AssertionError("ACK must not make an API request")
    config = SimpleNamespace(endpoint=endpoint, mode="gateway", state=state, codex_home=tmp_path / "unused-model-home",
                             workspace=tmp_path, display_name="sender", engine="codex", collab_style="natural",
                             interactive_approvals=False, feedback_enabled=False, binding_names={}, allowed_users={"ou_owner"},
                             dm_enabled=False, credentials=lambda: ("cli_sender", "test-secret"),
                             client=lambda **kwargs: NoNetwork())
    monkeypatch.setattr(gateway, "load_config", lambda *_: config)
    monkeypatch.setattr(shared_module, "DEFAULT_SHARED_LEDGER_PATH", shared_path)
    monkeypatch.setattr(codex_engine, "CodexEngine", ModelEngine)
    monkeypatch.setattr(model_catalog, "ModelCatalog", ModelCatalogStub)
    monkeypatch.setattr("sys.argv", ["collab_probe", "serve", "--config", "unused-test-config", "--agent", "sender", "--receiver-owner"])
    handlers = {}
    monkeypatch.setattr(gateway.signal, "signal", lambda sig, handler: handlers.update({sig: handler}))
    class GatewayLocalClient(LocalClient):
        async def _connect(self):
            await super()._connect()
            self._event_handler._do_without_validation(json.dumps(reaction()).encode())
            # Orderly shutdown is scheduled after the receiver has become ready.
            asyncio.get_running_loop().call_later(.15, handlers[signal.SIGTERM])
    monkeypatch.setattr(lark.ws, "Client", GatewayLocalClient)
    assert gateway.main() == 0
    with SharedTaskLedger(shared_path) as shared:
        assert shared.get("ABCD")["status"] == "acknowledged"
        assert shared.get("ABCD")["expires_at"] == 280
        assert shared.get("ABCD")["reply_message_id"] is None
        assert shared.get("ABCD")["result_body"] is None
    with sqlite3.connect(state / "ledger.sqlite3") as db:
        for table in ["jobs", "receipts", "sends", "roots", "children", "executions"]:
            assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
        # Startup installs the original-card handler even with new approvals
        # disabled; an ACK still creates no approval or execution facts.
        for table in ["approval_cards", "approval_intents", "approval_card_sends", "approval_deliveries",
                      "approval_grants", "approval_grant_uses", "approval_human_sources",
                      "approval_task_guards", "approval_audit"]:
            assert db.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()[0] == 1
            assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0


@pytest.mark.parametrize("now", [130, 131, 86500])
def test_valid_late_ok_after_health_attention_acknowledges_without_local_effect(runtime, now):
    before = local_snapshot(runtime)
    runtime.shared_ledger.observe_health(now=now)
    old = runtime.shared_ledger.get("ABCD")
    assert old["status"] == "pending" and old["health_state"] == "attention"
    raw = reaction()
    raw["event"]["action_time"] = str(int((now - 1) * 1000))
    assert ingress(runtime).ingest(raw, now=now) == "acknowledged"
    assert runtime.shared_ledger.get("ABCD") == {**old, "status": "acknowledged", "updated_at": now}
    assert_no_local_effect(runtime, before)


@pytest.mark.parametrize("action_time,now", [(130, 130), (129, 130), (129, 131)])
def test_ok_at_explicit_business_deadline_is_ignored(runtime, action_time, now):
    assert runtime.shared_ledger.set_business_deadline("ABCD",
        BusinessDeadline(130, "cli_sender", "ou_owner", "om_explicit_deadline"))
    before, old = local_snapshot(runtime), runtime.shared_ledger.get("ABCD")
    raw = reaction()
    raw["event"]["action_time"] = str(action_time * 1000)
    assert ingress(runtime).ingest(raw, now=now) == "ignored"
    assert runtime.shared_ledger.get("ABCD") == old
    assert_no_local_effect(runtime, before)
