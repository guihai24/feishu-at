"""Host-provisioned global application identities survive the real dispatch path."""

from dataclasses import replace
from types import MappingProxyType

import pytest

from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.config import load_config
from collab_probe.peer_ack import PeerAckIngress
from collab_probe.protocol import ProtocolError
from collab_probe.root_ingress import RootIngress
from collab_probe.roster import Endpoint
from collab_probe.runtime import Runtime
from collab_probe.shared_ledger import SharedTaskLedger, SingleFlightBusyError
from collab_probe.task_tools import TaskContext
from test_config import write_config
from test_natural_collab import DirectAnswerCodexStub, DispatchingAgyStub, _bot_post_event
from test_runtime import Engine, Sender, settle


def local_snapshot(runtime):
    tables = [row[0] for row in runtime.ledger.db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
    return {table: [tuple(row) for row in runtime.ledger.db.execute(f'SELECT * FROM "{table}"')] for table in tables}


def test_real_tasktools_producer_generates_global_muse_id_and_official_ok_acknowledges(tmp_path):
    endpoint = Endpoint("sender", "cli_sender", "oc_team", {"sender": "ou_sender", "muse": "ou_muse_in_sender"},
                        app_bindings={"muse": "cli_muse"})
    sender = Sender()
    with Runtime(endpoint, tmp_path / "sender", DispatchingAgyStub(target="muse"), sender,
                 natural_collab=True) as runtime:
        root = runtime.run_local("请 Muse 协作", requester="ou_owner", message_id="om_human")
        settle(runtime, lambda: runtime.ledger.execution(root)["state"] == "waiting" and len(sender.sent) == 1)
        row = runtime.shared_ledger.find_by_dispatch_message("om_1")
        assert row["to_bot"] == "cli_muse"
        assert row["to_agent"] == "muse"
        assert row["from_bot"] == "cli_sender"
        acquired = runtime.shared_ledger.lease(row["task_id"])["acquired_at"]
        assert row["ack_deadline"] == acquired + 30
        assert row["expires_at"] == acquired + 180
        approval = ApprovalCardHandler(runtime.ledger, "cli_sender")
        approval.register_card("pending-op", chat_id="oc_team", message_id="om_approval", expected_user="ou_owner",
                               disclosure={"purpose": "test", "impact": "test"}, deadline=row["expires_at"])
        before, sent_before = local_snapshot(runtime), list(sender.sent)
        raw = {"header": {"app_id": "cli_sender", "event_type": "im.message.reaction.created_v1"},
               "event": {"message_id": "om_1", "operator_type": "app", "app_id": "cli_muse",
                         "reaction_type": {"emoji_type": "OK"},
                         "action_time": str(int((row["created_at"] + 20) * 1000))}}
        assert PeerAckIngress(runtime).ingest(raw, now=row["created_at"] + 21) == "acknowledged"
        assert runtime.shared_ledger.get(row["task_id"]) == {**row, "status": "acknowledged", "updated_at": row["created_at"] + 21}
        assert local_snapshot(runtime) == before
        assert sender.sent == sent_before
        assert approval.get("pending-op")["state"] == "pending"


def provided_endpoint(*, app_bindings=None):
    return Endpoint("sender", "cli_sender", "oc_team", {"sender": "ou_sender", "muse": "ou_muse_in_sender"},
                    app_bindings={} if app_bindings is None else app_bindings)


def bound_root(runtime):
    root = runtime.run_local("host bound task")
    runtime.ledger.claim_job(root, "attempt")
    runtime.ledger.record_job_started(root, "attempt", "session")
    return TaskContext(root, "session", runtime.endpoint.agent, root)


def test_optional_application_map_defaults_only_self_and_is_immutable():
    endpoint = Endpoint("sender", "cli_sender", "oc_team", {"sender": "ou_self", "muse": "ou_peer"})
    assert dict(endpoint.app_bindings) == {"sender": "cli_sender"}
    with pytest.raises(TypeError):
        endpoint.app_bindings["muse"] = "cli_muse"


def test_provisioned_map_copies_operator_facts_and_allows_absent_aliases_and_duplicate_apps():
    facts = {"muse": "cli_muse", "muse_backup": "cli_muse", "future_alias": "cli_future"}
    endpoint = provided_endpoint(app_bindings=facts)
    facts["muse"] = "cli_modified"
    assert dict(endpoint.app_bindings) == {"sender": "cli_sender", "muse": "cli_muse",
                                           "muse_backup": "cli_muse", "future_alias": "cli_future"}
    assert "future_alias" not in endpoint.bindings
    with pytest.raises(TypeError):
        endpoint.app_bindings["future_alias"] = "cli_modified"


@pytest.mark.parametrize("mapping", [[], "cli_muse", 1, {"muse": ""}, {"muse": None}, {"muse": 1},
                                     {"muse": "all"}, {"all": "cli_muse"}, {"": "cli_muse"},
                                     {" ": "cli_muse"}, {1: "cli_muse"}, {"muse": "muse"},
                                     {"muse": "ou_local"}, {"muse": "cli_"}, {"muse": "cli_muse "},
                                     {"sender": "cli_foreign"}])
def test_invalid_operator_application_mappings_are_rejected_without_echoing_values(mapping):
    with pytest.raises(ValueError, match="application"):
        provided_endpoint(app_bindings=mapping)


def test_load_config_reads_public_app_ids_without_loading_credential_reference(tmp_path):
    path = write_config(tmp_path / "config.toml", '\n[agents.codex.binding_app_ids]\nhermes = "cli_h"\nfuture = "cli_future"\n')
    config = load_config(path, "codex")
    assert dict(config.endpoint.app_bindings) == {"codex": "cli_c", "hermes": "cli_h", "future": "cli_future"}
    assert not config.credential_file.exists()
    old = load_config(write_config(tmp_path / "old.toml"), "codex")
    assert dict(old.endpoint.app_bindings) == {"codex": "cli_c"}


@pytest.mark.parametrize("value", ['"muse"', '[]', '{hermes="all"}', '{codex="cli_other"}'])
def test_load_config_rejects_invalid_app_map_before_credentials_are_read(tmp_path, value):
    path = write_config(tmp_path / "config.toml")
    path.write_text(path.read_text().replace('[agents.codex.bindings]', f'binding_app_ids = {value}\n[agents.codex.bindings]'))
    with pytest.raises(ValueError, match="application"):
        load_config(path, "codex")


def test_runtime_refresh_removal_rebinding_and_restart_preserve_provisioned_facts(tmp_path):
    endpoint = provided_endpoint(app_bindings={"muse": "cli_muse", "future": "cli_future"})
    state = tmp_path / "sender"
    with Runtime(endpoint, state, Engine(), Sender(), natural_collab=True) as runtime:
        assert dict(runtime.endpoint.app_bindings) == {"sender": "cli_sender", "muse": "cli_muse", "future": "cli_future"}
        assert runtime.unbind_team_member("muse")
        assert "muse" not in runtime.endpoint.bindings
        assert runtime.endpoint.app_bindings["muse"] == "cli_muse"
        runtime.bind_team_member("muse", "ou_new_muse_in_sender", chat_id="oc_team")
        runtime.bind_team_member("future", "ou_future_in_sender", chat_id="oc_team")
        assert runtime.endpoint.bindings["muse"] == "ou_new_muse_in_sender"
        assert runtime.endpoint.app_bindings["muse"] == "cli_muse"
        assert runtime.endpoint.app_bindings["future"] == "cli_future"
        assert runtime.coordinator.endpoint is runtime.endpoint
    with Runtime(endpoint, state, Engine(), Sender(), natural_collab=True) as reopened:
        assert reopened.endpoint.bindings["muse"] == "ou_new_muse_in_sender"
        assert reopened.endpoint.app_bindings["muse"] == "cli_muse"
        assert reopened.endpoint.app_bindings["future"] == "cli_future"


@pytest.mark.parametrize("targets", [[{"agent": "muse", "body": "missing map"}],
                                      [{"agent": "known", "body": "valid first"}, {"agent": "muse", "body": "missing second map"}]])
def test_missing_global_app_mapping_rejects_whole_intent_before_any_shared_or_local_child(tmp_path, targets):
    endpoint = Endpoint("sender", "cli_sender", "oc_team", {"sender": "ou_self", "muse": "ou_muse", "known": "ou_known"},
                        app_bindings={"known": "cli_known"})
    with Runtime(endpoint, tmp_path / "sender", Engine(), Sender(), natural_collab=True) as runtime:
        context = bound_root(runtime)
        before = local_snapshot(runtime)
        with pytest.raises(ProtocolError, match="host-provisioned.*app_id"):
            runtime.tools.call("collab_dispatch", {"tasks": targets}, context)
        assert local_snapshot(runtime) == before
        assert runtime.shared_ledger.db.execute("SELECT COUNT(*) FROM shared_tasks").fetchone()[0] == 0
        assert runtime.sender.sent == []


def test_protocol_mode_still_dispatches_without_global_peer_mapping(tmp_path):
    endpoint = provided_endpoint()
    with Runtime(endpoint, tmp_path / "sender", Engine(), Sender()) as runtime:
        context = bound_root(runtime)
        result = runtime.tools.call("collab_dispatch", {"tasks": [{"agent": "muse", "body": "protocol task"}]}, context)
        assert result["state"] == "waiting"
        assert len(runtime.ledger.outgoing()) == 1
        assert runtime.ledger.outgoing()[0]["request"].mention_id == "ou_muse_in_sender"


def test_model_cannot_override_host_target_app_id(tmp_path):
    endpoint = provided_endpoint(app_bindings={"muse": "cli_muse"})
    with Runtime(endpoint, tmp_path / "sender", Engine(), Sender(), natural_collab=True) as runtime:
        context = bound_root(runtime)
        with pytest.raises(ValueError, match="one agent and text body"):
            runtime.tools.call("collab_dispatch", {"tasks": [{"agent": "muse", "body": "task", "app_id": "cli_other"}]}, context)
        assert runtime.shared_ledger.db.execute("SELECT COUNT(*) FROM shared_tasks").fetchone()[0] == 0
        assert runtime.ledger.outgoing() == []


def test_whole_intent_preflight_creates_no_rows_if_later_target_is_unconfirmed(tmp_path):
    endpoint = Endpoint("sender", "cli_sender", "oc_team", {"sender": "ou_self", "muse": "ou_muse", "peer": "ou_peer"},
                        app_bindings={"muse": "cli_muse", "peer": "cli_peer"})
    with Runtime(endpoint, tmp_path / "sender", Engine(), Sender(), natural_collab=True) as runtime:
        runtime.unbind_team_member("peer")
        context = bound_root(runtime)
        with pytest.raises(ProtocolError, match="not confirmed"):
            runtime.tools.call("collab_dispatch", {"tasks": [{"agent": "muse", "body": "valid"},
                                                              {"agent": "peer", "body": "unconfirmed target"}]}, context)
        rows = runtime.shared_ledger.db.execute("SELECT status FROM shared_tasks").fetchall()
        assert rows == []
        assert runtime.ledger.outgoing() == []
        assert runtime.ledger.task_batches(context.task) == []


@pytest.mark.parametrize("reference", ["dispatch_message", "short_tag"])
@pytest.mark.parametrize("source_alias", ["sender", "sender_at_muse"])
def test_two_real_runtimes_adopt_global_source_and_target_with_different_local_aliases_and_return_attributed_result(tmp_path, reference, source_alias):
    owner_ep = Endpoint("sender", "cli_sender", "oc_team", {"sender": "ou_sender_self", "local_muse": "ou_muse_in_sender"},
                        app_bindings={"local_muse": "cli_muse"})
    peer_ep = Endpoint("muse_host", "cli_muse", "oc_team", {"muse_host": "ou_muse_self", source_alias: "ou_sender_in_muse"},
                       app_bindings={source_alias: "cli_sender"})
    owner_sender, peer_sender = Sender(), Sender()
    with (SharedTaskLedger(tmp_path / "shared.sqlite3") as shared,
          SharedTaskLedger(tmp_path / "shared.sqlite3") as peer_shared,
          Runtime(owner_ep, tmp_path / "owner", DispatchingAgyStub(target="local_muse"), owner_sender,
                  natural_collab=True, shared_ledger=shared) as owner,
          Runtime(peer_ep, tmp_path / "peer", DirectAnswerCodexStub(reply="Muse result"), peer_sender,
                  natural_collab=True, shared_ledger=peer_shared) as peer):
        root = owner.run_local("ask Muse", requester="ou_owner", message_id="om_human")
        settle(owner, lambda: owner.ledger.execution(root)["state"] == "waiting" and len(owner_sender.sent) == 1)
        row = shared.find_by_dispatch_message("om_1")
        assert row["to_bot"] == "cli_muse" and row["to_agent"] == "local_muse"
        assert owner_sender.sent[0].mention_id == "ou_muse_in_sender"
        incoming_mid = "om_1" if reference == "dispatch_message" else "om_forwarded_tag"
        raw = _bot_post_event("cli_muse", incoming_mid, "ou_sender_in_muse", "ou_muse_self", owner_sender.sent[0].content)
        assert RootIngress(peer, {"ou_peer_owner"}).ingest(raw) == "peer_natural"
        assert shared.get(row["task_id"])["status"] == "running"
        peer_task = next(task for task, tid in peer._peer_shared_task_ids.items() if tid == row["task_id"])
        assert peer.coordinator.parent_shared_tasks[peer_task] == (row["root_id"], row["task_id"])
        settle(peer, lambda: len(peer_sender.sent) == 1)
        reply = peer_sender.sent[0]
        assert reply.reply_to_message_id == incoming_mid
        assert row["task_id"] in reply.content
        assert reply.mention_id == "ou_sender_in_muse"
        result = _bot_post_event("cli_sender", "om_peer_result", "ou_muse_in_sender", "ou_sender_self",
                                 reply.content, parent_id=reply.reply_to_message_id)
        assert RootIngress(owner, {"ou_owner"}).ingest(result) == "consumed"
        assert shared.get(row["task_id"])["status"] == "done"
        assert shared.get(row["task_id"])["reply_message_id"] == "om_peer_result"
        assert shared.get(row["task_id"])["match_source"] == ("parent_id" if reference == "dispatch_message" else "task_id")
        settle(owner, lambda: owner.ledger.job(root)["state"] == "completed")
        assert "Muse result" in owner.ledger.execution(root)["final_response"]


def test_global_single_flight_unifies_different_aliases_across_sender_runtimes(tmp_path):
    first_ep = Endpoint("first", "cli_first", "oc_team", {"first": "ou_first", "muse": "ou_muse_in_first"},
                        app_bindings={"muse": "cli_muse"})
    second_ep = Endpoint("second", "cli_second", "oc_team", {"second": "ou_second", "another_muse": "ou_muse_in_second"},
                         app_bindings={"another_muse": "cli_muse"})
    with (SharedTaskLedger(tmp_path / "shared.sqlite3") as shared,
          SharedTaskLedger(tmp_path / "shared.sqlite3") as second_shared,
          Runtime(first_ep, tmp_path / "first", Engine(), Sender(), natural_collab=True, shared_ledger=shared) as first,
          Runtime(second_ep, tmp_path / "second", Engine(), Sender(), natural_collab=True, shared_ledger=second_shared) as second):
        from root_control_fixtures import fixture_queue_permit, fixture_queue_wait
        first_context, second_context = bound_root(first), bound_root(second)
        first_permit=fixture_queue_permit(first,first_context)
        first_data=first.tools.call("collab_dispatch", {"tasks": [{"agent": "muse", "body": "first"}]}, first_context)
        assert first.target_queue.dispatch_one()=='om_1'
        fixture_queue_wait(first,first_context,first_data['generation'],first_permit)
        second_permit=fixture_queue_permit(second,second_context)
        second_data=second.tools.call("collab_dispatch", {"tasks": [{"agent": "another_muse", "body": "second"}]}, second_context)
        assert second.target_queue.dispatch_one() is None
        fixture_queue_wait(second,second_context,second_data['generation'],second_permit)
        rows = shared.db.execute("SELECT task_id,to_bot,to_agent,status FROM shared_tasks ORDER BY rowid").fetchall()
        assert [(row['to_bot'],row['to_agent'],row['status']) for row in rows] == [
            ("cli_muse","muse","pending"),("cli_muse","another_muse","queued")]
        assert shared.lease(first_data['children'][0]['short_task_id'])['state']=='sent'
        assert shared.lease(second_data['children'][0]['short_task_id']) is None
        assert len(first.sender.sent)==1 and second.sender.sent == []
        with pytest.raises(SingleFlightBusyError):
            shared.create_dispatch(root_id='strict-negative',parent_task_id=None,chat_id='oc_team',
                from_bot='cli_second',to_bot='cli_muse',from_agent='second',to_agent='another_muse')




def test_application_map_roundtrips_chat_only_dataclass_replace_and_remains_immutable():
    endpoint = provided_endpoint(app_bindings={"muse": "cli_muse", "future": "cli_future"})
    clone = replace(endpoint, chat_id="oc_other")
    assert clone.chat_id == "oc_other"
    assert dict(clone.app_bindings) == {"sender": "cli_sender", "muse": "cli_muse", "future": "cli_future"}
    assert clone.app_bindings is not endpoint.app_bindings
    assert dict(clone.bindings) == {"sender": "ou_sender", "muse": "ou_muse_in_sender"}
    with pytest.raises(TypeError):
        clone.app_bindings["muse"] = "cli_changed"
    assert endpoint.app_bindings["muse"] == "cli_muse"


def test_dataclass_replace_cannot_change_own_app_while_inheriting_wrong_self_mapping():
    endpoint = provided_endpoint(app_bindings={"muse": "cli_muse"})
    with pytest.raises(ValueError, match="self application binding mismatch"):
        replace(endpoint, app_id="cli_foreign")


@pytest.mark.parametrize("mapping", [{"muse": ""}, {"muse": None}, {"muse": 1}, {"muse": "all"},
                                     {"all": "cli_muse"}, {"": "cli_muse"}, {" ": "cli_muse"},
                                     {1: "cli_muse"}, {"muse": "muse"}, {"muse": "ou_local"},
                                     {"muse": "cli_"}, {"muse": "cli_muse "}, {"sender": "cli_foreign"}])
def test_readonly_dictionary_input_still_validates_all_app_entries_and_self_match(mapping):
    with pytest.raises(ValueError, match="application"):
        provided_endpoint(app_bindings=MappingProxyType(mapping))


@pytest.mark.parametrize("source_map", [{}, {"sender": "cli_foreign"}])
def test_short_tag_without_correct_host_source_mapping_cannot_adopt_shared_parent_but_still_replies_normally(tmp_path, source_map):
    owner_ep = Endpoint("sender", "cli_sender", "oc_team", {"sender": "ou_sender_self", "local_muse": "ou_muse_in_sender"},
                        app_bindings={"local_muse": "cli_muse"})
    # The same literal source alias would have passed the old from_agent check;
    # only the operator's global source map may authorize shared adoption.
    peer_ep = Endpoint("muse_host", "cli_muse", "oc_team", {"muse_host": "ou_muse_self", "sender": "ou_sender_in_muse"},
                       app_bindings=source_map)
    owner_sender, peer_sender = Sender(), Sender()
    with (SharedTaskLedger(tmp_path / "shared.sqlite3") as shared,
          SharedTaskLedger(tmp_path / "shared.sqlite3") as peer_shared,
          Runtime(owner_ep, tmp_path / "owner", DispatchingAgyStub(target="local_muse"), owner_sender,
                  natural_collab=True, shared_ledger=shared) as owner,
          Runtime(peer_ep, tmp_path / "peer", DirectAnswerCodexStub(reply="ordinary Muse reply"), peer_sender,
                  natural_collab=True, shared_ledger=peer_shared) as peer):
        root = owner.run_local("ask Muse", requester="ou_owner", message_id="om_human")
        settle(owner, lambda: owner.ledger.execution(root)["state"] == "waiting" and len(owner_sender.sent) == 1)
        old = shared.find_by_dispatch_message("om_1")
        raw = _bot_post_event("cli_muse", "om_only_tag", "ou_sender_in_muse", "ou_muse_self", owner_sender.sent[0].content)
        assert RootIngress(peer, {"ou_peer_owner"}).ingest(raw) == "peer_natural"
        assert shared.get(old["task_id"]) == old
        assert peer._peer_shared_task_ids == {}
        assert peer.coordinator.parent_shared_tasks == {}
        settle(peer, lambda: len(peer_sender.sent) == 1)
        assert peer_sender.sent[0].reply_to_message_id == "om_only_tag"
        assert peer_sender.sent[0].mention_id == "ou_sender_in_muse"
        assert old["task_id"] in peer_sender.sent[0].content
        assert "ordinary Muse reply" in peer_sender.sent[0].content
        assert shared.get(old["task_id"])["status"] == "pending"
