from concurrent.futures import ThreadPoolExecutor
import json

import pytest

from collab_probe.ledger import LedgerError
from collab_probe.muse_api import APIReadError
from test_muse_api import APPS, MUSE, response_for


class QueryAPI:
    app_id = "cli_muse"

    def __init__(self, *responses):
        self.responses = {r["data"]["items"][0]["message_id"]: r for r in responses}

    def get_message(self, message_id):
        return self.responses[message_id]


def adapter(path, **kwargs):
    from collab_probe.muse_adapter import MuseAdapter
    return MuseAdapter(MUSE, APPS, path, **kwargs)


def intake(a, **kwargs):
    response = response_for(**kwargs)
    return a.ingest(response["data"]["items"][0]["message_id"], QueryAPI(response))


def test_duplicate_delivery_creates_one_claim_and_no_host_session(tmp_path):
    with adapter(tmp_path / "db") as a:
        assert intake(a) == "consumed"
        assert intake(a) == "consumed"
        c = a.claim()
        assert (c["task_id"], c["parent_task_id"], c["root_task_id"], c["body"]) == (
            "assignment", "parent", "root", "做一个测试")
        assert a.claim() is None
        assert a.ledger.jobs() == []
        assert c["token"] not in json.dumps(a.status())


def test_two_connections_cannot_claim_same_task(tmp_path):
    with adapter(tmp_path / "db") as a, adapter(tmp_path / "db") as b:
        intake(a)
        with ThreadPoolExecutor(max_workers=2) as pool:
            claims = list(pool.map(lambda instance: instance.claim(), [a, b]))
        assert len([c for c in claims if c]) == 1


def test_busy_return_is_one_persisted_failed_to_direct_requester(tmp_path):
    with adapter(tmp_path / "db") as a:
        intake(a)
        a.claim()
        intake(a, message="om_busy", event="e_busy", task="busy_child", parent="b_parent", root="b_root",
               sender="hermes")
        intake(a, message="om_busy", event="e_busy", task="busy_child", parent="b_parent", root="b_root",
               sender="hermes")
        outgoing = a.ledger.outgoing()
        assert len(outgoing) == 1
        envelope = outgoing[0]["envelope"]
        assert (envelope.kind, envelope.task_id, envelope.parent_task_id, envelope.root_task_id,
                envelope.to_agent, envelope.reply_to_agent) == (
                    "failed", "busy_child", "b_parent", "b_root", "hermes", "hermes")
        assert "busy" in envelope.body
        post = json.loads(outgoing[0]["request"].content)
        ats = [e for row in post["zh_cn"]["content"] for e in row if e["tag"] == "at"]
        assert ats == [{"tag": "at", "user_id": "ou_hermes_in_muse"}]


def test_dispatch_results_and_report_preserve_actual_relationships(tmp_path):
    with adapter(tmp_path / "db") as a:
        intake(a)
        c = a.claim()
        child = a.dispatch(c["token"], "hermes", "只回报 OK")
        assert a.results(c["token"])["state"] == "pending"
        with pytest.raises(LedgerError):
            a.report(c["token"], "premature")
        intake(a, message="om_result", event="e_result", task=child["task_id"], parent="assignment",
               root="root", kind="result", sender="hermes", body="OK")
        with pytest.raises(LedgerError):
            a.report(c["token"], "unread")
        results = a.results(c["token"])
        assert results["state"] == "completed"
        assert [(r["from_agent"], r["kind"], r["body"]) for r in results["results"]] == [("hermes", "result", "OK")]
        report = a.report(c["token"], "已核对 OK")
        assert report["to_agent"] == "codex"
        sent = a.ledger.outgoing()[-1]["envelope"]
        assert (sent.task_id, sent.parent_task_id, sent.root_task_id, sent.to_agent) == (
            "assignment", "parent", "root", "codex")
        for operation in (lambda: a.report(c["token"], "again"),
                          lambda: a.dispatch(c["token"], "codex", "again")):
            with pytest.raises(LedgerError):
                operation()
        assert len(a.ledger.outgoing()) == 2


def test_claim_is_a_bearer_authorization_not_model_task_identity(tmp_path):
    with adapter(tmp_path / "db") as a:
        intake(a)
        c = a.claim()
        for token in ("assignment", "wrong", "", None):
            with pytest.raises(LedgerError):
                a.dispatch(token, "codex", "bad")
        with pytest.raises(ValueError):
            a.dispatch(c["token"], "unregistered", "bad")
        assert a.ledger.outgoing() == []


def test_expiry_persists_unknown_and_never_frees_slot(tmp_path):
    now = [1000]
    with adapter(tmp_path / "db", clock=lambda: now[0], lease_seconds=10) as a:
        intake(a)
        c = a.claim()
        now[0] = 1010
        with pytest.raises(LedgerError):
            a.report(c["token"], "late")
        assert a.status()["tasks"][0]["state"] == "unknown"
        assert a.claim() is None
        intake(a, task="later", event="later_event", message="om_later")
        assert a.ledger.outgoing()[0]["envelope"].kind == "failed"


def test_wrong_child_relationship_and_conflicting_duplicate_cannot_complete_task(tmp_path):
    with adapter(tmp_path / "db") as a:
        intake(a)
        c = a.claim()
        child = a.dispatch(c["token"], "hermes", "work")
        assert intake(a, task=child["task_id"], parent="wrong", sender="hermes",
                      kind="result", message="om_bad", event="e_bad") == "quarantined"
        assert a.results(c["token"])["state"] == "pending"
        changed = response_for(body="changed")
        changed["data"]["items"][0]["updated"] = True
        assert a.ingest("om_assignment", QueryAPI(changed)) == "quarantined"
        assert len(a.status()["tasks"]) == 1


def test_api_failure_retains_input_and_app_mismatch_is_not_trusted(tmp_path):
    with adapter(tmp_path / "db") as a:
        api = QueryAPI(response_for())
        api.app_id = "cli_other"
        with pytest.raises(APIReadError):
            a.ingest("om_assignment", api)
        api.app_id = "cli_muse"
        api.responses["om_assignment"] = {"code": 99991672}
        with pytest.raises(APIReadError):
            a.ingest("om_assignment", api)
        assert a.claim() is None


@pytest.mark.parametrize("missing", ["data", "body", "sender", "sender.id", "chat_id", "msg_type"])
def test_incomplete_authenticated_query_is_a_read_failure_not_an_ack(tmp_path, missing):
    with adapter(tmp_path / "db") as a:
        response = response_for()
        if missing == "data":
            response.pop("data")
        elif missing == "sender.id":
            response["data"]["items"][0]["sender"].pop("id")
        else:
            response["data"]["items"][0].pop(missing)
        api = QueryAPI(response_for())
        api.responses["om_assignment"] = response
        with pytest.raises(APIReadError):
            a.ingest("om_assignment", api)
        assert a.status()["quarantined"] == 0
        assert a.claim() is None


def test_explicit_recovery_revokes_claim_but_keeps_unsent_outbox(tmp_path):
    with adapter(tmp_path / "db") as a:
        intake(a)
        c = a.claim()
        a.dispatch(c["token"], "hermes", "work")
    with adapter(tmp_path / "db") as a:
        # Opening a CLI connection must not revoke a live claim.
        assert a.status()["tasks"][0]["state"] == "active"
        a.recover()
        assert a.status()["tasks"][0]["state"] == "unknown"
        with pytest.raises(LedgerError):
            a.results(c["token"])
        assert a.claim() is None
        assert a.ledger.outgoing()[0]["state"] == "pending"


def test_send_ack_loss_is_unknown_and_is_not_retried(tmp_path):
    class LostAck:
        def send(self, request):
            raise TimeoutError("ack lost")

    class Receipt:
        def send(self, request):
            return "om_real_receipt"

    with adapter(tmp_path / "db") as a:
        intake(a)
        c = a.claim()
        a.report(c["token"], "done")
        with pytest.raises(TimeoutError):
            a.flush_one(LostAck())
        assert a.ledger.outgoing()[0]["state"] == "unknown"
        assert a.flush_one(Receipt()) is None
    with adapter(tmp_path / "db") as a:
        a.recover()
        assert a.ledger.outgoing()[0]["state"] == "unknown"
        assert a.flush_one(Receipt()) is None


def test_pending_send_survives_restart_and_completion_releases_execution_slot(tmp_path):
    class Receipt:
        def send(self, request):
            return "om_real_receipt"

    with adapter(tmp_path / "db") as a:
        intake(a)
        a.report(a.claim()["token"], "done")
    with adapter(tmp_path / "db") as a:
        assert a.flush_one(Receipt()) == "om_real_receipt"
        assert a.ledger.outgoing()[0]["state"] == "sent"
        intake(a, task="next", event="next_event", message="om_next")
        assert a.claim()["task_id"] == "next"


def test_state_rejects_roster_changes(tmp_path):
    with adapter(tmp_path / "db"):
        pass
    from collab_probe.muse_adapter import MuseAdapter
    changed = dict(APPS, codex="cli_impostor")
    with pytest.raises(LedgerError):
        MuseAdapter(MUSE, changed, tmp_path / "db")


def test_synthetic_muse_codex_hermes_round_trip_uses_existing_peer_protocol(tmp_path):
    """Protocol/SQLite integration only; no actual agent or cloud was executed."""
    from collab_probe.coordinator import Coordinator
    from collab_probe.ledger import Ledger
    from collab_probe.roster import Endpoint
    C = Endpoint("codex", "cli_codex", "oc_team", {
        "codex": "ou_codex_in_codex", "muse": "ou_muse_in_codex", "hermes": "ou_hermes_in_codex"})
    H = Endpoint("hermes", "cli_hermes", "oc_team", {
        "codex": "ou_codex_in_hermes", "muse": "ou_muse_in_hermes", "hermes": "ou_hermes_in_hermes"})
    def sdk_fixture(envelope, receiver):
        return {"header": {"app_id": receiver.app_id, "event_type": "im.message.receive_v1"},
                "event": {"sender": {"sender_type": "bot", "sender_id": {"open_id": receiver.bindings[envelope.from_agent]}},
                          "message": {"chat_id": "oc_team", "message_id": "om_" + envelope.event_id,
                                      "message_type": "post", "content": response_for(
                                          event=envelope.event_id, task=envelope.task_id,
                                          parent=envelope.parent_task_id, root=envelope.root_task_id,
                                          sender=envelope.from_agent, target=envelope.to_agent,
                                          kind=envelope.kind, body=envelope.body)["data"]["items"][0]["body"]["content"],
                                      "mentions": [{"mentioned_type": "bot", "id": {"open_id": receiver.bindings[receiver.agent]}}]}}}
    with Ledger(tmp_path / "codex.db") as cd, Ledger(tmp_path / "hermes.db") as hd, adapter(tmp_path / "muse.db") as m:
        codex, hermes = Coordinator(C, cd), Coordinator(H, hd)
        generation = codex.begin("human_root", "fixture_root_session", "human_root")
        assigned = codex.dispatch("human_root", generation, "muse", "让 Codex 请 Hermes 只回报 BUNDLE_OK")
        codex.seal("human_root", generation)
        intake(m, event=assigned.event_id, task=assigned.task_id, parent="human_root", root="human_root")
        claim = m.claim()
        muse_to_codex = m.dispatch(claim["token"], "codex", "请 Hermes 只回报 BUNDLE_OK")
        assert codex.ingest(sdk_fixture(m.ledger.outgoing()[0]["envelope"], C)) == "consumed"
        cd.bind_job(muse_to_codex["task_id"], "fixture_child_session")
        generation2 = codex.begin(muse_to_codex["task_id"], "fixture_child_session", "human_root")
        child = codex.dispatch(muse_to_codex["task_id"], generation2, "hermes", "只回报 BUNDLE_OK")
        codex.seal(muse_to_codex["task_id"], generation2)
        assert hermes.ingest(sdk_fixture(child, H)) == "consumed"
        hd.bind_job(child.task_id, "fixture_hermes_session")
        reply = hermes.report(child.task_id, "fixture_hermes_session", "BUNDLE_OK")
        assert codex.ingest(sdk_fixture(reply, C)) == "consumed"
        actual = json.loads(cd.read_results(muse_to_codex["task_id"], generation2)["body"])[0]["body"]
        reply2 = codex.report(muse_to_codex["task_id"], "fixture_child_session", actual)
        intake(m, message="om_codex_reply", event=reply2.event_id, task=reply2.task_id,
               parent=assigned.task_id, root="human_root", kind="result", sender="codex", body=reply2.body)
        assert m.results(claim["token"])["results"][0]["body"] == "BUNDLE_OK"
        m.report(claim["token"], actual)
        assert codex.ingest(sdk_fixture(m.ledger.outgoing()[-1]["envelope"], C)) == "consumed"
        final = json.loads(cd.read_results("human_root", generation)["body"])
        assert [(r["from_agent"], r["body"]) for r in final] == [("muse", "BUNDLE_OK")]
