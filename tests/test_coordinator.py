from dataclasses import replace
import json

import pytest

from collab_probe.coordinator import Coordinator
from collab_probe.ledger import Ledger, LedgerError
from collab_probe.protocol import Envelope, render_post
from collab_probe.roster import Endpoint


C = Endpoint("codex", "cli_c", "oc_test", {"codex": "ou_c_c", "hermes": "ou_h_c"})
H = Endpoint("hermes", "cli_h", "oc_test", {"codex": "ou_c_h", "hermes": "ou_h_h"})


def raw(ep, value, msg="om_1"):
    return {"header": {"app_id": ep.app_id, "event_type": "im.message.receive_v1"},
            "event": {"sender": {"sender_type": "bot", "sender_id": {"open_id": ep.bindings[value.from_agent]}},
                      "message": {"chat_id": ep.chat_id, "message_id": msg, "message_type": "post",
                                  "content": json.dumps(render_post(value, ep.bindings[value.to_agent]), ensure_ascii=False),
                                  "mentions": [{"id": {"open_id": ep.bindings[value.to_agent]}, "mentioned_type": "bot"}]}}}


def test_dispatch_result_roundtrip_with_application_scoped_ids_and_persistent_jobs(tmp_path):
    with Ledger(tmp_path / "c") as cdb, Ledger(tmp_path / "h") as hdb:
        codex, hermes = Coordinator(C, cdb), Coordinator(H, hdb)
        gen = codex.begin("p", "thread_c", "root")
        task = codex.dispatch("p", gen, "hermes", "工作", task_id="child", event_id="d1")
        codex.seal("p", gen)
        assert cdb.outgoing()[0]["request"].mention_id == "ou_h_c"
        assert hermes.ingest(raw(H, task)) == "consumed"
        assert hermes.ingest(raw(H, task)) == "consumed"
        assert len(hdb.jobs()) == 1
        hdb.bind_job("child", "session_h")
        reply = hermes.report("child", "session_h", "完成", event_id="r1")
        assert (reply.to_agent, reply.reply_to_agent, reply.parent_task_id) == ("codex", "codex", "p")
        assert hdb.outgoing()[0]["request"].mention_id == "ou_c_h"
        assert codex.ingest(raw(C, reply)) == "consumed"
        assert len(cdb.ready()) == 1
        with pytest.raises(LedgerError): hermes.report("child", "foreign_session", "越权", event_id="r2")


def test_invalid_control_is_quarantined_while_ordinary_chat_keeps_normal_path(tmp_path):
    with Ledger(tmp_path / "db") as db:
        service = Coordinator(C, db)
        assert service.ingest({"event": {"message": {"content": '{"text":"你好"}'}}}) == "ordinary"
        unknown = Envelope("r1", "unknown", "p", "root", "result", "hermes", "codex", "codex", "正文")
        assert service.ingest(raw(C, unknown)) == "quarantined"
        assert db.ready() == []
        assert db.db.execute("SELECT reason FROM quarantine").fetchone()[0] == "LedgerError"


@pytest.mark.parametrize("change", ["group", "sender", "app", "duplicate_payload"])
def test_control_invalid_metadata_or_conflict_never_changes_result(tmp_path, change):
    with Ledger(tmp_path / "db") as db:
        service = Coordinator(C, db)
        gen = service.begin("p", "t", "root")
        task = service.dispatch("p", gen, "hermes", "工作", task_id="child", event_id="d1")
        service.seal("p", gen)
        reply = replace(task, event_id="r1", kind="result", from_agent="hermes", to_agent="codex", body="完成")
        original = raw(C, reply)
        if change == "duplicate_payload": assert service.ingest(original) == "consumed"
        changed = raw(C, replace(reply, body="篡改")) if change == "duplicate_payload" else original
        if change == "group": changed["event"]["message"]["chat_id"] = "oc_foreign"
        if change == "sender": changed["event"]["sender"]["sender_id"]["open_id"] = "ou_attacker"
        if change == "app": changed["header"]["app_id"] = "cli_foreign"
        assert service.ingest(changed) == "quarantined"
        assert len(db.ready()) == (1 if change == "duplicate_payload" else 0)


def test_consumer_database_failure_does_not_fall_into_model_path(tmp_path, monkeypatch):
    with Ledger(tmp_path / "db") as db:
        service = Coordinator(C, db)
        value = Envelope("r1", "child", "p", "root", "result", "hermes", "codex", "codex", "正文")
        def fail(*_): raise OSError("private error detail")
        monkeypatch.setattr(db, "accept", fail)
        assert service.ingest(raw(C, value)) == "quarantined"


def test_sender_timeout_persists_unknown_and_is_not_automatically_retried(tmp_path):
    with Ledger(tmp_path / "db") as db:
        service = Coordinator(C, db)
        gen = service.begin("p", "t", "root")
        service.dispatch("p", gen, "hermes", "工作", task_id="child", event_id="d1")
        class Sender:
            def send(self, request): raise TimeoutError("uncertain remote write")
        with pytest.raises(TimeoutError): service.flush_one(Sender())
        assert db.outgoing()[0]["state"] == "unknown"
        assert service.flush_one(Sender()) is None


def test_successful_flush_persists_actual_message_receipt(tmp_path):
    with Ledger(tmp_path / "db") as db:
        service = Coordinator(C, db)
        gen = service.begin("p", "t", "root")
        service.dispatch("p", gen, "hermes", "工作", task_id="child", event_id="d1")
        class Sender:
            def send(self, request):
                assert request.mention_id == "ou_h_c"
                return "om_actual"
        assert service.flush_one(Sender()) == "om_actual"
        assert db.outgoing()[0]["message_id"] == "om_actual"
        assert db.outgoing()[0]["state"] == "sent"


def test_event_duplicate_records_new_message_alias_and_rejects_later_changed_payload(tmp_path):
    with Ledger(tmp_path / "db") as db:
        service = Coordinator(H, db)
        task = Envelope("d1", "child", "p", "root", "dispatch", "codex", "hermes", "codex", "工作")
        assert service.ingest(raw(H, task, "om_1")) == "consumed"
        assert service.ingest(raw(H, task, "om_alias")) == "consumed"
        changed = replace(task, event_id="d2", task_id="other", body="另一工作")
        assert service.ingest(raw(H, changed, "om_alias")) == "quarantined"
        assert len(db.jobs()) == 1


def test_unicode_escaped_control_is_consumed_without_ordinary_model_turn(tmp_path):
    with Ledger(tmp_path / "db") as db:
        service = Coordinator(H, db)
        task = Envelope("d1", "child", "p", "root", "dispatch", "codex", "hermes", "codex", "工作")
        packet = raw(H, task)
        packet["event"]["message"]["content"] = json.dumps(json.loads(packet["event"]["message"]["content"]), ensure_ascii=True)
        assert service.ingest(packet) == "consumed"
        assert len(db.jobs()) == 1
