from dataclasses import replace
import json
from threading import Event, Thread

import pytest

from collab_probe.ledger import Ledger, LedgerError
from collab_probe.protocol import Envelope
from collab_probe.task_tools import TaskContext, TaskTools
from collab_probe.coordinator import Coordinator
from test_coordinator import C, H, raw


def context(db):
    # Local trusted root, not a synthetic Feishu sender authorization.
    root = Envelope("local", "p", None, "p", "dispatch", "codex", "codex", "codex", "协作任务")
    db.intake_dispatch(C.scope, "local:p", root)
    db.claim_job("p", "a1"); db.record_job_started("p", "a1", "thread_1")
    return TaskContext("p", "thread_1", "codex", "p")


def test_dispatch_creates_separate_single_target_messages_atomically(tmp_path):
    with Ledger(tmp_path / "db") as db:
        ctx = context(db); tools = TaskTools(Coordinator(C, db))
        output = tools.call("collab_dispatch", {"tasks": [{"agent": "hermes", "body": "任务一"}, {"agent": "hermes", "body": "任务二"}]}, ctx)
        assert output["generation"] == 1
        outgoing = db.outgoing()
        assert len(outgoing) == 2
        assert len(set(item["envelope"].task_id for item in outgoing)) == 2
        for item in outgoing:
            elements = [e for row in json.loads(item["request"].content)["zh_cn"]["content"] for e in row]
            assert [e["user_id"] for e in elements if e["tag"] == "at"] == ["ou_h_c"]


def test_invalid_later_target_does_not_create_partial_batch(tmp_path):
    with Ledger(tmp_path / "db") as db:
        ctx = context(db); tools = TaskTools(Coordinator(C, db))
        with pytest.raises(ValueError):
            tools.call("collab_dispatch", {"tasks": [{"agent": "hermes", "body": "任务一"}, {"agent": "foreign", "body": "任务二"}]}, ctx)
        assert db.outgoing() == []
        assert db.task_batches("p") == []


def test_self_target_in_batch_does_not_send_valid_siblings_or_wait(tmp_path):
    with Ledger(tmp_path / "db") as db:
        ctx = context(db)
        tools = TaskTools(Coordinator(C, db))
        with pytest.raises(ValueError):
            tools.call("collab_dispatch", {"tasks": [
                {"agent": "hermes", "body": "工作"},
                {"agent": "codex", "body": "发给自己"},
            ]}, ctx)
        assert db.outgoing() == []
        assert db.task_batches("p") == []
        assert db.job("p")["state"] == "bound"


@pytest.mark.parametrize("field,value", [("session", "foreign"), ("agent", "hermes"), ("root", "foreign"), ("task", "foreign")])
def test_tools_cannot_expand_bound_host_identity(tmp_path, field, value):
    with Ledger(tmp_path / "db") as db:
        ctx = context(db); tools = TaskTools(Coordinator(C, db))
        with pytest.raises(LedgerError):
            tools.call("collab_dispatch", {"tasks": [{"agent": "hermes", "body": "工作"}]}, replace(ctx, **{field: value}))
        assert db.outgoing() == []


def test_results_preserve_failure_and_confirm_read_without_ack_message(tmp_path):
    with Ledger(tmp_path / "db") as db:
        ctx = context(db); tools = TaskTools(Coordinator(C, db))
        sent = tools.call("collab_dispatch", {"tasks": [{"agent": "hermes", "body": "工作"}]}, ctx)
        assert tools.call("collab_results", {"generation": 1, "wait_seconds": 0}, ctx)["state"] == "pending"
        value = db.outgoing()[0]["envelope"]
        reply = replace(value, event_id="r1", kind="failed", from_agent="hermes", to_agent="codex", body="没有资料")
        db.accept(C.scope, "om_r", reply)
        result = tools.call("collab_results", {"generation": sent["generation"]}, ctx)
        assert result["results"][0]["kind"] == "failed"
        assert db.batch("p", 1)["state"] == "delivered"
        assert len(db.outgoing()) == 1


def test_child_cannot_report_before_reading_own_child_results(tmp_path):
    with Ledger(tmp_path / "db") as db:
        task = Envelope("d1", "child", "p", "root", "dispatch", "codex", "hermes", "codex", "工作")
        service = Coordinator(H, db); service.ingest(raw(H, task))
        db.claim_job("child", "a1"); db.record_job_started("child", "a1", "s_h")
        ctx = TaskContext("child", "s_h", "hermes", "root"); tools = TaskTools(service)
        tools.call("collab_dispatch", {"tasks": [{"agent": "codex", "body": "帮助"}]}, ctx)
        with pytest.raises(LedgerError): tools.call("collab_report", {"body": "提前完成"}, ctx)
        assert len(db.outgoing()) == 1


def test_report_retry_is_idempotent_but_cannot_dispatch_after_reporting(tmp_path):
    with Ledger(tmp_path / "db") as db:
        task = Envelope("d1", "child", "p", "root", "dispatch", "codex", "hermes", "codex", "工作")
        service = Coordinator(H, db); service.ingest(raw(H, task))
        db.claim_job("child", "a1"); db.record_job_started("child", "a1", "s_h")
        ctx = TaskContext("child", "s_h", "hermes", "root"); tools = TaskTools(service)
        first = tools.call("collab_report", {"body": "完成"}, ctx)
        assert tools.call("collab_report", {"body": "完成"}, ctx) == first
        with pytest.raises(LedgerError):
            tools.call("collab_dispatch", {"tasks": [{"agent": "codex", "body": "迟到的工作"}]}, ctx)
        assert len(db.outgoing()) == 1


def test_concurrent_report_cannot_be_followed_by_late_dispatch(tmp_path, monkeypatch):
    import collab_probe.task_tools as module
    ready, release = Event(), Event()
    original = module.prepare
    def pause(endpoint, envelope):
        result = original(endpoint, envelope)
        ready.set(); release.wait(3)
        return result
    with Ledger(tmp_path / "db") as db:
        service = Coordinator(H, db)
        service.ingest(raw(H, Envelope("d1", "child", "p", "root", "dispatch", "codex", "hermes", "codex", "工作")))
        db.claim_job("child", "a1"); db.record_job_started("child", "a1", "s_h")
        ctx = TaskContext("child", "s_h", "hermes", "root"); tools = TaskTools(service)
        monkeypatch.setattr(module, "prepare", pause)
        errors = []
        def dispatch():
            try: tools.call("collab_dispatch", {"tasks": [{"agent": "codex", "body": "late"}]}, ctx)
            except Exception as exc: errors.append(exc)
        thread = Thread(target=dispatch); thread.start()
        try:
            assert ready.wait(1)
            tools.call("collab_report", {"body": "完成"}, ctx)
        finally:
            release.set(); thread.join(3)
        assert len(errors) == 1 and isinstance(errors[0], LedgerError)
        assert db.task_batches("child") == []
        assert len(db.outgoing()) == 1
