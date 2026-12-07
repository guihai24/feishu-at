import json
import time
from threading import Event, Thread
from dataclasses import replace

import pytest

from collab_probe.protocol import Envelope
from collab_probe.runtime import Runtime, EngineOutput
from test_coordinator import C, H, raw


def settle(runtime, predicate):
    end = time.monotonic() + 3
    while time.monotonic() < end:
        runtime.tick()
        if predicate():
            return
        time.sleep(.01)
    assert predicate(), "runtime did not reach expected state"


class Engine:
    def __init__(self, work=None):
        self.work = work
        self.tools = None
        self.resumed = []

    def prepare(self, task, attempt):
        return "actual_" + task

    def run(self, context, prompt):
        if self.work:
            return self.work(self.tools, context, prompt)
        return EngineOutput("完成", [])

    def resume(self, context, history, notice):
        self.resumed.append(context.session)
        data = self.tools.call("collab_results", {"generation": notice["generation"]}, context)
        return EngineOutput("汇总:" + data["results"][0]["body"], history)

    def close(self):
        pass


class Sender:
    def __init__(self):
        self.sent = []

    def send(self, request, *, write_guard=None):
        if write_guard is not None:
            with write_guard():
                self.sent.append(request)
                return "om_" + str(len(self.sent))
        self.sent.append(request)
        return "om_" + str(len(self.sent))


def test_duplicate_dispatch_executes_once_and_report_survives_restart(tmp_path):
    sender = Sender()
    task = Envelope("d1", "child", "p", "root", "dispatch", "codex", "hermes", "codex", "工作")
    with Runtime(H, tmp_path, Engine(), sender) as runtime:
        runtime.ingest(raw(H, task)); runtime.ingest(raw(H, task))
        settle(runtime, lambda: runtime.ledger.execution("child")["state"] == "completed")
        assert runtime.ledger.job("child")["session"] == "actual_child"
        assert len(runtime.ledger.jobs()) == 1
        assert len(runtime.ledger.outgoing()) == 1
    with Runtime(H, tmp_path, Engine(), sender) as reopened:
        reopened.tick(); reopened.tick()
        assert len(sender.sent) == 1
        assert reopened.ledger.outgoing()[0]["message_id"] == "om_1"


def test_explicit_report_is_not_replaced_by_default_final_response(tmp_path):
    def work(tools, context, prompt):
        tools.call("collab_report", {"body": "显式结果"}, context)
        return EngineOutput("重复摘要不应发送", [])
    task = Envelope("d1", "child", "p", "root", "dispatch", "codex", "hermes", "codex", "工作")
    with Runtime(H, tmp_path, Engine(work), Sender()) as runtime:
        runtime.ingest(raw(H, task))
        settle(runtime, lambda: runtime.ledger.execution("child")["state"] == "completed")
        assert [o["envelope"].body for o in runtime.ledger.outgoing()] == ["显式结果"]


def test_waiting_root_reopens_and_resumes_original_session_without_rerunning(tmp_path):
    def dispatch(tools, context, prompt):
        tools.call("collab_dispatch", {"tasks": [{"agent": "hermes", "body": "研究"}]}, context)
        return EngineOutput("等待子任务", [{"role": "assistant", "content": "等待子任务"}])
    with Runtime(C, tmp_path, Engine(dispatch), Sender()) as runtime:
        root = runtime.run_local("请协作")
        settle(runtime, lambda: runtime.ledger.execution(root)["state"] == "waiting")
        value = runtime.ledger.outgoing()[0]["envelope"]
        session = runtime.ledger.job(root)["session"]
    engine = Engine()
    with Runtime(C, tmp_path, engine, Sender()) as reopened:
        reply = replace(value, event_id="r1", kind="result", from_agent="hermes", to_agent="codex", body="真实资料")
        reopened.ingest(raw(C, reply))
        settle(reopened, lambda: reopened.ledger.job(root)["state"] == "completed")
        assert engine.resumed == [session]
        assert reopened.ledger.execution(root)["final_response"] == "汇总:真实资料"
        assert reopened.ledger.batch(root, 1)["state"] == "delivered"


def test_same_state_directory_rejects_second_runtime(tmp_path):
    with Runtime(C, tmp_path, Engine(), Sender()):
        with pytest.raises(RuntimeError, match="owned"):
            Runtime(C, tmp_path, Engine(), Sender())


def test_crashed_model_is_blocked_and_never_automatically_rerun(tmp_path):
    def crash(*_):
        raise TimeoutError("unknown provider effect")
    with Runtime(C, tmp_path, Engine(crash), Sender()) as runtime:
        root = runtime.run_local("任务")
        settle(runtime, lambda: runtime.ledger.job(root)["state"] == "blocked")
    with Runtime(C, tmp_path, Engine(), Sender()) as reopened:
        reopened.tick()
        assert reopened.ledger.job(root)["state"] == "blocked"


def test_root_public_delivery_is_durable_and_mentions_only_requesting_user(tmp_path):
    sender = Sender()
    with Runtime(C, tmp_path, Engine(), sender) as runtime:
        root = runtime.run_local("工作", requester="ou_human")
        settle(runtime, lambda: runtime.ledger.job(root)["state"] == "completed")
    with Runtime(C, tmp_path, Engine(), sender) as reopened:
        reopened.tick(); reopened.tick()
        assert len(sender.sent) == 1
        post = json.loads(sender.sent[0].content)["zh_cn"]
        tags = [e for row in post["content"] for e in row]
        assert [e["user_id"] for e in tags if e["tag"] == "at"] == ["ou_human"]
        assert "COLLAB" not in sender.sent[0].content


def test_nested_help_can_execute_while_parent_model_is_waiting(tmp_path):
    release = Event()
    def work(tools, context, prompt):
        if prompt == "parent":
            release.wait(3)
        return EngineOutput("help completed", [])
    with Runtime(C, tmp_path, Engine(work), Sender()) as runtime:
        root = runtime.run_local("parent")
        runtime.tick()
        task = Envelope("help", "nested_help", "h_parent", root, "dispatch", "hermes", "codex", "hermes", "child")
        runtime.ingest(raw(C, task))
        try:
            settle(runtime, lambda: runtime.ledger.job("nested_help")["state"] == "report_queued")
            assert runtime.ledger.execution(root)["state"] == "bound"
        finally:
            release.set()


def test_close_waits_for_known_send_receipt_before_releasing_ownership(tmp_path):
    entered, release, closed = Event(), Event(), Event()
    class SlowSender:
        def send(self, request):
            entered.set(); release.wait(3)
            return "om_known"
    runtime = Runtime(C, tmp_path, Engine(), SlowSender())
    root = runtime.run_local("work", requester="ou_human")
    runtime.tick()
    deadline = time.monotonic() + 2
    while runtime.ledger.job(root)["state"] != "completed" and time.monotonic() < deadline:
        time.sleep(.01)
    assert runtime.ledger.job(root)["state"] == "completed"
    sender_thread = Thread(target=runtime.tick)
    sender_thread.start()
    assert entered.wait(1)
    def close():
        runtime.close(); closed.set()
    closer = Thread(target=close); closer.start()
    try:
        assert not closed.wait(.1), "close released ownership during a live send"
        with pytest.raises(RuntimeError, match="owned"):
            Runtime(C, tmp_path, Engine(), Sender())
    finally:
        release.set(); sender_thread.join(3); closer.join(3)
    with Runtime(C, tmp_path, Engine(), Sender()) as reopened:
        assert reopened.ledger.root(root)["message"] == "om_known"
        assert reopened.ledger.root(root)["state"] == "sent"
