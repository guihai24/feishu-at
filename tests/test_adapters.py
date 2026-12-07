import json
import threading
from types import SimpleNamespace as NS

import pytest

from collab_probe.adapters import CodexAdapter, HermesAdapter
from collab_probe.coordinator import Coordinator
from collab_probe.ledger import Ledger, LedgerError
from test_coordinator import C, raw
from test_ledger import batch, result


def test_codex_restores_bound_thread_and_records_turn_before_waiting(tmp_path):
    with Ledger(tmp_path / "db") as db:
        generation = batch(db)
        db.accept(C.scope, "om_r", result())
        resumed = []
        client = NS(thread_resume=lambda ident: resumed.append(ident))
        class Thread:
            def __init__(self, client, ident): assert ident == "thread_1"
            def turn(self, message, **options):
                assert message.tool_name == "collab_results"
                assert json.loads(message.content)[0]["task_id"] == "c1"
                assert db.batch("p", generation)["state"] == "starting"
                def run():
                    assert db.batch("p", generation)["turn"] == "turn_real"
                    return NS(id="turn_real", status=NS(value="completed"), final_response="最终输出", items=["private reasoning"])
                return NS(id="turn_real", run=run)
        adapter = CodexAdapter(db, client, thread_factory=Thread)
        assert adapter.deliver("p", generation) == "最终输出"
        assert resumed == ["thread_1"]
        assert db.batch("p", generation)["state"] == "delivered"
        with pytest.raises(LedgerError): adapter.deliver("p", generation)


def test_codex_model_wait_does_not_hold_ledger_lock(tmp_path):
    with Ledger(tmp_path / "db") as db:
        generation = batch(db)
        db.accept(C.scope, "om_r", result())
        entered, release = threading.Event(), threading.Event()
        failures = []
        class Thread:
            def __init__(self, *_): pass
            def turn(self, *_args, **_kwargs):
                def run():
                    entered.set()
                    assert release.wait(3)
                    return NS(id="turn_1", status=NS(value="completed"), final_response="done")
                return NS(id="turn_1", run=run)
        adapter = CodexAdapter(db, NS(thread_resume=lambda _: None), thread_factory=Thread)
        def deliver():
            try: adapter.deliver("p", generation)
            except Exception as exc: failures.append(exc)
        worker = threading.Thread(target=deliver)
        worker.start()
        assert entered.wait(3)
        try:
            # An independent result can commit while the model is still blocked.
            db.begin("other", "other_thread", "other_root", "codex", C.scope)
            assert db.batch("other", 1)["state"] == "collecting"
        finally:
            release.set(); worker.join(3)
        assert not worker.is_alive()
        assert failures == []


def test_codex_failed_host_call_keeps_unknown_recovery(tmp_path):
    with Ledger(tmp_path / "db") as db:
        generation = batch(db)
        db.accept(C.scope, "om_r", result())
        def fail(_): raise TimeoutError("private runtime error")
        adapter = CodexAdapter(db, NS(thread_resume=fail))
        with pytest.raises(TimeoutError): adapter.deliver("p", generation)
        assert db.batch("p", generation)["state"] == "unknown"
        assert db.ready() == []


def test_hermes_wake_is_only_queued_until_tool_reads_bound_results(tmp_path):
    with Ledger(tmp_path / "db") as db:
        generation = batch(db)
        db.accept(C.scope, "om_r", result())
        notifications = []
        ctx = NS(inject_message=lambda content, **kwargs: notifications.append((content, kwargs)) or True)
        adapter = HermesAdapter(Coordinator(C, db), ctx, session_resolver=lambda: "thread_1", task_resolver=lambda: ("p", generation))
        assert adapter.wake("p", generation)
        assert db.batch("p", generation)["state"] == "ready"
        assert "已完成" not in notifications[0][0]
        assert notifications[0][1] == {"role": "user", "session_key": "thread_1"}
        value = json.loads(adapter.results("p", generation))
        assert value["results"][0]["body"] == "已完成"
        assert value["results"][0]["from_agent"] == "hermes"
        assert db.batch("p", generation)["state"] == "delivered"
        assert json.loads(adapter.results("p", generation)) == value


def test_hermes_tool_cannot_read_another_session(tmp_path):
    with Ledger(tmp_path / "db") as db:
        generation = batch(db)
        db.accept(C.scope, "om_r", result())
        adapter = HermesAdapter(Coordinator(C, db), NS(), session_resolver=lambda: "other", task_resolver=lambda: ("p", generation))
        with pytest.raises(LedgerError): adapter.results("p", generation)
        assert db.batch("p", generation)["state"] == "ready"


async def test_hermes_sdk_raw_event_preserves_real_native_metadata(tmp_path):
    from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
    with Ledger(tmp_path / "db") as db:
        batch(db)
        adapter = HermesAdapter(Coordinator(C, db), NS(), session_resolver=lambda: "thread_1")
        data = P2ImMessageReceiveV1(raw(C, result()))
        assert await adapter.consume(data) == "consumed"
        assert db.batch("p", 1)["state"] == "ready"


def test_repeated_hermes_wake_does_not_enqueue_duplicate_turn(tmp_path):
    with Ledger(tmp_path / "db") as db:
        generation = batch(db)
        db.accept(C.scope, "om_r", result())
        notices = []
        ctx = NS(inject_message=lambda content, **kwargs: notices.append(content) or True)
        adapter = HermesAdapter(Coordinator(C, db), ctx, session_resolver=lambda: "thread_1")
        assert adapter.wake("p", generation)
        assert adapter.wake("p", generation) is False
        assert len(notices) == 1


def test_hermes_wake_failure_retains_unknown_without_duplicate_retry(tmp_path):
    with Ledger(tmp_path / "db") as db:
        generation = batch(db)
        db.accept(C.scope, "om_r", result())
        def fail(*_, **__): raise TimeoutError("uncertain wake")
        adapter = HermesAdapter(Coordinator(C, db), NS(inject_message=fail), session_resolver=lambda: "thread_1")
        with pytest.raises(TimeoutError): adapter.wake("p", generation)
        assert adapter.wake("p", generation) is False
        assert db.batch("p", generation)["state"] == "ready"


def test_registered_hermes_tool_returns_results_only_for_trusted_call_context(tmp_path):
    with Ledger(tmp_path / "db") as db:
        generation = batch(db)
        db.accept(C.scope, "om_r", result())
        tools = {}
        def register(name, toolset, schema, handler): tools[name] = handler; return name
        session = ["thread_1"]
        adapter = HermesAdapter(Coordinator(C, db), NS(register_tool=register), session_resolver=lambda: session[0], task_resolver=lambda: ("p", generation))
        assert adapter.register_results_tool() == "collab_results"
        handler = tools["collab_results"]
        assert json.loads(handler({"task_id": "p", "generation": 1}))["results"][0]["body"] == "已完成"
        session[0] = "foreign"
        with pytest.raises(LedgerError): handler({"task_id": "p", "generation": 1})


def test_hermes_tool_requires_host_task_context_even_when_session_matches(tmp_path):
    with Ledger(tmp_path / "db") as db:
        gen = batch(db)
        db.accept(C.scope, "om_r", result())
        adapter = HermesAdapter(Coordinator(C, db), NS(), session_resolver=lambda: "thread_1")
        with pytest.raises(LedgerError): adapter.results("p", gen)
        assert db.batch("p", gen)["state"] == "ready"


def test_hermes_tool_rejects_other_task_in_same_host_session(tmp_path):
    from dataclasses import replace
    with Ledger(tmp_path / "db") as db:
        gen = batch(db)
        db.accept(C.scope, "om_r", result())
        service = Coordinator(C, db)
        other_gen = service.begin("other", "thread_1", "root")
        task = service.dispatch("other", other_gen, "hermes", "工作", task_id="c2", event_id="d2")
        service.seal("other", other_gen)
        db.accept(C.scope, "om_r2", replace(task, event_id="r2", kind="result", from_agent="hermes", to_agent="codex"))
        adapter = HermesAdapter(service, NS(), session_resolver=lambda: "thread_1", task_resolver=lambda: ("p", gen))
        with pytest.raises(LedgerError): adapter.results("other", other_gen)
        assert db.batch("other", other_gen)["state"] == "ready"
