"""Tests for SharedTaskLedger (durable states, single-flight, deadlines, active-stack cycle guard) and approval fatigue fixes."""
import json
import threading
import time

import lark_oapi as lark
from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTrigger
import pytest

from collab_probe.codex_card_runner import _command_is_safe_readonly
from collab_probe.shared_ledger import (
    CycleDetectedError,
    HopLimitExceededError,
    SharedTaskLedger,
    SingleFlightBusyError,
)
from test_codex_card_runner import build_bridge


def test_safe_readonly_classifier_auto_approves_git_show_and_rejects_writes_and_redlines(tmp_path):
    ws = (tmp_path,)
    assert _command_is_safe_readonly("git status", str(tmp_path), ws)
    assert _command_is_safe_readonly("git show HEAD --stat", str(tmp_path), ws)
    assert _command_is_safe_readonly("ls -la && cat README.md | head -n 20", str(tmp_path), ws)
    assert _command_is_safe_readonly("rg -n def collab_probe", str(tmp_path), ws)
    assert _command_is_safe_readonly(".venv/bin/python -m pytest -q", str(tmp_path), ws)

    # Must NEVER auto-approve writes, redirects, command substitution, destructive ops, or credential reads.
    assert not _command_is_safe_readonly("echo hi > a.txt", str(tmp_path), ws)
    assert not _command_is_safe_readonly("rm -rf build", str(tmp_path), ws)
    assert not _command_is_safe_readonly("cat ~/.ssh/id_rsa", str(tmp_path), None)
    assert not _command_is_safe_readonly("git reset --hard HEAD", str(tmp_path), ws)
    assert not _command_is_safe_readonly("sed -i '' 's/a/b/' file.py", str(tmp_path), ws)
    assert not _command_is_safe_readonly("find . -delete", str(tmp_path), ws)
    assert not _command_is_safe_readonly("echo $(rm -rf x)", str(tmp_path), ws)


def test_authenticated_task_grant_without_current_binding_blocks_medium_and_enforces_high_risk(tmp_path):
    import subprocess
    import sys
    from collab_probe.approval_state import ApprovalInterrupted
    from collab_probe.task_tools import TaskContext
    from test_agy_engine import AgyEngine
    from test_codex_card_runner import bind_native_test_engine, make_trigger

    work = tmp_path / "ws"
    work.mkdir()
    gates = tmp_path / "gates"
    gates.mkdir()
    host, handler, bridge, sent_cards, _ = build_bridge(tmp_path, click_actions=[],
        approval_timeout=None, allowed_roots=(work,), agent_name="Mini-AGY", host_agent="agy")

    def _make_acp_req(cmd: str, request_id: str):
        return {"id": request_id, "method": "session/request_permission", "params": {
            "sessionId": "original-acp-session", "toolCall": {"toolCallId": "tool-" + request_id,
                "name": "run_command", "kind": "execute", "title": cmd,
                "rawInput": {"CommandLine": cmd, "toolSummary": cmd}},
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                        {"optionId": "deny", "name": "Deny", "kind": "reject_once"}]}}

    requests = [_make_acp_req("git show HEAD", "r1"), _make_acp_req("echo 1 > a.txt", "r2"),
                _make_acp_req("rm -rf a.txt", "r4")]
    script = f"""
import json, sys, time
from pathlib import Path
gates = Path({str(gates)!r})
requests = {requests!r}
def recv():
    line = sys.stdin.readline()
    return json.loads(line) if line else None
def send(frame):
    print(json.dumps(frame), flush=True)
while True:
    frame = recv()
    if frame is None: break
    method, request_id = frame.get('method'), frame.get('id')
    if method == 'initialize':
        send({{'id': request_id, 'result': {{'protocolVersion': 1}}}})
    elif method == 'session/new':
        send({{'id': request_id, 'result': {{'sessionId': 'original-acp-session'}}}})
    elif method == 'session/prompt':
        outcomes = []
        for request in requests:
            if request['id'] != 'r1':
                gate = gates / ('ordinary.ready' if request['id'] == 'r2' else 'highrisk.ready')
                while not gate.exists(): time.sleep(.01)
            send(request)
            response = recv()
            outcomes.append(response['result']['outcome']['optionId'])
            (gates / (request['id'] + '.response.json')).write_text(json.dumps(response))
            send({{'method': 'session/update', 'params': {{'sessionId': 'original-acp-session',
                'update': {{'sessionUpdate': 'tool_call_update',
                    'toolCallId': request['params']['toolCall']['toolCallId'],
                    'status': 'completed' if outcomes[-1] == 'allow' else 'cancelled'}}}}}})
        send({{'method': 'session/update', 'params': {{'sessionId': 'original-acp-session',
            'update': {{'sessionUpdate': 'agent_message_chunk', 'content': {{'type': 'text',
                'text': 'PERMS=' + ','.join(outcomes)}}}}}}}})
        send({{'id': request_id, 'result': {{'stopReason': 'end_turn'}}}})
"""

    def child_factory(cwd):
        return subprocess.Popen([sys.executable, "-u", "-c", script], cwd=cwd,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)

    def await_fact(predicate):
        end = time.monotonic() + 5
        while not predicate() and time.monotonic() < end:
            threading.Event().wait(.01)
        assert predicate(), "controlled original ACP fact was not observed"

    with host:
        ledger, task = host.ledger, host._approval_test_task
        engine = AgyEngine(tmp_path / "state", approval_bridge=bridge, workspace=work, child_factory=child_factory)
        engine.prepare(task, "att-original")
        bind_native_test_engine(host, engine, task, attempt="att-original", host_session="original-host")
        results, errors = [], []
        def run_original():
            try:
                results.append(engine.run(TaskContext(task, "original-host", "agy", task), "controlled permission sequence"))
            except BaseException as exc:
                errors.append(exc)
        worker = threading.Thread(target=run_original, daemon=True)
        worker.start()

        def ready_card(index, request):
            if len(sent_cards) < index:
                return None
            key = sent_cards[index - 1]["op_key"]
            intent = handler.store.intent(key)
            send = handler.store.card_send(key)
            if not intent or not send or send["state"] != "delivered":
                return None
            if index == 1 and not handler.get(key)["task_grant_disclosed"]:
                return None
            original = host.approval_recovery._paused_request(task, intent["attempt"],
                intent["process_key"], intent["generation"], request_id_json=intent["request_id_json"])
            return key if original == request else None

        try:
            # The real original readonly response needs no card.
            await_fact(lambda: (gates / "r1.response.json").exists())
            assert json.loads((gates / "r1.response.json").read_text()) == {
                "id": "r1", "result": {"outcome": {"outcome": "selected", "optionId": "allow"}}}
            assert len(sent_cards) == 0
            (gates / "ordinary.ready").touch()
            await_fact(lambda: ready_card(1, requests[1]))
            source_key = ready_card(1, requests[1])
            handler.handle_trigger(make_trigger("cli_agy", "ou_marco", "om_card_1", "oc_dm_1", "approve_task", source_key))
            await_fact(lambda: (gates / "r2.response.json").exists())
            assert json.loads((gates / "r2.response.json").read_text())["result"]["outcome"]["optionId"] == "allow"
            await_fact(lambda: handler.store.delivery(source_key)["state"] == "delivered")
            assert handler.get(source_key)["state"] == "confirmed"
            assert handler.was_task_granted(source_key)
            assert ledger.db.execute("SELECT count(*) FROM approval_grants WHERE source_operation_key=? AND revoked_at IS NULL",
                (source_key,)).fetchone()[0] == 1
            assert len(sent_cards) == 1
            card1_json = json.dumps(sent_cards[0]["content"], ensure_ascii=False)
            assert "本任务免再问" in card1_json
            assert "无法判断" not in card1_json

            # A stored grant cannot authorize a direct bridge without its current binding.
            with pytest.raises(ApprovalInterrupted, match="current_grant_boundary"):
                bridge.decide_acp(task, _make_acp_req("echo 2 > b.txt", "r3"), cwd=str(work))
            assert len(sent_cards) == 1

            (gates / "highrisk.ready").touch()
            await_fact(lambda: ready_card(2, requests[2]))
            high_key = ready_card(2, requests[2])
            assert sent_cards[1]["content"]["header"]["template"] == "red"
            assert "本任务免再问" not in json.dumps(sent_cards[1]["content"], ensure_ascii=False)
            handler.handle_trigger(make_trigger("cli_agy", "ou_marco", "om_card_2", "oc_dm_1", "reject", high_key))
            await_fact(lambda: (gates / "r4.response.json").exists())
            assert json.loads((gates / "r4.response.json").read_text())["result"]["outcome"]["optionId"] == "deny"
            worker.join(5)
            assert not worker.is_alive() and errors == []
            assert results[0].final_response == "PERMS=allow,allow,deny"
            assert len(sent_cards) == 2
        finally:
            for gate in ("ordinary.ready", "highrisk.ready"):
                (gates / gate).touch()
            handler.close()
            worker.join(2)
            if results and not worker.is_alive():
                engine.close()
            # NativeFixtureRuntime closes only this fixture's controlled
            # children if an assertion interrupted a retained request.


def test_shared_task_ledger_single_flight_timeouts_active_stack_cycle_and_fail_closed(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as sl:
        t0 = 1000.0
        # 1) Create dispatch A -> B in oc_team.
        r1 = sl.create_dispatch(
            root_id="root-1",
            parent_task_id=None,
            chat_id="oc_team",
            from_bot="cli_a",
            to_bot="cli_b",
            from_agent="agy",
            to_agent="codex",
            local_child_id="child-1",
            ack_timeout_s=30.0,
            exec_ttl_s=180.0,
            now=t0,
        )
        assert r1["status"] == "pending"
        sl.bind_dispatch_message(task_id=r1["task_id"], message_id="om_disp_1")

        # 2) Single-flight lock blocks concurrent dispatch to same (chat_id, to_bot)!
        with pytest.raises(SingleFlightBusyError):
            sl.create_dispatch(
                root_id="root-2",
                parent_task_id=None,
                chat_id="oc_team",
                from_bot="cli_a",
                to_bot="cli_b",
                from_agent="agy",
                to_agent="codex",
                now=t0 + 5.0,
            )

        # 3) Active call-stack cycle guard: while A -> B is active, B -> C is allowed, but C -> A is blocked!
        sl.acknowledge(r1["task_id"], now=t0 + 2.0)
        sl.mark_running(r1["task_id"], now=t0 + 3.0)
        r2 = sl.create_dispatch(
            root_id="root-1",
            parent_task_id=r1["task_id"],
            chat_id="oc_team",
            from_bot="cli_b",
            to_bot="cli_c",
            from_agent="codex",
            to_agent="muse",
            now=t0 + 4.0,
        )
        with pytest.raises(CycleDetectedError):
            sl.create_dispatch(
                root_id="root-1",
                parent_task_id=r2["task_id"],
                chat_id="oc_team",
                from_bot="cli_c",
                to_bot="cli_a",
                from_agent="muse",
                to_agent="agy",
                now=t0 + 5.0,
            )

        # 4) An explicit host business deadline terminates r2; late replies remain dropped!
        from collab_probe.task_lifecycle import BusinessDeadline
        assert sl.set_business_deadline(r2["task_id"],
            BusinessDeadline(t0 + 34.0, "cli_b", "ou_test_owner", "om_explicit_deadline"))
        expired = sl.sweep_expired(now=t0 + 40.0)
        assert [e["task_id"] for e in expired] == [r2["task_id"]]
        assert sl.get(r2["task_id"])["status"] == "timed_out"
        assert sl.match_reply(
            chat_id="oc_team",
            from_bot="cli_b",
            to_agent="muse",
            parent_id=None,
            text=f"任务{r2['task_id']} 迟到回复",
            reply_message_id="om_late",
            now=t0 + 45.0,
        ) is None

        # 5) Fail-closed attribution on r1: unattributed reply recorded as unmatched, parent_id completes it.
        assert sl.match_reply(
            chat_id="oc_team",
            from_bot="cli_a",
            to_agent="codex",
            parent_id=None,
            text="没有任何任务编号的普通回复",
            reply_message_id="om_bad_reply",
            now=t0 + 50.0,
        ) is None
        assert len(sl.list_unmatched(chat_id="oc_team")) == 1
        done = sl.match_reply(
            chat_id="oc_team",
            from_bot="cli_a",
            to_agent="codex",
            parent_id="om_disp_1",
            text="这是正式回复",
            reply_message_id="om_good_reply",
            now=t0 + 55.0,
        )
        assert done is not None and done["status"] == "done" and done["match_source"] == "parent_id"

        # 6) Legitimate round-2 re-entry: after r1 is done, A -> B round 2 is ALLOWED (not false-positive cycle)!
        r3 = sl.create_dispatch(
            root_id="root-1",
            parent_task_id=None,
            chat_id="oc_team",
            from_bot="cli_a",
            to_bot="cli_b",
            from_agent="agy",
            to_agent="codex",
            max_hops=3,
            now=t0 + 60.0,
        )
        assert r3["status"] == "pending"
        sl.cancel(r3["task_id"], now=t0 + 61.0)

        # 7) Total root_id hop cap (max_hops=3 already reached: r1, r2, r3) blocks 4th dispatch!
        with pytest.raises(HopLimitExceededError):
            sl.create_dispatch(
                root_id="root-1",
                parent_task_id=None,
                chat_id="oc_team",
                from_bot="cli_a",
                to_bot="cli_b",
                from_agent="agy",
                to_agent="codex",
                max_hops=3,
                now=t0 + 62.0,
            )


@pytest.mark.parametrize("app,user,message", [("cli_foreign", "ou_owner_1", "om_root_1"),
    ("cli_test_app", "ou_bot_1", "om_root_1"), ("cli_test_app", "ou_owner_1", "om_fabricated")])
def test_approval_deadline_requires_authenticated_app_human_and_source_row(tmp_path, app, user, message):
    from approval_recovery_fixtures import make_deadline_host
    from collab_probe.task_lifecycle import BusinessDeadline
    runtime, handler, store, intent, _ = make_deadline_host(tmp_path)
    with runtime:
        assert not runtime.record_human_deadline(intent.binding.task_id, BusinessDeadline(1000, app, user, message))
        assert store.bound_business_deadline(intent.operation_key) is None
