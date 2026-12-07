"""Tests for InteractiveCodexRunner and CardApprovalBridge (Milestone 2B)."""
import json
from pathlib import Path
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import lark_oapi as lark
from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTrigger
import pytest

from collab_probe.approval_card import ApprovalCardHandler, FeishuApprovalCardSender
from collab_probe.codex_card_runner import CardApprovalBridge, InteractiveCodexRunner
from collab_probe.ledger import Ledger
from collab_probe.runtime import Runtime



class NativeFixtureRuntime(Runtime):
    """Real host binding with explicit cleanup of this fixture's children only."""
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self._fixture_children=[]
        self._fixture_runners=[]
        self._fixture_handler=None
        self._fixture_cleanup_started=False

    def close(self):
        if self._fixture_cleanup_started:
            return super().close()
        self._fixture_cleanup_started=True
        if self._fixture_handler is not None:
            self._fixture_handler.close()
        for runner in self._fixture_runners:
            resident=getattr(runner,'_resident',None)
            if resident is not None:
                resident[3].set()
                resident[1].close()
                resident[2].join(2)
        if self._fixture_children:
            from approval_resident_fixtures import close_native_runtime
            return close_native_runtime(self,self.engine,self._fixture_handler,self._fixture_children)
        return super().close()


def _prepare_native_host(host,task,attempt,host_session):
    job=host.ledger.job(task)
    if job['state']=='pending':
        assert host.ledger.claim_job(task,attempt)
        host.ledger.record_job_started(task,attempt,host_session)
    else:
        assert host.ledger.execution(task)['attempt']==attempt
    permit=host.run_permits.try_acquire(task,attempt,0)
    assert permit is not None
    with host._permit_lock:
        host._permits[task]=permit


def hosted_codex_runner(bridge,**kwargs):
    """Only supply the actual producer contract; run_turn stays production code."""
    host=bridge._fixture_host
    runner=InteractiveCodexRunner(bridge,approval_recovery=host.approval_recovery,**kwargs)
    actual_factory=runner.child_factory
    assert actual_factory is not None, 'related tests must use a controlled child'
    def child_factory(cwd,env):
        child=actual_factory(cwd,env)
        host._fixture_children.append(child)
        return child
    runner.child_factory=child_factory
    host._fixture_runners.append(runner)
    if not hasattr(host.engine,'rows'):
        host.engine.rows={}
    host.engine.rows[str(id(runner))]={'runner':runner}
    actual_run=runner.run_turn
    def run_turn(**params):
        task=params['task_id']
        _prepare_native_host(host,task,'test_attempt','test_host_session')
        params.setdefault('session_started',lambda sid,turn=None:host._record_engine_session(task,sid,turn))
        return actual_run(**params)
    runner.run_turn=run_turn
    return runner


def bind_native_test_engine(host,engine,task,*,attempt,host_session):
    host.engine=engine
    engine.approval_recovery=host.approval_recovery
    engine.approval_bridge.approval_recovery=host.approval_recovery
    engine.session_started=host._record_engine_session
    if engine.tools is None:
        engine.tools=host.tools
    actual_factory=engine.child_factory
    assert actual_factory is not None
    def child_factory(cwd):
        child=actual_factory(cwd)
        host._fixture_children.append(child)
        return child
    engine.child_factory=child_factory
    _prepare_native_host(host,task,attempt,host_session)


def make_trigger(app_id, operator, message_id, chat_id, action, op_key):
    raw = {
        "schema": "2.0",
        "header": {"app_id": app_id, "event_type": "card.action.trigger"},
        "event": {
            "operator": {"open_id": operator},
            "token": "tok-live",
            "action": {"tag": "button", "value": {"action": action, "operation_key": op_key}},
            "context": {"open_message_id": message_id, "open_chat_id": chat_id},
        },
    }
    return lark.JSON.unmarshal(json.dumps(raw), P2CardActionTrigger)


def fake_codex_child(work_dir: Path, *, commands: list[str], network: bool = False):
    return f"""
import json, sys
from pathlib import Path
def recv(): return json.loads(sys.stdin.readline())
def send(x): print(json.dumps(x), flush=True)
work = {str(work_dir)!r}
commands = {commands!r}
network = {network!r}
init = recv()
send({{'id': init['id'], 'result': {{'codexHome': work + '/codex-home'}}}})
assert recv()['method'] == 'initialized'
thread = recv()
assert thread['params']['approvalPolicy'] == 'on-request'
assert thread['params']['approvalsReviewer'] == 'user'
send({{'id': thread['id'], 'result': {{'approvalPolicy': 'on-request', 'approvalsReviewer': 'user', 'thread': {{'id': 'thr-live-1'}}}}}})
turn = recv()
send({{'id': turn['id'], 'result': {{'turn': {{'id': 'turn-live-1', 'status': 'inProgress'}}}}}})
send({{'method': 'item/completed', 'params': {{'threadId': 'thr-live-1', 'turnId': 'turn-live-1', 'item': {{'type': 'reasoning', 'id': 'r1', 'text': 'SECRET_THOUGHT'}}}}}})
decisions = []
for idx, cmd in enumerate(commands):
    params = {{
        'threadId': 'thr-live-1', 'turnId': 'turn-live-1', 'itemId': f'item-{{idx}}',
        'startedAtMs': 1000 + idx, 'kind': 'command', 'command': cmd, 'cwd': work,
        'reason': f'Execute step {{idx}}',
        'commandActions': [],
    }}
    if network:
        params['networkApprovalContext'] = {{'host': 'example.com', 'protocol': 'https'}}
    item = {{'id': params['itemId'], 'type': 'commandExecution', 'status': 'inProgress',
             'command': cmd, 'cwd': work, 'commandActions': []}}
    send({{'method': 'item/started', 'params': {{'threadId': 'thr-live-1', 'turnId': 'turn-live-1', 'item': item}}}})
    send({{'id': idx, 'method': 'item/commandExecution/requestApproval', 'params': params}})
    resp = recv()
    decisions.append(resp['result']['decision'])
    if resp['result']['decision'] == 'accept':
        (Path(work) / f'step-{{idx}}.ok').write_text(cmd)
    send({{'method': 'serverRequest/resolved', 'params': {{'threadId': 'thr-live-1', 'requestId': idx}}}})
    item['status'] = 'completed'
    send({{'method': 'item/completed', 'params': {{'threadId': 'thr-live-1', 'turnId': 'turn-live-1', 'item': item}}}})
send({{'method': 'item/completed', 'params': {{'threadId': 'thr-live-1', 'turnId': 'turn-live-1', 'item': {{'type': 'agentMessage', 'id': 'm1', 'phase': 'commentary', 'text': 'Working...'}}}}}})
send({{'method': 'item/completed', 'params': {{'threadId': 'thr-live-1', 'turnId': 'turn-live-1', 'item': {{'type': 'agentMessage', 'id': 'm2', 'phase': 'final_answer', 'text': 'DECISIONS:' + ','.join(decisions)}}}}}})
send({{'method': 'turn/completed', 'params': {{'threadId': 'thr-live-1', 'turn': {{'id': 'turn-live-1', 'status': 'completed'}}}}}})
"""


def build_bridge(tmp_path, *, click_actions=None, approval_timeout=None, allowed_roots=None,
                 approver="ou_marco", agent_name="Mini-AGY", strict_workspace_fence=False,
                 authenticated=True, click_delay=.05, host_agent="codex"):
    """Actual Runtime/SDK human producer; replace only the engine-adapter and network boundary.

    This fixture verifies Task2 identity/decisions, not cold native recovery capability.
    """
    from collab_probe.approval_state import ApprovalBinding, ApprovalIntent, canonical_operation
    from collab_probe.runtime import Runtime
    from collab_probe.root_ingress import RootIngress
    from collab_probe.roster import Endpoint
    from approval_recovery_fixtures import human_event
    from test_runtime import Engine, Sender
    if authenticated:
        host = NativeFixtureRuntime(Endpoint(host_agent, "cli_agy", "oc_team_1", {host_agent: "ou_bot_1"}),
                       tmp_path / "bridge-host", Engine(), Sender())
        if approver is None:
            # The formal unbound-owner case has no authenticated human producer.
            host._approval_test_task=host.run_local('unbound native approval',chat_id='oc_team_1',thread_key='no-owner')
        else:
            event = human_event()
            event["header"]["app_id"] = "cli_agy"
            event["event"]["sender"]["sender_id"]["open_id"] = approver
            assert RootIngress(host, {approver}).ingest(event) == "root"
            host._approval_test_task = host.ledger.jobs()[0]["task"]
        ledger = host.ledger
    else:
        host = ledger = Ledger(tmp_path / "ledger.db")
    handler = ApprovalCardHandler(ledger, "cli_agy")
    sent_cards, patched_cards = [], []
    def create(req):
        idx = len(sent_cards) + 1
        mid = f"om_card_{idx}"
        content = json.loads(req.request_body.content)
        op_key = content["elements"][2]["actions"][0]["value"]["operation_key"]
        sent_cards.append({"message_id": mid, "op_key": op_key, "content": content})
        if click_actions and idx <= len(click_actions) and click_actions[idx - 1] is not None:
            action = click_actions[idx - 1]
            def fire():
                time.sleep(click_delay)
                handler.handle_trigger(make_trigger("cli_agy", approver or "ou_marco", mid, "oc_dm_1", action, op_key))
            threading.Thread(target=fire, daemon=True).start()
        return SimpleNamespace(success=lambda: True, code=0, msg="ok",
            data=SimpleNamespace(message_id=mid, chat_id="oc_dm_1"))
    def patch(req):
        patched_cards.append({"message_id": req.message_id, "content": json.loads(req.request_body.content)})
        return SimpleNamespace(success=lambda: True, code=0, msg="ok")
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create, patch=patch))))
    actual_sender = FeishuApprovalCardSender("cli_agy", client, handler)
    class HostSender:
        def __init__(self): self.client = client
        def send_dm(self, operation_key, **kwargs):
            return actual_sender.send_dm(operation_key, **kwargs)
    class DisclosureReady(Exception):
        pass
    class HostBridge(CardApprovalBridge):
        # Task5's authenticated adapter is replaced only in tests. The first
        # pass collects disclosure with zero sends; persist before the real pass.
        def decide(self, task_id, frame, *, item_context=None, cancel_event=None, operation_key=None):
            key = operation_key or f"{self._op_prefix}-{task_id}-{frame['id']}"
            try:
                return super().decide(task_id, frame, item_context=item_context, cancel_event=cancel_event, operation_key=key)
            except DisclosureReady as ready:
                self._put_collected_intent(*ready.args)
            return super().decide(task_id, frame, item_context=item_context, cancel_event=cancel_event, operation_key=key)
        def decide_acp(self, task_id, frame, *, cwd, cancel_event=None, operation_key=None):
            key = operation_key or f"{self._op_prefix}-{task_id}-{frame['id']}"
            try:
                return super().decide_acp(task_id, frame, cwd=cwd, cancel_event=cancel_event, operation_key=key)
            except DisclosureReady as ready:
                self._put_collected_intent(*ready.args)
            return super().decide_acp(task_id, frame, cwd=cwd, cancel_event=cancel_event, operation_key=key)
        def _put_collected_intent(self, operation_key, task_id, frame, cwd, item_context,
                                  approver, disclosure, title, allow_task_grant):
            cwd = cwd or str((allowed_roots or (tmp_path,))[0].resolve())
            owner = ledger.root(task_id)["requester"]
            assert owner == approver
            assert task_id == host._approval_test_task
            boundary = json.dumps({"workspace": str((allowed_roots or (Path(cwd),))[0].resolve()),
                "strict_workspace_fence": strict_workspace_fence,
                "execution_identity": {"engine": "test_adapter", "sandbox": "workspace-write"}})
            canonical, digest = canonical_operation(frame["method"], frame["params"], cwd=cwd,
                                                     boundary_json=boundary, item_context=item_context)
            request_id = frame["id"]
            session = frame["params"].get("threadId") or frame["params"].get("sessionId") or "test_session"
            binding = ApprovalBinding("cli_agy", "oc_team_1", task_id, task_id, owner, "test_attempt",
                "test_adapter", session, "test_process", str(Path(cwd).resolve()), boundary)
            handler.store.put_intent(ApprovalIntent(operation_key, binding,
                json.loads(canonical)["operation_type"], canonical, digest,
                json.dumps({"type": "int" if type(request_id) is int else "str", "value": request_id}),
                json.dumps({"method": frame["method"], "params": frame["params"]}),
                json.dumps(disclosure), title, allow_task_grant))
        def _send_card_once(self, operation_key, task_id, frame, *, cwd, item_context,
                            approver, disclosure, title, allow_task_grant):
            if authenticated and handler.store.intent(operation_key) is None:
                raise DisclosureReady(operation_key, task_id, frame, cwd, item_context,
                                      approver, disclosure, title, allow_task_grant)
            return super()._send_card_once(operation_key, task_id, frame, cwd=cwd, item_context=item_context,
                approver=approver, disclosure=disclosure, title=title, allow_task_grant=allow_task_grant)
    bridge = HostBridge(HostSender(), handler, lambda task_id: approver,
        approval_timeout=approval_timeout, allowed_roots=allowed_roots,
        strict_workspace_fence=strict_workspace_fence, agent_name=agent_name)
    bridge._fixture_host=host
    if authenticated:
        bridge.approval_recovery=host.approval_recovery
        host._fixture_handler=handler
    return host, handler, bridge, sent_cards, patched_cards


def launch_script(script):
    def factory(cwd, env):
        return subprocess.Popen(
            [sys.executable, "-u", "-c", script],
            cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, start_new_session=True,
        )
    return factory


def test_multi_command_turn_approves_and_declines_independently_via_cards(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    codex_home = work / "codex-home"
    codex_home.mkdir()
    (codex_home / "config.toml").write_text(
        'model_provider = "custom"\n[model_providers.custom]\nenv_key = "CUSTOM_API_KEY"\n',
        encoding="utf-8",
    )
    orig_home = tmp_path / "orig"
    orig_home.mkdir()
    (orig_home / "auth.json").write_text('{"OPENAI_API_KEY":"sk-test-123"}')

    captured_env = {}
    base_factory = launch_script(fake_codex_child(work, commands=["echo hi > a.txt", "rm -rf nope"]))

    def capturing_factory(cwd, env):
        captured_env.update(env)
        return base_factory(cwd, env)

    ledger, handler, bridge, sent_cards, _ = build_bridge(
        tmp_path, click_actions=["approve", "reject"], allowed_roots=(work,)
    )
    with ledger:
        runner = hosted_codex_runner(bridge, child_factory=capturing_factory)
        thread_id, output = runner.run_turn(
            task_id=ledger._approval_test_task, work_dir=work, codex_home=codex_home,
            original_home=orig_home, prompt_text="do two steps", instructions="test", timeout=15,
        )
        assert thread_id == "thr-live-1"
        assert output.final_response == "DECISIONS:accept,decline"
        assert "SECRET_THOUGHT" not in output.final_response
        assert len(sent_cards) == 2
        assert sent_cards[0]["op_key"] != sent_cards[1]["op_key"]
        assert sent_cards[0]["op_key"].startswith("mini-agy-")
        assert sent_cards[0]["content"]["header"]["title"]["content"] == "Mini-AGY 操作审批"
        assert sent_cards[0]["content"]["header"]["template"] == "orange"
        # Second command is "rm -rf nope" -> flagged as Tier-2 red high-risk card!
        assert sent_cards[1]["content"]["header"]["template"] == "red"
        assert sent_cards[1]["content"]["header"]["title"]["content"] == "⚠️ 高风险 · Mini-AGY 操作审批"
        assert sent_cards[1]["content"]["elements"][2]["actions"][0]["type"] == "danger"
        assert (work / "step-0.ok").exists()
        assert not (work / "step-1.ok").exists()
        # Original auth copy is regular file, never symlink, and provider env_key is propagated.
        assert not (codex_home / "auth.json").is_symlink()
        assert captured_env.get("CUSTOM_API_KEY") == "sk-test-123"


def test_technical_wait_timeout_preserves_pending_without_expired_patch(tmp_path):
    from collab_probe.approval_state import ApprovalInterrupted
    work = tmp_path / "work"
    work.mkdir()
    codex_home = work / "codex-home"
    codex_home.mkdir()
    orig_home = tmp_path / "orig"
    orig_home.mkdir()
    ledger, handler, bridge, sent_cards, patched_cards = build_bridge(
        tmp_path, click_actions=[None], approval_timeout=0.25)
    with ledger:
        runner = hosted_codex_runner(bridge,
            child_factory=launch_script(fake_codex_child(work, commands=["touch timeout.txt"])))
        stopper = threading.Timer(.75, handler.close)
        stopper.start()
        try:
            with pytest.raises(ApprovalInterrupted):
                runner.run_turn(task_id=ledger._approval_test_task, work_dir=work, codex_home=codex_home,
                    original_home=orig_home, prompt_text="timeout test", instructions="test", timeout=3)
        finally:
            stopper.cancel()
        assert not (work / "step-0.ok").exists()
        assert len(sent_cards) == 1
        assert handler.get(sent_cards[0]["op_key"])["state"] == "pending"
        assert handler.get(sent_cards[0]["op_key"])["business_deadline"] is None
        assert patched_cards == []


def test_human_business_deadline_blocks_command_and_labels_deadline(tmp_path):
    from dataclasses import replace
    from approval_recovery_fixtures import make_deadline_host
    from collab_probe.task_lifecycle import BusinessDeadline
    runtime, handler, store, intent, source = make_deadline_host(tmp_path)
    requests, patches = [], []
    def create(request):
        requests.append(request)
        return SimpleNamespace(success=lambda: True, code=0, msg="ok",
            data=SimpleNamespace(message_id="om_card_1", chat_id="oc_dm_1"))
    def patch(request):
        patches.append(json.loads(request.request_body.content))
        return SimpleNamespace(success=lambda: True)
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create, patch=patch))))
    actual_sender = FeishuApprovalCardSender("cli_test_app", client, handler)
    class DisclosureReady(Exception):
        pass
    class HostBridge(CardApprovalBridge):
        def decide(self, task_id, frame, **kwargs):
            try:
                return super().decide(task_id, frame, operation_key="deadline-op", **kwargs)
            except DisclosureReady as ready:
                cwd, item_context, disclosure, title = ready.args
                from collab_probe.approval_state import canonical_operation
                canonical, digest = canonical_operation(frame["method"], frame["params"], cwd=cwd,
                    boundary_json=intent.binding.boundary_json, item_context=item_context)
                store.put_intent(replace(intent, operation_key="deadline-op", canonical_json=canonical,
                    operation_digest=digest, position_json=json.dumps({"method": frame["method"], "params": frame["params"]}),
                    disclosure_json=json.dumps(disclosure), title=title))
            return super().decide(task_id, frame, operation_key="deadline-op", **kwargs)
        def _send_card_once(self, operation_key, task_id, frame, *, cwd, item_context,
                            approver, disclosure, title, allow_task_grant):
            if store.intent(operation_key) is None:
                raise DisclosureReady(cwd, item_context, disclosure, title)
            return super()._send_card_once(operation_key, task_id, frame, cwd=cwd, item_context=item_context,
                approver=approver, disclosure=disclosure, title=title, allow_task_grant=allow_task_grant)
    with runtime:
        deadline = BusinessDeadline(time.time()-1, source.app_id, source.user_id, source.message_id)
        assert runtime.record_human_deadline(intent.binding.task_id, deadline)
        bridge = HostBridge(actual_sender, handler, lambda task: source.user_id,
            approval_timeout=.25, allowed_roots=(Path(intent.binding.cwd),))
        frame = {"id": 7, "method": "item/commandExecution/requestApproval",
            "params": {"kind": "command", "command": "touch deadline.txt", "cwd": intent.binding.cwd}}
        from collab_probe.approval_state import ApprovalInterrupted
        with pytest.raises(ApprovalInterrupted, match="business_deadline"):
            bridge.decide(intent.binding.task_id, frame)
        assert len(requests) == 1
        assert "Asia/Shanghai" in requests[0].request_body.content
        operation_key = json.loads(requests[0].request_body.content)["elements"][2]["actions"][0]["value"]["operation_key"]
        assert handler.get(operation_key)["state"] == "expired"
        assert len(patches) == 1
        assert "已到截止时间" in json.dumps(patches[0], ensure_ascii=False)


@pytest.mark.parametrize("reason", ["network", "outside_cwd", "no_approver"])
def test_strict_fence_or_unbound_approver_fails_closed_without_sending_card(tmp_path, reason):
    work = tmp_path / "work"
    work.mkdir()
    other = tmp_path / "other"
    other.mkdir()
    codex_home = work / "codex-home"
    codex_home.mkdir()
    orig_home = tmp_path / "orig"
    orig_home.mkdir()

    ledger, handler, bridge, sent_cards, _ = build_bridge(
        tmp_path,
        click_actions=["approve"],
        allowed_roots=(other,) if reason == "outside_cwd" else (work,),
        approver=None if reason == "no_approver" else "ou_marco",
        strict_workspace_fence=(reason != "no_approver"),
    )
    with ledger:
        runner = hosted_codex_runner(
            bridge,
            child_factory=launch_script(
                fake_codex_child(work, commands=["curl https://example.com"], network=(reason == "network"))
            ),
        )
        params=dict(task_id=ledger._approval_test_task,work_dir=work,codex_home=codex_home,
            original_home=orig_home,prompt_text="blocked",instructions="test",timeout=10)
        if reason == "no_approver":
            from collab_probe.approval_recovery import ApprovalOwnerUnresolved
            with pytest.raises(ApprovalOwnerUnresolved):
                runner.run_turn(**params)
            assert ledger.ledger.execution(ledger._approval_test_task)['state']=='blocked'
        else:
            _,output=runner.run_turn(**params)
            assert output.final_response == "DECISIONS:decline"
        assert sent_cards == []
        assert not (work / "step-0.ok").exists()


def test_file_change_approval_approves_inside_workspace_and_blocks_outside(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    codex_home = work / "codex-home"
    codex_home.mkdir()
    orig_home = tmp_path / "orig"
    orig_home.mkdir()

    script = f"""
import json, sys
from pathlib import Path
def recv(): return json.loads(sys.stdin.readline())
def send(x): print(json.dumps(x), flush=True)
work = {str(work)!r}
outside = {str(outside)!r}
init = recv()
send({{'id': init['id'], 'result': {{'codexHome': work + '/codex-home'}}}})
assert recv()['method'] == 'initialized'
thread = recv()
send({{'id': thread['id'], 'result': {{'approvalPolicy': 'on-request', 'approvalsReviewer': 'user', 'thread': {{'id': 'thr-fc'}}}}}})
turn = recv()
send({{'id': turn['id'], 'result': {{'turn': {{'id': 'turn-fc', 'status': 'inProgress'}}}}}})
decisions = []
for idx, target in enumerate([work + '/hello.txt', outside + '/evil.txt']):
    item_id = f'fc-{{idx}}'
    send({{'method': 'item/started', 'params': {{'threadId': 'thr-fc', 'turnId': 'turn-fc', 'item': {{
        'id': item_id, 'type': 'fileChange', 'status': 'inProgress',
        'changes': [{{'path': target, 'kind': {{'type': 'add'}}, 'diff': '+hello'}}],
    }}}}}})
    send({{'id': idx, 'method': 'item/fileChange/requestApproval', 'params': {{
        'threadId': 'thr-fc', 'turnId': 'turn-fc', 'itemId': item_id, 'startedAtMs': 1000 + idx,
    }}}})
    resp = recv()
    decisions.append(resp['result']['decision'])
    send({{'method': 'serverRequest/resolved', 'params': {{'threadId': 'thr-fc', 'requestId': idx}}}})
    send({{'method': 'item/completed', 'params': {{'threadId': 'thr-fc', 'turnId': 'turn-fc', 'item': {{
        'id': item_id, 'type': 'fileChange', 'status': 'completed',
        'changes': [{{'path': target, 'kind': {{'type': 'add'}}, 'diff': '+hello'}}],
    }}}}}})
send({{'method': 'item/completed', 'params': {{'threadId': 'thr-fc', 'turnId': 'turn-fc', 'item': {{'type': 'agentMessage', 'id': 'm1', 'phase': 'final_answer', 'text': 'FC:' + ','.join(decisions)}}}}}})
send({{'method': 'turn/completed', 'params': {{'threadId': 'thr-fc', 'turn': {{'id': 'turn-fc', 'status': 'completed'}}}}}})
"""
    ledger, handler, bridge, sent_cards, _ = build_bridge(
        tmp_path, click_actions=["approve"], allowed_roots=(work,), strict_workspace_fence=True
    )
    with ledger:
        runner = hosted_codex_runner(bridge, child_factory=launch_script(script))
        _, output = runner.run_turn(
            task_id=ledger._approval_test_task, work_dir=work, codex_home=codex_home,
            original_home=orig_home, prompt_text="create file", instructions="test", timeout=15,
        )
        assert output.final_response == "FC:accept,decline"
        assert len(sent_cards) == 1
        assert "hello.txt" in json.dumps(sent_cards[0]["content"], ensure_ascii=False)


@pytest.mark.parametrize(
    "cmd",
    [
        "/bin/zsh -lc 'printf %s test > /tmp/outside-escape.txt'",
        "/bin/zsh -lc 'cat ~/.zshrc'",
        "/bin/zsh -lc 'touch ../escape.txt'",
        "/bin/zsh -lc 'echo x >>/etc/hosts'",
    ],
)
def test_strict_fence_blocks_command_targeting_outside_workspace_before_card(tmp_path, cmd):
    work = tmp_path / "work"
    work.mkdir()
    codex_home = work / "codex-home"
    codex_home.mkdir()
    orig_home = tmp_path / "orig"
    orig_home.mkdir()

    ledger, handler, bridge, sent_cards, _ = build_bridge(
        tmp_path, click_actions=["approve"], approval_timeout=None, allowed_roots=(work,), strict_workspace_fence=True
    )
    with ledger:
        runner = hosted_codex_runner(
            bridge,
            child_factory=launch_script(fake_codex_child(work, commands=[cmd])),
        )
        _, output = runner.run_turn(
            task_id=ledger._approval_test_task, work_dir=work, codex_home=codex_home,
            original_home=orig_home, prompt_text="escape", instructions="test", timeout=10,
        )
        assert output.final_response == "DECISIONS:decline"
        assert sent_cards == []
        assert not (work / "step-0.ok").exists()


@pytest.mark.parametrize(
    "cmd",
    [
        "/bin/zsh -lc 'cat ~/.ssh/id_rsa'",
        "/bin/zsh -lc 'cat ~/.codex/auth.json'",
        "/bin/zsh -lc 'cat ~/.feishu-collab-agy.env'",
        "/bin/zsh -lc 'rm -rf /'",
        "/bin/zsh -lc 'rm -rf ~'",
    ],
)
def test_tier1_hard_redline_always_blocks_credentials_and_root_wipes(tmp_path, cmd):
    work = tmp_path / "work"
    work.mkdir()
    codex_home = work / "codex-home"
    codex_home.mkdir()
    orig_home = tmp_path / "orig"
    orig_home.mkdir()

    ledger, handler, bridge, sent_cards, _ = build_bridge(
        tmp_path, click_actions=["approve"], approval_timeout=None, allowed_roots=(work,), strict_workspace_fence=False
    )
    with ledger:
        runner = hosted_codex_runner(
            bridge,
            child_factory=launch_script(fake_codex_child(work, commands=[cmd])),
        )
        _, output = runner.run_turn(
            task_id=ledger._approval_test_task, work_dir=work, codex_home=codex_home,
            original_home=orig_home, prompt_text="redline", instructions="test", timeout=10,
        )
        assert output.final_response == "DECISIONS:decline"
        assert sent_cards == []


@pytest.mark.parametrize("scenario", ["outside_path", "network", "destructive"])
def test_tier2_high_risk_sends_red_warning_card_and_lets_human_approve(tmp_path, scenario):
    work = tmp_path / "work"
    work.mkdir()
    codex_home = work / "codex-home"
    codex_home.mkdir()
    orig_home = tmp_path / "orig"
    orig_home.mkdir()

    cmd_map = {
        "outside_path": "/bin/zsh -lc 'rm -f /tmp/dirty-test.txt'",
        "network": "/bin/zsh -lc 'curl https://example.com'",
        "destructive": "/bin/zsh -lc 'rm -rf ./test-artifacts'",
    }
    ledger, handler, bridge, sent_cards, _ = build_bridge(
        tmp_path, click_actions=["approve"], approval_timeout=None, allowed_roots=(work,), strict_workspace_fence=False
    )
    with ledger:
        runner = hosted_codex_runner(
            bridge,
            child_factory=launch_script(
                fake_codex_child(work, commands=[cmd_map[scenario]], network=(scenario == "network"))
            ),
        )
        _, output = runner.run_turn(
            task_id=ledger._approval_test_task, work_dir=work, codex_home=codex_home,
            original_home=orig_home, prompt_text="tier2", instructions="test", timeout=10,
        )
        assert output.final_response == "DECISIONS:accept"
        assert len(sent_cards) == 1
        card = sent_cards[0]["content"]
        assert card["header"]["template"] == "red"
        assert card["header"]["title"]["content"] == "⚠️ 高风险 · Mini-AGY 操作审批"
        assert card["elements"][2]["actions"][0]["type"] == "danger"
        assert (work / "step-0.ok").exists()


def test_indefinite_approval_pauses_turn_timeout_until_human_clicks(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    codex_home = work / "codex-home"
    codex_home.mkdir()
    orig_home = tmp_path / "orig"
    orig_home.mkdir()

    ledger, handler, bridge, sent_cards, _ = build_bridge(tmp_path,
        click_actions=["approve"], click_delay=.55, allowed_roots=(work,))
    with ledger:
        runner = hosted_codex_runner(
            bridge,
            child_factory=launch_script(fake_codex_child(work, commands=["/bin/zsh -lc \"printf 'ok' > inside.txt\""])),
        )
        _, output = runner.run_turn(
            task_id=ledger._approval_test_task, work_dir=work, codex_home=codex_home,
            original_home=orig_home, prompt_text="wait for me", instructions="test", timeout=0.35,
        )
        assert output.final_response == "DECISIONS:accept"
        assert len(sent_cards) == 1
        assert (work / "step-0.ok").exists()


@pytest.mark.parametrize("channel", ["codex", "acp"])
@pytest.mark.parametrize("interruption", ["technical_timeout", "closed", "cancel"])
def test_technical_interruptions_never_become_human_decisions(tmp_path, channel, interruption):
    from collab_probe.approval_state import ApprovalInterrupted
    ledger, handler, bridge, sent, patched = build_bridge(tmp_path, approval_timeout=.01)
    cancelled = threading.Event()
    if interruption == "closed": handler.close()
    if interruption == "cancel": cancelled.set()
    with ledger:
        with pytest.raises(ApprovalInterrupted):
            if channel == "codex":
                bridge.decide(ledger._approval_test_task, {"id": 1, "method": "item/commandExecution/requestApproval",
                    "params": {"kind": "command", "command": "echo 1 > one.txt", "cwd": str(tmp_path)}},
                    cancel_event=cancelled)
            else:
                bridge.decide_acp(ledger._approval_test_task, {"id": 1, "method": "session/request_permission", "params": {
                    "sessionId": "s1", "toolCall": {"name": "run_command", "kind": "execute",
                    "title": "echo 1 > one.txt", "args": {"CommandLine": "echo 1 > one.txt"}},
                    "options": [{"optionId": "allow", "kind": "allow_once"}, {"optionId": "deny", "kind": "reject_once"}]}},
                    cwd=str(tmp_path), cancel_event=cancelled)
        assert handler.get(sent[0]["op_key"])["state"] == "pending"
        assert handler.get(sent[0]["op_key"])["business_deadline"] is None
        assert patched == []


@pytest.mark.parametrize("action", ["approve", "reject"])
def test_legacy_decision_is_recorded_but_bridge_never_delivers_without_guard(tmp_path, action):
    from collab_probe.approval_state import ApprovalInterrupted
    ledger, handler, bridge, sent, patched = build_bridge(tmp_path,
        click_actions=[action], approval_timeout=1, authenticated=False)
    with ledger:
        # Historical registered cards still accept only the original SDK click;
        # the new producer contract never creates another legacy card.
        from test_approval_card import DISCLOSURE
        handler.register_card("legacy-op", chat_id="oc_dm_1", message_id="om_legacy",
                              expected_user="ou_marco", disclosure=DISCLOSURE)
        handler.handle_trigger(make_trigger("cli_agy", "ou_marco", "om_legacy", "oc_dm_1", action, "legacy-op"))
        with pytest.raises(ApprovalInterrupted):
            bridge.decide("legacy-task", {"id": 7, "method": "item/commandExecution/requestApproval",
                "params": {"kind": "command", "command": "echo 1 > one.txt", "cwd": str(tmp_path)}},
                operation_key="legacy-op")
        assert handler.get("legacy-op")["state"] == ("confirmed" if action == "approve" else "declined")
        assert sent == []
        assert patched == []


def test_terminal_guard_blocks_bridge_even_after_real_human_decision(tmp_path):
    from collab_probe.approval_state import ApprovalInterrupted
    host, handler, bridge, sent, patched = build_bridge(tmp_path, click_actions=["approve"], approval_timeout=1)
    with host:
        original = handler.wait_decision
        def stop_after_decision(operation_key, **kwargs):
            state = original(operation_key, **kwargs)
            handler.store.stop_task(host._approval_test_task, reason="user_cancel")
            return state
        handler.wait_decision = stop_after_decision
        with pytest.raises(ApprovalInterrupted):
            bridge.decide(host._approval_test_task, {"id": 7, "method": "item/commandExecution/requestApproval",
                "params": {"kind": "command", "command": "echo 1 > one.txt", "cwd": str(tmp_path)}})
        assert handler.get(sent[0]["op_key"])["state"] == "confirmed"
        assert handler.store.delivery(sent[0]["op_key"])["state"] == "not_sent"
