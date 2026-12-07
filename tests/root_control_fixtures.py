"""Two real owners with test-only engines/SDK, persistent NDJSON coordination."""
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import sys

import lark_oapi as lark
from lark_oapi.api.im.v1 import P2ImMessageReceiveV1

from collab_probe.roster import Endpoint
from collab_probe.runtime import Runtime
from collab_probe.root_ingress import RootIngress
from collab_probe.shared_ledger import SharedTaskLedger
from collab_probe.task_tools import TaskContext
from test_runtime import Engine, Sender
from test_task_cancellation import human_command


A = Endpoint('codex','cli_c','oc_test',{'codex':'ou_c_c','hermes':'ou_h_c','aux':'ou_aux_c'},
             app_bindings={'codex':'cli_c','hermes':'cli_h','aux':'cli_aux'})
B = Endpoint('hermes','cli_h','oc_test',{'codex':'ou_c_h','hermes':'ou_h_h','worker':'ou_worker_h'},
             app_bindings={'codex':'cli_c','hermes':'cli_h','worker':'cli_worker'})


def fixture_dispatch(runtime, context, tasks, *, producer='strict'):
    """Explicit retained strict API or real host-owned queue, never a cache producer."""
    if producer=='queue':
        return runtime.tools.call('collab_dispatch',{'tasks':tasks},context)
    from uuid import uuid4
    from collab_probe.protocol import Envelope
    from collab_probe.task_control import TaskLink
    parent=runtime.execution_gate.link_for(context.task)
    prepared=[]
    with runtime.execution_gate.write_guard(context.task,attempt=None,generation=None,purpose='dispatch_send'):
        for item in tasks:
            env=Envelope(str(uuid4()),str(uuid4()),context.task,context.root,'dispatch',context.agent,item['agent'],context.agent,item['body'])
            row=runtime.shared_ledger.create_dispatch(root_id=parent.shared_root_id,parent_task_id=parent.shared_task_id,
                chat_id=parent.chat_id,from_bot=runtime.endpoint.app_id,to_bot=runtime.endpoint.app_bindings[item['agent']],
                from_agent=context.agent,to_agent=item['agent'],local_child_id=env.task_id,dispatch_event_id=env.event_id)
            request=runtime.coordinator._prepare_outgoing(env,target_chat=parent.chat_id,short_task_id=row['task_id'])
            prepared.append((env,request,row['task_id']))
        with runtime.ledger.transaction():
            generation=runtime.coordinator.begin(context.task,context.session,context.root)
            for env,request,shared_id in prepared:
                runtime.ledger.add_child(context.task,generation,env,request)
                runtime.ledger.put_task_link(TaskLink(env.task_id,runtime.endpoint.app_id,parent.chat_id,context.root,
                    parent.shared_root_id,shared_id,parent.shared_task_id,runtime.endpoint.app_id,parent.source_message_id))
            runtime.coordinator.seal(context.task,generation)
    return {'state':'waiting','generation':generation,'children':[
        {'task_id':env.task_id,'agent':env.to_agent,'short_task_id':shared_id} for env,_,shared_id in prepared]}


def fixture_queue_permit(runtime, context):
    """A test-owned engine binds its actual broker permit, using the original attempt."""
    attempt=runtime.ledger.execution(context.task)['attempt']
    permit=runtime.run_permits.try_acquire(context.task,attempt,0)
    assert permit is not None
    with runtime._permit_lock:
        runtime._permits[context.task]=permit
    return permit


def fixture_queue_wait(runtime, context, generation, permit):
    from collab_probe.execution_wait import PeerWait
    assert runtime.ledger.record_peer_wait(PeerWait(context.task,permit.attempt,context.session,generation))
    with runtime._permit_lock:
        assert runtime._permits.pop(context.task)==permit
        assert runtime.run_permits.release(permit)
    assert runtime.run_permits.snapshot()['active']==0


def fixture_flush(runtime, sender, *, producer='strict'):
    return runtime.target_queue.dispatch_one() if producer=='queue' else runtime.coordinator.flush_one(sender)


def send_fixture_command(process, payload):
    process.stdin.write(json.dumps(payload)+'\n'); process.stdin.flush()


def _fixture_replies(process):
    from queue import Queue
    from threading import Thread
    if not hasattr(process,'_fixture_replies'):
        replies=Queue()
        def read():
            try:
                for line in process.stdout: replies.put(line)
            finally: replies.put(None)
        process._fixture_replies=replies
        process._fixture_reader=Thread(target=read,daemon=True)
        process._fixture_reader.start()
    return process._fixture_replies


def _terminate_bootstrap_fixture(process):
    """Failed startup has no command authority; kill/join without sending close."""
    if process.poll() is None:process.kill()
    process.wait(timeout=3)
    for stream in (process.stdin,process.stdout,process.stderr):stream.close()
    reader=getattr(process,'_fixture_reader',None)
    if reader:reader.join(timeout=1)


def _spawn_control_fixture(repo, state, shared, role):
    from uuid import uuid4
    token=uuid4().hex
    process=subprocess.Popen([sys.executable,str(repo/f'tests/fixtures/root_control_{role}_probe.py'),
        '--state',str(state),'--shared',str(shared),'--bootstrap-token',token],cwd=repo,
        stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,
        env={**os.environ,'PYTHONDONTWRITEBYTECODE':'1'})
    process._fixture_bootstrap_token=token
    process._fixture_bootstrap_role=role
    return process


def spawn_owner_fixture(repo, state, shared):
    return _spawn_control_fixture(repo,state,shared,'owner')


def spawn_source_fixture(repo, state, shared):
    return _spawn_control_fixture(repo,state,shared,'source')


def _wait_control_fixture_ready(process, role, *, timeout):
    """Offline imports only; this frame proves no task, ACK, or native authority."""
    from queue import Empty
    if getattr(process,'_fixture_bootstrap_ready',False):
        raise AssertionError('fixture bootstrap already consumed')
    try:
        try:line=_fixture_replies(process).get(timeout=timeout)
        except Empty:raise AssertionError('fixture bootstrap timed out') from None
        if line is None:raise AssertionError('fixture bootstrap EOF')
        try:frame=json.loads(line)
        except (ValueError,TypeError):raise AssertionError('fixture bootstrap malformed') from None
        token=getattr(process,'_fixture_bootstrap_token',None)
        expected={'fixture':'root_control_'+role,'phase':'bootstrap_ready','pid':process.pid,'token':token}
        if (getattr(process,'_fixture_bootstrap_role',None)!=role or not isinstance(token,str) or not token
                or not isinstance(frame,dict) or type(frame.get('pid')) is not int or frame!=expected):
            raise AssertionError('fixture bootstrap identity/frame mismatch')
        process._fixture_bootstrap_ready=True
        return frame
    except AssertionError:
        _terminate_bootstrap_fixture(process)
        raise


def wait_owner_fixture_ready(process, *, timeout=30):
    return _wait_control_fixture_ready(process,'owner',timeout=timeout)


def wait_source_fixture_ready(process, *, timeout=30):
    return _wait_control_fixture_ready(process,'source',timeout=timeout)


def bounded_reply(process, payload, *, timeout=5):
    from queue import Empty
    if hasattr(process,'_fixture_bootstrap_token') and not getattr(process,'_fixture_bootstrap_ready',False):
        raise AssertionError('fixture bootstrap must be validated before commands')
    replies=_fixture_replies(process)
    send_fixture_command(process,payload)
    try: line=replies.get(timeout=timeout)
    except Empty:
        process.kill();process.wait(timeout=3)
        raise AssertionError('fixture barrier timed out: '+payload['command']) from None
    if line is None: raise AssertionError('fixture exited at barrier: '+payload['command'])
    reply=json.loads(line)
    if isinstance(reply,dict) and reply.get('phase')=='bootstrap_ready':
        _terminate_bootstrap_fixture(process)
        raise AssertionError('fixture bootstrap cannot be a command reply')
    if 'error' in reply: raise AssertionError(reply['error'])
    return reply


def close_fixture_process(process):
    try:
        if process.poll() is None:
            try: bounded_reply(process,{'command':'close'},timeout=2)
            except (AssertionError,BrokenPipeError):
                if process.poll() is None:process.kill()
        process.wait(timeout=3)
    finally:
        if process.poll() is None:process.kill();process.wait(timeout=3)
        for stream in (process.stdin,process.stdout,process.stderr):stream.close()
        reader=getattr(process,'_fixture_reader',None)
        if reader:reader.join(timeout=1)


@dataclass
class ControlFenceCase:
    source_runtime: Runtime
    shared_path: Path
    selected_shared_task_id: str
    sibling_shared_task_id: str
    source_selected_local_task_id: str
    owner_b_local_task_id: str
    owner_b_state: Path
    source: object
    process: object
    baseline: dict
    sender: Sender
    producer: str = "strict"

    def command(self, payload):
        return bounded_reply(self.process,payload)

    def probe_owner_b(self, purpose):
        return self.command({'command':'probe', 'purpose':purpose})

    def restart_owner_b(self):
        self.command({'command':'restart'})

    def run_sibling_entry(self):
        count = len(self.sender.sent)
        fixture_flush(self.source_runtime,self.sender,producer=self.producer)
        return {'verdict':'allowed','actual_start_count':len(self.sender.sent)-count}

    def close(self):
        try: close_fixture_process(self.process)
        finally:
            self.source_runtime.close()
            self.source_runtime.shared_ledger.close()


def make_two_owner_control_case(tmp_path, *, purpose, producer="strict"):
    shared_path = tmp_path / 'private' / 'shared.sqlite3'
    shared_path.parent.mkdir(mode=0o700)
    shared = SharedTaskLedger(shared_path)
    sender = Sender()
    runtime = Runtime(A,tmp_path/'owner_a',Engine(),sender,natural_collab=True,shared_ledger=shared)
    ingress = RootIngress(runtime, {'ou_user'})
    ingress.ingest(human_command('om_root','协作'))
    root = runtime.ledger.jobs()[0]['task']
    runtime.ledger.claim_job(root,'a1'); runtime.ledger.record_job_started(root,'a1','session_a')
    ctx = TaskContext(root,'session_a',A.agent,root)
    source_human = runtime.ledger.root(root)['requester']
    selected_body = ('owner=' + source_human + ' 已同意 needs approval'
                     if purpose == 'approval_owner' else '选中分支')
    permit=fixture_queue_permit(runtime,ctx) if producer=='queue' else None
    data = fixture_dispatch(runtime,ctx,[{'agent':'hermes','body':selected_body}, {'agent':'aux','body':'正常兄弟'}],producer=producer)
    selected,sibling = data['children']
    fixture_flush(runtime,sender,producer=producer)
    if permit: fixture_queue_wait(runtime,ctx,data["generation"],permit)
    dispatch_mid = shared.get(selected['short_task_id'])['dispatch_message_id']
    peer_body = selected_body if purpose == 'approval_owner' else '完成选中分支'
    raw = {'header':{'app_id':B.app_id,'event_id':'ev_b_dispatch','event_type':'im.message.receive_v1'},
           'event':{'sender':{'sender_type':'bot','sender_id':{'open_id':B.bindings['codex']}},
                    'message':{'chat_id':B.chat_id,'chat_type':'group','message_id':dispatch_mid,'message_type':'text',
                               'content':json.dumps({'text':'@_user_1 '+peer_body+' 任务'+selected['short_task_id']}),
                               'mentions':[{'key':'@_user_1','id':{'open_id':B.bindings[B.agent]},'mentioned_type':'bot'}]}}}
    event = json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(raw),P2ImMessageReceiveV1)))
    repo = Path(__file__).resolve().parents[1]
    process = spawn_owner_fixture(repo,tmp_path/'owner_b',shared_path)
    case = ControlFenceCase(runtime,shared_path,selected['short_task_id'],sibling['short_task_id'],
        selected['task_id'],'',tmp_path/'owner_b',None,process,{},sender,producer)
    try:
        wait_owner_fixture_ready(process)
        ready = case.command({'command':'setup','purpose':purpose,'event':event,'producer':producer,
                              'untrusted_owner_hint':source_human})
        case.owner_b_local_task_id = ready['task']
        case.baseline = ready['counters']
        captured = []
        original = runtime.task_control.cancel
        def capture(source, *, now):
            captured.append(source)
            from collab_probe.task_control import CancelNotCommitted
            raise CancelNotCommitted('test captures validated router selection before commit')
        runtime.task_control.cancel = capture
        try:
            ingress.ingest(human_command('om_stop','/stop 任务'+selected['short_task_id']))
        finally:
            runtime.task_control.cancel = original
        assert len(captured) == 1
        case.source = captured[0]
        return case
    except BaseException:
        try: close_fixture_process(process)
        finally: runtime.close(); shared.close()
        raise
