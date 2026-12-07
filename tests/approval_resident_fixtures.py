"""Controlled original binary stdio and authenticated local SQLite residents."""
from contextlib import contextmanager
from dataclasses import replace
import json
import queue
import subprocess
import sys
from threading import Event, Lock
import time

from collab_probe.codex_approval_protocol import ApprovalProtocol
from collab_probe.approval_state import ApprovalBinding, ApprovalStore, canonical_operation
from approval_recovery_fixtures import human_event, make_intent, send_host_card
from test_approval_delivery_claim import acp_permission_params
from test_approval_card import make_trigger
from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import Runtime
from collab_probe.roster import Endpoint
from test_runtime import Engine, Sender


class ObservedWriter:
    def __init__(self, stream, *, short=False, flush_error=False):
        self.stream = stream
        self.short = short
        self.flush_error = flush_error
        self.frames = []
        self.entered = Event()
        self.release = Event()
        self.release.set()
        self.after_flush = None

    def write(self, data):
        self.entered.set()
        if not self.release.wait(2):
            raise OSError('controlled writer was not released')
        if self.short:
            self.stream.write(data[:1])
            self.frames.append(data[:1])
            return 1
        self.frames.append(data)
        return self.stream.write(data)

    def flush(self):
        self.stream.flush()
        if self.flush_error:
            raise OSError('controlled flush failure')
        if self.after_flush is not None:
            self.after_flush()


@contextmanager
def bound_resident(tmp_path, *, decision='confirmed', short=False, flush_error=False,
                   grant=False, acp=False, immediate_turn=False):
    work = tmp_path / 'work'
    work.mkdir()
    runtime = Runtime(Endpoint('codex', 'cli_test_app', 'oc_team_1', {'codex':'ou_bot_1'}),
                      tmp_path/'host', Engine(), Sender())
    assert RootIngress(runtime, {'ou_owner_1'}).ingest(human_event()) == 'root'
    ledger = runtime.ledger
    task = ledger.jobs()[0]['task']
    original = make_intent(tmp_path)
    boundary = json.loads(original.binding.boundary_json)
    boundary['execution_identity']['engine'] = 'acp' if acp else 'codex'
    binding = replace(original.binding, task_id=task, root_id=task,
        engine_kind='acp' if acp else 'codex', engine_session='acp_session_1' if acp else 'thread_1',
        boundary_json=json.dumps(boundary, sort_keys=True, separators=(',',':')))
    position = {'method':'session/request_permission','params':acp_permission_params()} if acp else json.loads(original.position_json)
    if acp:
        position['params']['sessionId']=binding.engine_session
        position['params']['options']=[{'optionId':'allow_once','kind':'allow_once'},
                                      {'optionId':'reject_once','kind':'reject_once'}]
    canonical, digest = canonical_operation(position['method'], position['params'], cwd=binding.cwd,
                                             boundary_json=binding.boundary_json)
    intent = replace(original, binding=binding, task_grant_allowed=grant,
        operation_type='acp' if acp else original.operation_type, canonical_json=canonical,
        operation_digest=digest, request_id_json='{"type":"int","value":1}',
        position_json=json.dumps(position,sort_keys=True,separators=(',',':')))
    assert ledger.claim_job(task,binding.attempt)
    ledger.record_job_started(task,binding.attempt,'host_session_1')
    ledger.record_execution_session(task,binding.attempt,binding.engine_session,None if acp else 'turn_1')
    store = ApprovalStore(ledger)
    store.put_intent(intent)
    handler = ApprovalCardHandler(ledger,binding.app_id,store=store)
    send_host_card(handler,intent,grant=grant)
    if decision is not None:
        handler.handle_trigger(make_trigger(action='reject' if decision=='declined' else 'approve_task' if grant else 'approve'))
        assert handler.get(intent.operation_key)['state'] == decision
    request = {'id': 1, **json.loads(intent.position_json)}
    observed, response = queue.Queue(), Event()
    script = f'''
import json, sys
from pathlib import Path
request = {request!r}
print(json.dumps(request), flush=True)
for line in sys.stdin:
    frame = json.loads(line)
    if frame.get('method') == 'fixture/finish': break
    if frame.get('method') == 'session/prompt':
        print(json.dumps({{'id':frame['id'],'result':{{'stopReason':'end_turn'}}}}),flush=True)
        continue
    if frame.get('id') != 1: continue
    result = frame.get('result') or {{}}
    allowed = result == {{'decision':'accept'}} or result == {{'outcome':{{'outcome':'selected','optionId':'allow_once'}}}}
    if allowed:
        proof = Path({str(work / 'proof.txt')!r})
        prior = proof.read_text() if proof.exists() else ''
        proof.write_text(prior + 'executed\\n')
    print(json.dumps({{'method':'fixture/response','params':{{'id':1}}}}), flush=True)
    if {immediate_turn!r}:
        print(json.dumps({{'method':'fixture/next_turn','params':{{'turnId':'turn_2'}}}}), flush=True)
'''
    child = subprocess.Popen([sys.executable, '-u', '-c', script], cwd=work,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0)
    writer = ObservedWriter(child.stdin, short=short, flush_error=flush_error)
    next_turn, next_errors = Event(), []
    def notification(frame):
        if frame['method'] == 'fixture/response':
            response.set()
        if frame['method'] == 'fixture/next_turn':
            try:
                runtime._record_engine_session(binding.task_id,binding.engine_session,'turn_2')
            except BaseException as exc:
                next_errors.append(exc)
            finally:
                next_turn.set()
    proto = ApprovalProtocol(child.stdout, writer, observed.put, notification)
    cancel = Event()
    recovery = runtime.approval_recovery
    try:
        proto.start()
        frame = observed.get(timeout=1)
        assert frame == request
        recovery.register_process(intent.binding.task_id, engine_kind=intent.binding.engine_kind,
            engine_session=intent.binding.engine_session, process_key=intent.binding.process_key,
            generation=intent.binding.generation, cwd=intent.binding.cwd,
            boundary_json=intent.binding.boundary_json, child=child, protocol=proto,
            pause_probe=lambda: frame, cancel_event=cancel)
        permit = runtime.run_permits.try_acquire(intent.binding.task_id, intent.binding.attempt, 0)
        runtime._permits[intent.binding.task_id] = permit
        wait = recovery.begin_wait(intent)
        if decision is not None:
            assert runtime.reacquire_for_approval(wait, cancel_event=cancel) is not None
        row = dict(runtime=runtime, handler=handler, store=store, intent=intent, request=frame,
                   protocol=proto, child=child, writer=writer, recovery=recovery,
                   cancel=cancel, response=response, wait=wait, proof=work / 'proof.txt',
                   next_turn=next_turn,next_errors=next_errors)
        yield row
    finally:
        writer.release.set()
        handler.close()
        proto.close()
        if child.poll() is None:
            child.terminate()
        child.wait(timeout=2)
        proto.wait_closed(timeout=1)
        child.stdin.close()
        child.stdout.close()
        runtime.close()


def capture(callback, *args, **kwargs):
    try:
        return callback(*args, **kwargs)
    except BaseException as exc:
        return exc


def resident_response(row, resolution, owner='writer-a'):
    return row['recovery'].deliver_resident(resolution, binding=row['intent'].binding,
        owner_claim=owner, write_response=lambda result: row['protocol'].respond(
            row['request']['id'], result,
            write_guard=lambda: row['recovery'].delivery_write_guard(
                resolution.operation_key, row['intent'].binding, owner)))


class VirtualClock:
    def __init__(self):
        self.value = 0.0
        self.lock = Lock()

    def monotonic(self):
        with self.lock:
            return self.value

    def advance(self, seconds):
        with self.lock:
            self.value += seconds


def wait_until(predicate, *, timeout=2):
    deadline = time.monotonic() + timeout
    while not predicate() and time.monotonic() < deadline:
        Event().wait(.01)
    assert predicate(), 'controlled resident did not reach expected state'


AGY_NATIVE = r'''
import json, sys, threading, time
from pathlib import Path
work = Path(sys.argv[1])
write_lock = threading.Lock()
next_session = 0
next_permission = 0
pending = {}
def send(frame):
    with write_lock:
        print(json.dumps(frame),flush=True)
def finish(sid,fid):
    while not (work/('finish-'+sid)).exists(): time.sleep(.01)
    send({'method':'session/update','params':{'sessionId':sid,'update':{
        'sessionUpdate':'tool_call_update','toolCallId':'tool-'+sid,'status':'completed'}}})
    send({'method':'session/update','params':{'sessionId':sid,'update':{
        'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':'REAL_RESULT:'+sid}}}})
    send({'id':fid,'result':{'stopReason':'end_turn'}})
for line in sys.stdin:
    frame = json.loads(line)
    method, fid = frame.get('method'),frame.get('id')
    if method == 'initialize':
        send({'id':fid,'result':{'protocolVersion':1}})
    elif method == 'session/new':
        next_session += 1
        send({'id':fid,'result':{'sessionId':'acp-'+str(next_session)}})
    elif method == 'session/resume':
        send({'id':fid,'result':{'sessionId':frame['params']['sessionId']}})
    elif method == 'session/prompt':
        sid = frame['params']['sessionId']
        text = frame['params']['prompt'][0]['text']
        count = work/'sampling.log'
        count.write_text((count.read_text() if count.exists() else '')+'session/prompt\n')
        if 'approval' not in text and 'policy' not in text and 'collaboration' not in text:
            send({'method':'session/update','params':{'sessionId':sid,'update':{
                'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':'REAL_RESULT:'+sid}}}})
            result = {} if 'missing completion' in text else {'stopReason':'bogus' if 'wrong completion' in text else 'end_turn'}
            send({'id':fid,'result':result})
            continue
        command = 'cat README.md' if 'readonly' in text else 'cat ~/.ssh/id_rsa' if 'redline' in text else 'echo approved > proof.txt'
        kind = 'other' if 'collaboration' in text else 'execute'
        name = 'mcp__collaboration__collab_dispatch' if 'collaboration' in text else 'run_command'
        if 'delayed' in text:
            for suffix in [1,2]:
                send({'method':'session/update','params':{'sessionId':sid,'update':{
                    'sessionUpdate':'tool_call','toolCallId':'tool-'+sid+'-'+str(suffix),'status':'pending'}}})
        for _ in range(2 if 'simultaneous' in text else 1):
            next_permission += 1
            pid = next_permission
            if 'policy-first' in text:
                command = 'cat README.md' if pid==1 else 'echo approved > proof.txt'
            tool_id = 'tool-'+sid if 'simultaneous' not in text else 'tool-'+sid+'-'+str(pid)
            if 'late-second' in text and pid==2:
                while not (work/'second-request-ready').exists(): time.sleep(.01)
            if 'registration-race' in text and pid==2:
                while not (work/'second-tool-ready').exists(): time.sleep(.01)
            send({'method':'session/update','params':{'sessionId':sid,'update':{
                'sessionUpdate':'tool_call','toolCallId':tool_id,'status':'pending'}}})
            if ('delayed' in text or 'registration-race' in text) and pid==2:
                while not (work/'second-request-ready').exists(): time.sleep(.01)
            send({'id':pid,'method':'session/request_permission','params':{'sessionId':sid,
                'toolCall':{'toolCallId':tool_id,'name':name,'kind':kind,'title':command,
                            'rawInput':{'CommandLine':command} if kind=='execute' else {'agent':'codex','body':'hello'}},
                'options':[{'optionId':'allow_once','name':'Allow','kind':'allow_once'},
                           {'optionId':'reject_once','name':'Reject','kind':'reject_once'}]}})
            pending[pid] = (sid,fid,tool_id)
    elif method == 'session/cancel':
        # A cancel signal alone is intentionally not a terminal-turn proof.
        pass
    elif method == 'fixture/exit':
        break
    elif method is None and fid in pending:
        sid,prompt_id,tool_id = pending.pop(fid)
        outcome = frame.get('result',{}).get('outcome',{})
        if outcome == {'outcome':'selected','optionId':'allow_once'}:
            proof = work/('proof-'+sid+'.txt')
            proof.write_text((proof.read_text() if proof.exists() else '')+'executed\n')
        send({'method':'fixture/response','params':{'sessionId':sid,'requestId':fid}})
        if tool_id != 'tool-'+sid:
            if tool_id == 'tool-acp-1-1' and (work/'hold-first-completion').exists():
                (work/'first-completion-ready').touch()
                while not (work/'first-completion-release').exists(): time.sleep(.01)
            send({'method':'session/update','params':{'sessionId':sid,'update':{
                'sessionUpdate':'tool_call_update','toolCallId':tool_id,'status':'completed'}}})
        if not any(value[0]==sid for value in pending.values()):
            threading.Thread(target=finish,args=(sid,prompt_id),daemon=True).start()
'''


def codex_native(work):
    return r'''
import json, sys, time
from pathlib import Path
work = Path(WORK_VALUE)
def receive(): return json.loads(sys.stdin.readline())
def send(frame): print(json.dumps(frame),flush=True)
init=receive()
send({'id':init['id'],'result':{}})
assert receive()['method']=='initialized'
thread=receive()
send({'id':thread['id'],'result':{'thread':{'id':'thr-native-1'},'approvalPolicy':'on-request','approvalsReviewer':'user'}})
turn=receive()
send({'id':turn['id'],'result':{'turn':{'id':'turn-native-1','status':'inProgress'}}})
(work/'sampling.log').write_text('turn/start\n')
params={'command':'echo approved > proof.txt','cwd':str(work),'kind':'command','commandActions':[],
        'threadId':'thr-native-1','turnId':'turn-native-1','itemId':'item-native-1'}
item={'id':'item-native-1','type':'commandExecution','command':params['command'],'cwd':str(work),'commandActions':[],'status':'inProgress'}
send({'method':'item/started','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':item}})
send({'id':1,'method':'item/commandExecution/requestApproval','params':params})
response=receive()
if response.get('result')=={'decision':'accept'}:
    (work/'proof-thr-native-1.txt').write_text('executed\n')
send({'method':'serverRequest/resolved','params':{'threadId':'thr-native-1','requestId':1}})
while not (work/'finish-thr-native-1').exists(): time.sleep(.01)
item['status']='completed'
send({'method':'item/completed','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':item}})
send({'method':'item/completed','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':{'id':'answer','type':'agentMessage','phase':'final_answer','text':'REAL_CODEX_RESULT'}}})
send({'method':'turn/completed','params':{'threadId':'thr-native-1','turn':{'id':'turn-native-1','status':'completed'}}})
'''.replace('WORK_VALUE',repr(str(work)))


class ResidentCodexEngine:
    deferred_native_session = True
    def __init__(self,work,children,timeout=10):
        self.work,self.children,self.timeout = work,children,timeout
        self.approval_bridge = None
        self.rows = {}
        self.tools = None
    def prepare(self,task,attempt):
        return 'host-'+task
    def run(self,context,prompt):
        from collab_probe.codex_card_runner import InteractiveCodexRunner
        home,original = self.work/'home',self.work/'original'
        home.mkdir(exist_ok=True)
        original.mkdir(exist_ok=True)
        def factory(cwd,env):
            child = subprocess.Popen([sys.executable,'-u','-c',codex_native(self.work)],cwd=cwd,
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
            self.children.append(child)
            return child
        runner = InteractiveCodexRunner(self.approval_bridge,child_factory=factory)
        cancel = Event()
        self.rows[context.task] = {'runner':runner,'cancel':cancel}
        sid,out = runner.run_turn(task_id=context.task,work_dir=self.work,codex_home=home,
            original_home=original,prompt_text=prompt,instructions='controlled fixture',timeout=self.timeout,
            cancel_event=cancel,session_started=lambda sid,turn=None:self.session_started(context.task,sid,turn))
        return out
    def close(self):
        cleanup_children(self.children)
        for row in self.rows.values():
            resident = getattr(row['runner'],'_resident',None)
            if resident:
                resident[1].close()
    def cancel_task(self,task):
        row = self.rows.get(task)
        if not row: return False
        row['cancel'].set()
        self.approval_bridge.card_handler.wake_waiters()
        return True


def cleanup_children(children):
    for child in children:
        if child.poll() is None: child.terminate()
        child.wait(timeout=2)


def make_native_runtime(tmp_path,kind='acp',*,timeout=10):
    from collab_probe.agy_engine import AgyEngine
    from collab_probe.codex_card_runner import CardApprovalBridge
    from collab_probe.approval_card import FeishuApprovalCardSender
    from types import SimpleNamespace
    work = tmp_path/'native-work'
    work.mkdir()
    children = []
    if kind == 'codex':
        engine = ResidentCodexEngine(work,children,timeout=timeout)
    else:
        class FixtureAgyEngine(AgyEngine):
            def close(self):
                # Test-owned children only; production close is tested separately.
                self._closed=True
                for event in list(self._active_cancels.values()): event.set()
                if self.approval_bridge is not None: self.approval_bridge.card_handler.wake_waiters()
                if self._proto is not None: self._proto.close()
                self._acp_requests.put(None)
                cleanup_children(children)
        def factory(cwd):
            child = subprocess.Popen([sys.executable,'-u','-c',AGY_NATIVE,str(work)],cwd=cwd,
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
            children.append(child)
            return child
        engine = FixtureAgyEngine(tmp_path/'engine',workspace=work,timeout=timeout,child_factory=factory)
    class IndependentRuntime(Runtime):
        def _run_authenticated_human(self,prompt,*,source_app,source_event,**kwargs):
            kwargs['thread_key'] += ':'+kwargs['message_id']
            return super()._run_authenticated_human(prompt,source_app=source_app,source_event=source_event,**kwargs)
    runtime = IndependentRuntime(Endpoint('codex' if kind=='codex' else 'agy','cli_test_app','oc_team_1',
        {'codex':'ou_bot_1'} if kind=='codex' else {'agy':'ou_bot_1','codex':'ou_peer_1'}),
        tmp_path/'native-host',engine,Sender())
    handler = ApprovalCardHandler(runtime.ledger,'cli_test_app')
    cards=[]
    card_lock=Lock()
    def create(request):
        content=json.loads(request.request_body.content)
        key=content['elements'][2]['actions'][0]['value']['operation_key']
        with card_lock:
            cards.append(key)
            message_id='om_card_'+str(len(cards))
        return SimpleNamespace(success=lambda:True,code=0,msg='ok',
            data=SimpleNamespace(message_id=message_id,chat_id='oc_dm_1'))
    client=SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create))))
    bridge=CardApprovalBridge(FeishuApprovalCardSender('cli_test_app',client,handler),handler,
        lambda task:'ou_owner_1',allowed_roots=(work,),strict_workspace_fence=True)
    bridge.approval_recovery=runtime.approval_recovery
    engine.approval_bridge=bridge
    return runtime,engine,handler,cards,work,children


def admit_native(runtime,body='approval',key='1'):
    event=human_event(body=body,message_id='om_root_'+key,event_id='evt_root_'+key)
    assert RootIngress(runtime,{'ou_owner_1'}).ingest(event)=='root'
    task=next(job['task'] for job in runtime.ledger.jobs()
              if runtime.ledger.root_channel(job['task'])['source_message_id']=='om_root_'+key)
    runtime.tick()
    return task


def decide_native(handler,key,*,action='approve',token='fixture-click'):
    card=handler.get(key)
    return handler.handle_trigger(make_trigger(action=action,operation_key=key,
        message_id=card['message_id'],chat_id=card['chat_id'],token=token))


def close_native_runtime(runtime,engine,handler,children):
    if handler is not None: handler.close()
    for event in list(getattr(engine,'_active_cancels',{}).values()): event.set()
    cleanup_children(children)
    proto=getattr(engine,'_proto',None)
    if proto is not None: proto.close()
    # After test-owned children have actually exited, drain retained callers
    # and remove only this fixture's dead-process bookkeeping for teardown.
    for entry in list(getattr(engine,'_permission_residents',{}).values()):
        entry['thread'].join(2)
        assert not entry['thread'].is_alive(), 'fixture permission resident still uses its Ledger'
    for row in getattr(engine,'rows',{}).values():
        runner=row.get('runner')
        if runner is not None:
            resident=getattr(runner,'_resident',None)
            if resident is not None:
                assert resident[0].poll() is not None, 'fixture cleanup did not exit its original child'
                resident[3].set();resident[1].close()
                resident[2].join(2)
                assert not resident[2].is_alive(), 'fixture Codex dispatcher still uses its protocol'
                assert resident[1].wait_closed(timeout=2), 'fixture Codex protocol did not drain'
            for thread in list(getattr(runner,'_approval_threads',{}).values()):
                thread.join(2)
                assert not thread.is_alive(), 'fixture Codex resident still uses its Ledger'
            if resident is not None: runner._resident=None
    worker=getattr(engine,'_acp_worker',None)
    if worker is not None:
        assert all(child.poll() is not None for child in children)
        engine._closed=True
        engine._acp_requests.put(None)
        worker.join(2)
        assert not worker.is_alive(), 'fixture dispatcher still uses its Ledger'
    for thread in list(getattr(engine,'_cancel_threads',{}).values()):
        thread.join(2)
        assert not thread.is_alive(), 'fixture cancel sender still uses its protocol'
    for thread in list(getattr(engine,'_prompt_threads',{}).values()):
        thread.join(2)
        assert not thread.is_alive(), 'fixture prompt caller still uses its protocol'
    for thread in list(runtime._residents.values()):
        thread.join(2)
        assert not thread.is_alive(), 'fixture Runtime resident still uses its Ledger'
    if proto is not None:
        assert proto.wait_closed(timeout=2), 'fixture original protocol still has active callbacks'
    if hasattr(engine,'_session_active_items'):
        assert all(child.poll() is not None for child in children)
        with engine._lock:
            engine._session_active_items.clear()
            engine._unverified_turns.clear()
            engine._approval_waiting.clear()
            engine._prompt_threads.clear()
            engine._proto=None
    runtime.close()
    for child in children:
        for stream in (child.stdin,child.stdout):
            if stream is not None and not stream.closed: stream.close()
