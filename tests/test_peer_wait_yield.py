"""Private pending acknowledgment is separate from native completion."""
import json
import os
from pathlib import Path
import subprocess
import sys
import pytest
from collab_probe.coordinator import Coordinator
from collab_probe.ledger import Ledger
from collab_probe.task_tools import TaskTools
from collab_probe.tool_rpc import ToolRPC, rpc_call
from test_coordinator import C
from test_task_tools import context
from test_tool_rpc import socket_dir


def test_rpc_pending_nonce_is_private_one_use_and_capability_bound(tmp_path, socket_dir):
    from collab_probe.tool_rpc import rpc_exchange
    with Ledger(tmp_path / "db") as db:
        ctx = context(db)
        tools = TaskTools(Coordinator(C, db))
        with ToolRPC(socket_dir / "s.sock", tools) as rpc:
            token = rpc.issue(ctx)
            rpc_call(rpc.path, token, "collab_dispatch", {"tasks": [{"agent": "hermes", "body": "工作"}]})
            frame = rpc_exchange(rpc.path, token, "collab_results", {"generation": 1})
            assert frame["result"] == {"task_id": "p", "generation": 1, "state": "pending"}
            nonce = frame["_host"]["wait_nonce"]
            assert tools.pending_wait(ctx) is None
            wrong = rpc.issue(ctx)
            with pytest.raises(RuntimeError):
                rpc_call(rpc.path, wrong, "_host_wait_flushed", {"wait_nonce": nonce})
            assert rpc_call(rpc.path, token, "_host_wait_flushed", {"wait_nonce": nonce}) == {"accepted": True}
            assert tools.pending_wait(ctx).generation == 1
            with pytest.raises(RuntimeError):
                rpc_call(rpc.path, token, "_host_wait_flushed", {"wait_nonce": nonce})
            assert db.peer_wait("p") is None


def test_stdio_flush_ack_happens_after_pending_output_and_hides_nonce(tmp_path, socket_dir):
    with Ledger(tmp_path / "db") as db:
        ctx = context(db)
        tools = TaskTools(Coordinator(C, db))
        with ToolRPC(socket_dir / "s.sock", tools) as rpc:
            token = rpc.issue(ctx)
            rpc_call(rpc.path, token, "collab_dispatch", {"tasks": [{"agent": "hermes", "body": "工作"}]})
            requests = [{"id": 1, "method": "initialize"}, {"id": 2, "method": "tools/list"},
                {"id": 3, "method": "tools/call", "params": {"name": "collab_results", "arguments": {"generation": 1}}}]
            child = subprocess.run([sys.executable, "-m", "collab_probe.mcp_server", "--socket", str(rpc.path)],
                env={**os.environ, "COLLAB_CAPABILITY": token}, input="".join(json.dumps(r)+"\n" for r in requests),
                text=True, capture_output=True, timeout=5)
            assert child.returncode == 0, child.stderr
            frames = [json.loads(line) for line in child.stdout.splitlines()]
            assert {t["name"] for t in frames[1]["result"]["tools"]} == {"collab_dispatch", "collab_results", "collab_report"}
            assert "wait_nonce" not in child.stdout
            assert json.loads(frames[2]["result"]["content"][0]["text"])["state"] == "pending"
            assert tools.pending_wait(ctx).generation == 1
            assert db.peer_wait("p") is None


def native_runner_script(socket_path, token, *, native=True, blocker=None, gate=None, flush_ack=True, late_blocker=None, approval=False):
    """Local app-server fixture relays the real TaskTools/RPC/MCP pending result."""
    repo_root = str(Path(__file__).resolve().parents[1])
    return f'''
import json, sys, subprocess, os
from pathlib import Path
sys.path.insert(0, {repo_root!r})
from collab_probe.tool_rpc import rpc_call
from dataclasses import replace
os.environ['PYTHONPATH']={repo_root!r}
socket_path={str(socket_path)!r}; token={token!r}; blocker={blocker!r}; gate={str(gate) if gate else None!r}
def recv():
    line=sys.stdin.readline()
    return json.loads(line) if line else None
def send(frame): print(json.dumps(frame), flush=True)
approval_item={{'id':'approval-command','type':'commandExecution','command':'echo fixture > approval-proof.txt','cwd':os.getcwd(),'commandActions':[],'status':'inProgress'}}
def send_approval():
    send({{'method':'item/started','params':{{'threadId':'native-session','turnId':'native-turn','item':approval_item}}}})
    send({{'id':'approval-request','method':'item/commandExecution/requestApproval','params':{{'threadId':'native-session','turnId':'native-turn','itemId':'approval-command','kind':'command','command':approval_item['command'],'cwd':os.getcwd(),'commandActions':[]}}}})
x=recv(); send({{'id':x['id'],'result':{{}}}}); assert recv()['method']=='initialized'
x=recv(); send({{'id':x['id'],'result':{{'approvalPolicy':'on-request','approvalsReviewer':'user','thread':{{'id':'native-session'}}}}}})
x=recv(); send({{'id':x['id'],'result':{{'turn':{{'id':'native-turn','status':'inProgress'}}}}}})
rpc_call(socket_path, token, 'collab_dispatch', {{'tasks':[{{'agent':'hermes','body':'real peer request'}}]}})
if blocker:
    kind = 'commandExecution' if blocker=='command' else 'fileChange'
    send({{'method':'item/started','params':{{'threadId':'native-session','turnId':'native-turn','item':{{'id':'side-effect','type':kind}}}}}})
reqs=[{{'id':1,'method':'initialize'}},{{'id':2,'method':'tools/call','params':{{'name':'collab_results','arguments':{{'generation':1}}}}}}]
if {flush_ack!r}:
    r=subprocess.run([sys.executable,'-m','collab_probe.mcp_server','--socket',socket_path], env={{**os.environ,'COLLAB_CAPABILITY':token}}, input=''.join(json.dumps(i)+'\\n' for i in reqs),text=True,capture_output=True,timeout=5)
    assert r.returncode==0
    pending=json.loads(r.stdout.splitlines()[-1])['result']
else:
    from collab_probe.tool_rpc import rpc_exchange
    pending={{'content':[{{'type':'text','text':json.dumps(rpc_exchange(socket_path,token,'collab_results',{{'generation':1}})['result'])}}]}}
if {approval!r}: send_approval()
if {native!r}:
    item={{'type':'mcpToolCall','id':'peer-result','server':'collaboration','tool':'collab_results','arguments':{{'generation':1}},'status':'completed','result':pending}}
    send({{'method':'item/started','params':{{'threadId':'native-session','turnId':'native-turn','item':item}}}})
    send({{'method':'item/completed','params':{{'threadId':'native-session','turnId':'native-turn','item':item}}}})
if gate:
    Path(gate).write_text('pending')
interrupted=False
while True:
    x=recv()
    if x is None: break
    if x.get('id')=='approval-request':
        assert x.get('result',{{}}).get('decision')=='decline'
        send({{'method':'serverRequest/resolved','params':{{'threadId':'native-session','requestId':'approval-request'}}}})
        approval_item['status']='completed'
        send({{'method':'item/completed','params':{{'threadId':'native-session','turnId':'native-turn','item':approval_item}}}})
        if interrupted: break
        continue
    if x.get('method')=='turn/interrupt':
        if {late_blocker!r}=='approval':
            send_approval()
        elif {late_blocker!r}:
            kind='commandExecution' if {late_blocker!r}=='command' else 'fileChange'
            send({{'method':'item/started','params':{{'threadId':'native-session','turnId':'native-turn','item':{{'type':kind,'id':'late-side-effect'}}}}}})
        send({{'id':x['id'],'result':{{}}}})
        send({{'method':'turn/completed','params':{{'threadId':'native-session','turn':{{'id':'native-turn','status':'interrupted'}}}}}})
        interrupted=True
        if {late_blocker!r}!='approval': break
'''


def runner_runtime(tmp_path, socket_dir, script_options=None, decision_gate=None, decision_entered=None):
    from contextlib import ExitStack
    from threading import Thread
    from types import SimpleNamespace
    from collab_probe.runtime import Runtime
    from collab_probe.approval_card import ApprovalCardHandler,FeishuApprovalCardSender
    from collab_probe.codex_card_runner import CardApprovalBridge,InteractiveCodexRunner
    from test_runtime import Engine,Sender
    from test_codex_card_runner import launch_script,make_trigger
    from approval_resident_fixtures import close_native_runtime
    children,click_threads,cards=[],[],[]
    class NativeEngine(Engine):
        deferred_native_session = True
        def __init__(self):
            super().__init__()
            self.rows={}
            self.requires_human=bool((script_options or {}).get('approval') or (script_options or {}).get('late_blocker')=='approval')
        def prepare(self, task, attempt):
            self.token = self.rpc.reserve()
            return 'host-session'
        def bind(self, ctx): self.rpc.bind(self.token, ctx)
        def run(self, ctx, prompt):
            home = tmp_path/'empty-home'; home.mkdir(exist_ok=True)
            actual_factory=launch_script(native_runner_script(self.rpc.path,self.token,**(script_options or {})))
            def child_factory(cwd,env):
                child=actual_factory(cwd,env);children.append(child);return child
            runner = InteractiveCodexRunner(self.approval_bridge,approval_recovery=self.approval_recovery,
                                            child_factory=child_factory)
            self.runner = runner
            self.rows[ctx.task]={'runner':runner}
            _, output = runner.run_turn(task_id=ctx.task,work_dir=tmp_path,codex_home=home,original_home=home,
                prompt_text=prompt,instructions='fixture',timeout=.8,
                pending_wait=lambda:self.tools.pending_wait(ctx),
                session_started=lambda sid,turn=None:self.session_started(ctx.task,sid,turn))
            return output
    runtime=Runtime(C,tmp_path/'runtime',NativeEngine(),Sender())
    handler=ApprovalCardHandler(runtime.ledger,C.app_id)
    def create(request):
        content=json.loads(request.request_body.content)
        key=content['elements'][2]['actions'][0]['value']['operation_key']
        cards.append(key);message_id='om_native_card_'+str(len(cards))
        def decide():
            from approval_resident_fixtures import wait_until
            wait_until(lambda:handler.store.card_send(key)['state']=='delivered')
            if decision_entered is not None: decision_entered.set()
            if decision_gate is not None:
                while not decision_gate.wait(.01):
                    if handler._closed.is_set(): return
            if not handler._closed.is_set():
                handler.handle_trigger(make_trigger(C.app_id,'ou_owner_1',message_id,'oc_dm_1','reject',key))
        click=Thread(target=decide,daemon=True);click_threads.append(click);click.start()
        return SimpleNamespace(success=lambda:True,code=0,msg='ok',
                               data=SimpleNamespace(message_id=message_id,chat_id='oc_dm_1'))
    client=SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create))))
    runtime.engine.approval_bridge=CardApprovalBridge(FeishuApprovalCardSender(C.app_id,client,handler),handler,
        lambda task:'ou_owner_1',allowed_roots=(tmp_path,),strict_workspace_fence=True)
    runtime.engine.approval_bridge.approval_recovery=runtime.approval_recovery
    runtime.engine.fixture_handler=handler
    runtime.engine.fixture_cards=cards
    runtime.rpc=ToolRPC(socket_dir/'s.sock',runtime.tools); runtime.engine.rpc=runtime.rpc
    scope=ExitStack()
    def cleanup():
        close_native_runtime(runtime,runtime.engine,handler,children)
        for thread in click_threads:
            thread.join(2)
            assert not thread.is_alive(), 'fixture card producer still uses its Ledger'
    scope.callback(cleanup)
    return runtime,scope


def admit_runner_root(runtime,prompt):
    # Only the original approval tests use an authenticated human producer;
    # ordinary/local peer tests remain source-less and cannot mint authority.
    if not runtime.engine.requires_human:
        return runtime.run_local(prompt)
    import lark_oapi as lark
    from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
    from collab_probe.root_ingress import RootIngress
    from approval_recovery_fixtures import human_event
    event=human_event(body=prompt)
    event['header']['app_id']=C.app_id
    event['event']['message']['chat_id']=C.chat_id
    event['event']['message']['mentions'][0]['id']['open_id']=C.bindings[C.agent]
    event=json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(event),P2ImMessageReceiveV1)))
    assert RootIngress(runtime,{'ou_owner_1'}).ingest(event)=='root'
    return runtime.ledger.jobs()[0]['task']


def test_codex_native_completed_pending_and_flush_ack_yield_to_durable_wait(tmp_path, socket_dir):
    from test_runtime import settle
    runtime, bridge_db = runner_runtime(tmp_path,socket_dir)
    with runtime, bridge_db:
        root=admit_runner_root(runtime,'original peer work')
        settle(runtime,lambda:runtime.ledger.job(root)['state']=='waiting')
        assert runtime.ledger.execution_session(root)['native_session']=='native-session'
        assert runtime.ledger.execution_session(root)['native_turn']=='native-turn'
        assert runtime.ledger.peer_wait(root)['generation']==1
        assert runtime.ledger.execution(root)['final_response'] is None
        assert root not in runtime._futures or runtime._futures[root].done()


@pytest.mark.parametrize('blocker',[None,'command','file'])
def test_missing_native_evidence_or_unfinished_side_effect_never_yields(tmp_path,socket_dir,blocker):
    from test_runtime import settle
    runtime, bridge_db=runner_runtime(tmp_path,socket_dir,{'native':blocker is not None,'blocker':blocker})
    with runtime, bridge_db:
        root=admit_runner_root(runtime,'original work')
        settle(runtime,lambda:runtime.ledger.job(root)['state']=='blocked')
        assert runtime.ledger.peer_wait(root) is None
        assert runtime.ledger.execution_session(root)['native_session']=='native-session'
        # Unfinished native operations retain their protocol; fixture cleanup is local.
        resident=getattr(runtime.engine.runner,'_resident',None)
        if blocker:
            assert resident is not None
            child,proto,worker,stop=resident
            stop.set(); proto.close(); child.terminate(); child.wait(timeout=3)


@pytest.mark.parametrize('mutation',['thread','turn','server','tool','generation','task','error','status'])
def test_native_evidence_is_bound_to_matching_completed_item(mutation):
    from collab_probe.execution_wait import NativePeerBoundary,PeerWait
    wait=PeerWait('parent','attempt','host-session',1)
    boundary=NativePeerBoundary('native-session','native-turn')
    item={'type':'mcpToolCall','id':'m','server':'collaboration','tool':'collab_results','arguments':{'generation':1},'status':'completed',
          'result':{'content':[{'type':'text','text':json.dumps({'task_id':'parent','generation':1,'state':'pending'})}]}}
    frame={'method':'item/completed','params':{'threadId':'native-session','turnId':'native-turn','item':item}}
    if mutation=='thread': frame['params']['threadId']='other'
    elif mutation=='turn': frame['params']['turnId']='other'
    elif mutation=='generation': item['arguments']['generation']=2
    elif mutation=='task': item['result']['content'][0]['text']=json.dumps({'task_id':'foreign','generation':1,'state':'pending'})
    elif mutation=='error': item['result']['isError']=True
    else: item[mutation]='other'
    boundary.observe(frame)
    assert not boundary.can_yield(wait)


def test_mcp_does_not_ack_until_stdout_flush_returns(tmp_path,socket_dir,monkeypatch):
    from io import BytesIO,StringIO
    from types import SimpleNamespace
    from collab_probe import mcp_server
    with Ledger(tmp_path/'db') as db:
        ctx=context(db);tools=TaskTools(Coordinator(C,db))
        with ToolRPC(socket_dir/'s.sock',tools) as rpc:
            token=rpc.issue(ctx)
            rpc_call(rpc.path,token,'collab_dispatch',{'tasks':[{'agent':'hermes','body':'work'}]})
            frames=[{'id':1,'method':'initialize'}, {'id':2,'method':'tools/call','params':{'name':'collab_results','arguments':{'generation':1}}}]
            class Output(StringIO):
                def flush(self):
                    assert tools.pending_wait(ctx) is None
                    super().flush()
            output=Output()
            monkeypatch.setattr(sys,'argv',['mcp','--socket',str(rpc.path),'--token',token])
            monkeypatch.setattr(sys,'stdin',SimpleNamespace(buffer=BytesIO(''.join(json.dumps(f)+'\n' for f in frames).encode())))
            monkeypatch.setattr(sys,'stdout',output)
            assert mcp_server.main()==0
            assert tools.pending_wait(ctx).generation==1


def test_agy_resume_failure_keeps_native_session_and_never_opens_fresh(tmp_path):
    from collab_probe.agy_engine import AgyEngine
    from collab_probe.task_tools import TaskContext
    from collab_probe.protocol import ProtocolError
    from collab_probe.runtime import Runtime
    from test_runtime import Sender
    class Protocol:
        calls=[]
        def request(self,method,params,**kw):
            self.calls.append(method)
            if method=='session/resume':raise ProtocolError('native resume unavailable')
            raise AssertionError('fresh replay is forbidden')
    engine=AgyEngine(tmp_path/'engine',workspace=tmp_path)
    proto=Protocol()
    guards=[]
    def ensure_acp(cwd, *, model_write_guard):
        guards.append(model_write_guard)
        return proto
    engine._ensure_acp=ensure_acp
    with Runtime(C,tmp_path/'gateway',engine,Sender()) as runtime:
        task=runtime.run_local('resume original peer wait')
        assert runtime.ledger.claim_job(task,'original-attempt')
        host_session=engine.prepare(task,'original-attempt')
        runtime.ledger.record_job_started(task,'original-attempt',host_session)
        runtime._record_engine_session(task,'existing-native-session')
        permit=runtime.run_permits.try_acquire(task,'original-attempt',0)
        assert permit is not None
        with runtime._permit_lock: runtime._permits[task]=permit
        engine._pending_sessions[task]='existing-native-session'
        with pytest.raises(ProtocolError):
            engine.resume(TaskContext(task,host_session,'agy',task),[],{'generation':1})
        assert proto.calls==['session/resume']
        assert engine.engine_session_id(task)=='existing-native-session'
        assert len(guards)==1 and callable(guards[0])


def test_protocol_counts_reader_pending_before_callback_and_response_flush():
    from io import BytesIO
    import os
    import threading
    from collab_probe.codex_approval_protocol import ApprovalProtocol
    entered,release,writing,flushed= [threading.Event() for _ in range(4)]
    read_fd,write_fd=os.pipe()
    class Writer(BytesIO):
        def flush(self):
            writing.set()
            release.wait(2)
            super().flush()
    writer=Writer(); reader=os.fdopen(read_fd,'rb',buffering=0)
    def on_request(frame):
        entered.set()
        proto.respond(frame['id'],{'decision':'decline'})
        flushed.set()
    proto=ApprovalProtocol(reader,writer,on_request,lambda f:None)
    proto.start()
    try:
        os.write(write_fd,(json.dumps({'id':1,'method':'item/commandExecution/requestApproval','params':{}})+'\n').encode())
        assert entered.wait(1)
        assert writing.wait(1)
        assert proto.pending_request_count()==1
        # The incoming request is already marked responded, but its actual
        # response write/flush is still in progress.
        release.set()
        assert flushed.wait(1)
        assert proto.pending_request_count()==0
    finally:
        release.set();os.close(write_fd);proto.close();reader.close()


def test_native_completion_without_private_flush_ack_is_blocked(tmp_path,socket_dir):
    from test_runtime import settle
    runtime,bridge_db=runner_runtime(tmp_path,socket_dir,{'flush_ack':False})
    with runtime,bridge_db:
        root=admit_runner_root(runtime,'original request')
        settle(runtime,lambda:runtime.ledger.job(root)['state']=='blocked')
        assert runtime.ledger.peer_wait(root) is None


@pytest.mark.parametrize('kind',['command','file'])
def test_side_effect_started_during_interrupt_prevents_safe_checkpoint(tmp_path,socket_dir,kind):
    from test_runtime import settle
    runtime,bridge_db=runner_runtime(tmp_path,socket_dir,{'late_blocker':kind})
    with runtime,bridge_db:
        root=admit_runner_root(runtime,'original request')
        settle(runtime,lambda:runtime.ledger.job(root)['state']=='blocked')
        assert runtime.ledger.peer_wait(root) is None
        child,proto,worker,stop=runtime.engine.runner._resident
        assert child.poll() is None or child.returncode==0
        stop.set();proto.close()
        if child.poll() is None:child.terminate()
        child.wait(timeout=3)


def test_private_ack_method_is_not_reachable_as_public_mcp_tool(tmp_path,socket_dir):
    from collab_probe.tool_rpc import rpc_exchange
    with Ledger(tmp_path/'db') as db:
        ctx=context(db);tools=TaskTools(Coordinator(C,db))
        with ToolRPC(socket_dir/'s.sock',tools) as rpc:
            token=rpc.issue(ctx)
            rpc_call(rpc.path,token,'collab_dispatch',{'tasks':[{'agent':'hermes','body':'work'}]})
            frame=rpc_exchange(rpc.path,token,'collab_results',{'generation':1})
            reqs=[{'id':1,'method':'initialize'}, {'id':2,'method':'tools/call','params':{'name':'_host_wait_flushed','arguments':frame['_host']}}]
            result=subprocess.run([sys.executable,'-m','collab_probe.mcp_server','--socket',str(rpc.path)],env={**os.environ,'COLLAB_CAPABILITY':token},
                input=''.join(json.dumps(r)+'\n' for r in reqs),text=True,capture_output=True,timeout=5)
            assert tools.pending_wait(ctx) is None
            assert json.loads(result.stdout.splitlines()[-1])['result']['isError']


@pytest.mark.parametrize('active',[False,True])
@pytest.mark.parametrize('native_tool',[None,'collab_dispatch','collab_results','collab_report'])
def test_agy_normal_turn_checkpoint_requires_no_unfinished_native_tool(tmp_path,socket_dir,active,native_tool):
    from collab_probe.agy_engine import AgyEngine
    from collab_probe.runtime import Runtime
    from test_codex_card_runner import launch_script
    from test_runtime import Sender,settle
    repo_root = str(Path(__file__).resolve().parents[1])
    script=f'''
import sys,json,subprocess,os
sys.path.insert(0,{repo_root!r})
from collab_probe.tool_rpc import rpc_call
os.environ['PYTHONPATH']={repo_root!r}
def recv():
    l=sys.stdin.readline()
    return json.loads(l) if l else None
def send(f):print(json.dumps(f),flush=True)
while True:
    f=recv()
    if f is None:break
    m=f.get('method')
    if m=='initialize':send({{'id':f['id'],'result':{{'protocolVersion':1}}}})
    elif m=='session/new':
        args=f['params']['mcpServers'][0]['args'];tok=args[args.index('--token-file')+1]
        token=open(tok).read().strip();sock=args[args.index('--socket')+1]
        send({{'id':f['id'],'result':{{'sessionId':'actual-acp-session'}}}})
    elif m=='session/prompt':
        rpc_call(sock,token,'collab_dispatch',{{'tasks':[{{'agent':'hermes','body':'actual peer work'}}]}})
        reqs=[{{'id':1,'method':'initialize'}},{{'id':2,'method':'tools/call','params':{{'name':'collab_results','arguments':{{'generation':1}}}}}}]
        p=subprocess.run([sys.executable,'-m','collab_probe.mcp_server','--socket',sock],env={{**os.environ,'COLLAB_CAPABILITY':token}},input=''.join(json.dumps(i)+'\\n' for i in reqs),text=True,capture_output=True,timeout=5)
        assert p.returncode==0
        if {active!r}:
            name={native_tool!r} or 'run_command'
            kind='other' if {native_tool!r} else 'execute'
            send({{'method':'session/update','params':{{'sessionId':'actual-acp-session','update':{{'sessionUpdate':'tool_call','toolCallId':'native-command','kind':kind,'name':name,'status':'in_progress','title':name}}}}}})
        send({{'id':f['id'],'result':{{'stopReason':'end_turn'}}}})
'''
    def factory(cwd):return launch_script(script)(cwd,{})
    engine=AgyEngine(tmp_path/'engine',workspace=tmp_path,child_factory=factory)
    runtime=Runtime(C,tmp_path/'runtime',engine,Sender());runtime.rpc=ToolRPC(socket_dir/'s.sock',runtime.tools);engine.rpc=runtime.rpc
    try:
        root=runtime.run_local('original')
        settle(runtime,lambda:runtime.ledger.job(root)['state']==('blocked' if active else 'waiting'))
        assert runtime.ledger.execution_session(root)['native_session']=='actual-acp-session'
        if active:
            assert runtime.ledger.peer_wait(root) is None
            assert engine._child.poll() is None
            with pytest.raises(RuntimeError,match='ownership retained'):
                runtime.close()
            assert not runtime._closed
            with pytest.raises(RuntimeError,match='already owned'):
                Runtime(C,tmp_path/'runtime',AgyEngine(tmp_path/'another',workspace=tmp_path),Sender())
        else:assert runtime.ledger.peer_wait(root)['generation']==1
    finally:
        from approval_resident_fixtures import close_native_runtime
        children=[engine._child] if engine._child is not None else []
        close_native_runtime(runtime,engine,None,children)


def test_existing_pending_approval_holds_native_turn_without_yield_or_process_kill(tmp_path,socket_dir):
    from threading import Event
    from test_runtime import settle
    entered,release=Event(),Event()
    runtime,db=runner_runtime(tmp_path,socket_dir,{'approval':True},release,entered)
    with runtime,db:
        root=admit_runner_root(runtime,'original')
        runtime.tick()
        try:
            assert entered.wait(1)
            for _ in range(5):runtime.tick()
            assert runtime.ledger.job(root)['state']=='waiting'
            assert runtime.ledger.execution(root)['state']=='waiting'
            assert runtime.ledger.peer_wait(root) is None
            assert not runtime._futures[root].done()
            assert runtime.engine.runner._resident is None
            assert runtime.run_permits.snapshot()['active']==0
            key=runtime.engine.fixture_cards[0]
            assert runtime.engine.fixture_handler.get(key)['state']=='pending'
            assert runtime.ledger.execution(root)['final_response'] is None
        finally:release.set()
        settle(runtime,lambda:runtime.ledger.job(root)['state']=='waiting')


def test_approval_arrives_during_interrupt_blocks_checkpoint_and_retains_waiter(tmp_path,socket_dir,monkeypatch):
    from threading import Event
    from test_runtime import settle
    from collab_probe.codex_approval_protocol import ApprovalProtocol
    entered,release,request_queued,terminal,dispatch=Event(),Event(),Event(),Event(),Event()
    class QueuedProtocol(ApprovalProtocol):
        def __init__(self,reader,writer,on_request,on_notification,**kwargs):
            def queued_request(frame):
                request_queued.set()
                assert dispatch.wait(2)
                return on_request(frame)
            def terminal_notification(frame):
                result=on_notification(frame)
                if frame.get('method')=='turn/completed': terminal.set()
                return result
            super().__init__(reader,writer,queued_request,terminal_notification,**kwargs)
    monkeypatch.setattr('collab_probe.codex_card_runner.ApprovalProtocol',QueuedProtocol)
    runtime,db=runner_runtime(tmp_path,socket_dir,{'late_blocker':'approval'},release,entered)
    with runtime,db:
        root=admit_runner_root(runtime,'original')
        try:
            runtime.tick()
            assert request_queued.wait(1) and terminal.wait(1)
            Event().wait(.1)
            assert runtime.ledger.job(root)['state']=='bound', 'terminal processing skipped the reader-owned queued request'
            dispatch.set()
            settle(runtime,lambda:runtime.ledger.job(root)['state']=='blocked')
            assert entered.wait(1)
            assert runtime.ledger.peer_wait(root) is None
            assert runtime.engine.runner._resident is not None
        finally:
            dispatch.set();release.set()
            child,proto,worker,stop=runtime.engine.runner._resident
            stop.set();proto.close()
            if child.poll() is None:child.terminate()
            child.wait(timeout=3);worker.join(timeout=3)


def test_codex_checkpoint_reopens_actual_session_and_reads_actual_result_once(tmp_path,socket_dir,monkeypatch):
    from dataclasses import replace
    from collab_probe.codex_engine import CodexEngine
    from collab_probe.codex_card_runner import InteractiveCodexRunner as RealRunner
    from collab_probe.runtime import Runtime
    from test_codex_card_runner import build_bridge,launch_script
    from test_runtime import Sender,settle
    from test_coordinator import raw
    bridge_db,_,bridge,_,_=build_bridge(tmp_path,approval_timeout=None)
    current=[None]
    class FixtureCodex(CodexEngine):
        def _prepare_home(self,task,*,fresh):
            self.fixture_task=task
            work=self._work(task);work.mkdir(parents=True,exist_ok=True)
            home=self._home_work(task)/'codex-home';home.mkdir(parents=True,exist_ok=True)
            if fresh:(work/'capability').write_text(self.rpc.reserve())
            return work,home,None
    def make_runner(*args,**kw):
        engine=current[0];token=(engine._work(engine.fixture_task)/'capability').read_text()
        if engine._pending_sessions.get(engine.fixture_task):
            repo_root = str(Path(__file__).resolve().parents[1])
            script=f'''
import sys,json
sys.path.insert(0,{repo_root!r})
from collab_probe.tool_rpc import rpc_call
def recv():return json.loads(sys.stdin.readline())
def send(f):print(json.dumps(f),flush=True)
f=recv();send({{'id':f['id'],'result':{{}}}});assert recv()['method']=='initialized'
f=recv();assert f['method']=='thread/resume';assert f['params']['threadId']=='native-session'
send({{'id':f['id'],'result':{{'approvalPolicy':'on-request','approvalsReviewer':'user','thread':{{'id':'native-session'}}}}}})
f=recv();assert f['method']=='turn/start'
notice=json.loads(f['params']['input'][0]['text']);assert notice['generation']==1;assert notice['state']=='available';assert 'original root prompt' not in f['params']['input'][0]['text']
send({{'id':f['id'],'result':{{'turn':{{'id':'resume-native-turn','status':'inProgress'}}}}}})
actual=rpc_call({str(engine.rpc.path)!r},{token!r},'collab_results',{{'generation':1}})
assert actual['state']=='completed'
send({{'method':'item/completed','params':{{'threadId':'native-session','turnId':'resume-native-turn','item':{{'type':'agentMessage','id':'final','phase':'final_answer','text':'actual summary: '+actual['results'][0]['body']}}}}}})
send({{'method':'turn/completed','params':{{'threadId':'native-session','turn':{{'id':'resume-native-turn','status':'completed'}}}}}})
'''
        else:script=native_runner_script(engine.rpc.path,token)
        return RealRunner(*args,**kw,child_factory=launch_script(script))
    monkeypatch.setattr('collab_probe.codex_card_runner.InteractiveCodexRunner',make_runner)
    state=tmp_path/'gateway';home=tmp_path/'empty';home.mkdir()
    sender=Sender()
    engine=FixtureCodex(state,home,timeout=1.5,approval_bridge=bridge,workspace=tmp_path);current[0]=engine
    with bridge_db:
        with Runtime(C,state,engine,sender) as runtime:
            runtime.rpc=ToolRPC(socket_dir/'s.sock',runtime.tools);engine.rpc=runtime.rpc
            root=runtime.run_local('original root prompt',requester='ou_owner',message_id='root-mid',chat_id=C.chat_id,thread_key='thread')
            settle(runtime,lambda:runtime.ledger.job(root)['state']=='waiting')
            checkpoint=runtime.ledger.peer_wait(root)
            child=runtime.ledger.outgoing()[0]['envelope']
        engine=FixtureCodex(state,home,timeout=1.5,approval_bridge=bridge,workspace=tmp_path);current[0]=engine
        with Runtime(C,state,engine,sender) as runtime:
            runtime.rpc=ToolRPC(socket_dir/'s.sock',runtime.tools);engine.rpc=runtime.rpc
            assert runtime.ledger.peer_wait(root)==checkpoint
            reply=replace(child,event_id='actual-final',kind='result',from_agent='hermes',to_agent='codex',body='actual late result')
            assert runtime.ingest(raw(C,reply))=='consumed'
            settle(runtime,lambda:runtime.ledger.job(root)['state']=='completed')
            for _ in range(5):runtime.tick()
            assert runtime.ledger.execution(root)['final_response']=='actual summary: actual late result'
            assert runtime.ledger.execution_session(root)['native_session']=='native-session'
            assert runtime.ledger.execution_session(root)['native_turn']=='resume-native-turn'
            assert runtime.ledger.peer_wait(root)['state']=='claimed'
            assert len([req for req in sender.sent if req.mention_id=='ou_owner'])==1


def test_repeated_pending_cannot_yield_while_another_native_tool_item_is_active():
    from collab_probe.execution_wait import NativePeerBoundary,PeerWait
    boundary=NativePeerBoundary('native-session','native-turn');wait=PeerWait('p','a','host',1)
    def frame(method,ident,result=None):
        item={'id':ident,'type':'mcpToolCall','server':'collaboration','tool':'collab_results','status':'completed','arguments':{'generation':1}}
        if result:item['result']={'content':[{'type':'text','text':json.dumps(result)}]}
        return {'method':method,'params':{'threadId':'native-session','turnId':'native-turn','item':item}}
    boundary.observe(frame('item/started','first'))
    boundary.observe(frame('item/started','second'))
    boundary.observe(frame('item/completed','first',{'state':'pending','generation':1,'task_id':'p'}))
    assert not boundary.can_yield(wait)
    boundary.observe(frame('item/completed','second',{'state':'pending','generation':1,'task_id':'p'}))
    assert boundary.can_yield(wait)


@pytest.mark.parametrize('responded',[False,True])
def test_eof_preserves_unanswered_approval_but_not_a_flushed_response(responded):
    from io import BytesIO
    import os
    import threading
    from collab_probe.codex_approval_protocol import ApprovalProtocol
    entered,release=threading.Event(),threading.Event()
    read_fd,write_fd=os.pipe();reader=os.fdopen(read_fd,'rb',buffering=0);writer=BytesIO()
    def on_request(frame):
        if responded:proto.respond(frame['id'],{'decision':'decline'})
        entered.set();release.wait(2)
    proto=ApprovalProtocol(reader,writer,on_request,lambda f:None);proto.start()
    try:
        os.write(write_fd,(json.dumps({'id':1,'method':'item/commandExecution/requestApproval','params':{}})+'\n').encode())
        assert entered.wait(1)
        os.close(write_fd);write_fd=None
        release.set()
        assert proto.wait_closed(timeout=1)
        assert proto.pending_request_count()==(0 if responded else 1)
    finally:
        release.set()
        if write_fd is not None:os.close(write_fd)
        proto.close();reader.close()


def test_codex_direct_close_refuses_pending_native_resident_before_clients_close(tmp_path):
    from types import SimpleNamespace
    from collab_probe.codex_engine import CodexEngine
    calls=[]
    engine=CodexEngine(tmp_path/'engine',tmp_path/'empty')
    engine.clients['sdk']=SimpleNamespace(close=lambda:calls.append('closed'))
    engine._runners['task']=SimpleNamespace(_resident=object())
    try:
        with pytest.raises(RuntimeError,match='pending'):
            engine.close()
        assert calls==[]
        assert 'sdk' in engine.clients
    finally:
        engine._runners.clear();engine.close()
    assert calls==['closed']


def test_close_window_retains_actual_native_protocol_rpc_db_and_owner(tmp_path,socket_dir):
    from test_runtime import settle,Engine,Sender
    from collab_probe.runtime import Runtime
    marker=tmp_path/'pending-marker'
    runtime,db=runner_runtime(tmp_path,socket_dir,{'blocker':'command','gate':marker})
    # Match CodexEngine's safety surface without launching its installed CLI.
    runtime.engine.has_unsafe_native_execution=lambda:bool(getattr(getattr(runtime.engine,'runner',None),'_resident',None))
    root=admit_runner_root(runtime,'original')
    try:
        settle(runtime,lambda:marker.exists())
        assert not runtime.engine.has_unsafe_native_execution()
        assert not runtime._futures[root].done()
        with pytest.raises(RuntimeError,match='ownership retained'):
            runtime.close()
        assert runtime.ledger.job(root)['state']=='blocked'
        assert not runtime._closed
        assert not runtime.run_permits._closed
        assert runtime.rpc.path.exists()
        with pytest.raises(RuntimeError,match='collaboration tool rejected'):
            rpc_call(runtime.rpc.path,runtime.engine.token,'collab_results',{'generation':1})
        assert runtime.ledger.db.execute('SELECT 1').fetchone()[0]==1
        child,proto,worker,stop=runtime.engine.runner._resident
        assert child.poll() is None
        with pytest.raises(RuntimeError,match='already owned'):
            Runtime(C,tmp_path/'runtime',Engine(),Sender())
        # Safe quiescence accepts reconciliation reads but cannot submit into
        # an executor already drained by close or release the owner lease.
        with pytest.raises(RuntimeError,match='closing'):
            runtime.run_local('new work')
        from dataclasses import replace
        from test_coordinator import raw
        dispatched=runtime.ledger.outgoing()[0]['envelope']
        assert runtime.ingest(raw(C,replace(dispatched,event_id='late-reconcile',kind='result',from_agent='hermes',to_agent='codex',body='actual result during quiescence')))=='consumed'
        runtime.tick()
        assert runtime.ledger.batch(root,1)['state']=='ready'
        assert runtime.ledger.job(root)['state']=='blocked'
        assert runtime.ledger.peer_wait(root) is None
    finally:
        resident=getattr(getattr(runtime.engine,'runner',None),'_resident',None)
        if resident:
            child,proto,worker,stop=resident
            stop.set();proto.close()
            if child.poll() is None:child.terminate()
            child.wait(timeout=3);worker.join(timeout=3)
            runtime.engine.runner._resident=None
        runtime.close();db.close()
    assert runtime._closed
