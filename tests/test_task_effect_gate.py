import pytest

from collab_probe.runtime import Runtime
from collab_probe.root_ingress import RootIngress
from test_coordinator import C
from test_runtime import Engine, Sender
from test_task_cancellation import human_command


def test_stop_committed_before_actual_send_rejects_write(tmp_path):
    from collab_probe.execution_gate import TaskNotExecutable
    sender = Sender()
    with Runtime(C, tmp_path, Engine(), sender) as rt:
        ingress = RootIngress(rt, {'ou_user'})
        ingress.ingest(human_command('om_work', '完成后回报'))
        task = rt.ledger.jobs()[0]['task']
        rt.tick()
        rt._futures[task].result(timeout=2)
        claimed = rt.ledger.claim_root_send()
        assert claimed['task'] == task
        ingress.ingest(human_command('om_stop', '/stop', parent_id='om_work'))
        with pytest.raises(TaskNotExecutable):
            sender.send(claimed['request'], write_guard=lambda:rt.execution_gate.write_guard(
                task, attempt=rt.ledger.execution(task)['attempt'], generation=0, purpose='result_send'))
        assert sender.sent == []
        assert rt.ledger.execution(task)['final_response'] == '完成'
        assert rt.ledger.execution(task)['state'] == 'completed'
        assert rt.ledger.task_stop(task)['stop_state'] == 'stop_pending'


def test_native_request_claim_then_cancel_rejects_first_byte(tmp_path):
    from contextlib import contextmanager
    from threading import Event, Thread
    from test_codex_approval_protocol import child_protocol
    from collab_probe.execution_gate import TaskNotExecutable
    entered, release = Event(), Event()
    errors=[]
    with Runtime(C,tmp_path,Engine(),Sender()) as rt:
        ingress=RootIngress(rt,{'ou_user'})
        ingress.ingest(human_command('om_work','工作'))
        task=rt.ledger.jobs()[0]['task']
        rt.ledger.claim_job(task,'a1')
        @contextmanager
        def guard():
            entered.set()
            assert release.wait(2)
            with rt.execution_gate.write_guard(task,attempt='a1',generation=0,purpose='model_start'):
                yield
        with child_protocol('''
            methods=[]
            while True:
                frame=receive()
                if frame['method']!='probe': methods.append(frame['method'])
                send({'id':frame['id'],'result':{'methods':methods}})
        ''') as (protocol, child):
            def request():
                try: protocol.request('turn/start',{},timeout=2,write_guard=guard)
                except BaseException as exc: errors.append(exc)
            thread=Thread(target=request); thread.start()
            try:
                assert entered.wait(1)
                ingress.ingest(human_command('om_stop','/stop',parent_id='om_work'))
            finally:
                release.set(); thread.join(3)
            from collab_probe.codex_approval_protocol import ProtocolClosedError
            assert errors and isinstance(errors[0],ProtocolClosedError)
            assert errors[0].response_write_state=='not_sent'
            assert protocol.request('probe',{},timeout=1)['methods']==[]


def test_cancelled_claims_never_start_model_or_dispatch(tmp_path):
    with Runtime(C, tmp_path, Engine(), Sender()) as rt:
        ingress = RootIngress(rt, {'ou_user'})
        ingress.ingest(human_command('om_work', '工作'))
        task = rt.ledger.jobs()[0]['task']
        ingress.ingest(human_command('om_stop', '/stop', parent_id='om_work'))
        assert not rt.ledger.claim_job(task, 'late')
        reply = rt.ledger.claim_root_send()
        assert reply is None or reply['task'] != task  # /stop's own response is a control channel.
        assert rt.ledger.claim_outgoing() is None


def test_live_stopped_runner_does_not_publish_completed_output(tmp_path):
    from threading import Event
    from collab_probe.runtime import EngineOutput
    entered, release = Event(), Event()
    def work(*_):
        entered.set()
        assert release.wait(2)
        return EngineOutput('真实已生成结果', [{'role':'assistant','content':'真实已生成结果'}])
    sender = Sender()
    with Runtime(C, tmp_path, Engine(work), sender) as rt:
        ingress = RootIngress(rt, {'ou_user'})
        ingress.ingest(human_command('om_work', '工作'))
        task = rt.ledger.jobs()[0]['task']
        rt.tick()
        assert entered.wait(1)
        try:
            ingress.ingest(human_command('om_stop', '/stop', parent_id='om_work'))
        finally:
            release.set()
        rt._futures[task].result(timeout=2)
        assert rt.ledger.job(task)['state'] == 'cancelled'
        assert rt.ledger.execution(task)['final_response'] == '真实已生成结果'
        assert rt.ledger.task_stop(task)['stop_state'] == 'stopped'
        reply = rt.ledger.claim_root_send()
        assert reply is None or reply['task'] != task
        assert sender.sent == []


def test_unverified_noninteractive_sdk_writer_blocks_before_prepare_requests(tmp_path, monkeypatch):
    from collab_probe.codex_engine import CodexEngine
    from collab_probe.execution_gate import TaskNotExecutable
    calls=[]
    engine=CodexEngine(tmp_path/'engine',tmp_path/'fake_original')
    monkeypatch.setattr(engine,'_client',lambda *a,**k:calls.append('unguarded_sdk_request'))
    with Runtime(C,tmp_path/'runtime',engine,Sender()) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_work','工作'))
        task=rt.ledger.jobs()[0]['task']
        rt.tick()
        rt._futures[task].result(timeout=2)
        assert calls==[]
        assert rt.ledger.job(task)['state']=='blocked'
        assert rt.ledger.execution(task)['final_response'] is None
        assert rt.ledger.db.execute('SELECT reason FROM execution_blocks WHERE task=?',(task,)).fetchone()[0]=='native_writer_unverified'


@pytest.mark.parametrize('decision',['confirmed','declined'])
def test_original_same_app_approval_claim_cancel_first_byte_is_refused(tmp_path, decision):
    from contextlib import contextmanager
    from threading import Event, Thread
    from approval_resident_fixtures import bound_resident, capture, resident_response
    from approval_recovery_fixtures import human_event
    entered, release = Event(), Event()
    with bound_resident(tmp_path,decision=decision) as row:
        rt, recovery, intent = row['runtime'],row['recovery'],row['intent']
        resolution=recovery.decide_resident(intent,wire_result={'decision':'accept' if decision=='confirmed' else 'decline'})
        original=recovery.delivery_write_guard
        @contextmanager
        def delayed(*args,**kwargs):
            entered.set()
            assert release.wait(2)
            with original(*args,**kwargs) as authorized: yield authorized
        recovery.delivery_write_guard=delayed
        results=[]
        thread=Thread(target=lambda:results.append(capture(resident_response,row,resolution)))
        thread.start()
        try:
            assert entered.wait(1)
            assert row['store'].delivery(intent.operation_key)['state']=='attempting'
            event=human_event(body='/stop',message_id='om_stop',event_id='ev_stop')
            event['event']['message']['parent_id']='om_root_1'
            RootIngress(rt,{'ou_owner_1'}).ingest(event)
        finally:
            release.set(); thread.join(3); recovery.delivery_write_guard=original
        assert not thread.is_alive()
        assert row['writer'].frames==[]
        assert not row['proof'].exists()
        assert row['handler'].get(intent.operation_key)['state']==decision
        assert row['store'].delivery(intent.operation_key)['state']=='not_sent'
        assert rt.ledger.task_stop(intent.binding.task_id)['terminal_kind']=='cancelled'
        assert rt.ledger.task_stop(intent.binding.task_id)['stop_state']=='stop_pending'


def test_original_approval_writer_holds_root_until_receipt_before_cancel(tmp_path):
    from threading import Event, Thread
    from approval_resident_fixtures import bound_resident, capture, resident_response
    from approval_recovery_fixtures import human_event
    with bound_resident(tmp_path) as row:
        rt,recovery,intent=row['runtime'],row['recovery'],row['intent']
        resolution=recovery.decide_resident(intent,wire_result={'decision':'accept'})
        row['writer'].release.clear()
        root_held=[]
        link=rt.execution_gate.link_for(intent.binding.task_id)
        row['writer'].after_flush=lambda:root_held.append(rt.root_control.held(shared_root_id=link.shared_root_id,chat_id=link.chat_id))
        responses,stops=[],[]
        writer=Thread(target=lambda:responses.append(capture(resident_response,row,resolution)))
        started=Event()
        def cancel():
            event=human_event(body='/stop',message_id='om_stop',event_id='ev_stop')
            event['event']['message']['parent_id']='om_root_1'
            started.set()
            stops.append(RootIngress(rt,{'ou_owner_1'}).ingest(event))
        stopper=Thread(target=cancel)
        writer.start()
        try:
            assert row['writer'].entered.wait(1)
            stopper.start(); assert started.wait(1)
            assert row['store'].delivery(intent.operation_key)['evidence_code']=='write_authorized'
        finally:
            row['writer'].release.set()
            writer.join(3)
            if stopper.ident: stopper.join(3)
        assert not writer.is_alive() and not stopper.is_alive()
        assert responses==[True] and stops==['root']
        assert root_held==[True]
        assert len(row['writer'].frames)==1
        assert row['store'].delivery(intent.operation_key)['state']=='delivered'
        assert row['handler'].get(intent.operation_key)['state']=='confirmed'
        assert rt.ledger.task_stop(intent.binding.task_id)['terminal_kind']=='cancelled'


def test_cancel_bool_and_logical_runner_exit_do_not_prove_native_stop(tmp_path):
    from threading import Event
    from collab_probe.codex_card_runner import TaskCancelledError
    entered, cancel=Event(),Event()
    class UnknownNativeEngine(Engine):
        def run(self,context,prompt):
            entered.set(); assert cancel.wait(2)
            raise TaskCancelledError('native stop remains unverified')
        def cancel_task(self,task): cancel.set(); return True
        def stop_evidence(self,task,*,attempt,generation): return None
    with Runtime(C,tmp_path,UnknownNativeEngine(),Sender()) as rt:
        ingress=RootIngress(rt,{'ou_user'})
        ingress.ingest(human_command('om_work','工作'))
        task=rt.ledger.jobs()[0]['task']
        rt.tick(); assert entered.wait(1)
        ingress.ingest(human_command('om_stop','/stop',parent_id='om_work'))
        rt._futures[task].result(timeout=2)
        assert rt.ledger.task_stop(task)['stop_state']=='stop_pending'
        assert rt.ledger.execution(task)['state']!='completed'
        assert rt.ledger.execution(task)['final_response'] is None


@pytest.mark.parametrize('engine_kind',['codex','acp'])
def test_original_native_child_exit_required_for_exact_stop_confirmation(tmp_path, engine_kind):
    from approval_resident_fixtures import bound_resident
    from approval_recovery_fixtures import human_event
    from collab_probe.codex_engine import CodexEngine
    from collab_probe.agy_engine import AgyEngine
    with bound_resident(tmp_path,acp=engine_kind=='acp') as row:
        rt,binding=row['runtime'],row['intent'].binding
        engine=(CodexEngine(tmp_path/'engine',tmp_path/'empty-home') if engine_kind=='codex'
                else AgyEngine(tmp_path/'engine'))
        engine.approval_recovery=row['recovery']
        rt.engine=engine
        event=human_event(body='/stop',message_id='om_stop',event_id='ev_stop')
        event['event']['message']['parent_id']='om_root_1'
        RootIngress(rt,{'ou_owner_1'}).ingest(event)
        assert row['child'].poll() is None
        assert not rt.task_control.note_local_stop(binding.task_id,attempt=binding.attempt,
            generation=binding.generation,evidence_code='runner_cancelled')
        assert rt.ledger.task_stop(binding.task_id)['stop_state']=='stop_pending'
        row['child'].terminate(); row['child'].wait(timeout=2)
        assert not rt.task_control.note_local_stop(binding.task_id,attempt='other-attempt',
            generation=binding.generation,evidence_code='runner_cancelled')
        assert not rt.task_control.note_local_stop(binding.task_id,attempt=binding.attempt,
            generation=binding.generation+1,evidence_code='runner_cancelled')
        assert rt.task_control.poll_local_stops()==(binding.task_id,)
        assert rt.ledger.task_stop(binding.task_id)['stop_state']=='stopped'
        assert rt.ledger.execution(binding.task_id)['final_response'] is None


@pytest.mark.parametrize('stop_reason',['cancelled','unrecognized'])
def test_agy_cancelled_runner_waits_for_original_typed_prompt_completion(tmp_path, stop_reason):
    import subprocess
    import sys
    import time
    from threading import Thread
    from collab_probe.agy_engine import AgyEngine
    from collab_probe.task_tools import TaskContext
    from test_codex_card_runner import build_bridge, bind_native_test_engine
    from approval_recovery_fixtures import human_event
    from approval_resident_fixtures import capture
    work=tmp_path/'work'; work.mkdir()
    started,release=work/'started',work/'release'
    script=f'''
import json,sys,time
from pathlib import Path
for line in sys.stdin:
    f=json.loads(line); m=f.get('method')
    if m=='initialize': result={{'protocolVersion':1}}
    elif m=='session/new': result={{'sessionId':'original-session'}}
    elif m=='session/prompt':
        Path({str(started)!r}).write_text('started')
        while not Path({str(release)!r}).exists(): time.sleep(.01)
        result={{'stopReason':{stop_reason!r}}}
    else: continue
    print(json.dumps({{'id':f['id'],'result':result}}),flush=True)
'''
    def factory(cwd):
        return subprocess.Popen([sys.executable,'-u','-c',script],cwd=cwd,
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,start_new_session=True)
    host,_,bridge,_,_=build_bridge(tmp_path,allowed_roots=(work,),host_agent='agy')
    with host:
        task=host._approval_test_task
        engine=AgyEngine(tmp_path/'engine',approval_bridge=bridge,workspace=work,child_factory=factory)
        engine.prepare(task,'exact-attempt')
        bind_native_test_engine(host,engine,task,attempt='exact-attempt',host_session='host-session')
        results=[]
        worker=Thread(target=lambda:results.append(capture(engine.run,
            TaskContext(task,'host-session','agy',task),'work')))
        worker.start()
        try:
            until=time.monotonic()+2
            while not started.exists() and time.monotonic()<until: time.sleep(.01)
            assert started.exists()
            event=human_event(body='/stop',message_id='om_stop',event_id='ev_stop')
            event['header']['app_id']='cli_agy'
            event['event']['sender']['sender_id']['open_id']='ou_marco'
            event['event']['message']['parent_id']='om_root_1'
            assert RootIngress(host,{'ou_marco'}).ingest(event)=='root'
            worker.join(2); assert not worker.is_alive()
            assert type(results[0]).__name__=='TaskCancelledError'
            assert host.task_control.poll_local_stops()==()
            assert host.ledger.task_stop(task)['stop_state']=='stop_pending'
            release.write_text('release')
            engine._prompt_threads[task].join(2)
            assert not engine._prompt_threads[task].is_alive()
            confirmed=host.task_control.poll_local_stops()
            assert confirmed==((task,) if stop_reason=='cancelled' else ())
            assert host.ledger.task_stop(task)['stop_state']==('stopped' if stop_reason=='cancelled' else 'stop_pending')
            assert host.ledger.execution(task)['final_response'] is None
        finally:
            release.touch(); worker.join(2)


def test_agy_model_selection_first_byte_is_refused_after_cancel(tmp_path):
    import subprocess
    import sys
    from threading import Event, Thread
    from collab_probe.agy_engine import AgyEngine
    from collab_probe.task_tools import TaskContext
    from test_codex_card_runner import build_bridge, bind_native_test_engine
    from approval_recovery_fixtures import human_event
    from approval_resident_fixtures import capture
    work=tmp_path/'work'; work.mkdir()
    proof=work/'model-selection-written'
    script=f'''
import json,sys
from pathlib import Path
for line in sys.stdin:
    f=json.loads(line); m=f.get('method')
    if m=='initialize': result={{'protocolVersion':1}}
    elif m=='session/new': result={{'sessionId':'original-session','models':{{'currentModelId':'gemini-x-high',
        'availableModels':[{{'modelId':'gemini-x-high','name':'Gemini X High'}}]}}}}
    elif m=='session/set_model':
        Path({str(proof)!r}).write_text('written'); result={{}}
    elif m=='session/prompt': result={{'stopReason':'end_turn'}}
    else: continue
    print(json.dumps({{'id':f['id'],'result':result}}),flush=True)
'''
    def factory(cwd):
        return subprocess.Popen([sys.executable,'-u','-c',script],cwd=cwd,
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,start_new_session=True)
    host,_,bridge,_,_=build_bridge(tmp_path,allowed_roots=(work,),host_agent='agy')
    with host:
        task=host._approval_test_task
        engine=AgyEngine(tmp_path/'engine',approval_bridge=bridge,workspace=work,child_factory=factory)
        engine.prepare(task,'exact-attempt')
        bind_native_test_engine(host,engine,task,attempt='exact-attempt',host_session='host-session')
        engine.set_task_model_prefs(task,'gemini-x','high')
        entered,release=Event(),Event()
        actual_proto=engine._ensure_acp(work,model_write_guard=lambda:host.execution_gate.write_guard(
            task,attempt='exact-attempt',generation=0,purpose='model_start'))
        original=actual_proto.request
        def paused_request(method,*args,**kwargs):
            if method=='session/set_model': entered.set(); assert release.wait(2)
            return original(method,*args,**kwargs)
        actual_proto.request=paused_request
        results=[]
        worker=Thread(target=lambda:results.append(capture(engine.run,TaskContext(task,'host-session','agy',task),'work')))
        worker.start()
        try:
            assert entered.wait(2)
            event=human_event(body='/stop',message_id='om_stop',event_id='ev_stop')
            event['header']['app_id']='cli_agy'
            event['event']['sender']['sender_id']['open_id']='ou_marco'
            event['event']['message']['parent_id']='om_root_1'
            RootIngress(host,{'ou_marco'}).ingest(event)
        finally:
            release.set(); worker.join(3)
        assert not worker.is_alive()
        assert not proof.exists(), 'cancelled model selection must never reach original native stdin'
        assert host.ledger.execution(task)['final_response'] is None


def test_authenticated_deadline_stops_exact_native_without_human_cancellation(tmp_path, monkeypatch):
    from approval_resident_fixtures import bound_resident
    from collab_probe.codex_engine import CodexEngine
    from collab_probe.task_lifecycle import BusinessDeadline
    import collab_probe.task_control as control_module
    clock=[1000.0];monkeypatch.setattr(control_module.time if hasattr(control_module,'time') else __import__('time'),'time',lambda:clock[0])
    with bound_resident(tmp_path) as row:
        rt,binding=row['runtime'],row['intent'].binding
        engine=CodexEngine(tmp_path/'engine',tmp_path/'empty-home');engine.approval_recovery=row['recovery'];rt.engine=engine
        assert rt.record_human_deadline(binding.task_id,BusinessDeadline(1001,binding.app_id,binding.expected_user,'om_root_1'))
        clock[0]=1002;rt.tick()
        stop=rt.ledger.task_stop(binding.task_id)
        assert stop and (stop['terminal_kind'],stop['reason'],stop['stop_state'])==('timed_out','business_deadline','stop_pending')
        assert row['handler'].get(row['intent'].operation_key)['state']=='confirmed'
        assert rt.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0
        row['child'].terminate();row['child'].wait(timeout=2)
        assert rt.task_control.poll_local_stops()==(binding.task_id,)
        assert rt.ledger.job(binding.task_id)['state']=='timed_out'


@pytest.mark.parametrize('first',['cancelled','timed_out'])
def test_native_stop_keeps_first_host_terminal_after_later_control(tmp_path,monkeypatch,first):
    from approval_resident_fixtures import bound_resident
    from approval_recovery_fixtures import human_event
    from collab_probe.codex_engine import CodexEngine
    from collab_probe.task_lifecycle import BusinessDeadline
    import time
    clock=[1000.0];monkeypatch.setattr(time,'time',lambda:clock[0])
    with bound_resident(tmp_path) as row:
        rt,binding=row['runtime'],row['intent'].binding
        engine=CodexEngine(tmp_path/'engine',tmp_path/'empty-home');engine.approval_recovery=row['recovery'];rt.engine=engine
        assert rt.record_human_deadline(binding.task_id,BusinessDeadline(1001,binding.app_id,binding.expected_user,'om_root_1'))
        event=human_event(body='/stop',message_id='om_stop',event_id='ev_stop')
        event['event']['message']['parent_id']='om_root_1'
        if first=='cancelled':assert RootIngress(rt,{'ou_owner_1'}).ingest(event)=='root'
        else:clock[0]=1002;rt.task_control.apply_local_deadlines()
        stop=rt.ledger.task_stop(binding.task_id)
        if first=='cancelled':clock[0]=1002;rt.task_control.apply_local_deadlines()
        else:assert RootIngress(rt,{'ou_owner_1'}).ingest(event)=='root'
        assert rt.ledger.task_stop(binding.task_id)==stop
        assert row['handler'].get(row['intent'].operation_key)['state']=='confirmed'
        assert row['child'].poll() is None and stop['stop_state']=='stop_pending'
        row['child'].terminate();row['child'].wait(timeout=2)
        assert rt.task_control.poll_local_stops()==(binding.task_id,)
        assert rt.ledger.job(binding.task_id)['state']==first
        assert rt.ledger.execution(binding.task_id)['final_response'] is None


def test_original_dispatch_first_byte_requires_committed_shared_start_proof(tmp_path):
    from root_control_fixtures import A, fixture_dispatch
    from collab_probe.shared_ledger import SharedTaskLedger
    from collab_probe.task_tools import TaskContext
    import sqlite3
    sender=Sender()
    with SharedTaskLedger(tmp_path/'shared.sqlite3') as shared, Runtime(A,tmp_path/'source',Engine(),sender,natural_collab=True,shared_ledger=shared) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_root','协作'))
        root=rt.ledger.jobs()[0]['task'];rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        child=fixture_dispatch(rt,TaskContext(root,'session',A.agent,root),[{'agent':'hermes','body':'真实原派单'}],producer='strict')['children'][0]
        shared.db.execute("CREATE TRIGGER reject_start_proof BEFORE UPDATE OF dispatch_write_state ON shared_tasks WHEN NEW.dispatch_write_state='started' BEGIN SELECT RAISE(ABORT,'fixture shared proof write failure'); END")
        with pytest.raises(sqlite3.IntegrityError):rt.coordinator.flush_one(sender)
        assert sender.sent==[]
        row=shared.get(child['short_task_id'])
        assert row['dispatch_write_state']=='not_started' and row['dispatch_event_id']
        assert row['dispatch_message_id'] is None
        assert rt.ledger.db.execute('SELECT state FROM sends').fetchone()[0]=='unknown'
