"""Task6 original-process writer and active-time budget acceptance tests."""
from contextlib import contextmanager
import queue
from threading import Event, Thread, current_thread
from types import SimpleNamespace

import pytest

from approval_resident_fixtures import VirtualClock, bound_resident, capture, resident_response
from collab_probe.approval_state import ApprovalStore
from collab_probe.ledger import Ledger
from test_codex_approval_protocol import child_protocol
from test_approval_card import make_trigger


def test_resident_response_finishes_in_writer_guard_without_caller_task_lock(tmp_path):
    # A caller-side task gate deadlocks the actual writer before its first byte.
    with bound_resident(tmp_path) as row:
        recovery, intent = row['recovery'], row['intent']
        resolution = recovery.decide_resident(intent, wire_result={'decision':'accept'})
        observed = []
        original = getattr(recovery, 'delivery_write_guard', None)
        @contextmanager
        def inspect_guard(*args):
            assert current_thread().name != 'approval-caller'
            assert not row['store'].ledger.db.in_transaction
            assert original is not None, 'actual first-byte delivery guard is missing'
            with original(*args) as allowed:
                observed.append(current_thread().ident)
                assert not row['store'].ledger.db.in_transaction
                yield allowed
        recovery.delivery_write_guard = inspect_guard
        outcome = queue.Queue()
        caller = Thread(target=lambda: outcome.put(capture(resident_response,row,resolution)),
                        name='approval-caller', daemon=True)
        caller.start()
        result = outcome.get(timeout=2)
        assert result is True, repr(result)
        caller.join(1)
        assert not caller.is_alive()
        assert observed and row['response'].wait(1)
        assert row['proof'].read_text() == 'executed\n'
        assert row['store'].delivery(intent.operation_key)['state'] == 'delivered'
        assert row['child'].poll() is None  # A wire flush is not native completion.
        assert row['runtime'].ledger.execution(intent.binding.task_id)['state'] != 'completed'
        row['handler'].handle_trigger(make_trigger(action='reject', token='opposite'))
        assert row['handler'].get(intent.operation_key)['state'] == 'confirmed'
        assert resident_response(row,resolution,owner='writer-b') is False
        assert len(row['writer'].frames) == 1


@pytest.mark.parametrize('failure', ['short', 'flush'])
def test_partial_or_unflushed_original_response_is_unknown_and_never_retried(tmp_path, failure):
    # Counting write() as success before flush would falsely mark this delivered.
    with bound_resident(tmp_path, short=failure=='short', flush_error=failure=='flush') as row:
        resolution = row['recovery'].decide_resident(row['intent'], wire_result={'decision':'accept'})
        result = capture(resident_response,row,resolution)
        assert row['store'].delivery(resolution.operation_key)['state'] == 'unknown', repr(result)
        assert row['handler'].get(resolution.operation_key)['state'] == 'confirmed'
        assert resident_response(row,resolution,owner='retry') is False
        assert len(row['writer'].frames) == 1


def test_cancel_cannot_steal_complete_flush_before_durable_delivery(tmp_path):
    # Moving finish_delivery to the caller permits cancellation to erase a full flush.
    with bound_resident(tmp_path) as row, Ledger(tmp_path/'host'/'ledger.sqlite3') as ledger:
        other = ApprovalStore(ledger)
        resolution = row['recovery'].decide_resident(row['intent'], wire_result={'decision':'accept'})
        start_cancel, cancel_entered, cancelled = Event(), Event(), Event()
        def cancel():
            assert start_cancel.wait(2)
            cancel_entered.set()
            other.stop_task(row['intent'].binding.task_id,reason='user_cancel')
            cancelled.set()
        stopper = Thread(target=cancel,daemon=True)
        stopper.start()
        def after_flush():
            start_cancel.set()
            assert cancel_entered.wait(1)
            assert not cancelled.wait(.05), 'writer released task gate before durable finish'
        row['writer'].after_flush = after_flush
        result = capture(resident_response,row,resolution)
        assert result is True, repr(result)
        assert cancelled.wait(1)
        stopper.join(1)
        assert row['store'].delivery(resolution.operation_key)['state'] == 'delivered'
        assert other._guard(row['intent'].binding.task_id)['state'] == 'terminal'


def test_prompt_uses_unpaused_active_time_after_bounded_write_and_survives_day(tmp_path, monkeypatch):
    # A fixed 86400-second response deadline terminates a still-pending human card.
    clock = VirtualClock()
    monkeypatch.setattr('collab_probe.codex_approval_protocol.time',
                        SimpleNamespace(monotonic=clock.monotonic))
    pause, pending = Event(), Event()
    result = queue.Queue()
    def on_request(frame):
        pause.set()
        pending.set()
    with child_protocol('''
        prompt = receive()
        send({'id':'approval','method':'session/request_permission','params':{'sessionId':'s'}})
        approval = receive()
        assert approval['result'] == {'outcome':{'outcome':'selected','optionId':'allow'}}
        send({'id':prompt['id'],'result':{'stopReason':'end_turn'}})
        receive()
    ''', on_request=on_request) as (proto, _):
        caller = Thread(target=lambda: result.put(capture(proto.request, 'session/prompt',
            {'sessionId':'s'},timeout=.2,active_timeout=2.0,pause_event=pause)),daemon=True)
        caller.start()
        assert pending.wait(1), repr(result.get_nowait()) if not result.empty() else 'prompt was not sent'
        clock.advance(86400.0)
        caller.join(.1)
        assert caller.is_alive() and result.empty()
        pause.clear()
        proto.respond('approval',{'outcome':{'outcome':'selected','optionId':'allow'}})
        assert result.get(timeout=1) == {'stopReason':'end_turn'}
        caller.join(1)


def test_flush_and_wait_resume_precede_immediate_native_next_turn(tmp_path):
    # Letting the next native callback observe waiting rejects a valid next turn.
    with bound_resident(tmp_path, immediate_turn=True) as row:
        resolution = row['recovery'].decide_resident(row['intent'],wire_result={'decision':'accept'})
        assert resident_response(row,resolution)
        assert row['next_turn'].wait(1)
        assert row['next_errors'] == []
        native = row['runtime'].ledger.execution_session(row['intent'].binding.task_id)
        assert native['native_turn'] == 'turn_2'
        assert row['runtime'].ledger.approval_wait(row['intent'].binding.task_id)['state'] == 'resumed'


def test_response_pipe_backpressure_releases_writer_gate_within_technical_budget():
    # A bounded caller wait alone leaves the task gate held by a stuck writer.
    from threading import RLock
    from collab_probe.codex_approval_protocol import ProtocolClosedError
    gate, acquired = RLock(), Event()
    requests = queue.Queue()
    @contextmanager
    def guard():
        with gate:
            yield
    with child_protocol('''
        send({'id':'approval','method':'approval','params':{}})
        import time
        time.sleep(3)
    ''',on_request=requests.put) as (proto,_):
        assert requests.get(timeout=1)['id'] == 'approval'
        proto.write_timeout = .15
        outcome = queue.Queue()
        caller = Thread(target=lambda: outcome.put(capture(proto.respond,'approval',
            {'payload':'x'*(3*1024*1024)},write_guard=guard)),daemon=True)
        caller.start()
        error = outcome.get(timeout=.8)
        assert isinstance(error,(TimeoutError,ProtocolClosedError))
        def admission():
            with gate:
                acquired.set()
        canceller = Thread(target=admission,daemon=True)
        canceller.start()
        assert acquired.wait(.5), 'native writer held task gate beyond finite write budget'
        canceller.join(1)
        caller.join(1)


def test_expired_native_response_cannot_write_first_bytes_after_select_returns(monkeypatch):
    # Writability can arrive after the caller has expired the same queued job.
    from collab_probe import codex_approval_protocol as protocol_module
    requests, writes = queue.Queue(), []
    selected, release = Event(), Event()
    with child_protocol("""
        send({'id':'approval','method':'approval','params':{}})
        receive()
    """,on_request=requests.put) as (proto,_):
        assert requests.get(timeout=1)['id']=='approval'
        descriptor=proto.writer.fileno()
        actual_select, actual_write = protocol_module.select.select, protocol_module.os.write
        def delayed_select(readers,writers,errors,timeout):
            if writers==[descriptor]:
                selected.set()
                assert release.wait(2)
            return actual_select(readers,writers,errors,0)
        def observed_write(fd,data):
            if fd==descriptor: writes.append(data)
            return actual_write(fd,data)
        monkeypatch.setattr(protocol_module.select,'select',delayed_select)
        monkeypatch.setattr(protocol_module.os,'write',observed_write)
        proto.write_timeout=.08
        outcome=queue.Queue()
        caller=Thread(target=lambda:outcome.put(capture(proto.respond,'approval',{'decision':'accept'})),daemon=True)
        caller.start()
        try:
            assert selected.wait(1)
            with proto._state_lock:
                original_job=next(job for job in proto._writer_jobs if job.incoming_key==('str','approval'))
            error=outcome.get(timeout=.5)
            assert isinstance(error,TimeoutError)
            assert error.response_write_state=='not_sent'
            release.set()
            assert original_job.ready.wait(1), 'actual writer did not finish the expired original job'
            assert writes==[], 'caller-expired native response emitted its first bytes'
            assert proto.pending_request_count()==1, 'zero-byte expired original request disappeared from native occupancy proof'
            caller.join(1)
        finally:
            release.set()


@pytest.mark.parametrize('kind',['codex','acp'])
def test_native_workers_keep_original_card_and_deliver_once_before_real_completion(tmp_path,kind):
    from approval_resident_fixtures import (make_native_runtime,admit_native,decide_native,
                                          close_native_runtime,wait_until)
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path,kind)
    try:
        task=admit_native(runtime)
        wait_until(lambda:bool(cards))
        key=cards[0]
        wait_until(lambda:runtime.ledger.execution(task)['state']=='waiting')
        def original_card_idle():
            card, sent = handler.get(key), handler.store.card_send(key)
            return (card and sent and sent['state']=='delivered'
                and (card['message_id'],card['chat_id']) == (sent['message_id'],sent['card_chat_id'])
                and runtime.run_permits.snapshot()['active']==0 and task not in runtime._permits)
        wait_until(original_card_idle)
        assert handler.get(key)['state']=='pending'
        assert handler.get(key)['business_deadline'] is None
        assert runtime.run_permits.snapshot()['active']==0
        assert children[0].poll() is None
        assert not runtime._futures[task].done()
        decide_native(handler,key)
        wait_until(lambda:handler.store.delivery(key)['state']=='delivered')
        sid=runtime.ledger.execution_session(task)['native_session']
        proof=work/('proof-'+sid+'.txt')
        wait_until(proof.exists)
        assert proof.read_text()=='executed\n'
        assert children[0].poll() is None
        assert runtime.ledger.execution(task)['state']!='completed'
        decide_native(handler,key,action='reject',token='opposite-native')
        assert handler.get(key)['state']=='confirmed'
        assert proof.read_text()=='executed\n'
        assert (work/'sampling.log').read_text().splitlines()==['turn/start' if kind=='codex' else 'session/prompt']
        (work/('finish-'+sid)).touch()
        wait_until(lambda:runtime._futures[task].done())
        assert runtime.ledger.execution(task)['state']=='completed'
        assert runtime.run_permits.snapshot()['active']==0
        expected='REAL_CODEX_RESULT' if kind=='codex' else 'REAL_RESULT:'+sid
        assert runtime.ledger.execution(task)['final_response']==expected
    finally:
        close_native_runtime(runtime,engine,handler,children)


def test_agy_dispatcher_admits_second_human_card_without_waiting_first(tmp_path):
    from approval_resident_fixtures import (make_native_runtime,admit_native,decide_native,
                                          close_native_runtime,wait_until)
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    try:
        task=admit_native(runtime,'approval simultaneous')
        wait_until(lambda:len(cards)==2)
        def original_cards_idle():
            for key in cards:
                card, sent = handler.get(key), handler.store.card_send(key)
                if (not card or not sent or sent['state']!='delivered'
                        or (card['message_id'],card['chat_id']) != (sent['message_id'],sent['card_chat_id'])):
                    return False
            return runtime.run_permits.snapshot()['active']==0 and task not in runtime._permits
        wait_until(original_cards_idle)
        assert all(handler.get(key)['state']=='pending' for key in cards)
        assert runtime.run_permits.snapshot()['active']==0
        decide_native(handler,cards[1])
        wait_until(lambda:handler.store.delivery(cards[1])['state']=='delivered')
        permit=runtime._permits[task]
        assert runtime.run_permits.snapshot()['active']==1
        decide_native(handler,cards[0])
        wait_until(lambda:handler.store.delivery(cards[0])['state']=='delivered')
        assert runtime._permits[task] is permit
        sid=runtime.ledger.execution_session(task)['native_session']
        assert (work/('proof-'+sid+'.txt')).read_text()=='executed\nexecuted\n'
        (work/('finish-'+sid)).touch()
        wait_until(lambda:runtime._futures[task].done())
    finally:
        close_native_runtime(runtime,engine,handler,children)


def test_agy_shared_child_completed_session_does_not_consume_other_session_approval(tmp_path):
    from approval_resident_fixtures import (make_native_runtime,admit_native,decide_native,
                                          close_native_runtime,wait_until)
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    try:
        waiting=admit_native(runtime,'approval','waiting')
        wait_until(lambda:len(cards)==1)
        key=cards[0]
        original=engine._proto
        completed=admit_native(runtime,'independent ordinary','ordinary')
        wait_until(lambda:runtime._futures.get(completed) is not None and runtime._futures[completed].done())
        assert runtime.ledger.execution(completed)['state']=='completed'
        assert runtime.run_permits.snapshot()['active']==0
        assert engine._proto is original and children[0].poll() is None
        assert len(children)==1
        assert handler.get(key)['state']=='pending'
        assert not runtime._futures[waiting].done()
        assert runtime.ledger.execution(waiting)['state']=='waiting'
        assert original.pending_request_count()==1
        decide_native(handler,key)
        wait_until(lambda:handler.store.delivery(key)['state']=='delivered')
        sid=runtime.ledger.execution_session(waiting)['native_session']
        (work/('finish-'+sid)).touch()
        wait_until(lambda:runtime._futures[waiting].done())
    finally:
        close_native_runtime(runtime,engine,handler,children)


def test_agy_original_process_card_never_writes_to_replacement_with_colliding_id(tmp_path):
    import json
    import subprocess
    import sys
    from approval_resident_fixtures import (ObservedWriter,make_native_runtime,admit_native,
        decide_native,close_native_runtime,wait_until)
    from collab_probe.codex_approval_protocol import ApprovalProtocol
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    replacement=None
    try:
        task=admit_native(runtime)
        wait_until(lambda:len(cards)==1)
        key=cards[0]
        original=engine._proto
        saved=handler.store.intent(key)
        request={'id':1,**json.loads(saved['position_json'])}
        children[0].terminate();children[0].wait(2)
        wait_until(lambda:original._stopped.is_set())
        child=subprocess.Popen([sys.executable,'-u','-c',
            "import json,sys; print(json.dumps("+repr(request)+"),flush=True); sys.stdin.readline()"],
            cwd=work,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
        children.append(child)
        writer=ObservedWriter(child.stdin)
        observed=queue.Queue()
        replacement=ApprovalProtocol(child.stdout,writer,observed.put,lambda frame:None)
        replacement.start()
        assert observed.get(timeout=1)==request
        engine._proto=replacement
        engine._child=child
        decide_native(handler,key)
        wait_until(lambda:handler.get(key)['state']=='confirmed')
        wait_until(lambda:runtime.ledger.execution(task)['state']=='blocked')
        assert writer.frames==[]
        assert handler.store.delivery(key)['state'] in {'not_sent','unknown'}
        assert not (work/'proof-acp-1.txt').exists()
    finally:
        if replacement is not None: replacement.close()
        close_native_runtime(runtime,engine,handler,children)


def test_original_completed_prompt_releases_only_its_registered_warm_turn(tmp_path):
    # Returning from the engine or seeing flush alone is not this native proof.
    from approval_resident_fixtures import wait_until
    with bound_resident(tmp_path,acp=True) as row:
        resolution=row['recovery'].decide_resident(row['intent'],wire_result={
            'outcome':{'outcome':'selected','optionId':'allow_once'}})
        assert resident_response(row,resolution)
        binding=row['intent'].binding
        params={'sessionId':binding.engine_session,'prompt':[{'type':'text','text':'original prompt'}]}
        begin=getattr(row['recovery'],'begin_native_turn',None)
        assert begin is not None, 'trusted original native turn registration is missing'
        begin(binding.task_id,attempt=binding.attempt,process_key=binding.process_key,
              generation=binding.generation,protocol=row['protocol'],prompt_params=params,
              active_probe=lambda:frozenset())
        assert row['protocol'].request('session/prompt',params,timeout=1)=={'stopReason':'end_turn'}
        completion=row['protocol'].completed_request_for_caller()
        assert completion.request_id_json=='{"type":"int","value":1}'
        complete=row['recovery'].complete_native_turn
        kwargs=dict(attempt=binding.attempt,process_key=binding.process_key,generation=binding.generation,
                    protocol=row['protocol'],completion=completion)
        assert complete(binding.task_id,**kwargs)
        assert not complete(binding.task_id,**kwargs)
        released=Event()
        waiter=Thread(target=lambda:(row['recovery'].wait_for_retained_processes(binding.task_id,binding.attempt),released.set()),daemon=True)
        waiter.start()
        assert released.wait(.5) and row['child'].poll() is None
        waiter.join(1)


@pytest.mark.parametrize('changed',['attempt','process','generation','session','request_id','result','active','protocol'])
def test_native_completion_forgery_or_active_original_item_retains_process(tmp_path,changed):
    from dataclasses import replace
    with bound_resident(tmp_path,acp=True) as row:
        resolution=row['recovery'].decide_resident(row['intent'],wire_result={
            'outcome':{'outcome':'selected','optionId':'allow_once'}})
        assert resident_response(row,resolution)
        binding=row['intent'].binding
        params={'sessionId':binding.engine_session,'prompt':[{'type':'text','text':'original prompt'}]}
        begin=getattr(row['recovery'],'begin_native_turn',None)
        assert begin is not None, 'trusted original native turn registration is missing'
        begin(binding.task_id,attempt=binding.attempt,process_key=binding.process_key,
              generation=binding.generation,protocol=row['protocol'],prompt_params=params,
              active_probe=lambda:frozenset({'tool-live'}) if changed=='active' else frozenset())
        row['protocol'].request('session/prompt',params,timeout=1)
        completion=row['protocol'].completed_request_for_caller()
        kwargs=dict(attempt=binding.attempt,process_key=binding.process_key,generation=binding.generation,
                    protocol=row['protocol'],completion=completion)
        if changed=='attempt': kwargs['attempt']='other-attempt'
        elif changed=='process': kwargs['process_key']='other-process'
        elif changed=='generation': kwargs['generation']=1
        elif changed=='session': kwargs['completion']=replace(completion,params_json='{"sessionId":"other"}')
        elif changed=='request_id': kwargs['completion']=replace(completion,request_id_json='{"type":"str","value":"1"}')
        elif changed=='result': kwargs['completion']=replace(completion,result_json='{"stopReason":"end_turn","model_identity":"fake"}')
        elif changed=='protocol': kwargs['protocol']=object()
        assert not row['recovery'].complete_native_turn(binding.task_id,**kwargs)
        released=Event()
        waiter=Thread(target=lambda:(row['recovery'].wait_for_retained_processes(binding.task_id,binding.attempt),released.set()),daemon=True)
        waiter.start()
        row['cancel'].set()
        row['protocol'].close()
        assert not released.wait(.1), 'cancel or close replaced original terminal-turn proof'
        row['child'].terminate();row['child'].wait(1)
        assert released.wait(.5)
        waiter.join(1)


@pytest.mark.parametrize('body',['independent missing completion','independent wrong completion'])
def test_agy_missing_or_unknown_stop_reason_retains_native_ownership(tmp_path,body):
    from approval_resident_fixtures import make_native_runtime,admit_native,close_native_runtime,wait_until
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    try:
        task=admit_native(runtime,body)
        wait_until(lambda:runtime.ledger.execution(task)['state']=='blocked')
        assert children[0].poll() is None
        assert not runtime._futures[task].done()
        assert runtime.run_permits.snapshot()['active']==1
        assert cards==[]
    finally:
        close_native_runtime(runtime,engine,handler,children)


@pytest.mark.parametrize('body',['policy readonly','collaboration'])
def test_owner_free_policy_rechecks_committed_cancel_at_actual_first_byte(tmp_path,body):
    from approval_resident_fixtures import make_native_runtime,close_native_runtime,wait_until
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    selected,release=Event(),Event()
    policies=[]
    original=runtime.approval_recovery.resolve_policy
    def observed_policy(*args,**kwargs):
        policy=original(*args,**kwargs)
        policies.append(policy)
        selected.set()
        assert release.wait(2)
        return policy
    runtime.approval_recovery.resolve_policy=observed_policy
    try:
        task=runtime.run_local(body,chat_id='oc_team_1',thread_key='policy:'+body)
        runtime.tick()
        assert selected.wait(1), 'native policy bypassed host resolution and actual writer guard'
        assert policies[0] is not None and policies[0].authority=='host_policy'
        with handler.store._task_gate(task),runtime.ledger.transaction():
            job=runtime.ledger.job(task)
            runtime.ledger.db.execute("INSERT INTO root_aborts VALUES (?,?,'utc','operator','{}')",(job['scope'],task))
            runtime.ledger.block_execution(task,runtime.ledger.execution(task)['attempt'],'user_cancel')
        release.set()
        wait_until(lambda:engine._approval_waiting.get('acp-1',0)==0)
        assert not (work/'proof-acp-1.txt').exists()
        assert engine._proto.pending_request_count()==1
        assert cards==[]
        with runtime.ledger.transaction():
            assert runtime.ledger.db.execute('SELECT COUNT(*) FROM approval_intents').fetchone()[0]==0
            assert runtime.ledger.db.execute('SELECT COUNT(*) FROM approval_human_sources').fetchone()[0]==0
    finally:
        release.set()
        close_native_runtime(runtime,engine,handler,children)


def test_native_prompt_flush_failure_cannot_create_completion_credential(tmp_path):
    with bound_resident(tmp_path,acp=True) as row:
        resolution=row['recovery'].decide_resident(row['intent'],wire_result={
            'outcome':{'outcome':'selected','optionId':'allow_once'}})
        assert resident_response(row,resolution)
        binding=row['intent'].binding
        params={'sessionId':binding.engine_session,'prompt':[{'type':'text','text':'original prompt'}]}
        row['recovery'].begin_native_turn(binding.task_id,attempt=binding.attempt,process_key=binding.process_key,
            generation=binding.generation,protocol=row['protocol'],prompt_params=params,active_probe=lambda:frozenset())
        row['writer'].flush_error=True
        assert isinstance(capture(row['protocol'].request,'session/prompt',params,timeout=1),Exception)
        assert row['protocol'].completed_request_for_caller() is None
        assert not row['recovery'].complete_native_turn(binding.task_id,attempt=binding.attempt,
            process_key=binding.process_key,generation=binding.generation,protocol=row['protocol'],completion=None)
        assert row['child'].poll() is None


def test_agy_waits_for_original_reader_pause_evidence_without_releasing_unknown_boundary(tmp_path):
    from approval_resident_fixtures import make_native_runtime,admit_native,decide_native,close_native_runtime,wait_until
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    actual=engine._permission_resident
    def ordered_resident(origin,request):
        wait_until(lambda:len(engine._session_active_items.get(origin['session'],()))==2)
        return actual(origin,request)
    engine._permission_resident=ordered_resident
    def original_cards_delivered():
        # SDK create entry is not the original card's durable binding.
        for key in cards:
            card, sent = handler.get(key), handler.store.card_send(key)
            if (not card or not sent or sent['state'] != 'delivered'
                    or (card['message_id'],card['chat_id']) != (sent['message_id'],sent['card_chat_id'])):
                return False
        return bool(cards)
    try:
        task=admit_native(runtime,'approval simultaneous delayed')
        original_permit=runtime._permits[task]
        wait_until(lambda:len(engine._session_active_items.get('acp-1',()))==2)
        wait_until(lambda:len(cards)==1)
        wait_until(original_cards_delivered)
        assert handler.get(cards[0])['state']=='pending'
        assert handler.store.delivery(cards[0])['state']=='not_sent'
        assert runtime.ledger.execution(task)['state']=='waiting'
        assert runtime.run_permits.snapshot()['active']==1
        assert runtime._permits[task] is original_permit
        assert children[0].poll() is None and not runtime._futures[task].done()
        assert not engine._session_pauses['acp-1'].is_set()
        assert not (work/'proof-acp-1.txt').exists()
        (work/'second-request-ready').touch()
        wait_until(lambda:len(cards)==2)
        wait_until(lambda:original_cards_delivered() and runtime.run_permits.snapshot()['active']==0
                   and task not in runtime._permits)
        assert runtime.run_permits.snapshot()['active']==0
        for key in cards: decide_native(handler,key)
        wait_until(lambda:all(handler.store.delivery(key)['state']=='delivered' for key in cards))
        assert (work/'proof-acp-1.txt').read_text()=='executed\nexecuted\n'
        (work/'finish-acp-1').touch()
        wait_until(lambda:runtime._futures[task].done())
    finally:
        (work/'second-request-ready').touch()
        close_native_runtime(runtime,engine,handler,children)


def test_agy_actual_queued_writer_waits_for_original_tool_completion_before_pause_recheck(tmp_path):
    from approval_resident_fixtures import make_native_runtime,admit_native,decide_native,close_native_runtime,wait_until
    import json
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    recovery=runtime.approval_recovery
    # Hold the original child before emitting completion. A callback gate after
    # the reader received that frame would already have valid native evidence.
    (work/'hold-first-completion').touch()
    first_writer_entered=Event()
    second_writer=Event()
    actual_guard=recovery.delivery_write_guard
    @contextmanager
    def queued_guard(operation_key,binding,owner_claim):
        identity=json.loads(handler.store.intent(operation_key)['request_id_json'])['value']
        if identity==1:
            first_writer_entered.set()
            wait_until(lambda:engine._proto.pending_write_count(session_id='acp-1')==2)
        else:
            second_writer.set()
        with actual_guard(operation_key,binding,owner_claim) as allowed:
            yield allowed
    recovery.delivery_write_guard=queued_guard
    try:
        task=admit_native(runtime,'approval simultaneous')
        wait_until(lambda:len(cards)==2)
        wait_until(lambda:all(handler.store.card_send(key)['state']=='delivered' for key in cards))
        by_id={json.loads(handler.store.intent(key)['request_id_json'])['value']:key for key in cards}
        decide_native(handler,by_id[1])
        assert first_writer_entered.wait(1)
        decide_native(handler,by_id[2])
        wait_until(lambda:(work/'first-completion-ready').exists())
        assert second_writer.wait(1)
        active=engine._proto.native_active_items(engine_kind='acp',engine_session='acp-1')
        assert 'tool-acp-1-1' in active
        assert (work/'proof-acp-1.txt').read_text()=='executed\n'
        assert handler.get(by_id[2])['state']=='confirmed'
        assert handler.store.delivery(by_id[2])['state']=='attempting'
        assert runtime.run_permits.snapshot()['active']==1
        (work/'first-completion-release').touch()
        wait_until(lambda:all(handler.store.delivery(key)['state']=='delivered' for key in cards))
        wait_until(lambda:(work/'proof-acp-1.txt').read_text()=='executed\nexecuted\n')
        (work/'finish-acp-1').touch()
        wait_until(lambda:runtime._futures[task].done())
    finally:
        (work/'first-completion-release').touch()
        close_native_runtime(runtime,engine,handler,children)


@pytest.mark.parametrize('kind',['codex','acp'])
def test_formal_native_run_requires_host_recovery_before_launch(tmp_path,kind):
    import subprocess
    import sys
    from collab_probe.agy_engine import AgyEngine
    from collab_probe.codex_card_runner import CardApprovalBridge,InteractiveCodexRunner
    from collab_probe.task_tools import TaskContext
    from approval_resident_fixtures import AGY_NATIVE
    from test_codex_card_runner import fake_codex_child,launch_script
    work=tmp_path/'work';work.mkdir()
    home=work/'home';home.mkdir()
    original=work/'original';original.mkdir()
    bridge=CardApprovalBridge(None,None,None,allowed_roots=(work,))
    launched=[]
    if kind=='codex':
        factory=launch_script(fake_codex_child(work,commands=['pwd']))
        def child(cwd,env):
            process=factory(cwd,env);launched.append(process);return process
        runner=InteractiveCodexRunner(bridge,child_factory=child)
        call=lambda:runner.run_turn(task_id='unbound-task',work_dir=work,codex_home=home,
            original_home=original,prompt_text='readonly',instructions='fixture',timeout=3)
    else:
        def child(cwd):
            process=subprocess.Popen([sys.executable,'-u','-c',AGY_NATIVE,str(work)],cwd=cwd,
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
            launched.append(process);return process
        engine=AgyEngine(tmp_path/'engine',workspace=work,approval_bridge=bridge,child_factory=child)
        call=lambda:engine.run(TaskContext('unbound-task','host-session','agy','unbound-task'),'ordinary')
    try:
        error=capture(call)
        assert isinstance(error,RuntimeError), 'formal native run bypassed missing host recovery'
        assert launched==[], 'unverified native process launched before required host binding'
    finally:
        for process in launched:
            if process.poll() is None: process.terminate()
            process.wait(2)
            for stream in (process.stdin,process.stdout): stream.close()


@pytest.mark.parametrize('flush_failure',[False,True])
def test_ordinary_request_cannot_return_original_response_before_flush(tmp_path,flush_failure):
    # A native response can reach the reader while the original flush is held.
    from approval_resident_fixtures import ObservedWriter
    response_seen,flush_entered,flush_release=Event(),Event(),Event()
    results=queue.Queue()
    with child_protocol("""
        prompt=receive()
        send({'id':prompt['id'],'result':{'stopReason':'end_turn'}})
        send({'method':'fixture/response','params':{}})
        receive()
    """,on_notification=lambda frame:response_seen.set()) as (protocol,child):
        writer=ObservedWriter(child.stdin,flush_error=flush_failure)
        def hold_flush():
            flush_entered.set()
            assert flush_release.wait(2)
            if flush_failure: raise OSError('controlled delayed flush failure')
        writer.flush_error=False
        writer.after_flush=hold_flush
        protocol.writer=writer
        caller=Thread(target=lambda:results.put(capture(protocol.request,'session/prompt',
            {'sessionId':'original'},timeout=1)),daemon=True)
        caller.start()
        try:
            assert flush_entered.wait(1) and response_seen.wait(1)
            caller.join(.05)
            assert caller.is_alive() and results.empty(), 'native reader response returned before original flush'
            flush_release.set()
            result=results.get(timeout=1)
            if flush_failure:
                assert isinstance(result,Exception)
                assert protocol.completed_request_for_caller() is None
            else:
                assert result=={'stopReason':'end_turn'}
            caller.join(1)
        finally:
            flush_release.set();caller.join(1)


def test_agy_registration_rechecks_original_pause_after_second_tool_notification(tmp_path):
    # The first probe succeeds, then the second original tool appears before
    # register_process samples again. The original card can arrive while the
    # second request is awaited with the exact current permit still held.
    from approval_resident_fixtures import make_native_runtime,admit_native,decide_native,close_native_runtime,wait_until
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    original=runtime.approval_recovery.register_process
    sampled=Event()
    def race_registration(task_id,**kwargs):
        frame=kwargs['pause_probe']()
        if frame is not None and frame['id']==1 and not sampled.is_set():
            (work/'second-tool-ready').touch()
            wait_until(lambda:len(engine._session_active_items.get('acp-1',()))==2)
            sampled.set()
        return original(task_id,**kwargs)
    runtime.approval_recovery.register_process=race_registration
    try:
        task=admit_native(runtime,'approval simultaneous registration-race')
        original_permit=runtime._permits[task]
        assert sampled.wait(1)
        wait_until(lambda:len(cards)==1)
        assert handler.get(cards[0])['state']=='pending'
        assert handler.store.delivery(cards[0])['state']=='not_sent'
        assert runtime.run_permits.snapshot()['active']==1
        assert runtime._permits[task] is original_permit
        assert children[0].poll() is None and not runtime._futures[task].done()
        assert not engine._session_pauses['acp-1'].is_set()
        assert not (work/'proof-acp-1.txt').exists()
        assert runtime.ledger.execution(task)['state']=='waiting', repr(engine._session_errors)
        (work/'second-request-ready').touch()
        wait_until(lambda:len(cards)==2)
        assert all(handler.get(key)['state']=='pending' for key in cards)
        for key in cards:
            decide_native(handler,key)
            wait_until(lambda:handler.store.delivery(key)['state']=='delivered')
        (work/'finish-acp-1').touch()
        wait_until(lambda:runtime._futures[task].done())
    finally:
        (work/'second-tool-ready').touch();(work/'second-request-ready').touch()
        close_native_runtime(runtime,engine,handler,children)


def test_agy_late_second_wait_preserves_first_decision_resume_permit_before_writer(tmp_path):
    # A new pending request may arrive after decision1 owns the original resumed
    # lease but before its queued writer can run. Card2 must not release it.
    from approval_resident_fixtures import ObservedWriter,make_native_runtime,admit_native,decide_native,close_native_runtime,wait_until
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    writer=None
    try:
        task=admit_native(runtime,'approval simultaneous late-second')
        wait_until(lambda:len(cards)==1)
        protocol=engine._proto
        writer=ObservedWriter(children[0].stdin)
        writer.release.clear()
        protocol.writer=writer
        blocker=Thread(target=lambda:capture(protocol.notify,'fixture/hold',{},timeout=1.5),daemon=True)
        blocker.start();assert writer.entered.wait(1)
        decide_native(handler,cards[0])
        wait_until(lambda:handler.store.delivery(cards[0])['state']=='attempting')
        permit=runtime._permits[task]
        assert runtime.run_permits.snapshot()['active']==1
        (work/'second-request-ready').touch()
        wait_until(lambda:len(cards)==2)
        assert handler.get(cards[1])['state']=='pending'
        assert runtime._permits.get(task) is permit, 'late wait released first decision resume lease'
        assert runtime.run_permits.snapshot()['active']==1
        writer.release.set();blocker.join(1)
        wait_until(lambda:handler.store.delivery(cards[0])['state']=='delivered')
        decide_native(handler,cards[1])
        wait_until(lambda:handler.store.delivery(cards[1])['state']=='delivered')
        assert runtime._permits[task] is permit
        assert (work/'proof-acp-1.txt').read_text()=='executed\nexecuted\n'
        (work/'finish-acp-1').touch()
        wait_until(lambda:runtime._futures[task].done())
    finally:
        if writer is not None: writer.release.set()
        (work/'second-request-ready').touch()
        close_native_runtime(runtime,engine,handler,children)


def test_agy_cancel_commits_original_stop_and_never_notifies_replacement_under_caller_gate(tmp_path):
    # Runtime may call engine.cancel_task while holding its shared task gate.
    # Cancellation must return and send only the original protocol outside it.
    import json
    from collab_probe.agy_engine import AgyEngine
    from approval_resident_fixtures import ObservedWriter,make_native_runtime,admit_native,decide_native,close_native_runtime,wait_until
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    writer=None
    try:
        task=admit_native(runtime)
        wait_until(lambda:len(cards)==1)
        original=engine._proto
        origin=engine._session_origins['acp-1']
        request={'id':1,**json.loads(handler.store.intent(cards[0])['position_json'])}
        writer=ObservedWriter(children[0].stdin);writer.release.clear();original.writer=writer
        blocker=Thread(target=lambda:capture(original.notify,'fixture/hold',{},timeout=1.5),daemon=True)
        blocker.start();assert writer.entered.wait(1)
        with child_protocol('send('+repr(request)+'); receive()',on_request=lambda frame:None) as (replacement,child):
            replacement_writer=ObservedWriter(child.stdin);replacement.writer=replacement_writer
            engine._proto=replacement
            outcomes=queue.Queue()
            def cancel_under_gate():
                with handler.store._task_gate(task):
                    outcomes.put(capture(engine.cancel_task,task))
            caller=Thread(target=cancel_under_gate,daemon=True);caller.start()
            try:
                assert outcomes.get(timeout=.3) is True, 'cancel waited for writer while caller owned task gate'
                assert handler.store._guard(task)['state']=='terminal'
                assert replacement_writer.frames==[], 'old native session was cancelled on replacement protocol'
                assert origin['cancel'].is_set()
                assert handler.get(cards[0])['state']=='pending'
                decide_native(handler,cards[0])
                assert handler.get(cards[0])['state']=='pending'
                with runtime.ledger.transaction():
                    late=runtime.ledger.db.execute("SELECT evidence_code FROM approval_audit WHERE operation_key=? AND kind='late_approval'",(cards[0],)).fetchall()
                assert [row['evidence_code'] for row in late]==['blocked_terminal_task']
                writer.release.set();blocker.join(1);caller.join(1)
                wait_until(lambda:any(json.loads(frame).get('method')=='session/cancel' for frame in writer.frames))
                assert not (work/'proof-acp-1.txt').exists()
                with pytest.raises(RuntimeError,match='pending'):
                    AgyEngine.close(engine)
            finally:
                writer.release.set();caller.join(1);engine._proto=original
    finally:
        if writer is not None: writer.release.set()
        close_native_runtime(runtime,engine,handler,children)



def test_two_store_claim_contenders_produce_exactly_one_original_protocol_response(tmp_path):
    from threading import Barrier
    with bound_resident(tmp_path) as row, Ledger(tmp_path/'host'/'ledger.sqlite3') as ledger:
        other=ApprovalStore(ledger)
        first_claim=row['store'].claim_delivery
        def claims(operation_key,**kwargs):
            return (first_claim if kwargs['owner_claim']=='first' else other.claim_delivery)(operation_key,**kwargs)
        row['store'].claim_delivery=claims
        resolution=row['recovery'].decide_resident(row['intent'],wire_result={'decision':'accept'})
        ready=Barrier(2);results=queue.Queue()
        def contender(owner):
            ready.wait(timeout=1)
            results.put(capture(resident_response,row,resolution,owner))
        contenders=[Thread(target=contender,args=(owner,),daemon=True) for owner in ('first','second')]
        for contender in contenders: contender.start()
        outcomes=[results.get(timeout=2) for _ in contenders]
        for contender in contenders: contender.join(1)
        assert sorted(outcomes)==[False,True], repr(outcomes)
        assert row['response'].wait(1) and row['proof'].read_text()=='executed\n'
        assert len(row['writer'].frames)==1
        assert other.delivery(resolution.operation_key)['state']=='delivered'
        assert row['runtime'].run_permits.snapshot()['active']==1


@pytest.mark.parametrize('changed',['digest','position','typed_id'])
def test_wrong_native_resolution_never_reaches_original_writer(tmp_path,changed):
    from dataclasses import replace
    with bound_resident(tmp_path) as row:
        original=row['recovery'].decide_resident(row['intent'],wire_result={'decision':'accept'})
        changes={'digest':{'operation_digest':'0'*64},
            'position':{'position_json':'{"method":"item/commandExecution/requestApproval","params":{"command":"other"}}'},
            'typed_id':{'request_id_json':'{"type":"str","value":"1"}'}}
        forged=replace(original,**changes[changed])
        assert capture(resident_response,row,forged) is False
        assert row['writer'].frames==[] and not row['proof'].exists()
        assert row['handler'].get(original.operation_key)['state']=='confirmed'
        assert row['store'].delivery(original.operation_key)['state']=='not_sent'


def test_committed_cancel_after_claim_before_actual_queued_writer_is_not_sent_and_blocked(tmp_path):
    from approval_resident_fixtures import wait_until
    with bound_resident(tmp_path) as row, Ledger(tmp_path/'host'/'ledger.sqlite3') as ledger:
        row['writer'].release.clear()
        blocker=Thread(target=lambda:capture(row['protocol'].notify,'fixture/hold',{},timeout=1.5),daemon=True)
        blocker.start();assert row['writer'].entered.wait(1)
        resolution=row['recovery'].decide_resident(row['intent'],wire_result={'decision':'accept'})
        results=queue.Queue()
        caller=Thread(target=lambda:results.put(capture(resident_response,row,resolution)),daemon=True)
        caller.start()
        try:
            wait_until(lambda:row['store'].delivery(resolution.operation_key)['state']=='attempting')
            assert ApprovalStore(ledger).stop_task(row['intent'].binding.task_id,reason='user_cancel')
            row['writer'].release.set();blocker.join(1)
            assert isinstance(results.get(timeout=1),Exception)
            caller.join(1)
            delivery=row['store'].delivery(resolution.operation_key)
            assert (delivery['state'],delivery['evidence_code'],delivery['owner_claim'])==('not_sent','writer_not_sent','writer-a')
            assert row['runtime'].ledger.execution(row['intent'].binding.task_id)['state']=='blocked'
            assert row['handler'].get(resolution.operation_key)['state']=='confirmed'
            assert not row['proof'].exists()
            assert resident_response(row,resolution,owner='retry') is False
        finally:
            row['writer'].release.set();caller.join(1)


@pytest.mark.parametrize('stop_reason',['cancel','deadline'])
def test_resident_reacquire_without_permit_stops_without_original_response(tmp_path,stop_reason):
    import time
    from collab_probe.task_lifecycle import BusinessDeadline
    from approval_resident_fixtures import wait_until
    with bound_resident(tmp_path) as row:
        binding=row['intent'].binding
        runtime=row['runtime']
        permit=runtime._permits.pop(binding.task_id)
        assert runtime.run_permits.release(permit)
        holds=[runtime.run_permits.try_acquire('competitor-'+str(i),'attempt',0) for i in range(4)]
        assert all(holds)
        if stop_reason=='deadline':
            assert runtime.record_human_deadline(binding.task_id,BusinessDeadline(
                time.time()+.2,binding.app_id,binding.expected_user,'om_root_1'))
        resolution=row['recovery'].decide_resident(row['intent'],wire_result={'decision':'accept'})
        results=queue.Queue()
        caller=Thread(target=lambda:results.put(capture(resident_response,row,resolution)),daemon=True)
        caller.start()
        try:
            wait_until(lambda:runtime.run_permits.snapshot()['resume_waiters']==1)
            assert row['writer'].frames==[]
            if stop_reason=='cancel': row['cancel'].set()
            assert results.get(timeout=1) is False
            caller.join(1)
            assert runtime.run_permits.snapshot()['resume_waiters']==0
            assert row['store'].delivery(resolution.operation_key)['state']=='not_sent'
            assert row['handler'].get(resolution.operation_key)['state']=='confirmed'
            assert row['writer'].frames==[] and not row['proof'].exists()
        finally:
            row['cancel'].set();caller.join(1)
            for held in holds: runtime.run_permits.release(held)


@pytest.mark.parametrize('kind',['codex','acp'])
def test_formal_native_prompt_requires_current_host_permit_before_child_launch(tmp_path,kind):
    from collab_probe.task_tools import TaskContext
    from approval_resident_fixtures import make_native_runtime,close_native_runtime,human_event
    from collab_probe.root_ingress import RootIngress
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path,kind)
    try:
        assert RootIngress(runtime,{'ou_owner_1'}).ingest(human_event())=='root'
        task=runtime.ledger.jobs()[0]['task']
        assert runtime.ledger.claim_job(task,'host-attempt')
        engine.prepare(task,'host-attempt')
        runtime.ledger.record_job_started(task,'host-attempt','host-session')
        with pytest.raises(RuntimeError,match='permit'):
            engine.run(TaskContext(task,'host-session','codex' if kind=='codex' else 'agy',task),'approval')
        assert children==[] and cards==[]
        assert not (work/'sampling.log').exists()
    finally:
        close_native_runtime(runtime,engine,handler,children)



def test_agy_releases_resumed_lease_only_after_original_tool_completion_and_remaining_pause(tmp_path):
    from approval_resident_fixtures import make_native_runtime,admit_native,decide_native,close_native_runtime,wait_until
    import json
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    reacquired=[]
    actual_reacquire=runtime.reacquire_for_approval
    def observe_reacquire(wait,**kwargs):
        permit=actual_reacquire(wait,**kwargs)
        if permit is not None: reacquired.append(permit)
        return permit
    runtime.reacquire_for_approval=observe_reacquire
    try:
        task=admit_native(runtime,'approval simultaneous')
        wait_until(lambda:len(cards)==2)
        by_id={json.loads(handler.store.intent(key)['request_id_json'])['value']:key for key in cards}
        first,remaining=by_id[1],by_id[2]
        decide_native(handler,first)
        wait_until(lambda:handler.store.delivery(first)['state']=='delivered')
        original_permit=reacquired[0]
        protocol=engine._proto
        wait_until(lambda:protocol.pending_write_count(session_id='acp-1')==0)
        wait_until(lambda:all(not row['thread'].is_alive() for row in engine._permission_residents.values()
                             if row['request']['id']==1))
        wait_until(lambda:engine._session_active_items.get('acp-1')=={'tool-acp-1-2'})
        assert handler.get(remaining)['state']=='pending'
        pending=next(row['request'] for row in engine._permission_residents.values() if row['request']['id']==2)
        process_key=engine._session_origins['acp-1']['process_key']
        assert engine._permission_pause_probe(process_key,protocol,pending)==pending
        wait_until(lambda:runtime.run_permits.snapshot()['active']==0)
        assert task not in runtime._permits
        assert children[0].poll() is None and not runtime._futures[task].done()
        decide_native(handler,remaining)
        wait_until(lambda:handler.store.delivery(remaining)['state']=='delivered')
        assert runtime.run_permits.snapshot()['active']==1
        assert runtime._permits[task].token!=original_permit.token
        (work/'finish-acp-1').touch()
        wait_until(lambda:runtime._futures[task].done())
    finally:
        close_native_runtime(runtime,engine,handler,children)


def test_agy_owner_free_policy_prepared_before_queue_keeps_lease_when_human_card_arrives(tmp_path):
    # Empty writer queue cannot prove that an owner-free native response has not
    # already been prepared by its original permission resident.
    from approval_resident_fixtures import make_native_runtime,admit_native,decide_native,close_native_runtime,wait_until
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    original=runtime.approval_recovery.resolve_policy
    prepared,release=Event(),Event()
    def prepared_policy(task,request,**kwargs):
        policy=original(task,request,**kwargs)
        if request['id']==1 and policy is not None:
            prepared.set();assert release.wait(2)
        return policy
    runtime.approval_recovery.resolve_policy=prepared_policy
    try:
        task=admit_native(runtime,'approval simultaneous late-second policy-first')
        assert prepared.wait(1)
        permit=runtime._permits[task]
        protocol=engine._proto
        assert protocol.pending_write_count(session_id='acp-1')==0
        (work/'second-request-ready').touch()
        wait_until(lambda:len(cards)==1)
        assert handler.get(cards[0])['state']=='pending'
        assert runtime._permits.get(task) is permit, 'human wait released a prepared owner-free policy lease'
        assert runtime.run_permits.snapshot()['active']==1
        release.set()
        wait_until(lambda:protocol._incoming[('int',1)].response_written)
        decide_native(handler,cards[0])
        wait_until(lambda:handler.store.delivery(cards[0])['state']=='delivered')
        (work/'finish-acp-1').touch()
        wait_until(lambda:runtime._futures[task].done())
    finally:
        release.set();(work/'second-request-ready').touch()
        close_native_runtime(runtime,engine,handler,children)


@pytest.mark.parametrize('body,outside,allowed',[
    ('policy readonly',False,True),('policy redline',False,False),('collaboration',False,True),
    ('approval',False,None),('policy readonly',True,None),
])
def test_agy_without_card_bridge_uses_original_host_policy_and_retains_confirmation(tmp_path,body,outside,allowed):
    import json,subprocess,sys
    from approval_resident_fixtures import AGY_NATIVE,make_native_runtime,close_native_runtime,wait_until
    runtime,engine,handler,cards,work,children=make_native_runtime(tmp_path)
    engine.approval_bridge=None
    if outside:
        foreign=tmp_path/'outside';foreign.mkdir();(foreign/'note.txt').write_text('fixture')
        script=AGY_NATIVE.replace("'cat README.md'",repr('cat '+str(foreign/'note.txt')),1)
        script=script.replace("{'CommandLine':command} if kind=='execute'",
                              "{'CommandLine':command,'cwd':"+repr(str(foreign))+"} if kind=='execute'")
        def factory(cwd):
            child=subprocess.Popen([sys.executable,'-u','-c',script,str(work)],cwd=cwd,
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
            children.append(child);return child
        engine.child_factory=factory
    try:
        task=runtime.run_local(body,chat_id='oc_team_1',thread_key='cards-disabled')
        runtime.tick()
        if allowed is None:
            wait_until(lambda:runtime.ledger.execution(task)['state']=='blocked')
            assert not runtime._futures[task].done() and children[0].poll() is None
            assert engine._proto._incoming[('int',1)].state=='pending'
            assert not (work/'proof-acp-1.txt').exists()
            assert str(engine._session_errors['acp-1'])=='blocked_missing_approval_card_capability'
            assert runtime.run_permits.snapshot()['active']==1
        else:
            wait_until(lambda:engine._proto is not None and engine._proto._incoming.get(('int',1)) is not None
                       and engine._proto._incoming[('int',1)].response_written)
        origin=engine._session_origins['acp-1']
        assert json.loads(origin['boundary_json'])['workspace']==str(work.resolve())
        assert origin['cwd']==work.resolve()
        assert origin['approval_classifier'].card_sender is None
        assert origin['approval_classifier'].card_handler is None
        assert origin['card_bridge'] is None and cards==[]
        with runtime.ledger.transaction():
            assert runtime.ledger.db.execute('SELECT COUNT(*) FROM approval_intents').fetchone()[0]==0
            assert runtime.ledger.db.execute('SELECT COUNT(*) FROM approval_human_sources').fetchone()[0]==0
        if outside:
            request=engine._permission_residents[next(iter(engine._permission_residents))]['request']
            assert request['params']['toolCall']['rawInput']['cwd']==str(foreign)
            engine.workspace=foreign
            assert json.loads(origin['boundary_json'])['workspace']==str(work.resolve())
        if allowed is not None:
            (work/'finish-acp-1').touch()
            wait_until(lambda:runtime._futures[task].done())
            assert (work/'proof-acp-1.txt').exists() is allowed
            assert runtime.ledger.execution(task)['state']=='completed'
        assert (work/'sampling.log').read_text().splitlines()==['session/prompt']
    finally:
        close_native_runtime(runtime,engine,handler,children)



def _codex_script_with_unrelated_active(native, work, *, completable=False):
    script = native(work).replace("params={'command'", """send({'method':'item/started','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':{'id':'unrelated-active','type':'commandExecution','command':'existing original operation','cwd':str(work),'commandActions':[],'status':'inProgress'}}})
params={'command'""", 1)
    if completable:
        script = script.replace('response=receive()', """import threading
def finish_unrelated():
    while not (work/'finish-unrelated').exists(): time.sleep(.01)
    send({'method':'item/completed','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':{'id':'unrelated-active','type':'commandExecution','status':'completed'}}})
threading.Thread(target=finish_unrelated,daemon=True).start()
response=receive()""", 1)
    return script


def _agy_script_with_unrelated_active(script, *, completable=False):
    launch = "        threading.Thread(target=finish_unrelated,args=(sid,),daemon=True).start()\n" if completable else ''
    if completable:
        script = script.replace('for line in sys.stdin:', """def finish_unrelated(sid):
    while not (work/'finish-unrelated').exists(): time.sleep(.01)
    send({'method':'session/update','params':{'sessionId':sid,'update':{'sessionUpdate':'tool_call_update','toolCallId':'unrelated-active','status':'completed'}}})
for line in sys.stdin:""", 1)
    return script.replace("        for _ in range(2 if 'simultaneous' in text else 1):", "        send({'method':'session/update','params':{'sessionId':sid,'update':{'sessionUpdate':'tool_call','toolCallId':'unrelated-active','status':'pending'}}})\n" + launch + "        for _ in range(2 if 'simultaneous' in text else 1):", 1)


def test_original_started_item_before_turn_caller_return_must_retain_permit(tmp_path, monkeypatch):
    import approval_resident_fixtures as fixtures
    from collab_probe.codex_approval_protocol import ApprovalProtocol
    native = fixtures.codex_native
    monkeypatch.setattr(fixtures, 'codex_native', lambda work: _codex_script_with_unrelated_active(native, work))
    original_request = ApprovalProtocol.request
    def hold_turn_return(protocol, method, params, **kwargs):
        result = original_request(protocol, method, params, **kwargs)
        if method == 'turn/start':
            fixtures.wait_until(lambda: protocol.pending_request_count(session_id='thr-native-1') == 1)
            assert protocol.drain_notifications(timeout=1.0, session_id='thr-native-1')
        return result
    monkeypatch.setattr(ApprovalProtocol, 'request', hold_turn_return)
    runtime, engine, handler, cards, work, children = fixtures.make_native_runtime(tmp_path, 'codex')
    try:
        task = fixtures.admit_native(runtime)
        fixtures.wait_until(lambda: bool(cards))
        fixtures.wait_until(lambda: runtime.ledger.execution(task)['state'] == 'waiting')
        assert handler.get(cards[0])['state'] == 'pending'
        assert children[0].poll() is None
        assert runtime.run_permits.snapshot()['active'] == 1, (
            'original unrelated-active item never completed, but approval pause released the current permit'
        )
    finally:
        fixtures.close_native_runtime(runtime, engine, handler, children)


@pytest.mark.parametrize('kind', ['codex', 'acp'])
def test_original_queued_active_lifecycle_must_retain_permit(tmp_path, monkeypatch, kind):
    import approval_resident_fixtures as fixtures
    from collab_probe.codex_approval_protocol import ApprovalProtocol
    entered, release = Event(), Event()
    native = fixtures.codex_native
    monkeypatch.setattr(fixtures, 'codex_native', lambda work: _codex_script_with_unrelated_active(native, work))
    script = _agy_script_with_unrelated_active(fixtures.AGY_NATIVE)
    monkeypatch.setattr(fixtures, 'AGY_NATIVE', script)
    class DelayedLifecycleProtocol(ApprovalProtocol):
        def __init__(self, reader, writer, on_request, on_notification, **kwargs):
            def delayed(frame):
                params = frame.get('params') or {}
                if ((kind == 'codex' and frame.get('method') == 'item/started')
                        or (kind == 'acp' and frame.get('method') == 'session/update'
                            and (params.get('update') or {}).get('sessionUpdate') == 'tool_call')):
                    entered.set()
                    assert release.wait(3)
                return on_notification(frame)
            super().__init__(reader, writer, on_request, delayed, **kwargs)
    monkeypatch.setattr('collab_probe.codex_card_runner.ApprovalProtocol', DelayedLifecycleProtocol)
    monkeypatch.setattr('collab_probe.agy_engine.ApprovalProtocol', DelayedLifecycleProtocol)
    runtime, engine, handler, cards, work, children = fixtures.make_native_runtime(tmp_path, kind)
    try:
        task = fixtures.admit_native(runtime)
        assert entered.wait(1)
        fixtures.wait_until(lambda: bool(cards))
        fixtures.wait_until(lambda: runtime.ledger.execution(task)['state'] == 'waiting')
        assert handler.get(cards[0])['state'] == 'pending'
        assert children[0].poll() is None
        assert runtime.run_permits.snapshot()['active'] == 1, (
            'an original tool-start notification is still in flight, so native pause has not been proven'
        )
        if kind == 'acp':
            assert not engine._session_pauses['acp-1'].is_set()
    finally:
        release.set()
        fixtures.close_native_runtime(runtime, engine, handler, children)


def test_durable_stop_at_idle_reyield_must_not_kill_global_permission_dispatcher(tmp_path, monkeypatch):
    import json
    import approval_resident_fixtures as fixtures
    runtime, engine, handler, cards, work, children = fixtures.make_native_runtime(tmp_path)
    entered, release = Event(), Event()
    original_release = engine._release_idle_approval_permits
    target = {}
    def held_release():
        first = target.get('first')
        if first and not entered.is_set() and handler.store.delivery(first)['state'] == 'delivered':
            proto = engine._proto
            finished = [row for row in engine._permission_residents.values() if row['request']['id'] == 1]
            if (finished and not any(row['thread'].is_alive() for row in finished)
                    and proto.pending_write_count(session_id='acp-1') == 0
                    and engine._session_active_items.get('acp-1') == {'tool-acp-1-2'}):
                entered.set()
                assert release.wait(3)
        return original_release()
    monkeypatch.setattr(engine, '_release_idle_approval_permits', held_release)
    try:
        task = fixtures.admit_native(runtime, 'approval simultaneous')
        fixtures.wait_until(lambda: len(cards) == 2)
        by_id = {json.loads(handler.store.intent(key)['request_id_json'])['value']: key for key in cards}
        target['first'] = by_id[1]
        fixtures.decide_native(handler, by_id[1])
        assert entered.wait(1)
        original_permit = runtime._permits[task]
        assert runtime.run_permits.snapshot()['active'] == 1
        recovery = runtime.approval_recovery
        original_binding = recovery.binding_for
        def unexpected_binding_failure(*args, **kwargs):
            raise RuntimeError('controlled unexpected binding failure')
        monkeypatch.setattr(recovery, 'binding_for', unexpected_binding_failure)
        with pytest.raises(RuntimeError, match='controlled unexpected binding failure'):
            original_release()
        assert runtime._permits[task] is original_permit
        monkeypatch.setattr(recovery, 'binding_for', original_binding)
        with Ledger(tmp_path / 'native-host' / 'ledger.sqlite3') as ledger:
            assert ApprovalStore(ledger).stop_task(task, reason='user_cancel')
        assert handler.store._guard(task)['state'] == 'terminal'
        assert not engine._session_origins['acp-1']['cancel'].is_set()
        release.set()
        engine._acp_worker.join(.5)
        assert engine._acp_worker.is_alive(), 'a durably stopped task killed the shared permission dispatcher'
        assert runtime._permits[task] is original_permit
        assert handler.get(by_id[2])['state'] == 'pending'

        second = fixtures.admit_native(runtime, 'approval', key='2')
        fixtures.wait_until(lambda: len(cards) == 3)
        card_b = cards[2]
        assert handler.store.intent(card_b)['task_id'] == second
        assert engine._session_origins['acp-2']['protocol'] is engine._session_origins['acp-1']['protocol']
        assert handler.get(card_b)['state'] == 'pending'
        fixtures.decide_native(handler, card_b, token='fixture-second-task')
        fixtures.wait_until(lambda: handler.store.delivery(card_b)['state'] == 'delivered')
        fixtures.wait_until(lambda: (work / 'proof-acp-2.txt').exists())
        assert (work / 'proof-acp-2.txt').read_text() == 'executed\n'
        assert runtime._permits[task] is original_permit
        (work / 'finish-acp-2').touch()
        fixtures.wait_until(lambda: runtime._futures[second].done())
        assert runtime.ledger.execution(second)['final_response'] == 'REAL_RESULT:acp-2'
        assert runtime.run_permits.snapshot()['active'] == 1
        assert runtime._permits[task] is original_permit
        assert handler.get(by_id[2])['state'] == 'pending'
    finally:
        release.set()
        fixtures.close_native_runtime(runtime, engine, handler, children)



@pytest.mark.parametrize('kind', ['codex', 'acp'])
def test_original_completed_unrelated_item_yields_initial_retained_permit_before_human_reply(tmp_path, monkeypatch, kind):
    import json
    import approval_resident_fixtures as fixtures
    from collab_probe.codex_approval_protocol import typed_id
    native = fixtures.codex_native
    monkeypatch.setattr(fixtures, 'codex_native', lambda work: _codex_script_with_unrelated_active(native, work, completable=True))
    monkeypatch.setattr(fixtures, 'AGY_NATIVE', _agy_script_with_unrelated_active(fixtures.AGY_NATIVE, completable=True))
    runtime, engine, handler, cards, work, children = fixtures.make_native_runtime(tmp_path, kind)
    try:
        task = fixtures.admit_native(runtime)
        fixtures.wait_until(lambda: len(cards) == 1)
        fixtures.wait_until(lambda: runtime.ledger.execution(task)['state'] == 'waiting')
        key, permit = cards[0], runtime._permits[task]
        card = handler.get(key)
        intent = handler.store.intent(key)
        live = runtime.approval_recovery._processes[(task,intent['attempt'],intent['process_key'],intent['generation'])]
        protocol, sid = live['protocol'], intent['engine_session']
        scope = dict(engine_kind=kind, engine_session=sid)
        if kind == 'codex': scope['turn_id'] = 'turn-native-1'
        assert protocol.native_active_items(**scope) == {'unrelated-active', 'item-native-1' if kind=='codex' else 'tool-acp-1'}
        assert handler.get(key)['state'] == 'pending'
        assert runtime.run_permits.snapshot()['active'] == 1
        assert not protocol.native_scope_is_paused(**scope)
        assert children[0].poll() is None and not runtime._futures[task].done()
        sampling = (work / 'sampling.log').read_text()
        (work / 'finish-unrelated').touch()
        fixtures.wait_until(lambda: protocol.native_scope_is_paused(**scope))
        fixtures.wait_until(lambda: runtime.run_permits.snapshot()['active'] == 0)
        assert task not in runtime._permits
        assert cards == [key] and handler.get(key)['message_id'] == card['message_id']
        assert handler.get(key)['state'] == 'pending'
        assert handler.store.delivery(key)['state'] == 'not_sent'
        request_id = typed_id(json.loads(intent['request_id_json'])['value'])
        with protocol._state_lock:
            assert protocol._incoming[request_id].state == 'pending'
            assert not protocol._incoming[request_id].response_written
        assert children[0].poll() is None and not runtime._futures[task].done()
        assert not list(work.glob('proof-*.txt'))
        assert (work / 'sampling.log').read_text() == sampling
        assert permit.task == task
    finally:
        fixtures.close_native_runtime(runtime, engine, handler, children)


@pytest.mark.parametrize('kind', ['codex', 'acp'])
@pytest.mark.parametrize('obstacle', ['durable_cancel', 'prepared_response'])
def test_original_initial_retained_permit_survives_cancel_or_prepared_response(tmp_path, monkeypatch, kind, obstacle):
    import approval_resident_fixtures as fixtures
    native = fixtures.codex_native
    monkeypatch.setattr(fixtures, 'codex_native', lambda work: _codex_script_with_unrelated_active(native, work, completable=True))
    monkeypatch.setattr(fixtures, 'AGY_NATIVE', _agy_script_with_unrelated_active(fixtures.AGY_NATIVE, completable=True))
    runtime, engine, handler, cards, work, children = fixtures.make_native_runtime(tmp_path, kind)
    response_ready, release_response = Event(), Event()
    if obstacle == 'prepared_response':
        method = 'resolve_codex' if kind == 'codex' else 'resolve_acp'
        original_resolve = getattr(engine.approval_bridge, method)
        def held_resolution(*args, **kwargs):
            result = original_resolve(*args, **kwargs)
            response_ready.set()
            assert release_response.wait(3)
            return result
        monkeypatch.setattr(engine.approval_bridge, method, held_resolution)
    try:
        task = fixtures.admit_native(runtime)
        fixtures.wait_until(lambda: len(cards) == 1)
        fixtures.wait_until(lambda: runtime.ledger.execution(task)['state'] == 'waiting')
        key, permit = cards[0], runtime._permits[task]
        intent = handler.store.intent(key)
        live = runtime.approval_recovery._processes[(task,intent['attempt'],intent['process_key'],intent['generation'])]
        protocol, sid = live['protocol'], intent['engine_session']
        scope = dict(engine_kind=kind,engine_session=sid)
        if kind == 'codex': scope['turn_id'] = 'turn-native-1'
        assert not protocol.native_scope_is_paused(**scope)
        if obstacle == 'durable_cancel':
            with Ledger(tmp_path/'native-host'/'ledger.sqlite3') as ledger:
                assert ApprovalStore(ledger).stop_task(task, reason='user_cancel')
            assert handler.store._guard(task)['state'] == 'terminal'
            assert not live['cancel'].is_set()
        else:
            fixtures.decide_native(handler,key)
            assert handler.get(key)['state'] == 'confirmed'
        (work/'finish-unrelated').touch()
        fixtures.wait_until(lambda:protocol.native_scope_is_paused(**scope))
        if obstacle == 'prepared_response':
            assert response_ready.wait(1)
            assert runtime.approval_recovery._native_response_ready(task,intent['attempt'],intent['process_key'],intent['generation'],sid)
        assert protocol.pending_write_count(session_id=sid) == 0
        assert runtime.approval_recovery._release_idle_approval_permit(task,
            attempt=intent['attempt'],process_key=intent['process_key'],generation=intent['generation'],
            engine_session=sid,protocol=protocol) is False
        assert runtime._permits[task] is permit
        assert runtime.run_permits.snapshot()['active'] == 1
        assert children[0].poll() is None and not runtime._futures[task].done()
        assert not list(work.glob('proof-*.txt'))
        if obstacle == 'prepared_response':
            release_response.set()
            fixtures.wait_until(lambda:handler.store.delivery(key)['state'] == 'delivered')
            fixtures.wait_until(lambda:bool(list(work.glob('proof-*.txt'))))
            assert runtime._permits[task] is permit
            (work/('finish-'+sid)).touch()
            fixtures.wait_until(lambda:runtime._futures[task].done())
            assert runtime.run_permits.snapshot()['active'] == 0
        else:
            assert handler.get(key)['state'] == 'pending'
            assert handler.store.delivery(key)['state'] == 'not_sent'
    finally:
        release_response.set()
        fixtures.close_native_runtime(runtime,engine,handler,children)



@pytest.mark.parametrize('kind', ['codex', 'acp'])
def test_contradictory_original_lifecycle_does_not_prove_empty_native_occupancy(tmp_path, monkeypatch, kind):
    import approval_resident_fixtures as fixtures
    native=fixtures.codex_native
    def codex_contradiction(work):
        script=_codex_script_with_unrelated_active(native,work)
        return script.replace("params={'command'", """send({'method':'item/completed','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':{'id':'unrelated-active','type':'fileChange','status':'completed'}}})
params={'command'""",1)
    monkeypatch.setattr(fixtures,'codex_native',codex_contradiction)
    script=_agy_script_with_unrelated_active(fixtures.AGY_NATIVE)
    script=script.replace("        for _ in range(2 if 'simultaneous' in text else 1):", """        send({'method':'session/update','params':{'sessionId':sid,'update':{'sessionUpdate':'tool_call_update','toolCallId':'unrelated-active','status':'completed'}}})
        send({'method':'session/update','params':{'sessionId':sid,'update':{'sessionUpdate':'tool_call','toolCallId':'unrelated-active','status':'pending'}}})
        for _ in range(2 if 'simultaneous' in text else 1):""",1)
    monkeypatch.setattr(fixtures,'AGY_NATIVE',script)
    runtime,engine,handler,cards,work,children=fixtures.make_native_runtime(tmp_path,kind)
    try:
        task=fixtures.admit_native(runtime)
        fixtures.wait_until(lambda:len(cards)==1)
        fixtures.wait_until(lambda:runtime.ledger.execution(task)['state']=='waiting')
        key=cards[0]
        assert handler.get(key)['state']=='pending'
        assert handler.store.delivery(key)['state']=='not_sent'
        assert children[0].poll() is None and not runtime._futures[task].done()
        assert runtime.run_permits.snapshot()['active']==1, 'a contradictory original lifecycle frame became empty occupancy'
        intent=handler.store.intent(key)
        live=runtime.approval_recovery._processes[(task,intent['attempt'],intent['process_key'],intent['generation'])]
        scope=dict(engine_kind=kind,engine_session=intent['engine_session'])
        if kind=='codex': scope['turn_id']='turn-native-1'
        assert not live['protocol'].native_scope_is_paused(**scope)
        assert not list(work.glob('proof-*.txt'))
    finally:
        fixtures.close_native_runtime(runtime,engine,handler,children)



@pytest.mark.parametrize('kind', ['codex', 'acp'])
def test_human_decision_keeps_original_resident_while_known_native_activity_exceeds_pause_probe_budget(tmp_path, monkeypatch, kind):
    import json
    import approval_resident_fixtures as fixtures
    from collab_probe.codex_approval_protocol import typed_id
    native=fixtures.codex_native
    monkeypatch.setattr(fixtures,'codex_native',lambda work:_codex_script_with_unrelated_active(native,work,completable=True))
    monkeypatch.setattr(fixtures,'AGY_NATIVE',_agy_script_with_unrelated_active(fixtures.AGY_NATIVE,completable=True))
    runtime,engine,handler,cards,work,children=fixtures.make_native_runtime(tmp_path,kind)
    recovery=runtime.approval_recovery
    entered_resume=Event()
    original_mark=recovery._mark_wait_resuming
    def mark_resume(wait):
        changed=original_mark(wait)
        if changed: entered_resume.set()
        return changed
    monkeypatch.setattr(recovery,'_mark_wait_resuming',mark_resume)
    try:
        task=fixtures.admit_native(runtime)
        fixtures.wait_until(lambda:len(cards)==1)
        key=cards[0]
        fixtures.wait_until(lambda:handler.store.card_send(key)['state']=='delivered')
        permit=runtime._permits[task]
        intent=handler.store.intent(key)
        live=recovery._processes[(task,intent['attempt'],intent['process_key'],intent['generation'])]
        protocol,sid=live['protocol'],intent['engine_session']
        scope=dict(engine_kind=kind,engine_session=sid)
        if kind=='codex': scope['turn_id']='turn-native-1'
        assert 'unrelated-active' in protocol.native_active_items(**scope)
        assert not protocol.native_scope_is_paused(**scope)
        if kind=='codex':
            resident=engine.rows[task]['runner']._approval_threads[typed_id(json.loads(intent['request_id_json'])['value'])]
        else:
            resident=next(row['thread'] for row in engine._permission_residents.values() if row['origin']['task']==task)
        sampling=(work/'sampling.log').read_text()
        fixtures.decide_native(handler,key)
        assert entered_resume.wait(1)
        # The fixture keeps the normal finite 10s native active budget. Hold the
        # genuine machine activity beyond the separate old 1s evidence window.
        Event().wait(1.2)
        assert handler.get(key)['state']=='confirmed'
        assert handler.store.delivery(key)['state']=='not_sent'
        assert protocol.pending_write_count(session_id=sid)==0
        assert runtime._permits[task] is permit and runtime.run_permits.snapshot()['active']==1
        assert children[0].poll() is None and not runtime._futures[task].done()
        assert not list(work.glob('proof-*.txt'))
        assert resident.is_alive(), 'known original machine activity exhausted the unrelated 1s pause observation budget'
        assert runtime.ledger.execution(task)['state']=='waiting'
        request_id=typed_id(json.loads(intent['request_id_json'])['value'])
        with protocol._state_lock:
            assert protocol._incoming[request_id].state=='pending'
            assert not protocol._incoming[request_id].response_written
        (work/'finish-unrelated').touch()
        fixtures.wait_until(lambda:handler.store.delivery(key)['state']=='delivered')
        proof=work/('proof-'+sid+'.txt')
        fixtures.wait_until(proof.exists)
        assert proof.read_text()=='executed\n'
        assert cards==[key] and handler.get(key)['state']=='confirmed'
        assert runtime._permits[task] is permit
        assert (work/'sampling.log').read_text()==sampling
        (work/('finish-'+sid)).touch()
        fixtures.wait_until(lambda:runtime._futures[task].done())
        assert runtime.ledger.execution(task)['state']=='completed'
        assert runtime.run_permits.snapshot()['active']==0
    finally:
        fixtures.close_native_runtime(runtime,engine,handler,children)



def _codex_script_with_granted_busy_second_request(native,work):
    script=native(work)
    start=script.index("send({'method':'serverRequest/resolved'")
    end=script.index("send({'method':'item/completed','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':{'id':'answer'")
    replacement=r"""item['status']='completed'
send({'method':'item/completed','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':item}})
send({'method':'serverRequest/resolved','params':{'threadId':'thr-native-1','requestId':1}})
send({'method':'item/started','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':{'id':'unrelated-active','type':'commandExecution','status':'inProgress'}}})
item=dict(item,id='item-native-2',status='inProgress')
params['itemId']='item-native-2'
send({'method':'item/started','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':item}})
send({'id':2,'method':'item/commandExecution/requestApproval','params':params})
import threading
def finish_unrelated():
    while not (work/'finish-unrelated').exists(): time.sleep(.01)
    send({'method':'item/completed','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':{'id':'unrelated-active','type':'commandExecution','status':'completed'}}})
threading.Thread(target=finish_unrelated,daemon=True).start()
response=receive()
if response.get('result')=={'decision':'accept'}:
    proof=work/'proof-thr-native-1.txt'
    proof.write_text(proof.read_text()+'executed\n')
send({'method':'serverRequest/resolved','params':{'threadId':'thr-native-1','requestId':2}})
while not (work/'finish-thr-native-1').exists(): time.sleep(.01)
item['status']='completed'
send({'method':'item/completed','params':{'threadId':'thr-native-1','turnId':'turn-native-1','item':item}})
"""
    return script[:start]+replacement+script[end:]


def _agy_script_with_granted_busy_second_request(script):
    script=script.replace('for line in sys.stdin:', """def finish_unrelated(sid):
    while not (work/'finish-unrelated').exists(): time.sleep(.01)
    send({'method':'session/update','params':{'sessionId':sid,'update':{'sessionUpdate':'tool_call_update','toolCallId':'unrelated-active','status':'completed'}}})
for line in sys.stdin:""",1)
    anchor="""            send({'method':'session/update','params':{'sessionId':sid,'update':{
                'sessionUpdate':'tool_call','toolCallId':tool_id,'status':'pending'}}})"""
    assert script.count(anchor)==1
    return script.replace(anchor,"""            if pid==2:
                send({'method':'session/update','params':{'sessionId':sid,'update':{'sessionUpdate':'tool_call','toolCallId':'unrelated-active','status':'pending'}}})
                threading.Thread(target=finish_unrelated,args=(sid,),daemon=True).start()
"""+anchor,1)


def _original_permission_thread(engine,task,kind,request_id=1):
    from collab_probe.codex_approval_protocol import typed_id
    if kind=='codex':
        return engine.rows[task]['runner']._approval_threads[typed_id(request_id)]
    return next(row['thread'] for row in engine._permission_residents.values()
                if row['origin']['task']==task and row['request']['id']==request_id)


@pytest.mark.parametrize('kind',['codex','acp'])
def test_grant_use_keeps_original_resident_while_known_native_activity_exceeds_pause_probe_budget(tmp_path,monkeypatch,kind):
    import approval_resident_fixtures as fixtures
    native=fixtures.codex_native
    monkeypatch.setattr(fixtures,'codex_native',lambda work:_codex_script_with_granted_busy_second_request(native,work))
    monkeypatch.setattr(fixtures,'AGY_NATIVE',_agy_script_with_granted_busy_second_request(fixtures.AGY_NATIVE))
    runtime,engine,handler,cards,work,children=fixtures.make_native_runtime(tmp_path,kind)
    recovery=runtime.approval_recovery
    granted_entered=Event()
    granted={}
    original_delivery=recovery.deliver_resident
    def observe_delivery(resolution,**kwargs):
        if resolution.authority=='task_grant':
            granted.update(resolution=resolution,binding=kwargs['binding'])
            granted_entered.set()
        return original_delivery(resolution,**kwargs)
    monkeypatch.setattr(recovery,'deliver_resident',observe_delivery)
    try:
        task=fixtures.admit_native(runtime,'approval simultaneous late-second')
        fixtures.wait_until(lambda:len(cards)==1)
        source=cards[0]
        fixtures.wait_until(lambda:handler.store.card_send(source)['state']=='delivered')
        assert handler.get(source)['task_grant_disclosed']
        fixtures.decide_native(handler,source,action='approve_task')
        fixtures.wait_until(lambda:handler.store.delivery(source)['state']=='delivered')
        assert handler.was_task_granted(source)
        permit=runtime._permits[task]
        (work/'second-request-ready').touch()
        assert granted_entered.wait(1)
        target=granted['resolution'].operation_key
        assert granted['resolution'].source_operation_key==source
        intent=handler.store.intent(target)
        live=recovery._processes[(task,intent['attempt'],intent['process_key'],intent['generation'])]
        protocol,sid=live['protocol'],intent['engine_session']
        scope=dict(engine_kind=kind,engine_session=sid)
        if kind=='codex': scope['turn_id']='turn-native-1'
        assert 'unrelated-active' in protocol.native_active_items(**scope)
        assert not protocol.native_scope_is_paused(**scope)
        proof=work/('proof-'+sid+'.txt')
        fixtures.wait_until(proof.exists)
        sampling=(work/'sampling.log').read_text()
        Event().wait(1.2)
        assert cards==[source] and handler.get(source)['state']=='confirmed'
        assert handler.store.delivery(target)['state']=='not_sent'
        assert protocol.pending_write_count(session_id=sid)==0
        assert proof.read_text()=='executed\n'
        assert runtime._permits[task] is permit and runtime.run_permits.snapshot()['active']==1
        assert children[0].poll() is None and not runtime._futures[task].done()
        assert _original_permission_thread(engine,task,kind,2).is_alive(), 'known busy grant-use expired its preclaim pause observation'
        assert runtime.ledger.execution(task)['state']=='waiting'
        (work/'finish-unrelated').touch()
        fixtures.wait_until(lambda:handler.store.delivery(target)['state']=='delivered')
        fixtures.wait_until(lambda:proof.read_text()=='executed\nexecuted\n')
        assert cards==[source] and handler.get(source)['state']=='confirmed'
        assert runtime._permits[task] is permit
        assert (work/'sampling.log').read_text()==sampling
        (work/('finish-'+sid)).touch()
        fixtures.wait_until(lambda:runtime._futures[task].done())
        assert runtime.ledger.execution(task)['state']=='completed'
        assert runtime.run_permits.snapshot()['active']==0
    finally:
        (work/'second-request-ready').touch()
        fixtures.close_native_runtime(runtime,engine,handler,children)


@pytest.mark.parametrize('kind',['codex','acp'])
@pytest.mark.parametrize('stop_reason',['cancel','active_budget'])
def test_known_original_machine_wait_stops_on_cancel_or_original_active_budget(tmp_path,monkeypatch,kind,stop_reason):
    import approval_resident_fixtures as fixtures
    native=fixtures.codex_native
    monkeypatch.setattr(fixtures,'codex_native',lambda work:_codex_script_with_unrelated_active(native,work,completable=True))
    monkeypatch.setattr(fixtures,'AGY_NATIVE',_agy_script_with_unrelated_active(fixtures.AGY_NATIVE,completable=True))
    runtime,engine,handler,cards,work,children=fixtures.make_native_runtime(tmp_path,kind,timeout=.3 if stop_reason=='active_budget' else 10)
    recovery=runtime.approval_recovery
    entered_resume=Event()
    original_mark=recovery._mark_wait_resuming
    def mark_resume(wait):
        changed=original_mark(wait)
        if changed: entered_resume.set()
        return changed
    monkeypatch.setattr(recovery,'_mark_wait_resuming',mark_resume)
    try:
        task=fixtures.admit_native(runtime)
        fixtures.wait_until(lambda:len(cards)==1)
        key=cards[0]
        fixtures.wait_until(lambda:handler.store.card_send(key)['state']=='delivered')
        intent=handler.store.intent(key)
        live=recovery._processes[(task,intent['attempt'],intent['process_key'],intent['generation'])]
        protocol,sid=live['protocol'],intent['engine_session']
        permit=runtime._permits[task]
        fixtures.decide_native(handler,key)
        assert entered_resume.wait(1)
        if stop_reason=='cancel':
            with Ledger(tmp_path/'native-host'/'ledger.sqlite3') as ledger:
                assert ApprovalStore(ledger).stop_task(task,reason='user_cancel')
            assert handler.store._guard(task)['state']=='terminal'
        else:
            fixtures.wait_until(lambda:runtime.ledger.execution(task)['state']=='blocked',timeout=1)
            with runtime.ledger.transaction():
                assert runtime.ledger.db.execute("SELECT 1 FROM execution_blocks WHERE task=? AND reason='TimeoutError'",(task,)).fetchone()
        resident=_original_permission_thread(engine,task,kind)
        resident.join(.25)
        assert not resident.is_alive(), 'known machine wait did not stop at its actual cancellation or original active budget'
        assert handler.get(key)['state']=='confirmed'
        assert handler.store.delivery(key)['state']=='not_sent'
        assert runtime._permits[task] is permit and runtime.run_permits.snapshot()['active']==1
        assert children[0].poll() is None and not runtime._futures[task].done()
        assert not list(work.glob('proof-*.txt'))
        (work/'finish-unrelated').touch()
        scope_key=('codex',sid,'turn-native-1') if kind=='codex' else ('acp',sid)
        def completion_read():
            with protocol._state_lock:
                return 'unrelated-active' not in protocol._native_lifecycle[scope_key]['active']
        fixtures.wait_until(completion_read)
        assert recovery._release_idle_approval_permit(task,attempt=intent['attempt'],process_key=intent['process_key'],
            generation=intent['generation'],engine_session=sid,protocol=protocol) is False
        assert handler.store.delivery(key)['state']=='not_sent'
        assert runtime._permits[task] is permit
        assert not list(work.glob('proof-*.txt'))
    finally:
        fixtures.close_native_runtime(runtime,engine,handler,children)
